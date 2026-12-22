//! Splits input batches into normalized Arrow IPC messages that fit an AppendRows request.
//!
//! Each chunk is normalized on its own, so that an ingest copies about a request at a time however
//! large its batches are, and sized before its bytes are allocated.

use adbc_core::error::Result;
use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use bytes::Bytes;

use crate::arrow_ipc_bigquery::writer::{PlannedBatch, encode_schema};
use crate::cancellation::Operation;
use crate::error::{invalid_argument, invalid_data};
use crate::ingest::normalize::normalize_rows;

use super::window::{scaled, window_rows};

/// The published and enforced quota is 10 MB, although `storage.proto` claims 20 MB.
const REQUEST_LIMIT_BYTES: usize = 10_000_000;

/// Room for the stream name, the offset and the protobuf framing.
const REQUEST_ENVELOPE_BYTES: usize = 65_536;

/// What a chunk aims for. The rest of the request absorbs rows that are larger than expected.
pub(super) const CHUNK_TARGET_BYTES: usize = 9_000_000;

pub(in crate::ingest) struct ChunkEncoder {
    schema: SchemaRef,
    pub(super) schema_message: Bytes,
    max_chunk_bytes: usize,
    /// The rows and bytes of the last chunk, which suggest the rows of the next one.
    last_chunk: Option<(usize, usize)>,
}

impl ChunkEncoder {
    /// Refuses a schema that leaves no room for rows. Every request reserves space for it, since a
    /// replay may have to open a new call.
    pub(in crate::ingest) fn new(schema: SchemaRef) -> Result<Self> {
        let message = encode_schema(&schema)
            .map_err(|source| invalid_data(format!("failed to serialize BigQuery ingest Arrow schema: {source}")))?;
        let max_chunk_bytes = (REQUEST_LIMIT_BYTES - REQUEST_ENVELOPE_BYTES).saturating_sub(message.len());
        if max_chunk_bytes == 0 {
            return Err(invalid_argument(format!(
                "BigQuery ingest Arrow schema serializes to {} bytes, leaving no room for rows in a \
                 {REQUEST_LIMIT_BYTES}-byte AppendRows request; ingest fewer columns, or shorten column names and \
                 field metadata",
                message.len()
            )));
        }
        Ok(Self {
            schema,
            schema_message: message.into(),
            max_chunk_bytes,
            last_chunk: None,
        })
    }

    /// Normalizes and sizes every row of the first batch, to refuse those BigQuery would or no
    /// request can carry before the table is changed. The chunks are not kept for the upload, or
    /// memory would grow with the batch.
    pub(in crate::ingest) fn check(&mut self, batch: &RecordBatch, operation: &Operation) -> Result<()> {
        let mut offset = 0;
        while offset < batch.num_rows() {
            operation.check()?;
            offset += self.plan(batch, offset, offset, CHUNK_TARGET_BYTES)?.1;
        }
        Ok(())
    }

    /// The next rows of `input` from `offset`, about `target_size` bytes of them, as an IPC record
    /// batch message, and their number. `stream_row` is where `offset` is in the bound stream, which
    /// is how errors name a row.
    pub(super) fn encode(
        &mut self,
        input: &RecordBatch,
        offset: usize,
        stream_row: usize,
        target_size: usize,
    ) -> Result<(Bytes, usize)> {
        let (chunk, rows) = self.plan(input, offset, stream_row, target_size)?;
        Ok((chunk.write().into(), rows))
    }

    fn plan(
        &mut self,
        input: &RecordBatch,
        offset: usize,
        stream_row: usize,
        target_size: usize,
    ) -> Result<(PlannedBatch, usize)> {
        let target_size = target_size.min(self.max_chunk_bytes);
        let suggested = self
            .last_chunk
            .map_or(usize::MAX, |(rows, size)| scaled(rows, target_size, size));
        let mut rows = window_rows(input, &self.schema, offset, suggested, target_size);
        let mut window = normalize_rows(input.slice(offset, rows), self.schema.clone(), stream_row)?;
        loop {
            let chunk = PlannedBatch::new(&window)
                .map_err(|source| invalid_data(format!("failed to serialize BigQuery ingest batch: {source}")))?;
            let size = chunk.framed_size();
            if size <= self.max_chunk_bytes {
                self.last_chunk = Some((rows, size));
                return Ok((chunk, rows));
            }
            if rows == 1 {
                return Err(invalid_argument(format!(
                    "BigQuery ingest input row {stream_row} serializes to {size} bytes, more than the {} bytes of \
                     row data an AppendRows request can carry; shorten its STRING or BYTES values, or split them \
                     across rows",
                    self.max_chunk_bytes
                )));
            }
            rows = scaled(rows, target_size, size).clamp(1, rows - 1);
            window = window.slice(0, rows);
        }
    }
}

#[cfg(test)]
mod tests;
