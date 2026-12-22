//! Writes a bound stream through the Storage Write API: [`encode`] turns its batches into chunks, as
//! many rows at a time as [`window`] allows, and [`stream`] appends and commits them.

use adbc_core::error::Result;
use arrow_array::{RecordBatch, RecordBatchReader};
use arrow_schema::SchemaRef;

use crate::cancellation::Operation;
use crate::error::invalid_data;
use crate::storage_api::StorageClient;

mod encode;
mod stream;
mod window;

use encode::CHUNK_TARGET_BYTES;
pub(super) use encode::ChunkEncoder;
pub(super) use stream::{CommitFailure, PendingStream};

/// The size of a stream's first append. It is awaited alone, so a full request would hold back the
/// rest of the upload for its whole round trip.
const FIRST_CHUNK_TARGET_BYTES: usize = 1_000_000;

/// The next batch of `reader` that has rows.
pub(super) fn next_batch(
    reader: &mut dyn RecordBatchReader,
    schema: &SchemaRef,
    operation: &Operation,
) -> Result<Option<RecordBatch>> {
    loop {
        operation.check()?;
        let Some(batch) = reader.next() else {
            return Ok(None);
        };
        let batch = batch.map_err(|source| invalid_data(format!("failed to read BigQuery ingest input: {source}")))?;
        if batch.schema_ref() != schema {
            return Err(invalid_data(format!(
                "BigQuery ingest input changed schema mid-stream: expected {schema}, got {}",
                batch.schema_ref()
            )));
        }
        if batch.num_rows() != 0 {
            return Ok(Some(batch));
        }
    }
}

/// Appends `first` and the batches left in `reader` to a pending stream and finalizes it.
///
/// None of the rows is visible until [`PendingStream::commit`]: that split is what lets a `replace`
/// empty its target only once every row is safely on the stream.
pub(super) async fn upload<'a>(
    client: StorageClient,
    operation: &'a Operation,
    table_path: &'a str,
    encoder: ChunkEncoder,
    first: RecordBatch,
    reader: Box<dyn RecordBatchReader + Send>,
) -> Result<PendingStream<'a>> {
    let schema = encoder.schema_message.clone();
    let mut stream = PendingStream::create(client, operation, table_path, schema).await?;
    match append_all(&mut stream, operation, encoder, first, reader).await {
        Ok(()) => Ok(stream),
        Err(failure) => {
            stream.abandon().await;
            Err(failure)
        }
    }
}

async fn append_all(
    stream: &mut PendingStream<'_>,
    operation: &Operation,
    mut encoder: ChunkEncoder,
    first: RecordBatch,
    mut reader: Box<dyn RecordBatchReader + Send>,
) -> Result<()> {
    let schema = first.schema();
    let mut next = Some(first);
    while let Some(batch) = next {
        let mut offset = 0;
        while offset < batch.num_rows() {
            operation.check()?;
            let target_size = if stream.rows() == 0 {
                FIRST_CHUNK_TARGET_BYTES
            } else {
                CHUNK_TARGET_BYTES
            };
            let (chunk, rows) = encoder.encode(&batch, offset, stream.rows(), target_size)?;
            stream.append(chunk, rows).await?;
            offset += rows;
        }
        // The chunks own their bytes, so the batch need not outlive them while the next one is read.
        drop(batch);
        next = next_batch(reader.as_mut(), &schema, operation)?;
    }
    stream.finalize().await
}

/// Encodes `batch` as an ingest does after its first append, without the network. Returns the size
/// of its chunks.
#[cfg(feature = "internals")]
pub(crate) fn encode_for_benchmark(schema: SchemaRef, batch: &RecordBatch) -> Result<usize> {
    let mut encoder = ChunkEncoder::new(schema)?;
    let (mut offset, mut bytes) = (0, 0);
    while offset < batch.num_rows() {
        let (chunk, rows) = encoder.encode(batch, offset, offset, CHUNK_TARGET_BYTES)?;
        bytes += chunk.len();
        offset += rows;
    }
    Ok(bytes)
}
