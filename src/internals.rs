//! The crate-private functions that `benches/` and `fuzz/` drive.
//!
//! Both are crates of their own, which can only call public items. No shipped configuration enables
//! the `internals` feature that makes this module public.

use arrow_array::RecordBatch;
use arrow_buffer::Buffer;
use arrow_schema::{ArrowError, SchemaRef};

use crate::arrow_ipc_bigquery::{decompress_buffer, reader, writer};
use crate::pipeline::ResultPipelineCancellation;
use crate::rows::{RestRows, rest_rows_to_record_batch};

pub use crate::query::benchmark::{QueryRequestFixture, QueryResultFixture, QueryResultInput};

/// Decodes the Arrow IPC schema message of a read session.
pub fn ipc_decode_schema(message: &[u8]) -> Result<SchemaRef, ArrowError> {
    reader::decode_schema(message)
}

/// Decodes the Arrow IPC record batch message of a `ReadRowsResponse`.
pub fn ipc_decode_batch(message: &Buffer, schema: SchemaRef) -> Result<RecordBatch, ArrowError> {
    reader::decode_record_batch_message(message, schema)
}

/// Decompresses one buffer of a record batch: its eight-byte length and an LZ4 frame.
pub fn ipc_decompress_buffer(buffer: &[u8]) -> Result<Buffer, ArrowError> {
    decompress_buffer(Buffer::from(buffer))
}

/// Returns an encoder of record batch messages, which a Storage Write stream reuses for its batches.
pub fn ipc_batch_encoder() -> impl FnMut(&RecordBatch) -> Result<Vec<u8>, ArrowError> {
    let mut writer = writer::Writer::new();
    move |batch| writer.plan_batch(batch)?.write()
}

/// Converts the JSON `schema` of a REST result.
pub fn rest_schema(schema: &[u8]) -> Result<SchemaRef, String> {
    let schema = serde_json::from_slice(schema).map_err(|source| source.to_string())?;
    crate::types::schema::convert_schema(&schema).map_err(|source| source.message)
}

/// The decoded rows of a REST result page.
#[derive(Debug)]
pub struct DecodedRows(RestRows);

/// Decodes the JSON `rows` of a REST result page.
///
/// The error is serde's own, which the driver redacts: the decoder must not put a cell in it either.
pub fn rest_decode_rows(rows: &[u8]) -> Result<DecodedRows, String> {
    let rows = std::str::from_utf8(rows).map_err(|source| source.to_string())?;
    serde_json::from_str(rows)
        .map(DecodedRows)
        .map_err(|source| source.to_string())
}

/// Converts the decoded rows of a REST result page into a batch of `schema`.
pub fn rest_convert_rows(rows: DecodedRows, schema: SchemaRef) -> Result<RecordBatch, ArrowError> {
    let cancellation = ResultPipelineCancellation::new(None);
    let batch = rest_rows_to_record_batch(rows.0.0, 0, schema, &cancellation)?;
    Ok(batch.expect("nothing cancels this conversion"))
}

/// Normalizes a batch to the `schema` of an ingest.
pub fn ingest_normalize(batch: RecordBatch, schema: SchemaRef) -> adbc_core::error::Result<RecordBatch> {
    crate::ingest::normalize::normalize_rows(batch, schema, 0)
}

/// Normalizes a batch to the `schema` of an ingest and encodes the Storage Write requests that carry
/// it. Returns their size.
pub fn ingest_encode(batch: &RecordBatch, schema: SchemaRef) -> adbc_core::error::Result<usize> {
    crate::ingest::encode_for_benchmark(schema, batch)
}

/// Reads a gRPC response body of the Storage APIs, and decodes each of its messages as every
/// response the driver knows. Returns the size of the largest Arrow payload.
///
/// A body ends in trailers, which the input cannot carry, so reading one always ends in an error.
pub fn storage_decode_responses(body: &[u8]) -> usize {
    static RUNTIME: std::sync::LazyLock<tokio::runtime::Runtime> = std::sync::LazyLock::new(|| {
        let mut runtime = tokio::runtime::Builder::new_current_thread();
        runtime.enable_time().build().expect("a runtime without I/O")
    });
    RUNTIME.block_on(crate::storage_api::read_every_response(body.to_vec()))
}
