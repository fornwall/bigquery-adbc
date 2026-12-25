//! The crate-private functions that `benches/` and `fuzz/` drive.
//!
//! Both are crates of their own, which can only call public items. No shipped configuration enables
//! the `internals` feature that makes this module public.

use arrow_array::RecordBatch;
use arrow_buffer::Buffer;
use arrow_schema::{ArrowError, SchemaRef};
use bytes::Bytes;

use crate::arrow_ipc_bigquery::{decompress_buffer, reader, writer};
use crate::cancellation::CancelFlag;
use crate::rest::json::decode_message;
use crate::rest::metadata::{DatasetPage, Table, TablePage};
use crate::rest::rejection::service_error;
use crate::rows::{RestRows, read_rows, rest_rows_to_record_batch};
use crate::types::schema::convert_schema;

pub use crate::query::benchmark::{QueryRequestFixture, QueryResultFixture, QueryResultInput};

/// Decodes the Arrow IPC schema message of a read session.
pub fn ipc_decode_schema(message: &[u8]) -> Result<SchemaRef, ArrowError> {
    reader::decode_schema(message)
}

/// Decodes the Arrow IPC record batch message of a `ReadRowsResponse`.
pub fn ipc_decode_batch(message: &Buffer, schema: SchemaRef) -> Result<RecordBatch, ArrowError> {
    reader::decode_record_batch_message(message, schema)
}

/// Decompresses one buffer of a record batch: its length and an LZ4 frame.
pub fn ipc_decompress_buffer(buffer: &[u8]) -> Result<Buffer, ArrowError> {
    decompress_buffer(Buffer::from(buffer))
}

/// Encodes the Arrow IPC record batch message of an `AppendRowsRequest`.
pub fn ipc_encode_batch(batch: &RecordBatch) -> Result<Vec<u8>, ArrowError> {
    writer::PlannedBatch::new(batch).map(|batch| batch.write())
}

/// Converts the JSON `schema` of a REST result.
pub fn rest_schema(schema: &[u8]) -> Result<SchemaRef, String> {
    let schema = decode_message(schema, "the schema").and_then(|schema| convert_schema(&schema));
    schema.map_err(|source| source.message)
}

/// The decoded rows of a REST result page, in batches.
#[derive(Debug)]
pub struct DecodedRows(Vec<RestRows>);

/// Decodes the JSON `rows` of a REST result page.
pub fn rest_decode_rows(rows: impl Into<Bytes>) -> Result<DecodedRows, String> {
    read_rows(rows).map(DecodedRows).map_err(|source| source.to_string())
}

/// Converts the decoded rows of a REST result page into batches of `schema`.
pub fn rest_convert_rows(rows: &DecodedRows, schema: &SchemaRef) -> Result<Vec<RecordBatch>, ArrowError> {
    let mut first_row = 0;
    let convert = |rows: &RestRows| {
        let batch = rest_rows_to_record_batch(rows, first_row, schema.clone(), &CancelFlag::default());
        first_row += rows.len();
        batch
    };
    rows.0.iter().map(convert).collect()
}

/// Decodes an answer of the REST API as every message about tables, datasets, jobs and refusals.
/// Returns whether it is one of the first three.
pub fn rest_decode_messages(body: &[u8]) -> bool {
    let _ = service_error("", reqwest::StatusCode::BAD_REQUEST, body);
    let table = decode_message::<Table>(body, "the table");
    if let Some(schema) = table.as_ref().ok().and_then(|table| table.schema.as_ref()) {
        let _ = convert_schema(schema);
    }
    table.is_ok()
        | decode_message::<TablePage>(body, "the tables").is_ok()
        | decode_message::<DatasetPage>(body, "the datasets").is_ok()
        | crate::query::benchmark::decode_job(body)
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
