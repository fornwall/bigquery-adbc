//! The [`google.cloud.bigquery.storage.v1`] messages the driver exchanges, with only the fields it
//! uses.
//!
//! [`google.cloud.bigquery.storage.v1`]: https://github.com/googleapis/googleapis/tree/master/google/cloud/bigquery/storage/v1

use std::borrow::Cow;
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use prost::Message;
use prost::encoding::{WireType, encode_key, encode_varint};

use super::status::Status;

#[derive(Clone, PartialEq, Message)]
pub(super) struct CreateReadSessionRequest {
    #[prost(string, tag = "1")]
    parent: String,
    #[prost(message, optional, tag = "2")]
    read_session: Option<ReadSession>,
    #[prost(int32, tag = "3")]
    max_stream_count: i32,
}

#[derive(Clone, PartialEq, Message)]
pub(crate) struct ReadSession {
    #[prost(int32, tag = "3")]
    data_format: i32,
    #[prost(message, optional, tag = "5")]
    pub(crate) arrow_schema: Option<ArrowSchema>,
    #[prost(string, tag = "6")]
    table: String,
    #[prost(message, optional, tag = "7")]
    table_modifiers: Option<TableModifiers>,
    #[prost(message, optional, tag = "8")]
    read_options: Option<TableReadOptions>,
    #[prost(message, repeated, tag = "10")]
    pub(crate) streams: Vec<ReadStream>,
}

#[derive(Clone, PartialEq, Message)]
pub(crate) struct ArrowSchema {
    /// An IPC schema message.
    #[prost(bytes = "bytes", tag = "1")]
    pub(crate) serialized_schema: Bytes,
}

#[derive(Clone, PartialEq, Message)]
pub(crate) struct ReadStream {
    #[prost(string, tag = "1")]
    pub(crate) name: String,
}

#[derive(Clone, PartialEq, Message)]
struct TableModifiers {
    #[prost(message, optional, tag = "1")]
    snapshot_time: Option<Timestamp>,
}

#[derive(Clone, PartialEq, Message)]
struct TableReadOptions {
    #[prost(message, optional, tag = "3")]
    arrow_serialization_options: Option<ArrowSerializationOptions>,
}

#[derive(Clone, PartialEq, Message)]
struct ArrowSerializationOptions {
    #[prost(int32, tag = "2")]
    buffer_compression: i32,
}

#[derive(Clone, PartialEq, Message)]
pub(crate) struct Timestamp {
    #[prost(int64, tag = "1")]
    pub(super) seconds: i64,
    #[prost(int32, tag = "2")]
    pub(super) nanos: i32,
}

impl CreateReadSessionRequest {
    /// Asks for at most `max_stream_count` streams over `table`, as it was at `snapshot` or,
    /// without one, as it is now.
    pub(super) fn new(project: &str, table: &str, snapshot: Option<SystemTime>, max_stream_count: i32) -> Self {
        const ARROW: i32 = 2;
        // LZ4 frame keeps the wire small without the C toolchain a ZSTD decoder would add.
        const LZ4_FRAME: i32 = 1;

        let snapshot = snapshot.and_then(|snapshot| snapshot.duration_since(UNIX_EPOCH).ok());
        Self {
            parent: format!("projects/{project}"),
            read_session: Some(ReadSession {
                data_format: ARROW,
                table: table.to_owned(),
                table_modifiers: snapshot.map(|since_epoch| TableModifiers {
                    snapshot_time: Some(Timestamp {
                        seconds: since_epoch.as_secs().cast_signed(),
                        nanos: since_epoch.subsec_nanos().cast_signed(),
                    }),
                }),
                read_options: Some(TableReadOptions {
                    arrow_serialization_options: Some(ArrowSerializationOptions {
                        buffer_compression: LZ4_FRAME,
                    }),
                }),
                ..ReadSession::default()
            }),
            max_stream_count,
        }
    }
}

#[derive(Clone, PartialEq, Message)]
pub(super) struct ReadRowsRequest {
    #[prost(string, tag = "1")]
    pub(super) read_stream: String,
    #[prost(int64, tag = "2")]
    pub(super) offset: i64,
}

#[derive(Clone, PartialEq, Message)]
pub(crate) struct ReadRowsResponse {
    /// Absent from a response that only carries statistics.
    #[prost(message, optional, tag = "4")]
    pub(crate) arrow_record_batch: Option<ArrowRecordBatch>,
    #[prost(int64, tag = "6")]
    pub(crate) row_count: i64,
}

#[derive(Clone, PartialEq, Message)]
pub(crate) struct ArrowRecordBatch {
    /// An IPC record batch message, sliced from the received one.
    #[prost(bytes = "bytes", tag = "1")]
    pub(crate) serialized_record_batch: Bytes,
}

#[derive(Clone, PartialEq, Message)]
pub(super) struct CreateWriteStreamRequest {
    #[prost(string, tag = "1")]
    parent: String,
    #[prost(message, optional, tag = "2")]
    write_stream: Option<WriteStream>,
}

#[derive(Clone, PartialEq, Message)]
pub(super) struct WriteStream {
    #[prost(string, tag = "1")]
    pub(super) name: String,
    #[prost(int32, tag = "2")]
    r#type: i32,
}

impl CreateWriteStreamRequest {
    /// Asks for a stream whose rows stay invisible until it is committed.
    pub(super) fn pending(table: &str) -> Self {
        const PENDING: i32 = 2;
        Self {
            parent: table.to_owned(),
            write_stream: Some(WriteStream {
                r#type: PENDING,
                ..WriteStream::default()
            }),
        }
    }
}

/// An append without its batch, which [`append_rows_request`] adds.
#[derive(Clone, PartialEq, Message)]
struct AppendRowsRequest {
    #[prost(string, tag = "1")]
    write_stream: String,
    #[prost(message, optional, tag = "2")]
    offset: Option<Int64Value>,
}

/// The `ArrowData` of an append, likewise.
#[derive(Clone, PartialEq, Message)]
struct ArrowData {
    #[prost(message, optional, tag = "1")]
    writer_schema: Option<ArrowSchema>,
}

/// Wraps an offset, so that zero differs from none.
#[derive(Clone, PartialEq, Message)]
pub(crate) struct Int64Value {
    #[prost(int64, tag = "1")]
    pub(crate) value: i64,
}

/// The start of an append of a `batch_length`-byte IPC record batch message, which follows it on
/// the wire so that it is not copied. The first append of a call also names the stream and its IPC
/// schema message, and those after it inherit both.
pub(super) fn append_rows_request(first: Option<(&str, &Bytes)>, offset: i64, batch_length: usize) -> Vec<u8> {
    /// The key and length of a message field whose last `batch_length` bytes are the batch.
    fn opening(tag: u32, content: &[u8], batch_length: usize) -> Vec<u8> {
        let mut opening = Vec::with_capacity(content.len() + 11);
        encode_key(tag, WireType::LengthDelimited, &mut opening);
        encode_varint((content.len() + batch_length) as u64, &mut opening);
        opening.extend_from_slice(content);
        opening
    }

    let mut request = AppendRowsRequest {
        write_stream: first.map_or_else(String::new, |(stream, _)| stream.to_owned()),
        offset: Some(Int64Value { value: offset }),
    }
    .encode_to_vec();
    let writer_schema = first.map(|(_, schema)| ArrowSchema {
        serialized_schema: schema.clone(),
    });
    let mut arrow_rows = ArrowData { writer_schema }.encode_to_vec();
    let batch = opening(1, &[], batch_length);
    arrow_rows.extend(opening(2, &batch, batch_length));
    request.extend(opening(5, &arrow_rows, batch_length));
    request
}

/// BigQuery's answer to one append.
#[derive(Clone, PartialEq, Message)]
pub(crate) struct AppendRowsResponse {
    #[prost(message, optional, tag = "1")]
    pub(crate) append_result: Option<AppendResult>,
    #[prost(message, optional, tag = "2")]
    pub(crate) error: Option<Status>,
    /// The rows `error` blames.
    #[prost(message, repeated, tag = "4")]
    pub(crate) row_errors: Vec<RowError>,
}

#[derive(Clone, PartialEq, Message)]
pub(crate) struct AppendResult {
    #[prost(message, optional, tag = "1")]
    pub(crate) offset: Option<Int64Value>,
}

/// Why BigQuery rejected one row of an append.
#[derive(Clone, PartialEq, Message)]
pub(crate) struct RowError {
    /// The row's position in its append.
    #[prost(int64, tag = "1")]
    pub(crate) index: i64,
    #[prost(string, tag = "3")]
    pub(crate) message: String,
}

#[derive(Clone, PartialEq, Message)]
pub(super) struct FinalizeWriteStreamRequest {
    #[prost(string, tag = "1")]
    pub(super) name: String,
}

#[derive(Clone, PartialEq, Message)]
pub(super) struct FinalizeWriteStreamResponse {
    #[prost(int64, tag = "1")]
    pub(super) row_count: i64,
}

#[derive(Clone, PartialEq, Message)]
pub(super) struct BatchCommitWriteStreamsRequest {
    #[prost(string, tag = "1")]
    pub(super) parent: String,
    #[prost(string, repeated, tag = "2")]
    pub(super) write_streams: Vec<String>,
}

#[derive(Clone, PartialEq, Message)]
pub(crate) struct BatchCommitWriteStreamsResponse {
    /// Without one, nothing was committed.
    #[prost(message, optional, tag = "1")]
    pub(crate) commit_time: Option<Timestamp>,
    #[prost(message, repeated, tag = "2")]
    pub(crate) stream_errors: Vec<StorageError>,
}

/// The Storage API's structured error, in a commit's answer or a status detail.
#[derive(Clone, PartialEq, Message)]
pub(crate) struct StorageError {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    pub(crate) entity: String,
    #[prost(string, tag = "3")]
    pub(crate) error_message: String,
}

impl StorageError {
    pub(crate) fn code(&self) -> Cow<'static, str> {
        storage_error_code(self.code)
    }
}

/// The name of a `StorageErrorCode`, or the number of one newer than this driver.
pub(super) fn storage_error_code(code: i32) -> Cow<'static, str> {
    const NAMES: [&str; 15] = [
        "STORAGE_ERROR_CODE_UNSPECIFIED",
        "TABLE_NOT_FOUND",
        "STREAM_ALREADY_COMMITTED",
        "STREAM_NOT_FOUND",
        "INVALID_STREAM_TYPE",
        "INVALID_STREAM_STATE",
        "STREAM_FINALIZED",
        "SCHEMA_MISMATCH_EXTRA_FIELDS",
        "OFFSET_ALREADY_EXISTS",
        "OFFSET_OUT_OF_RANGE",
        "CMEK_NOT_PROVIDED",
        "INVALID_CMEK_PROVIDED",
        "CMEK_ENCRYPTION_ERROR",
        "KMS_SERVICE_ERROR",
        "KMS_PERMISSION_DENIED",
    ];
    let name = usize::try_from(code).ok().and_then(|code| NAMES.get(code));
    name.map_or_else(|| code.to_string().into(), |name| (*name).into())
}
