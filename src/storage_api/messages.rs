//! The [`google.cloud.bigquery.storage.v1`] messages the driver exchanges, with only the fields it
//! uses. It writes requests field by field, and reads responses into structures.
//!
//! A field that is a message with a single field is declared as the type of that one, which `prost`
//! takes for the wrapper message that `google.protobuf` has for the type.
//!
//! [`google.cloud.bigquery.storage.v1`]: https://github.com/googleapis/googleapis/tree/master/google/cloud/bigquery/storage/v1

use std::borrow::Cow;

use bytes::Bytes;
use prost::Message;
use prost::encoding::{WireType, encode_key, encode_varint};

use super::status::Status;

/// A message under construction, as its encoded fields.
#[derive(Default)]
pub(super) struct Fields(Vec<u8>);

impl Fields {
    pub(super) fn int(mut self, number: u32, value: i64) -> Self {
        encode_key(number, WireType::Varint, &mut self.0);
        encode_varint(value.cast_unsigned(), &mut self.0);
        self
    }

    /// Adds a string, bytes or a message.
    pub(super) fn bytes(self, number: u32, value: impl AsRef<[u8]>) -> Self {
        self.start(number, value, 0)
    }

    /// Adds a field that `missing` more bytes complete, which have to follow this message.
    pub(super) fn start(mut self, number: u32, value: impl AsRef<[u8]>, missing: usize) -> Self {
        let value = value.as_ref();
        encode_key(number, WireType::LengthDelimited, &mut self.0);
        encode_varint((value.len() + missing) as u64, &mut self.0);
        self.0.extend_from_slice(value);
        self
    }
}

impl AsRef<[u8]> for Fields {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

#[derive(Clone, PartialEq, Message)]
pub(crate) struct ReadSession {
    /// An IPC schema message.
    #[prost(message, optional, tag = "5")]
    pub(crate) arrow_schema: Option<Bytes>,
    /// The names of its streams.
    #[prost(message, repeated, tag = "10")]
    pub(crate) streams: Vec<String>,
}

#[derive(Clone, PartialEq, Message)]
pub(crate) struct ReadRowsResponse {
    /// An IPC record batch message, sliced from the received one. Absent from a response that only
    /// carries statistics.
    #[prost(message, optional, tag = "4")]
    pub(crate) arrow_record_batch: Option<Bytes>,
    #[prost(int64, tag = "6")]
    pub(crate) row_count: i64,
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
    pub(crate) offset: Option<i64>,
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
pub(crate) struct BatchCommitWriteStreamsResponse {
    /// Without one, and without stream errors, it is unknown whether the rows were committed: the
    /// API's definition says both that they were and that they were not. The time itself is not read.
    #[prost(message, optional, tag = "1")]
    pub(crate) commit_time: Option<()>,
    #[prost(message, repeated, tag = "2")]
    pub(crate) stream_errors: Vec<StorageError>,
}

/// The Storage API's structured error, in a commit's answer.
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
