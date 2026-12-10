//! `google.rpc.Status`: the service's verdict on a call or an append, and its typed details.

use std::collections::BTreeMap;

use base64::Engine as _;
use base64::alphabet::STANDARD;
use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
use bytes::Bytes;
use google_cloud_gax::error::rpc::Code;
use http::HeaderMap;
use prost::Message;
use serde::{Serialize, Serializer};
use serde_json::Value as Json;

use super::messages::StorageError;

/// gRPC sends binary metadata with or without base64 padding.
const METADATA_BASE64: GeneralPurpose = GeneralPurpose::new(
    &STANDARD,
    GeneralPurposeConfig::new().with_decode_padding_mode(DecodePaddingMode::Indifferent),
);

#[derive(Clone, PartialEq, Message)]
pub(crate) struct Status {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    pub(crate) message: String,
    #[prost(message, repeated, tag = "3")]
    details: Vec<Any>,
}

#[derive(Clone, PartialEq, Message)]
struct Any {
    #[prost(string, tag = "1")]
    type_url: String,
    #[prost(bytes = "bytes", tag = "2")]
    value: Bytes,
}

impl Status {
    pub(crate) fn new(code: Code, message: impl Into<String>) -> Self {
        Self {
            code: code as i32,
            message: message.into(),
            details: Vec::new(),
        }
    }

    pub(crate) fn code(&self) -> Code {
        Code::from(self.code)
    }

    /// The status a call's trailers carry, or its headers when it ended without a message. Details
    /// that do not decode are dropped, since the code and message decide the outcome without them.
    pub(super) fn from_metadata(metadata: &HeaderMap) -> Option<Self> {
        // Digits alone: parsing would also accept a sign.
        let code = metadata
            .get("grpc-status")?
            .to_str()
            .ok()
            .filter(|code| code.bytes().all(|byte| byte.is_ascii_digit()));
        let message = metadata
            .get("grpc-message")
            .map_or(&[][..], |message| message.as_bytes());
        let details = metadata
            .get("grpc-status-details-bin")
            .and_then(|details| METADATA_BASE64.decode(details).ok())
            .and_then(|details| Self::decode(Bytes::from(details)).ok())
            .map_or_else(Vec::new, |status| status.details);
        Some(Self {
            code: code.and_then(|code| code.parse().ok()).unwrap_or(Code::Unknown as i32),
            message: percent_encoding::percent_decode(message)
                .decode_utf8_lossy()
                .into_owned(),
            details,
        })
    }

    /// The details of type `T`, whose full name is `name`.
    fn details<T: Message + Default>(&self, name: &str) -> impl Iterator<Item = T> {
        self.details
            .iter()
            .filter(move |detail| detail.type_name() == name)
            .filter_map(|detail| T::decode(detail.value.clone()).ok())
    }

    /// The Storage API's own code for the failure, which says more than `code`.
    pub(crate) fn storage_error(&self) -> Option<StorageError> {
        self.details(STORAGE_ERROR).next()
    }

    /// Whether a `google.rpc.ErrorInfo` detail gives `reason`.
    pub(crate) fn has_reason(&self, reason: &str) -> bool {
        self.details("google.rpc.ErrorInfo")
            .any(|info: ErrorInfo| info.reason == reason)
    }

    /// Each detail of a known type, as its type name and its ProtoJSON, `@type` included.
    pub(crate) fn json_details(&self) -> impl Iterator<Item = (String, Vec<u8>)> {
        self.details.iter().filter_map(|detail| {
            let mut json = detail.json()?;
            json.as_object_mut()?
                .insert("@type".to_owned(), detail.type_url.clone().into());
            Some((detail.type_name().to_owned(), serde_json::to_vec(&json).ok()?))
        })
    }
}

impl Any {
    /// The fully qualified message name, which a type URL ends in.
    fn type_name(&self) -> &str {
        self.type_url
            .rsplit_once('/')
            .map_or(self.type_url.as_str(), |(_, name)| name)
    }

    fn json(&self) -> Option<Json> {
        fn json<T: Message + Default + Serialize>(value: &Bytes) -> Option<Json> {
            let mut json = serde_json::to_value(T::decode(value.clone()).ok()?).ok()?;
            remove_defaults(&mut json);
            Some(json)
        }

        match self.type_name() {
            "google.rpc.ErrorInfo" => json::<ErrorInfo>(&self.value),
            "google.rpc.RetryInfo" => json::<RetryInfo>(&self.value),
            "google.rpc.DebugInfo" => json::<DebugInfo>(&self.value),
            "google.rpc.QuotaFailure" => json::<QuotaFailure>(&self.value),
            "google.rpc.PreconditionFailure" => json::<PreconditionFailure>(&self.value),
            "google.rpc.BadRequest" => json::<BadRequest>(&self.value),
            "google.rpc.RequestInfo" => json::<RequestInfo>(&self.value),
            "google.rpc.ResourceInfo" => json::<ResourceInfo>(&self.value),
            "google.rpc.Help" => json::<Help>(&self.value),
            "google.rpc.LocalizedMessage" => json::<LocalizedMessage>(&self.value),
            STORAGE_ERROR => {
                let error = StorageError::decode(self.value.clone()).ok()?;
                let mut json = serde_json::json!({
                    "code": error.code(),
                    "entity": error.entity,
                    "errorMessage": error.error_message,
                });
                remove_defaults(&mut json);
                Some(json)
            }
            _ => None,
        }
    }
}

/// ProtoJSON leaves out fields that have their default value.
fn remove_defaults(json: &mut Json) {
    match json {
        Json::Object(fields) => {
            fields.values_mut().for_each(remove_defaults);
            fields.retain(|_, value| match value {
                Json::Null => false,
                Json::String(text) => !text.is_empty(),
                Json::Array(values) => !values.is_empty(),
                Json::Object(fields) => !fields.is_empty(),
                _ => true,
            });
        }
        Json::Array(values) => values.iter_mut().for_each(remove_defaults),
        _ => {}
    }
}

const STORAGE_ERROR: &str = "google.cloud.bigquery.storage.v1.StorageError";

// The types of https://github.com/googleapis/googleapis/blob/master/google/rpc/error_details.proto

#[derive(Clone, PartialEq, Message, Serialize)]
struct ErrorInfo {
    #[prost(string, tag = "1")]
    reason: String,
    #[prost(string, tag = "2")]
    domain: String,
    #[prost(btree_map = "string, string", tag = "3")]
    metadata: BTreeMap<String, String>,
}

#[derive(Clone, PartialEq, Message, Serialize)]
#[serde(rename_all = "camelCase")]
struct RetryInfo {
    #[prost(message, optional, tag = "1")]
    retry_delay: Option<Duration>,
}

#[derive(Clone, PartialEq, Message)]
struct Duration {
    #[prost(int64, tag = "1")]
    seconds: i64,
    #[prost(int32, tag = "2")]
    nanos: i32,
}

impl Serialize for Duration {
    /// Such as `1.5s`.
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let sign = if self.seconds < 0 || self.nanos < 0 { "-" } else { "" };
        let (seconds, nanos) = (self.seconds.unsigned_abs(), self.nanos.unsigned_abs());
        let decimal = format!("{seconds}.{nanos:09}");
        let decimal = decimal.trim_end_matches('0').trim_end_matches('.');
        serializer.collect_str(&format_args!("{sign}{decimal}s"))
    }
}

#[derive(Clone, PartialEq, Message, Serialize)]
#[serde(rename_all = "camelCase")]
struct DebugInfo {
    #[prost(string, repeated, tag = "1")]
    stack_entries: Vec<String>,
    #[prost(string, tag = "2")]
    detail: String,
}

#[derive(Clone, PartialEq, Message, Serialize)]
struct QuotaFailure {
    #[prost(message, repeated, tag = "1")]
    violations: Vec<QuotaViolation>,
}

#[derive(Clone, PartialEq, Message, Serialize)]
#[serde(rename_all = "camelCase")]
struct QuotaViolation {
    #[prost(string, tag = "1")]
    subject: String,
    #[prost(string, tag = "2")]
    description: String,
    #[prost(string, tag = "3")]
    api_service: String,
    #[prost(string, tag = "4")]
    quota_metric: String,
    #[prost(string, tag = "5")]
    quota_id: String,
    #[prost(btree_map = "string, string", tag = "6")]
    quota_dimensions: BTreeMap<String, String>,
    #[prost(int64, tag = "7")]
    #[serde(serialize_with = "int64")]
    quota_value: i64,
    #[prost(int64, optional, tag = "8")]
    #[serde(serialize_with = "optional_int64")]
    future_quota_value: Option<i64>,
}

/// ProtoJSON spells 64-bit integers as strings.
#[expect(clippy::trivially_copy_pass_by_ref, reason = "serde passes a reference")]
fn int64<S: Serializer>(value: &i64, serializer: S) -> Result<S::Ok, S::Error> {
    optional_int64(&Some(*value).filter(|value| *value != 0), serializer)
}

#[expect(clippy::ref_option, reason = "serde passes a reference")]
fn optional_int64<S: Serializer>(value: &Option<i64>, serializer: S) -> Result<S::Ok, S::Error> {
    value.map(|value| value.to_string()).serialize(serializer)
}

#[derive(Clone, PartialEq, Message, Serialize)]
struct PreconditionFailure {
    #[prost(message, repeated, tag = "1")]
    violations: Vec<PreconditionViolation>,
}

#[derive(Clone, PartialEq, Message, Serialize)]
struct PreconditionViolation {
    #[prost(string, tag = "1")]
    r#type: String,
    #[prost(string, tag = "2")]
    subject: String,
    #[prost(string, tag = "3")]
    description: String,
}

#[derive(Clone, PartialEq, Message, Serialize)]
#[serde(rename_all = "camelCase")]
struct BadRequest {
    #[prost(message, repeated, tag = "1")]
    field_violations: Vec<FieldViolation>,
}

#[derive(Clone, PartialEq, Message, Serialize)]
#[serde(rename_all = "camelCase")]
struct FieldViolation {
    #[prost(string, tag = "1")]
    field: String,
    #[prost(string, tag = "2")]
    description: String,
    #[prost(string, tag = "3")]
    reason: String,
    #[prost(message, optional, tag = "4")]
    localized_message: Option<LocalizedMessage>,
}

#[derive(Clone, PartialEq, Message, Serialize)]
#[serde(rename_all = "camelCase")]
struct RequestInfo {
    #[prost(string, tag = "1")]
    request_id: String,
    #[prost(string, tag = "2")]
    serving_data: String,
}

#[derive(Clone, PartialEq, Message, Serialize)]
#[serde(rename_all = "camelCase")]
struct ResourceInfo {
    #[prost(string, tag = "1")]
    resource_type: String,
    #[prost(string, tag = "2")]
    resource_name: String,
    #[prost(string, tag = "3")]
    owner: String,
    #[prost(string, tag = "4")]
    description: String,
}

#[derive(Clone, PartialEq, Message, Serialize)]
struct Help {
    #[prost(message, repeated, tag = "1")]
    links: Vec<Link>,
}

#[derive(Clone, PartialEq, Message, Serialize)]
struct Link {
    #[prost(string, tag = "1")]
    description: String,
    #[prost(string, tag = "2")]
    url: String,
}

#[derive(Clone, PartialEq, Message, Serialize)]
struct LocalizedMessage {
    #[prost(string, tag = "1")]
    locale: String,
    #[prost(string, tag = "2")]
    message: String,
}
