//! `google.rpc.Status`: the service's verdict on a call or an append, and its typed details.

use base64::Engine as _;
use base64::alphabet::STANDARD;
use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
use bytes::Bytes;
use http::HeaderMap;
use prost::Message;
use prost::encoding::{DecodeContext, WireType, decode_key, decode_varint, skip_field};
use serde_json::{Map, Value as Json};

use super::messages::storage_error_code;

/// gRPC sends binary metadata with or without base64 padding.
const METADATA_BASE64: GeneralPurpose = GeneralPurpose::new(
    &STANDARD,
    GeneralPurposeConfig::new().with_decode_padding_mode(DecodePaddingMode::Indifferent),
);

/// A gRPC status code, which is also a [`google.rpc.Code`].
///
/// [`google.rpc.Code`]: https://github.com/googleapis/googleapis/blob/master/google/rpc/code.proto
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Code {
    Ok,
    Cancelled,
    Unknown,
    InvalidArgument,
    DeadlineExceeded,
    NotFound,
    AlreadyExists,
    PermissionDenied,
    ResourceExhausted,
    FailedPrecondition,
    Aborted,
    OutOfRange,
    Unimplemented,
    Internal,
    Unavailable,
    DataLoss,
    Unauthenticated,
}

impl Code {
    /// Every code and its name, at the index that is its number.
    const ALL: [(Self, &str); 17] = [
        (Self::Ok, "OK"),
        (Self::Cancelled, "CANCELLED"),
        (Self::Unknown, "UNKNOWN"),
        (Self::InvalidArgument, "INVALID_ARGUMENT"),
        (Self::DeadlineExceeded, "DEADLINE_EXCEEDED"),
        (Self::NotFound, "NOT_FOUND"),
        (Self::AlreadyExists, "ALREADY_EXISTS"),
        (Self::PermissionDenied, "PERMISSION_DENIED"),
        (Self::ResourceExhausted, "RESOURCE_EXHAUSTED"),
        (Self::FailedPrecondition, "FAILED_PRECONDITION"),
        (Self::Aborted, "ABORTED"),
        (Self::OutOfRange, "OUT_OF_RANGE"),
        (Self::Unimplemented, "UNIMPLEMENTED"),
        (Self::Internal, "INTERNAL"),
        (Self::Unavailable, "UNAVAILABLE"),
        (Self::DataLoss, "DATA_LOSS"),
        (Self::Unauthenticated, "UNAUTHENTICATED"),
    ];

    pub(crate) fn name(self) -> &'static str {
        Self::ALL.get(self as usize).map_or("UNKNOWN", |(_, name)| name)
    }
}

/// A number that gRPC does not define counts as `Unknown`.
impl From<i32> for Code {
    fn from(number: i32) -> Self {
        let code = usize::try_from(number).ok().and_then(|index| Self::ALL.get(index));
        code.map_or(Self::Unknown, |(code, _)| *code)
    }
}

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

    /// The details of known types as ProtoJSON, `@type` included.
    pub(crate) fn json_details(&self) -> impl Iterator<Item = Json> {
        self.details.iter().filter_map(|detail| {
            let (_, fields) = DETAILS.iter().find(|(name, _)| *name == type_name(&detail.type_url))?;
            let mut json = message_json(detail.value.clone(), fields)?;
            json.insert("@type".to_owned(), detail.type_url.as_str().into());
            Some(json.into())
        })
    }

    /// The text of `field` in the detail of the type `name`.
    pub(crate) fn detail(&self, name: &str, field: &str) -> Option<String> {
        let is_named = |detail: &Json| detail["@type"].as_str().map(type_name) == Some(name);
        self.json_details()
            .filter(is_named)
            .find_map(|detail| Some(detail.get(field)?.as_str()?.to_owned()))
    }
}

/// A type's name, which is what follows the last slash of its URL.
fn type_name(url: &str) -> &str {
    url.rsplit_once('/').map_or(url, |(_, name)| name)
}

/// A field's number, its name in ProtoJSON and its type.
type Field = (u32, &'static str, Type);

enum Type {
    String,
    Int64,
    Duration,
    StorageErrorCode,
    /// A `map<string, string>`.
    Map,
    Message(&'static [Field]),
    Repeated(&'static Self),
}

/// The details to report: the types of [error_details.proto] and the Storage API's own.
///
/// [error_details.proto]: https://github.com/googleapis/googleapis/blob/master/google/rpc/error_details.proto
const DETAILS: &[(&str, &[Field])] = &[
    (
        "google.rpc.ErrorInfo",
        &[
            (1, "reason", Type::String),
            (2, "domain", Type::String),
            (3, "metadata", Type::Map),
        ],
    ),
    ("google.rpc.RetryInfo", &[(1, "retryDelay", Type::Duration)]),
    (
        "google.rpc.DebugInfo",
        &[
            (1, "stackEntries", Type::Repeated(&Type::String)),
            (2, "detail", Type::String),
        ],
    ),
    (
        "google.rpc.QuotaFailure",
        &[(
            1,
            "violations",
            Type::Repeated(&Type::Message(&[
                (1, "subject", Type::String),
                (2, "description", Type::String),
                (3, "apiService", Type::String),
                (4, "quotaMetric", Type::String),
                (5, "quotaId", Type::String),
                (6, "quotaDimensions", Type::Map),
                (7, "quotaValue", Type::Int64),
                (8, "futureQuotaValue", Type::Int64),
            ])),
        )],
    ),
    (
        "google.rpc.PreconditionFailure",
        &[(
            1,
            "violations",
            Type::Repeated(&Type::Message(&[
                (1, "type", Type::String),
                (2, "subject", Type::String),
                (3, "description", Type::String),
            ])),
        )],
    ),
    (
        "google.rpc.BadRequest",
        &[(
            1,
            "fieldViolations",
            Type::Repeated(&Type::Message(&[
                (1, "field", Type::String),
                (2, "description", Type::String),
                (3, "reason", Type::String),
                (4, "localizedMessage", Type::Message(LOCALIZED_MESSAGE)),
            ])),
        )],
    ),
    (
        "google.rpc.RequestInfo",
        &[(1, "requestId", Type::String), (2, "servingData", Type::String)],
    ),
    (
        "google.rpc.ResourceInfo",
        &[
            (1, "resourceType", Type::String),
            (2, "resourceName", Type::String),
            (3, "owner", Type::String),
            (4, "description", Type::String),
        ],
    ),
    (
        "google.rpc.Help",
        &[(
            1,
            "links",
            Type::Repeated(&Type::Message(&[
                (1, "description", Type::String),
                (2, "url", Type::String),
            ])),
        )],
    ),
    ("google.rpc.LocalizedMessage", LOCALIZED_MESSAGE),
    (
        "google.cloud.bigquery.storage.v1.StorageError",
        &[
            (1, "code", Type::StorageErrorCode),
            (2, "entity", Type::String),
            (3, "errorMessage", Type::String),
        ],
    ),
];

const LOCALIZED_MESSAGE: &[Field] = &[(1, "locale", Type::String), (2, "message", Type::String)];

/// The ProtoJSON of a message, or `None` if it does not decode. Unknown fields are left out.
fn message_json(mut message: Bytes, fields: &[Field]) -> Option<Map<String, Json>> {
    let mut json = Map::new();
    while !message.is_empty() {
        let (number, wire_type) = decode_key(&mut message).ok()?;
        let Some((_, name, field)) = fields.iter().find(|field| field.0 == number) else {
            skip_field(wire_type, number, &mut message, DecodeContext::default()).ok()?;
            continue;
        };
        // The value itself, or the length of the bytes that hold it.
        let value = decode_varint(&mut message).ok()?;
        let content = match (field, wire_type) {
            (Type::Int64 | Type::StorageErrorCode, WireType::Varint) => Bytes::new(),
            (Type::Int64 | Type::StorageErrorCode, _) => return None,
            (_, WireType::LengthDelimited) => {
                let length = usize::try_from(value).ok().filter(|length| *length <= message.len())?;
                message.split_to(length)
            }
            _ => return None,
        };
        let slot = json.entry(*name).or_insert(Json::Null);
        match field {
            Type::Map => {
                let entry = message_json(content, &[(1, "key", Type::String), (2, "value", Type::String)])?;
                let text = |name| entry.get(name).and_then(Json::as_str).unwrap_or_default();
                slot[text("key")] = text("value").into();
            }
            Type::Repeated(element) => {
                let element = value_json(value, content, element)?;
                match slot {
                    Json::Array(elements) => elements.push(element),
                    _ => *slot = vec![element].into(),
                }
            }
            field => *slot = value_json(value, content, field)?,
        }
    }
    Some(json)
}

/// The ProtoJSON of one value: the number `value`, or what `content` holds.
fn value_json(value: u64, content: Bytes, r#type: &Type) -> Option<Json> {
    Some(match r#type {
        Type::String => String::from_utf8(content.into()).ok()?.into(),
        // ProtoJSON writes 64-bit integers as strings.
        Type::Int64 => value.cast_signed().to_string().into(),
        Type::StorageErrorCode => storage_error_code(i32::try_from(value).ok()?).into(),
        Type::Message(fields) => message_json(content, fields)?.into(),
        Type::Duration => {
            // Such as `1.5s`.
            let parts = message_json(content, &[(1, "seconds", Type::Int64), (2, "nanos", Type::Int64)])?;
            let part = |name| parts.get(name).and_then(Json::as_str).unwrap_or("0");
            let (seconds, nanos) = (part("seconds"), part("nanos"));
            let sign = if seconds.starts_with('-') || nanos.starts_with('-') {
                "-"
            } else {
                ""
            };
            let decimal = format!(
                "{}.{:0>9}",
                seconds.trim_start_matches('-'),
                nanos.trim_start_matches('-')
            );
            format!("{sign}{}s", decimal.trim_end_matches('0').trim_end_matches('.')).into()
        }
        Type::Map | Type::Repeated(_) => return None,
    })
}
