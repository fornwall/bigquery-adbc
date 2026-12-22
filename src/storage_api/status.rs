//! `google.rpc.Status`: the service's verdict on a call or an append, and its typed details.

use base64::Engine as _;
use base64::alphabet::STANDARD;
use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
use bytes::Bytes;
use google_cloud_gax::error::rpc::Code;
use http::HeaderMap;
use prost::Message;
use prost::encoding::{DecodeContext, WireType, decode_key, decode_varint, skip_field};
use serde_json::{Map, Value as Json};

use super::messages::{StorageError, Timestamp, storage_error_code};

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

    /// The Storage API's own code for the failure, which says more than `code`.
    pub(crate) fn storage_error(&self) -> Option<StorageError> {
        let mut details = self.details.iter().filter(|detail| detail.type_name() == STORAGE_ERROR);
        details.find_map(|detail| StorageError::decode(detail.value.clone()).ok())
    }

    /// Whether a `google.rpc.ErrorInfo` detail gives `reason`.
    pub(crate) fn has_reason(&self, reason: &str) -> bool {
        self.details
            .iter()
            .filter(|detail| detail.type_name() == "google.rpc.ErrorInfo")
            .any(|detail| {
                detail
                    .json()
                    .is_some_and(|info| info.get("reason").is_some_and(|value| value == reason))
            })
    }

    /// Each detail of a known type, as its type name and its ProtoJSON, `@type` included.
    pub(crate) fn json_details(&self) -> impl Iterator<Item = (String, Vec<u8>)> {
        self.details.iter().filter_map(|detail| {
            let mut json = detail.json()?;
            json.insert("@type".to_owned(), detail.type_url.clone().into());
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

    fn json(&self) -> Option<Map<String, Json>> {
        let name = self.type_name();
        let (_, fields) = DETAILS.iter().find(|(known, _)| *known == name)?;
        message_json(self.value.clone(), fields)
    }
}

const STORAGE_ERROR: &str = "google.cloud.bigquery.storage.v1.StorageError";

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
        STORAGE_ERROR,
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
            // Such as `1.5s`. A `Timestamp` has the same fields.
            let Timestamp { seconds, nanos } = Timestamp::decode(content).ok()?;
            let sign = if seconds < 0 || nanos < 0 { "-" } else { "" };
            let decimal = format!("{sign}{}.{:09}", seconds.unsigned_abs(), nanos.unsigned_abs());
            format!("{}s", decimal.trim_end_matches('0').trim_end_matches('.')).into()
        }
        Type::Map | Type::Repeated(_) => return None,
    })
}
