//! Google JSON API rejections as driver errors.
//!
//! The raw body never reaches the error. Only the parts written for display are read: the
//! `error.errors` entries, else `error.message`, else the HTTP status name. Echoed request fields
//! and debugging payloads stay out.

use std::fmt::Write as _;

use adbc_core::error::Error;
use serde_json::value::RawValue;

use crate::error::{
    DETAIL_HTTP_STATUS, DETAIL_REASON, add_detail, bigquery_errors, error, named, record_code, service_status,
};
use crate::rest::json::{FromJson, decode_message, messages};
use crate::rest::model::ErrorProto;

#[cfg(test)]
mod tests;

/// Renders a rejected request as the caller's context followed by the service's account, or the
/// account alone under an empty context (see [`crate::error::named`]).
///
/// Structured entries render as a failed job's errors do, `{reason}: {message} (field: ...)`
/// joined with `; `, so a 404 reads the same from a metadata `PATCH` and from a query job. The
/// error carries the first entry's `reason`, or else that of a `google.rpc.ErrorInfo`.
pub(crate) fn service_error(context: &str, status: reqwest::StatusCode, body: &[u8]) -> Error {
    let Rejection {
        errors,
        message,
        error_info_reason,
    } = Rejection::read(body);
    let mut failure = if let Some(first) = errors.first() {
        // Refining by the first entry's reason keeps a 403 rate limit from reading as a
        // permission failure.
        bigquery_errors(context, &errors, service_status(status, Some(&first.reason)))
    } else {
        let detail = message
            .as_deref()
            .or_else(|| status.canonical_reason())
            .unwrap_or("the service sent no message");
        let refined = service_status(status, error_info_reason.as_deref());
        let mut failure = error(named(context, detail), refined);
        if let Some(reason) = error_info_reason {
            add_detail(&mut failure, DETAIL_REASON, reason);
        }
        failure
    };
    // Every rendered rejection ends with the numeric status and shows it nowhere else.
    write!(failure.message, " (HTTP {})", status.as_u16()).expect("writing to a String cannot fail");
    // A bare 404 would otherwise read exactly like a missing table.
    if errors.is_empty() && message.is_none() && status == reqwest::StatusCode::NOT_FOUND {
        write!(
            failure.message,
            "; the response is not a Google API error, so the URL may not be a Google API; \
             check {} and the other endpoint options",
            crate::options::BigQueryDatabaseOption::Endpoint.as_str()
        )
        .expect("writing to a String cannot fail");
    }
    record_code(&mut failure, DETAIL_HTTP_STATUS, status.as_u16().into());
    failure
}

/// The message of the first error entry whose `reason` is `reason`, if the body has one.
pub(crate) fn reason_message(body: &[u8], reason: &str) -> Option<String> {
    Rejection::read(body)
        .errors
        .into_iter()
        .find(|entry| entry.reason == reason)
        .map(|entry| entry.message)
}

/// The flat `error.message`, if the body has one.
pub(crate) fn service_message(body: &[u8]) -> Option<String> {
    Rejection::read(body).message
}

messages! {
    /// A Google error document.
    #[derive(Default)]
    struct ErrorDocument {
        "error" => error: ErrorEnvelope,
    }

    #[derive(Default)]
    struct ErrorEnvelope {
        "errors" => errors: Option<Box<RawValue>>,
        "message" => message: Option<String>,
        "details" => details: Option<Box<RawValue>>,
    }

    /// A `google.rpc.Status` detail. Only `google.rpc.ErrorInfo` reasons classify failures.
    #[derive(Default)]
    struct DetailReason {
        "@type" => type_url: String,
        "reason" => reason: Option<String>,
    }
}

/// The displayable parts of a Google error document.
#[derive(Default)]
struct Rejection {
    /// The `error.errors` entries, which carry the `reason` and often a `location` that
    /// `error.message` lacks.
    errors: Vec<ErrorProto>,
    /// The flat `error.message`, which stands in when there are no structured entries.
    message: Option<String>,
    /// The `google.rpc.ErrorInfo` reason, such as `SERVICE_DISABLED`, which APIs without
    /// `errors` entries report instead.
    error_info_reason: Option<String>,
}

impl Rejection {
    /// Reads one error document. A body that is not one (an HTML gateway page, a truncated
    /// response) yields neither part.
    fn read(body: &[u8]) -> Self {
        let envelope = decode_message::<ErrorDocument>(body, "").unwrap_or_default().error;
        // A malformed `errors` or `details` drops only itself.
        let mut errors: Vec<ErrorProto> = envelope
            .errors
            .and_then(|json| FromJson::from_json(&mut Some(&*json)).ok())
            .unwrap_or_default();
        // An entry with only a reason would otherwise render the generic "BigQuery gave no
        // message".
        if let Some(message) = envelope.message.as_deref() {
            for entry in errors.iter_mut().filter(|entry| entry.message.is_empty()) {
                message.clone_into(&mut entry.message);
            }
        }
        let details: Vec<DetailReason> = envelope
            .details
            .and_then(|json| FromJson::from_json(&mut Some(&*json)).ok())
            .unwrap_or_default();
        let error_info_reason = details
            .into_iter()
            .filter(|detail| detail.type_url.rsplit('/').next() == Some("google.rpc.ErrorInfo"))
            .find_map(|detail| detail.reason);
        Self {
            errors,
            message: envelope.message,
            error_info_reason,
        }
    }
}
