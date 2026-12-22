//! Driver errors: building an ADBC [`Error`] with its status, message, SQLSTATE and details.
//!
//! [`status`] maps service failures to ADBC statuses, [`credentials`] explains why a credential
//! failed, and [`options`] words option refusals.

use std::ffi::c_char;
use std::fmt::Write as _;

use adbc_core::error::{Error, Status};
use arrow_schema::ArrowError;

use crate::rest::jobs::JobReference;
use crate::rest::model::ErrorProto;

mod credentials;
mod options;
mod status;

pub(crate) use credentials::{
    CREDENTIAL_TYPES, CredentialFailure, CredentialLayer, TokenFailure, chain, credentials_error,
};
pub(crate) use options::{
    option_get_refusal, option_not_set, option_set_refusal, unknown_or_wrong_type, wrong_option_type,
};
pub(crate) use status::{http_status, request_error, rpc_code_status, rpc_error, service_status, storage_error_status};

use status::bigquery_reason_status;

// Inlining this into its callers would add 11 KB to the shipped library.
#[cold]
#[inline(never)]
pub(crate) fn error(message: impl Into<String>, status: Status) -> Error {
    Error::with_message_and_status(message, status)
}

/// What every message about a broken driver invariant ends with.
pub(crate) const DRIVER_DEFECT: &str =
    "this is a driver defect, report it at https://github.com/fornwall/bigquery-adbc/issues";

/// A broken invariant of the driver's own, reported rather than panicking: `what` failed, and no
/// caller action can fix it.
#[cold]
pub(crate) fn driver_defect(what: std::fmt::Arguments<'_>) -> Error {
    error(format!("{what}; {DRIVER_DEFECT}"), Status::Internal)
}

/// `failure` as a result stream reports it.
pub(crate) fn stream_error(failure: Error) -> ArrowError {
    ArrowError::ExternalError(Box::new(failure))
}

/// `detail` named by `context`, as `{context}: {detail}`, or alone when `context` is empty.
///
/// An empty context marks a request whose caller names the failure itself, as
/// `crate::rest::metadata::MetadataError::into_error` does, so the operation is named once.
pub(crate) fn named(context: &str, detail: impl std::fmt::Display) -> String {
    if context.is_empty() {
        detail.to_string()
    } else {
        format!("{context}: {detail}")
    }
}

/// `detail` under `failed to {action}`, or alone when `action` is empty. See [`named`].
pub(crate) fn failed_to(action: &str, detail: impl std::fmt::Display) -> String {
    if action.is_empty() {
        detail.to_string()
    } else {
        format!("failed to {action}: {detail}")
    }
}

pub(crate) fn invalid_argument(message: impl Into<String>) -> Error {
    error(message, Status::InvalidArguments)
}

pub(crate) fn invalid_state(message: impl Into<String>) -> Error {
    error(message, Status::InvalidState)
}

pub(crate) fn not_found(message: impl Into<String>) -> Error {
    error(message, Status::NotFound)
}

pub(crate) fn not_implemented(message: impl Into<String>) -> Error {
    error(message, Status::NotImplemented)
}

pub(crate) fn invalid_data(message: impl Into<String>) -> Error {
    error(message, Status::InvalidData)
}

/// The failure to read a file the caller named, such as a credential file or a dbt seed.
///
/// A path that names nothing readable, or a file that is not what the option describes, does not
/// clear on its own, so it is `INVALID_ARGUMENT`; only a fault of the filesystem itself is the
/// retryable [`Status::IO`].
pub(crate) fn unreadable_file(message: String, source: &std::io::Error) -> Error {
    use std::io::ErrorKind as Kind;

    let status = match source.kind() {
        // `InvalidInput` is a path with an interior NUL, and `InvalidData` a file whose contents
        // are not what the reader takes, such as a non-UTF-8 key: values the caller chose rather
        // than filesystem conditions.
        Kind::NotFound
        | Kind::PermissionDenied
        | Kind::IsADirectory
        | Kind::NotADirectory
        | Kind::InvalidFilename
        | Kind::InvalidInput
        | Kind::InvalidData => Status::InvalidArguments,
        _ => Status::IO,
    };
    error(message, status)
}

/// The canonical JSON spelling of one option's configured payload.
///
/// Callers pass maps or arrays of strings the driver built, which `serde_json` cannot fail to
/// render, so a failure is reported as a driver defect. `what` names the payload, such as "job
/// labels". Shared by the dbt 2.0 options and the statement's `labels` readback.
pub(crate) fn option_value_json<T: serde::Serialize + ?Sized>(
    payload: &T,
    what: &str,
) -> adbc_core::error::Result<String> {
    serde_json::to_string(payload)
        .map_err(|source| driver_defect(format_args!("BigQuery {what} could not be serialized: {source}")))
}

/// Convert BigQuery's structured error entries into one ADBC error with `status`, keeping the first
/// entry's `reason` and `location` as details.
///
/// Jobs derive `status` from the `reason`; REST responses from the HTTP status, with the reason
/// refining an ambiguous 403.
pub(crate) fn bigquery_errors(context: &str, errors: &[ErrorProto], mut status: Status) -> Error {
    let Some(first) = errors.first() else {
        return error(named(context, "the job failed without error details"), status);
    };
    // BigQuery reports a `jobTimeoutMs` expiry as the same `stopped` cancellation a caller's
    // cancel produces, differing only in the message. adbc.h reserves CANCELLED for requested
    // cancels, so a deadline is TIMEOUT.
    if status == Status::Cancelled && first.reason == "stopped" && first.message.contains("timed out") {
        status = Status::Timeout;
    }
    let mut failure = error(
        named(context, summarize_errors(&mut errors.iter().map(format_error_proto))),
        status,
    );
    for (key, value) in [(DETAIL_REASON, &first.reason), (DETAIL_LOCATION, &first.location)] {
        if !value.is_empty() {
            add_detail(&mut failure, key, value.as_str());
        }
    }
    // The other reasons name conditions that no standard class describes. `invalid` is "any type of
    // invalid input other than an invalid query", and so no single class.
    if matches!(first.reason.as_str(), "invalidQuery" | "accessDenied") {
        failure.sqlstate = SQLSTATE_SYNTAX_ERROR_OR_ACCESS_RULE_VIOLATION;
    }
    failure
}

/// The full name of a BigQuery job, `project:location.job_id`, as the job resource's `id`, the
/// console and `bq show -j` spell it. A reference without a location omits it.
pub(crate) fn job_name(reference: &JobReference) -> String {
    match reference.location.as_deref().filter(|location| !location.is_empty()) {
        Some(location) => format!("{}:{location}.{}", reference.project_id, reference.job_id),
        None => format!("{}:{}", reference.project_id, reference.job_id),
    }
}

/// Convert a confirmed terminal failure. Any `errors` must start with the `errorResult` of a
/// `DONE` job. A dry run has no durable `reference`, so it carries no [`DETAIL_JOB_ERROR_REASON`].
pub(crate) fn job_error(context: &str, reference: Option<&JobReference>, errors: &[ErrorProto]) -> Error {
    let mut failure = query_error(context, reference, errors);
    if reference.is_some()
        && let Some(primary) = errors.first()
    {
        add_detail(&mut failure, DETAIL_JOB_ERROR_REASON, primary.reason.as_str());
    }
    with_job_verdict(failure, JobVerdict::Failed)
}

/// Report query errors and their job identity without claiming that the job failed. A results
/// response's `errors` can be warnings, even when it reports completion.
pub(crate) fn query_error(context: &str, reference: Option<&JobReference>, errors: &[ErrorProto]) -> Error {
    // A failure with no error entries maps like an unrecognized reason.
    let status = errors
        .first()
        .map_or(Status::Unknown, |error| bigquery_reason_status(&error.reason));
    let failure = match reference {
        Some(reference) => bigquery_errors(&format!("{context} (job {})", job_name(reference)), errors, status),
        None => bigquery_errors(context, errors, status),
    };
    with_job_link(failure, reference)
}

/// Name the job a failure came from: [`DETAIL_JOB_ID`] when the job is known, plus a console link
/// when its location is. Idempotent, since nested completion and polling boundaries may see the
/// same failure.
pub(crate) fn with_job_link(mut failure: Error, reference: Option<&JobReference>) -> Error {
    let Some(reference) =
        reference.filter(|reference| !reference.project_id.is_empty() && !reference.job_id.is_empty())
    else {
        return failure;
    };
    if detail(&failure, DETAIL_JOB_ID).is_none() {
        add_detail(&mut failure, DETAIL_JOB_ID, job_name(reference));
    }
    let Some(location) = reference.location.as_deref().filter(|value| !value.is_empty()) else {
        return failure;
    };
    let suffix = format!(
        "{JOB_LINK_PREFIX}{}&j=bq:{}:{}&page=queryresults)",
        crate::rest::escape_url_component(&reference.project_id),
        crate::rest::escape_url_component(location),
        crate::rest::escape_url_component(&reference.job_id),
    );
    if !failure.message.ends_with(&suffix) {
        failure.message.push_str(&suffix);
    }
    failure
}

/// How [`with_job_link`]'s console link starts, which is how [`with_remedy`] finds it.
const JOB_LINK_PREFIX: &str = " (Query: https://console.cloud.google.com/bigquery?project=";

/// Appends `; {remedy}` to a failure's message, ahead of the console link when it has one, so the
/// link stays last.
pub(crate) fn with_remedy(mut failure: Error, remedy: &str) -> Error {
    let at = failure.message.rfind(JOB_LINK_PREFIX).unwrap_or(failure.message.len());
    failure.message.insert_str(at, &format!("; {remedy}"));
    failure
}

/// What a failure proves about its job, exported as [`DETAIL_JOB_VERDICT`]. A failure without one
/// proves nothing, whatever its status: the job may have run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum JobVerdict {
    /// The job itself reported the failure.
    Failed,
    /// BigQuery refused the submission or never received it.
    NotCreated,
}

const FAILED: &[u8] = b"failed";
const NOT_CREATED: &[u8] = b"not_created";

pub(crate) fn with_job_verdict(mut failure: Error, verdict: JobVerdict) -> Error {
    let value = match verdict {
        JobVerdict::Failed => FAILED,
        JobVerdict::NotCreated => NOT_CREATED,
    };
    add_detail(&mut failure, DETAIL_JOB_VERDICT, value);
    failure
}

pub(crate) fn job_verdict(failure: &Error) -> Option<JobVerdict> {
    match detail(failure, DETAIL_JOB_VERDICT)? {
        FAILED => Some(JobVerdict::Failed),
        NOT_CREATED => Some(JobVerdict::NotCreated),
        _ => None,
    }
}

/// The BigQuery `reason` a failure carries as [`DETAIL_REASON`], if any.
pub(crate) fn failure_reason(failure: &Error) -> Option<&str> {
    std::str::from_utf8(detail(failure, DETAIL_REASON)?).ok()
}

fn detail<'a>(failure: &'a Error, key: &str) -> Option<&'a [u8]> {
    let mut details = failure.details.iter().flatten();
    details.find_map(|(found, value)| (found == key).then_some(value.as_slice()))
}

fn add_detail(failure: &mut Error, key: impl Into<String>, value: impl Into<Vec<u8>>) {
    failure.details.get_or_insert_default().push((key.into(), value.into()));
}

/// The ADBC 1.1.0 detail key carrying BigQuery's own machine-readable `reason`.
pub(crate) const DETAIL_REASON: &str = "bigquery.error.reason";

/// The ADBC 1.1.0 detail key carrying the part of the request the service blamed.
pub(crate) const DETAIL_LOCATION: &str = "bigquery.error.location";

/// The ADBC 1.1.0 detail key carrying the job a failure came from, as [`job_name`] spells it.
pub(crate) const DETAIL_JOB_ID: &str = "bigquery.job_id";

/// The ADBC 1.1.0 detail key of a [`JobVerdict`].
pub(crate) const DETAIL_JOB_VERDICT: &str = "bigquery.job.verdict";

/// The dbt-compatible detail carrying `status.errorResult.reason` only for a confirmed `DONE`
/// and failed job. A request failure or unverified result must never carry this retry signal.
pub(crate) const DETAIL_JOB_ERROR_REASON: &str = "adbc.bigquery.job.error_reason";

/// The ADBC 1.1.0 detail key carrying, in decimal, the HTTP status the service answered with.
pub(crate) const DETAIL_HTTP_STATUS: &str = "bigquery.error.http_status";

/// The ADBC 1.1.0 detail key carrying, in decimal, the [`google.rpc.Code`] a gRPC failure named.
///
/// [`google.rpc.Code`]: https://github.com/googleapis/googleapis/blob/master/google/rpc/code.proto
pub(crate) const DETAIL_RPC_CODE: &str = "bigquery.error.rpc_code";

/// Record the numeric status a failure arrived with, as `vendor_code` and as the detail `key`:
/// [`DETAIL_HTTP_STATUS`] or [`DETAIL_RPC_CODE`].
///
/// 1.1.0 callers see only the detail, because their `vendor_code` holds the layout sentinel. HTTP
/// statuses (three digits) and `google.rpc.Code` numbers (0..=16) cannot collide.
pub(crate) fn record_code(failure: &mut Error, key: &str, code: i32) {
    failure.vendor_code = code;
    add_detail(failure, key, code.to_string());
}

/// Appends every detail of a `google.rpc.Status` a JSON API reported in a response body.
///
/// Each detail becomes one entry keyed by its fully qualified protobuf type name (the `@type` URL
/// after its last `/`, such as `google.rpc.ErrorInfo`) and valued with its UTF-8 ProtoJSON,
/// `@type` included. Types may repeat, in the service's order. Untyped details are skipped.
pub(crate) fn record_json_status_details(failure: &mut Error, status: &serde_json::Value) {
    let details = status.get("details").and_then(serde_json::Value::as_array);
    for detail in details.into_iter().flatten() {
        let url = detail
            .get("@type")
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default();
        let name = url.rsplit_once('/').map_or(url, |(_, name)| name);
        if !name.is_empty()
            && let Ok(json) = serde_json::to_vec(detail)
        {
            add_detail(failure, name, json);
        }
    }
}

/// `42000`, as ASCII code points, which fit `c_char` whatever its signedness.
const SQLSTATE_SYNTAX_ERROR_OR_ACCESS_RULE_VIOLATION: [c_char; 5] = [0x34, 0x32, 0x30, 0x30, 0x30];

/// How many entries of a server-supplied error list are rendered before the rest are counted.
///
/// BigQuery reports one entry per rejected row, so a failed load or append can return thousands;
/// an uncapped join would let the server choose the message length.
const REPORTED_ERRORS: usize = 20;

/// Joins error entries for display, rendering at most [`REPORTED_ERRORS`] and counting the rest.
#[cold]
pub(crate) fn summarize_errors(entries: &mut dyn ExactSizeIterator<Item = String>) -> String {
    let total = entries.len();
    let mut reported = entries.next().unwrap_or_default();
    for entry in entries.take(REPORTED_ERRORS - 1) {
        reported.push_str("; ");
        reported.push_str(&entry);
    }
    let elided = total.saturating_sub(REPORTED_ERRORS);
    if elided != 0 {
        write!(reported, "; ... and {elided} more").expect("writing to a String cannot fail");
    }
    reported
}

/// Render one job error as `{reason}: {message}`.
///
/// dbt 2.0 recognizes a missing relation by `notFound:` in the message, not by the ADBC status, so
/// the prefix must keep this spelling.
fn format_error_proto(source: &ErrorProto) -> String {
    // REST rejections render their entries here too, so the fallback must not say "job".
    let message = if source.message.is_empty() {
        "BigQuery gave no message"
    } else {
        &source.message
    };
    let mut text = if source.reason.is_empty() {
        message.to_owned()
    } else {
        format!("{}: {message}", source.reason)
    };
    // Not "location": beside "not found in location US" that would read as a region.
    if !source.location.is_empty() {
        text.push_str(" (field: ");
        text.push_str(&source.location);
        text.push(')');
    }
    text
}

#[cfg(test)]
mod tests;
