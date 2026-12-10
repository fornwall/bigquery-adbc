//! Mapping of HTTP codes, `google.rpc.Code` numbers and BigQuery `reason` strings to ADBC
//! statuses, and the conversions that use those tables.

use adbc_core::error::{Error, Status};
use google_cloud_gax::error::rpc::Code;

use super::credentials::{chain, credentials_error};
use super::{error, extend_details, failed_to, invalid_data, record_rpc_code};
use crate::rest::retry::retryable_failure;
use crate::storage_api::{RpcError, Status as RpcStatus};

/// Converts a failed Storage API call: the classified status, the service's own code and message,
/// and every status detail.
pub(crate) fn rpc_error(context: &str, source: &RpcError) -> Error {
    match source {
        RpcError::Credentials(source) => credentials_error(context, source),
        RpcError::Transport(source) => {
            let status = if source.is_timeout() {
                Status::Timeout
            } else {
                Status::IO
            };
            error(format!("{context}: {source}{}", transport_causes(source)), status)
        }
        RpcError::Truncated => error(
            format!("{context}: BigQuery ended the call without a status"),
            Status::IO,
        ),
        RpcError::Timeout(limit) => error(
            format!("{context}: BigQuery did not answer within {} seconds", limit.as_secs()),
            Status::Timeout,
        ),
        RpcError::Malformed => invalid_data(format!("{context}: BigQuery sent a malformed response")),
        RpcError::Status(source) => {
            let separator = if source.message.is_empty() { "" } else { ": " };
            let mut failure = error(
                format!("{context}: {}{separator}{}", source.code(), source.message),
                rpc_status(source),
            );
            record_rpc_code(&mut failure, i64::from(source.code() as i32));
            extend_details(&mut failure, source.json_details());
            failure
        }
    }
}

/// The ADBC status of the service's verdict. Its Storage API code, if it has one, says more about a
/// refusal than its gRPC code, but does not make a temporary failure permanent.
fn rpc_status(source: &RpcStatus) -> Status {
    let status = match source.code() {
        // An API not enabled in the project; see `bigquery_reason_status`.
        Code::PermissionDenied if source.has_reason("SERVICE_DISABLED") => Status::InvalidState,
        code => code_status(code),
    };
    if retryable_failure(status) {
        return status;
    }
    let refined = source
        .storage_error()
        .and_then(|error| storage_error_status(&error.code()));
    refined.unwrap_or(status)
}

/// Distinguishes data and stream-state failures from retryable service errors. `None` means that
/// the code says nothing: it is unspecified, or newer than this driver.
pub(crate) fn storage_error_status(code: &str) -> Option<Status> {
    Some(match code {
        "TABLE_NOT_FOUND" | "STREAM_NOT_FOUND" => Status::NotFound,
        "STREAM_ALREADY_COMMITTED"
        | "STREAM_FINALIZED"
        | "INVALID_STREAM_TYPE"
        | "INVALID_STREAM_STATE"
        | "OFFSET_ALREADY_EXISTS"
        | "OFFSET_OUT_OF_RANGE" => Status::InvalidState,
        "CMEK_NOT_PROVIDED" | "INVALID_CMEK_PROVIDED" => Status::InvalidArguments,
        "KMS_PERMISSION_DENIED" => Status::Unauthorized,
        // The service documents its own KMS failures as retryable.
        "CMEK_ENCRYPTION_ERROR" | "KMS_SERVICE_ERROR" => Status::IO,
        "SCHEMA_MISMATCH_EXTRA_FIELDS" => Status::InvalidData,
        _ => return None,
    })
}

/// Converts a REST request that got no answer. An empty `context` leaves the request unnamed; see
/// [`super::named`].
pub(crate) fn request_error(context: &str, source: &reqwest::Error) -> Error {
    let status = if source.is_timeout() {
        Status::Timeout
    } else {
        Status::IO
    };
    error(
        failed_to(context, format_args!("{source}{}", transport_causes(source))),
        status,
    )
}

/// Appends transport causes that reqwest's Display omits, such as DNS, TLS and connection errors.
/// Credentials travel in headers, which this chain does not render. Credential-builder errors
/// are handled separately because their causes may quote secrets.
fn transport_causes(source: &reqwest::Error) -> String {
    let mut causes: Vec<String> = Vec::new();
    for text in chain(source).skip(1).map(ToString::to_string) {
        // Hyper's wrappers often repeat their source's text; skip causes already reported.
        if !text.is_empty() && !causes.iter().any(|reported| reported.contains(&text)) {
            causes.push(text);
        }
    }
    if causes.is_empty() {
        String::new()
    } else {
        format!(" (caused by: {})", causes.join(": "))
    }
}

/// Maps a REST status code to the status [`code_status`] gives the gRPC code it canonically
/// stands for, with one deliberate exception: BigQuery documents its HTTP 500 `internalError` and
/// `backendError` as retryable, so a 500 is `IO`, while a gRPC `INTERNAL` is a defect to surface.
pub(crate) fn http_status(status: reqwest::StatusCode) -> Status {
    match status.as_u16() {
        400 | 405 | 411 | 413 | 414 | 415 | 422 => Status::InvalidArguments,
        // 407 requests proxy credentials, before the request reaches BigQuery.
        401 | 407 => Status::Unauthenticated,
        403 => Status::Unauthorized,
        404 => Status::NotFound,
        408 | 504 => Status::Timeout,
        409 => Status::AlreadyExists,
        412 => Status::InvalidState,
        // An unsupported operation cannot be recovered by retrying.
        501 => Status::NotImplemented,
        429 | 500 | 502 | 503 | 505..=599 => Status::IO,
        499 => Status::Cancelled,
        _ => Status::Unknown,
    }
}

/// The status for a directly issued request the service rejected, refined by the `reason` of the
/// first structured error in the response body.
///
/// BigQuery uses 403 for denials, rate limits, quotas and oversized responses, and 400 for job
/// failures that do not judge the request ([`BAD_REQUEST_REASONS`]); only the `reason` separates
/// them. Only a reason the [error table] documents for that code may refine it, so `notFound`
/// under a 403 cannot reclassify it.
///
/// [error table]: https://cloud.google.com/bigquery/docs/error-messages
pub(crate) fn service_status(status: reqwest::StatusCode, reason: Option<&str>) -> Status {
    let transport = http_status(status);
    let refinable: &[&str] = match status {
        reqwest::StatusCode::FORBIDDEN => &FORBIDDEN_REASONS,
        reqwest::StatusCode::BAD_REQUEST => &BAD_REQUEST_REASONS,
        _ => return transport,
    };
    match reason.filter(|reason| refinable.contains(reason)) {
        Some(reason) => bigquery_reason_status(reason),
        None => transport,
    }
}

/// The `reason` values BigQuery's error table documents under HTTP 403, and the only ones that
/// may refine one. `jobRateLimitExceeded` is documented under 400 but listed so that a 403
/// carrying it is treated as a rate limit, not a denial. `accessNotConfigured` and
/// `SERVICE_DISABLED` (a `google.rpc.ErrorInfo` reason) are how Google APIs say the API is not
/// enabled in the project.
const FORBIDDEN_REASONS: [&str; 9] = [
    "accessDenied",
    "accessNotConfigured",
    "SERVICE_DISABLED",
    "billingNotEnabled",
    "blocked",
    "jobRateLimitExceeded",
    "quotaExceeded",
    "rateLimitExceeded",
    "responseTooLarge",
];

/// The `reason` values BigQuery's error table documents under HTTP 400 that are not about the
/// request, and the only ones that may refine one.
///
/// Other 400 reasons (`badRequest`, `invalid`, `invalidQuery`, ...) judge what was sent and keep
/// [`Status::InvalidArguments`]. The table marks the `job*` reasons and `tableUnavailable`
/// retryable; reporting them as invalid arguments would make a host such as dbt abandon work on a
/// transient condition. `timeout` and `resourceInUse` must read as they do on a failed job, since
/// a rejected completion read carries the job's own reason.
const BAD_REQUEST_REASONS: [&str; 6] = [
    "jobBackendError",
    "jobInternalError",
    "jobRateLimitExceeded",
    "resourceInUse",
    "tableUnavailable",
    "timeout",
];

/// Maps a job's BigQuery reason, or refines the permitted HTTP 400/403 reasons in
/// [`service_status`]. Reserve IO for conditions the [error table] documents as retryable;
/// caller limits and denied operations must not prompt retries.
///
/// [error table]: https://cloud.google.com/bigquery/docs/error-messages
pub(super) fn bigquery_reason_status(reason: &str) -> Status {
    match reason {
        // 403s. `blocked` is an outright denial; the documented remedy is contacting support.
        "accessDenied" | "billingNotEnabled" | "blocked" => Status::Unauthorized,
        // An API not enabled in the project: a precondition of the project rather than a missing
        // grant, so it does not read as an authorization failure. The service's message says
        // how to enable it.
        "accessNotConfigured" | "SERVICE_DISABLED" => Status::InvalidState,
        // 400s, plus `responseTooLarge` (a 403). Like `resourcesExceeded`, it is fixed by a
        // request that asks for less. `bytesBilledLimitExceeded` is a job over the caller's
        // `bigquery.query.max_bytes_billed`, which the error table does not list.
        "attributeError"
        | "badRequest"
        | "billingTierLimitExceeded"
        | "bytesBilledLimitExceeded"
        | "invalid"
        | "invalidQuery"
        | "invalidUser"
        | "resourcesExceeded"
        | "responseTooLarge" => Status::InvalidArguments,
        "notFound" => Status::NotFound,
        "duplicate" => Status::AlreadyExists,
        "notImplemented" => Status::NotImplemented,
        "stopped" => Status::Cancelled,
        "timeout" => Status::Timeout,
        // A 407 from an outbound HTTP proxy. ADBC defines Unauthenticated for the database, but
        // IO would invite retries that fail until the environment is fixed.
        "proxyAuthenticationRequired" => Status::Unauthenticated,
        // Everything BigQuery documents as retryable: a backend that faltered, a limit that
        // refills, an externally managed table that is temporarily away.
        "backendError"
        | "internalError"
        | "jobBackendError"
        | "jobInternalError"
        | "rateLimitExceeded"
        | "jobRateLimitExceeded"
        | "quotaExceeded"
        | "tableUnavailable" => Status::IO,
        "resourceInUse" => Status::InvalidState,
        // An unrecognized reason may be retryable, so it is not InvalidData.
        _ => Status::Unknown,
    }
}

/// Maps a canonical [`google.rpc.Code`] number to the ADBC status the driver reports for it, for
/// the JSON APIs that report a `google.rpc.Status` in a response body. Codes outside the enum are
/// `Unknown`, as on the typed path.
///
/// [`google.rpc.Code`]: https://github.com/googleapis/googleapis/blob/master/google/rpc/code.proto
pub(crate) fn rpc_code_status(code: i64) -> Status {
    code_status(i32::try_from(code).map_or(Code::Unknown, Code::from))
}

/// The one table from `google.rpc.Code` to ADBC status, shared by the typed and the numeric path.
fn code_status(code: Code) -> Status {
    match code {
        Code::Cancelled => Status::Cancelled,
        Code::InvalidArgument => Status::InvalidArguments,
        Code::DeadlineExceeded => Status::Timeout,
        Code::NotFound => Status::NotFound,
        Code::AlreadyExists => Status::AlreadyExists,
        Code::PermissionDenied => Status::Unauthorized,
        // `Aborted` reports a concurrency conflict, which callers handle like
        // `FailedPrecondition`. `OutOfRange` is, unlike `InvalidArgument`, a range the system
        // state can move: Storage Write answers an append past the end of its stream with it, the
        // stream state its `OFFSET_OUT_OF_RANGE` detail names. Storage Read's `ReadRows` uses it
        // for an unconvertible value, which `crate::storage_read` reports as `InvalidData`.
        Code::FailedPrecondition | Code::Aborted | Code::OutOfRange => Status::InvalidState,
        Code::Unimplemented => Status::NotImplemented,
        // AIP-194: "usually means a bug should be filed against the system", to be surfaced
        // rather than retried. The Storage API callers retry it first anyway, as those APIs
        // document: see `RpcError::is_transient`.
        Code::Internal => Status::Internal,
        Code::Unauthenticated => Status::Unauthenticated,
        // Unrecoverable, so not `IO`, which the driver's retry loops treat as retryable.
        Code::DataLoss => Status::Internal,
        Code::ResourceExhausted | Code::Unavailable => Status::IO,
        _ => Status::Unknown,
    }
}

#[cfg(test)]
mod tests;
