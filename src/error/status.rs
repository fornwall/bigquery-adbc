//! Mapping of HTTP codes, `google.rpc.Code` numbers and BigQuery `reason` strings to ADBC
//! statuses, and the conversions that use those tables.

use adbc_core::error::{Error, Status};
use serde_json::{Value as Json, json};

use super::credentials::credentials_error;
use super::{DETAIL_RPC_CODE, chain, error, invalid_data, named, record_code, record_json_status_details, with_remedy};
use crate::rest::retry::retryable_failure;
use crate::storage_api::{Code, RpcError, Status as RpcStatus};

/// Converts a failed Storage API call: the classified status, the service's own code and message,
/// and every status detail.
pub(crate) fn rpc_error(context: &str, source: &RpcError) -> Error {
    match source {
        RpcError::Credentials(source) => credentials_error(context, source),
        RpcError::Transport(source) => {
            let mut failure = request_error(source);
            failure.message = named(context, failure.message);
            failure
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
                format!("{context}: {}{separator}{}", source.code().name(), source.message),
                rpc_status(source),
            );
            record_code(&mut failure, DETAIL_RPC_CODE, source.code() as i32);
            let details: Json = source.json_details().collect();
            record_json_status_details(&mut failure, &json!({ "details": details }));
            failure
        }
    }
}

/// The ADBC status of the service's verdict. Its Storage API code, if it has one, says more about a
/// refusal than its gRPC code, but does not make a temporary failure permanent.
fn rpc_status(source: &RpcStatus) -> Status {
    let status = match source.code() {
        // An API not enabled in the project; see `bigquery_reason_status`.
        Code::PermissionDenied
            if source.detail("google.rpc.ErrorInfo", "reason").as_deref() == Some("SERVICE_DISABLED") =>
        {
            Status::InvalidState
        }
        // The service gave up on the call. The caller did not cancel it.
        Code::Cancelled => Status::IO,
        code => rpc_code_status(code),
    };
    if retryable_failure(status) {
        return status;
    }
    let refined = source
        .detail("google.cloud.bigquery.storage.v1.StorageError", "code")
        .and_then(|code| storage_error_status(&code));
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

/// What to do about [`is_proxy_refusal`].
pub(super) const PROXY_REMEDY: &str = "the HTTP proxy asks for a user name and password, or refuses the ones it got; set \
                                       them in HTTPS_PROXY, as in http://user:password@host:port";

/// Whether a proxy answered HTTP 407 instead of opening a tunnel to an HTTPS endpoint. This request was
/// not sent, and another attempt fails too until somebody changes the settings of the proxy.
///
/// Only the text of the error tells, as hyper-util keeps its type private.
pub(crate) fn is_proxy_refusal(source: &reqwest::Error) -> bool {
    chain(source).any(|cause| cause.to_string() == "tunnel error: proxy authorization required")
}

/// Converts a request that got no answer, naming the causes that reqwest's Display omits, such as DNS,
/// TLS and connection errors. Credentials travel in headers, which this chain does not render.
/// Credential-builder errors are handled separately because their causes may quote secrets.
pub(crate) fn request_error(source: &reqwest::Error) -> Error {
    let refused_by_proxy = is_proxy_refusal(source);
    let status = if refused_by_proxy {
        Status::Unauthenticated
    } else if source.is_timeout() {
        Status::Timeout
    } else {
        Status::IO
    };
    let mut causes: Vec<String> = Vec::new();
    for text in chain(source).skip(1).map(ToString::to_string) {
        // Hyper's wrappers often repeat their source's text; skip causes already reported.
        if !text.is_empty() && !causes.iter().any(|reported| reported.contains(&text)) {
            causes.push(text);
        }
    }
    let mut detail = source.to_string();
    if !causes.is_empty() {
        detail = format!("{detail} (caused by: {})", causes.join(": "));
    }
    let failure = error(detail, status);
    if refused_by_proxy {
        with_remedy(failure, PROXY_REMEDY)
    } else {
        failure
    }
}

/// Maps a REST status code to the status [`rpc_code_status`] gives the gRPC code it canonically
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
/// BigQuery uses 403 for denials, rate limits, quotas and oversized responses, and 400 both for
/// requests it judges and for transient job failures. A `reason` refines the status only where the
/// [error table] documents it for that code, so `notFound` under a 403 cannot reclassify it.
///
/// [error table]: https://cloud.google.com/bigquery/docs/error-messages
pub(crate) fn service_status(status: reqwest::StatusCode, reason: Option<&str>) -> Status {
    match (status.as_u16(), reason) {
        (
            403,
            Some(
                // How Google APIs say that they are not enabled in the project; the second is a
                // `google.rpc.ErrorInfo` reason.
                reason @ ("accessNotConfigured"
                | "SERVICE_DISABLED"
                // Documented under 400, but a rate limit all the same.
                | "jobRateLimitExceeded"
                | "quotaExceeded"
                | "rateLimitExceeded"
                | "responseTooLarge"),
            ),
        )
        | (
            400,
            Some(
                // As invalid arguments, the retryable ones would make a host such as dbt abandon
                // work on a transient condition. `timeout` and `resourceInUse` must read as they do
                // on a failed job, since a rejected completion read carries the job's own reason.
                reason @ ("jobBackendError"
                | "jobInternalError"
                | "jobRateLimitExceeded"
                | "resourceInUse"
                | "tableUnavailable"
                | "timeout"),
            ),
        ) => bigquery_reason_status(reason),
        _ => http_status(status),
    }
}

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

/// Maps a [`google.rpc.Code`] to an ADBC status. Codes outside the enum are `Unknown`.
///
/// [`google.rpc.Code`]: https://github.com/googleapis/googleapis/blob/master/google/rpc/code.proto
pub(crate) fn rpc_code_status(code: Code) -> Status {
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
