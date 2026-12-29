use prost::Message as _;

use super::*;
use crate::error::DETAIL_RPC_CODE;
use crate::test_support::errors::assert_failure;
use crate::test_support::grpc::pb;
use crate::test_support::proxy::behind_refusing_proxy;

const CONTEXT: &str = "failed to append rows";

/// The failure of a call the service refused with `code`.
fn refused(code: Code, message: &str) -> Error {
    rpc_error(CONTEXT, &RpcError::Status(RpcStatus::new(code, message)))
}

/// A status that carries one detail, whose value `value` encodes.
fn refusal_with_detail(code: i64, type_name: &str, value: &[u8]) -> RpcError {
    let mut any = Vec::new();
    pb::string_field(&mut any, 1, &format!("type.googleapis.com/{type_name}"));
    pb::bytes_field(&mut any, 2, value);
    let mut status = pb::int64_message(1, code);
    pb::bytes_field(&mut status, 3, &any);
    RpcError::Status(RpcStatus::decode(&*status).unwrap())
}

#[test]
fn a_broken_call_is_classified_by_how_it_ended() {
    for (source, status, message) in [
        (
            RpcError::Truncated,
            Status::IO,
            "BigQuery ended the call without a status",
        ),
        (
            RpcError::Timeout(std::time::Duration::from_secs(120)),
            Status::Timeout,
            "BigQuery did not answer within 120 seconds",
        ),
        (
            RpcError::Malformed,
            Status::InvalidData,
            "BigQuery sent a malformed response",
        ),
    ] {
        let failure = rpc_error(CONTEXT, &source);
        assert_eq!(failure.status, status);
        assert_eq!(failure.message, format!("{CONTEXT}: {message}"));
        assert_eq!(failure.details, None);
    }
}

/// A Storage API code says more about a refusal than the gRPC code beside it, unless it is
/// unspecified or unknown. A temporary failure stays one, whatever its detail.
#[test]
fn a_storage_error_refines_the_status() {
    const STORAGE_ERROR: &str = "google.cloud.bigquery.storage.v1.StorageError";
    const INVALID_ARGUMENT: i64 = 3;
    const DEADLINE_EXCEEDED: i64 = 4;
    const NOT_FOUND: i64 = 5;
    const UNAVAILABLE: i64 = 14;
    for (code, detail, expected) in [
        (INVALID_ARGUMENT, 0, Status::InvalidArguments),
        (INVALID_ARGUMENT, 1, Status::NotFound),
        (INVALID_ARGUMENT, 2, Status::InvalidState),
        (INVALID_ARGUMENT, 3, Status::NotFound),
        (INVALID_ARGUMENT, 5, Status::InvalidState),
        (INVALID_ARGUMENT, 7, Status::InvalidData),
        (INVALID_ARGUMENT, 9, Status::InvalidState),
        (INVALID_ARGUMENT, 10, Status::InvalidArguments),
        (INVALID_ARGUMENT, 13, Status::IO),
        (INVALID_ARGUMENT, 14, Status::Unauthorized),
        (INVALID_ARGUMENT, 99, Status::InvalidArguments),
        (NOT_FOUND, 0, Status::NotFound),
        (NOT_FOUND, 99, Status::NotFound),
        (DEADLINE_EXCEEDED, 1, Status::Timeout),
        (UNAVAILABLE, 0, Status::IO),
        (UNAVAILABLE, 6, Status::IO),
        (UNAVAILABLE, 99, Status::IO),
    ] {
        let source = refusal_with_detail(code, STORAGE_ERROR, &pb::int64_message(1, detail));
        let failure = rpc_error(CONTEXT, &source);
        assert_eq!(failure.status, expected, "{code} with {detail}");
        let details = failure.details.unwrap();
        let keys: Vec<&str> = details.iter().map(|(key, _)| key.as_str()).collect();
        assert_eq!(keys, [DETAIL_RPC_CODE, STORAGE_ERROR]);
    }
}

/// Each `reason` of the BigQuery [error table] means the same for a failed job, which has no HTTP
/// code, as in a rejection with its documented code. Only retryable conditions are `IO`: ADBC
/// consumers and the driver's retry loops repeat a request on it.
///
/// [error table]: https://cloud.google.com/bigquery/docs/error-messages
#[test]
fn bigquery_reasons_map_to_honest_statuses() {
    for (reason, code, expected) in [
        ("accessDenied", 403, Status::Unauthorized),
        ("billingNotEnabled", 403, Status::Unauthorized),
        ("blocked", 403, Status::Unauthorized),
        ("attributeError", 400, Status::InvalidArguments),
        ("badRequest", 400, Status::InvalidArguments),
        ("billingTierLimitExceeded", 400, Status::InvalidArguments),
        ("bytesBilledLimitExceeded", 400, Status::InvalidArguments),
        ("invalid", 400, Status::InvalidArguments),
        ("invalidQuery", 400, Status::InvalidArguments),
        ("invalidUser", 400, Status::InvalidArguments),
        ("resourcesExceeded", 400, Status::InvalidArguments),
        ("responseTooLarge", 403, Status::InvalidArguments),
        ("notFound", 404, Status::NotFound),
        ("duplicate", 409, Status::AlreadyExists),
        ("notImplemented", 501, Status::NotImplemented),
        ("stopped", 499, Status::Cancelled),
        ("timeout", 400, Status::Timeout),
        ("proxyAuthenticationRequired", 407, Status::Unauthenticated),
        ("backendError", 500, Status::IO),
        ("internalError", 500, Status::IO),
        ("jobBackendError", 400, Status::IO),
        ("jobInternalError", 400, Status::IO),
        ("jobRateLimitExceeded", 400, Status::IO),
        ("quotaExceeded", 403, Status::IO),
        ("rateLimitExceeded", 403, Status::IO),
        ("tableUnavailable", 400, Status::IO),
        ("resourceInUse", 400, Status::InvalidState),
        // An API not enabled in the project, in its legacy and `ErrorInfo` spellings.
        ("accessNotConfigured", 403, Status::InvalidState),
        ("SERVICE_DISABLED", 403, Status::InvalidState),
    ] {
        assert_eq!(bigquery_reason_status(reason), expected, "{reason}");
        let code = reqwest::StatusCode::from_u16(code).unwrap();
        assert_eq!(service_status(code, Some(reason)), expected, "{reason}");
    }
    assert_eq!(bigquery_reason_status("someFutureReason"), Status::Unknown);
}

/// A 403 stays a denial, and a 400 a bad request, if its reason belongs to another code.
#[test]
fn a_mismatched_reason_does_not_reclassify_a_rejection() {
    for (code, reason, expected) in [
        (403, None, Status::Unauthorized),
        (403, Some("someFutureReason"), Status::Unauthorized),
        (403, Some("notFound"), Status::Unauthorized),
        (403, Some("backendError"), Status::Unauthorized),
        (404, Some("rateLimitExceeded"), Status::NotFound),
        // A cancellation is only told by its HTTP 499.
        (400, Some("stopped"), Status::InvalidArguments),
    ] {
        let code = reqwest::StatusCode::from_u16(code).unwrap();
        assert_eq!(service_status(code, reason), expected, "{code}: {reason:?}");
    }
}

#[test]
fn a_refused_call_reports_its_code_and_message() {
    let failure = refused(Code::PermissionDenied, "no write access");
    assert_eq!(
        failure.message,
        format!("{CONTEXT}: PERMISSION_DENIED: no write access")
    );
    assert_eq!(failure.status, Status::Unauthorized);
    assert_eq!(failure.vendor_code, 7);
    assert_eq!(failure.details, Some(vec![(DETAIL_RPC_CODE.to_owned(), b"7".to_vec())]));

    // The caller cancelled nothing.
    let failure = refused(Code::Cancelled, "");
    assert_eq!(failure.message, format!("{CONTEXT}: CANCELLED"));
    assert_eq!(failure.status, Status::IO);
}

/// The codes whose status is a choice; the others have a namesake.
#[test]
fn rpc_codes_map_to_honest_statuses() {
    for (code, expected) in [
        (Code::ResourceExhausted, Status::IO),
        // BigQuery's concurrent-modification verdict.
        (Code::Aborted, Status::InvalidState),
        // Past a range the system state can move, such as a Storage Write append past the end
        // of its stream: a precondition, not a malformed argument.
        (Code::OutOfRange, Status::InvalidState),
        (Code::Internal, Status::Internal),
        (Code::DataLoss, Status::Internal),
        (99.into(), Status::Unknown),
    ] {
        assert_eq!(rpc_code_status(code), expected, "{code:?}");
    }
}

/// A Storage API not enabled in the project is refused with `PERMISSION_DENIED` and an
/// `ErrorInfo` reason `SERVICE_DISABLED`: a precondition of the project, not a missing grant.
#[test]
fn a_disabled_storage_api_is_not_a_denial() {
    for (reason, expected) in [
        ("SERVICE_DISABLED", Status::InvalidState),
        ("IAM_PERMISSION_DENIED", Status::Unauthorized),
    ] {
        let source = refusal_with_detail(7, "google.rpc.ErrorInfo", &pb::message(1, reason.as_bytes()));
        assert_eq!(rpc_error(CONTEXT, &source).status, expected, "{reason}");
    }
}

/// `Display for reqwest::Error` names only the request kind and URL, so refused connections, bad
/// certificates and DNS failures read alike. The underlying cause must reach the message.
#[test]
fn a_transport_failure_names_its_underlying_cause() {
    // Port 1 refuses the connection at once. A port that was bound and released could be taken by a
    // parallel test's mock listener.
    let runtime = crate::runtime::new_runtime().unwrap();
    let source = runtime.block_on(async {
        reqwest::Client::new()
            .get("http://127.0.0.1:1/")
            .send()
            .await
            .expect_err("nothing serves the reserved port 1")
    });

    let failure = rpc_error("failed to open the stream", &RpcError::Transport(source));
    // The operating system words the refusal, and differently on each platform.
    let refusal = std::net::TcpStream::connect("127.0.0.1:1").unwrap_err();
    assert_eq!(refusal.kind(), std::io::ErrorKind::ConnectionRefused);
    assert_failure(
        &failure,
        Status::IO,
        &["failed to open the stream: ", &refusal.to_string()],
    );
}

/// Only the text of the HTTP client's error tells that a proxy asks for a password, so this gets it from
/// the client itself.
#[test]
fn a_proxy_that_asks_for_a_password_is_no_outage() {
    let runtime = crate::runtime::new_runtime().unwrap();
    let send = |http: reqwest::Client| {
        let sent = runtime.block_on(http.post("https://service.invalid/secret").send());
        sent.unwrap_err()
    };
    let (refusal, _) = behind_refusing_proxy(0, send);
    assert!(is_proxy_refusal(&refusal), "{refusal:?}");
    let (lost, _) = behind_refusing_proxy(1, send);
    assert!(!is_proxy_refusal(&lost), "{lost:?}");

    let facts = [
        "failed to open the stream: ",
        "proxy authorization required",
        "user name and password",
        "HTTPS_PROXY",
    ];
    let failure = rpc_error("failed to open the stream", &RpcError::Transport(refusal));
    assert_failure(&failure, Status::Unauthenticated, &facts);
    assert_eq!(request_error(&lost).status, Status::IO);
}
