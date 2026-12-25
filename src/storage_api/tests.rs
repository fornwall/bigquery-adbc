use std::cell::Cell;
use std::sync::Arc;

use http::{HeaderMap, StatusCode};

use super::transport::{REUSE_TIMEOUT, destination, http_status};
use super::*;
use crate::clients::test_config;
use crate::config::{ClientConfiguration, Credentials};
use crate::lock;
use crate::options::AuthenticationType;
use crate::runtime::new_runtime;
use crate::test_support::credentials::{TEST_CERTIFICATE, TEST_PRIVATE_KEY};
use crate::test_support::grpc::{BodyStep, Gate, MockPlan, ScriptedBody, StorageMock, answer_calls, frame, pb};
use crate::test_support::http::{loopback_listener, mock_listener};
use crate::test_support::proxy::assert_bypasses_proxies;
use crate::test_support::{block_on_paused_clock, paused_runtime};

const TABLE: &str = "projects/p/datasets/d/tables/t";
const SILENCE: Duration = Duration::from_secs(7);

const GRPC: (&str, &str) = ("content-type", "application/grpc");

fn responses(steps: Vec<BodyStep>) -> Responses {
    Responses::new(reqwest::Body::wrap(ScriptedBody::new(steps.into_iter())), SILENCE)
}

/// A client of `endpoint` whose calls carry an access token.
fn client(endpoint: &str) -> StorageClient {
    let mut config = test_config();
    config.authentication_type = AuthenticationType::TemporaryAccessToken;
    config.access_token = Some("test-access-token".into());
    config.allow_untrusted_endpoint = true;
    config.endpoints.storage = Some(endpoint.into());
    let configuration = ClientConfiguration::build(&config).unwrap();
    StorageClient::new(&configuration.endpoints, configuration.credentials, "test").unwrap()
}

/// The start of a response with this HTTP status.
fn response(status: u16, headers: &[(&str, &str)]) -> http::Response<()> {
    let mut response = http::Response::builder().status(status);
    for (name, value) in headers {
        response = response.header(*name, *value);
    }
    response.body(()).unwrap()
}

/// The status of a call whose trailers are `entries`.
fn trailers_status(entries: &[(&'static str, &str)]) -> Option<Status> {
    let entries = entries.iter().map(|(name, value)| {
        let name = http::HeaderName::from_static(name);
        (name, value.parse().unwrap())
    });
    Status::from_metadata(&entries.collect::<HeaderMap>())
}

/// HTTP/2 splits and joins messages at will, so every way of cutting the same bytes has to yield
/// the same messages.
#[test]
fn messages_are_reassembled_however_they_are_framed() {
    let sent = [vec![1_u8; 300], Vec::new(), vec![2; 5]];
    let wire: Vec<u8> = sent.iter().flat_map(|message| frame(message)).collect();
    for size in 1..=wire.len() {
        let data = wire
            .chunks(size)
            .map(|chunk| BodyStep::Data(Bytes::copy_from_slice(chunk)));
        let mut responses = responses(data.chain([BodyStep::Status(0)]).collect());
        paused_runtime().block_on(async {
            for message in &sent {
                assert_eq!(responses.message().await.unwrap().unwrap(), message);
            }
            assert!(responses.message().await.unwrap().is_none());
            assert!(responses.message().await.unwrap().is_none());
        });
    }
}

#[test]
fn a_call_fails_by_its_status_or_a_protocol_error() {
    let data = |bytes: &'static [u8]| BodyStep::Data(Bytes::from_static(bytes));
    for (steps, expected) in [
        (vec![BodyStep::Status(5)], "Status(Status { code: 5"),
        // It ended without a status, or inside a message.
        (vec![], "Truncated"),
        (vec![BodyStep::NoStatus], "Truncated"),
        (vec![data(&[0, 0, 0, 0, 9, 1]), BodyStep::Status(0)], "Truncated"),
        // A compressed message, though no compression was offered, and one over the size limit.
        (vec![data(&[1, 0, 0, 0, 1, 1])], "Malformed"),
        (vec![data(&[0, 16, 0, 0, 1])], "Malformed"),
    ] {
        let (runtime, mut responses) = (paused_runtime(), responses(steps));
        let failure = format!("{:?}", runtime.block_on(responses.message()).unwrap_err());
        assert!(failure.starts_with(expected), "{failure} is not {expected}");
        // Asking again does not turn it into a success.
        runtime.block_on(responses.message()).unwrap_err();
    }
}

/// Headers that report success end the call only if they end the response. A body that follows may
/// hold rows, and has to end with a status of its own.
#[test]
fn a_call_succeeds_only_at_the_end_of_its_response() {
    const SUCCESS: (&str, &str) = ("grpc-status", "0");
    const GONE: (&str, &str) = ("grpc-status", "5");
    const HTML: (&str, &str) = ("content-type", "text/html");

    let runtime = new_runtime().unwrap();
    let rows = || BodyStep::Data(frame(b"rows"));
    let empty = BodyStep::Data(Bytes::new());
    let end = BodyStep::Status;
    for (status, headers, steps, expected) in [
        (200, &[GRPC, SUCCESS][..], vec![], "Ok(0)"),
        (200, &[GRPC, SUCCESS], vec![rows(), rows(), end(0)], "Ok(2)"),
        (200, &[GRPC, SUCCESS], vec![rows(), end(14)], "code: 14,"),
        (200, &[GRPC, SUCCESS], vec![rows()], "Err(Truncated)"),
        (200, &[GRPC, SUCCESS], vec![empty], "Err(Truncated)"),
        (200, &[GRPC, GONE], vec![], "code: 5,"),
        // Not an answer from gRPC, whatever the rest of it looks like.
        (404, &[GRPC, SUCCESS], vec![], "code: 12,"),
        (503, &[GRPC], vec![rows(), end(0)], "code: 14,"),
        (200, &[HTML, SUCCESS], vec![], "code: 2,"),
        (200, &[], vec![rows(), end(0)], "code: 2,"),
    ] {
        let case = format!("HTTP {status}, {headers:?}, {steps:?}");
        let (endpoint, _) = answer_calls(&runtime, response(status, headers), steps);
        let outcome: Result<usize> = runtime.block_on(async {
            let body = reqwest::Body::default();
            let client = client(&endpoint);
            let mut responses = client.call("Service/Method", ("", ""), body, SILENCE).await?;
            let mut messages = 0;
            while responses.message().await?.is_some() {
                messages += 1;
            }
            Ok(messages)
        });
        let outcome = format!("{outcome:?}");
        assert!(outcome.contains(expected), "{case}: {outcome}");
    }
}

#[test]
fn a_unary_call_is_answered_by_one_message() {
    let runtime = new_runtime().unwrap();
    let message = || BodyStep::Data(frame(&pb::message(1, b"name")));
    for (messages, status, expected) in [
        (vec![], 0, "Err(Malformed)"),
        (vec![message()], 0, "Ok(\"name\")"),
        (vec![message()], 14, "Err(Status("),
        (vec![message(), message()], 0, "Err(Malformed)"),
    ] {
        let case = format!("{messages:?}, status {status}");
        let steps = messages.into_iter().chain([BodyStep::Status(status)]).collect();
        let (endpoint, _) = answer_calls(&runtime, response(200, &[GRPC]), steps);
        let outcome = runtime.block_on(client(&endpoint).create_pending_stream(TABLE));
        let outcome = format!("{outcome:?}");
        assert!(outcome.starts_with(expected), "{case}: {outcome}");
    }
}

/// The server takes the connection and then does nothing.
#[test]
fn a_call_without_a_response_times_out() {
    let runtime = new_runtime().unwrap();
    let (_listener, endpoint) = mock_listener();
    let outcome = runtime.block_on(async {
        let client = client(&endpoint);
        let silence = Duration::from_millis(50);
        let call = client.call("Service/Method", ("", ""), reqwest::Body::default(), silence);
        let outcome = tokio::time::timeout(Duration::from_secs(20), call).await;
        outcome.expect("the call is still waiting")
    });
    assert!(matches!(outcome, Err(RpcError::Timeout(_))), "{outcome:?}");
}

#[test]
fn a_redirect_does_not_receive_the_token() {
    let runtime = new_runtime().unwrap();
    for status in [301, 302, 303, 307, 308] {
        let (target, redirected) = answer_calls(&runtime, response(200, &[GRPC]), vec![]);
        let (endpoint, calls) = answer_calls(&runtime, response(status, &[("location", &target)]), vec![]);
        let outcome = runtime.block_on(client(&endpoint).create_pending_stream(TABLE));
        assert_eq!(outcome.unwrap_err().code(), Some(Code::Unknown), "{status}");
        assert_eq!(lock(&calls)[0]["authorization"], "Bearer test-access-token");
        assert!(lock(&redirected).is_empty(), "HTTP {status} was followed");
    }
}

#[test]
fn an_untrusted_certificate_is_refused() {
    use rustls::pki_types::pem::PemObject as _;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer};

    let runtime = new_runtime().unwrap();
    let certificate = CertificateDer::from_pem_slice(TEST_CERTIFICATE.as_bytes()).unwrap();
    let key = PrivateKeyDer::from_pem_slice(TEST_PRIVATE_KEY.as_bytes()).unwrap();
    let provider = rustls::crypto::CryptoProvider::get_default().unwrap();
    let config = rustls::ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![certificate], key)
        .unwrap();
    let listener = loopback_listener();
    let endpoint = format!("https://{}", listener.local_addr().unwrap());
    let server = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        let mut connection = rustls::ServerConnection::new(Arc::new(config)).unwrap();
        // Returns once the handshake has ended.
        connection.complete_io(&mut socket)
    });
    let outcome = runtime.block_on(client(&endpoint).create_pending_stream(TABLE));
    let failure = format!("{:?}", outcome.unwrap_err());
    assert!(failure.contains("InvalidCertificate"), "{failure}");
    server.join().unwrap().unwrap_err();
}

/// The batch and the bytes inside it each claim a length. Neither may reach past its message.
#[test]
fn a_nested_length_past_its_message_is_refused() {
    let batch = |length: &[u8]| pb::message(4, &[&[10], length, b"x"].concat());
    let batch_length = |length: &[u8]| [&[34], length, &[10, 1, b'x']].concat();
    assert!(ReadRowsResponse::decode(&*batch(&[1])).is_ok());
    assert!(ReadRowsResponse::decode(&*batch_length(&[3])).is_ok());
    // One byte too many, 4 GiB, the largest length, and a length that never ends.
    for length in [
        vec![4],
        vec![128, 128, 128, 128, 16],
        [vec![255; 9], vec![1]].concat(),
        vec![255; 11],
    ] {
        for message in [batch(&length), batch_length(&length)] {
            let failure = RpcError::from(ReadRowsResponse::decode(&*message).unwrap_err());
            assert!(matches!(failure, RpcError::Malformed), "{length:?}: {failure:?}");
        }
    }
}

/// Only silence counts against a call, and what arrived before it is kept.
#[test]
fn a_silent_call_times_out_and_can_be_continued() {
    paused_runtime().block_on(async {
        let mut responses = responses(vec![
            BodyStep::Data(Bytes::from_static(&[0, 0, 0])),
            BodyStep::Wait(SILENCE / 2),
            BodyStep::Data(Bytes::from_static(&[0, 2, 8])),
            BodyStep::Wait(SILENCE * 3 / 2),
            BodyStep::Data(Bytes::from_static(&[1])),
        ]);
        let started = Instant::now();
        let failure = responses.message().await.unwrap_err();
        assert!(matches!(failure, RpcError::Timeout(SILENCE)), "{failure:?}");
        assert_eq!(started.elapsed(), SILENCE * 3 / 2);
        assert_eq!(responses.message().await.unwrap().unwrap(), [8, 1].as_slice());
    });
}

/// A proxy's error page has no gRPC status. One that names an outage is worth another attempt.
#[test]
fn an_http_answer_maps_to_a_grpc_status() {
    for (status, code) in [
        (400, Code::Internal),
        (401, Code::Unauthenticated),
        (403, Code::PermissionDenied),
        (404, Code::Unimplemented),
        (429, Code::Unavailable),
        (503, Code::Unavailable),
        (302, Code::Unknown),
        (200, Code::Unknown),
    ] {
        assert_eq!(
            http_status(StatusCode::from_u16(status).unwrap()).code(),
            code,
            "{status}"
        );
    }
}

/// The one rule for repeating a Storage API call: anything that ended before the service decided
/// it, and the statuses documented as retryable, but never a verdict on the request.
#[test]
fn a_call_without_a_verdict_is_transient() {
    assert!(RpcError::Truncated.is_transient());
    assert!(RpcError::Timeout(SILENCE).is_transient());
    assert!(!RpcError::Malformed.is_transient());
    for (code, transient) in [
        (Code::Aborted, true),
        (Code::Cancelled, true),
        (Code::DeadlineExceeded, true),
        (Code::Internal, true),
        (Code::ResourceExhausted, true),
        (Code::Unavailable, true),
        (Code::Unknown, false),
        (Code::InvalidArgument, false),
        (Code::NotFound, false),
        (Code::AlreadyExists, false),
        (Code::PermissionDenied, false),
        (Code::FailedPrecondition, false),
        (Code::OutOfRange, false),
        (Code::Unauthenticated, false),
    ] {
        assert_eq!(
            RpcError::Status(Status::new(code, "")).is_transient(),
            transient,
            "{code:?}"
        );
    }
}

/// A call that fails without a verdict is repeated while there is time, and then reports why. The
/// waits between the attempts spare a service that is down.
#[test]
fn a_unary_call_is_repeated_until_a_verdict() {
    const LONGEST_WAIT: Duration = Duration::from_secs(4);
    let outage = RETRY_TIME - 2 * LONGEST_WAIT;
    for (code, outage, recovers, took) in [
        (Code::Unavailable, outage, true, outage..=outage + LONGEST_WAIT),
        (
            Code::Unavailable,
            Duration::MAX,
            false,
            RETRY_TIME - LONGEST_WAIT..=RETRY_TIME,
        ),
        (Code::NotFound, Duration::MAX, false, Duration::ZERO..=Duration::ZERO),
    ] {
        paused_runtime().block_on(async {
            let started = Instant::now();
            let mut calls = 0;
            let call = || {
                calls += 1;
                assert!(calls < 120, "the calls came without waits");
                let recovered = started.elapsed() >= outage;
                let failure = RpcError::Status(Status::new(code, ""));
                std::future::ready(if recovered { Ok(()) } else { Err(failure) })
            };
            let outcome = retrying(call, Retries::again).await;
            assert_eq!(
                outcome.err().and_then(|source| source.code()),
                (!recovers).then_some(code)
            );
            assert!(took.contains(&started.elapsed()), "{code:?}: {:?}", started.elapsed());
        });
    }
}

/// Nothing cancels a commit under way, so a service that never answers must not hold it for ever.
/// The answer to an earlier attempt, if there was one, is the better reason.
#[test]
fn an_unanswered_unary_call_times_out() {
    for answer in [None, Some(Code::Unavailable)] {
        paused_runtime().block_on(async {
            let started = Instant::now();
            let first = Cell::new(answer);
            let call = async || match first.take() {
                Some(code) => Err::<(), _>(RpcError::Status(Status::new(code, ""))),
                None => std::future::pending().await,
            };
            let failure = retrying(call, Retries::again).await.unwrap_err();
            assert_eq!(failure.code(), answer, "{failure:?}");
            assert!(answer.is_some() || matches!(failure, RpcError::Timeout(RETRY_TIME)));
            assert_eq!(started.elapsed(), RETRY_TIME);
        });
    }
}

/// The connection of an earlier result can have died unnoticed.
#[test]
fn a_call_moves_from_an_idle_connection_that_does_not_answer() {
    block_on_paused_clock(async {
        let arrivals = Gate::default();
        let mock = StorageMock::serving(MockPlan {
            call_gate: Some(("CreateWriteStream", arrivals.clone())),
            ..MockPlan::default()
        });
        let mut client = client(mock.endpoint());
        client.idle_since = Some(SystemTime::now());
        let unanswered = async {
            arrivals.0.notified().await;
            assert_eq!(mock.connections(), 1);
            tokio::time::advance(REUSE_TIMEOUT).await;
            arrivals.0.notified().await;
            assert_eq!(mock.connections(), 2);
        };
        tokio::select! {
            outcome = client.create_pending_stream(TABLE) => panic!("{outcome:?}"),
            () = unanswered => {}
        }
    });
}

/// On a slow link each attempt can take longer than the time for all of them, and still deserves
/// another. Silent ones do not: the limits in `docs/INGEST.md` and `docs/QUERIES.md` follow from
/// these numbers.
#[test]
fn slow_attempts_are_repeated_unless_silent() {
    for (failure, attempts) in [
        (RpcError::Truncated, 4),
        (RpcError::Timeout(SILENCE), 2),
        (RpcError::Malformed, 1),
    ] {
        let made = paused_runtime().block_on(async {
            let (mut retries, mut made) = (None, 0);
            loop {
                tokio::time::sleep(RETRY_TIME).await;
                made += 1;
                if !retries.get_or_insert_with(Retries::start).again(&failure).await {
                    return made;
                }
            }
        });
        assert_eq!(made, attempts, "{failure:?}");
    }
}

/// A `google.protobuf.Any` in a `google.rpc.Status`.
fn detail(type_name: &str, value: &[u8]) -> Vec<u8> {
    let mut any = Vec::new();
    pb::string_field(&mut any, 1, &format!("type.googleapis.com/{type_name}"));
    pb::bytes_field(&mut any, 2, value);
    pb::message(3, &any)
}

/// Details arrive as protobuf and leave as ProtoJSON, which spells durations and 64-bit integers as
/// strings. A type the driver does not know, or a value that does not decode, is left out.
#[test]
fn status_details_are_rendered_as_proto_json() {
    let text = |fields: &[(u32, &str)]| {
        let mut message = Vec::new();
        for (field, value) in fields {
            pb::string_field(&mut message, *field, value);
        }
        message
    };
    let mut info = text(&[(1, "RATE_LIMIT_EXCEEDED"), (2, "googleapis.com")]);
    info.extend(pb::message(3, &text(&[(1, "quota_limit"), (2, "AppendRows")])));
    let mut delay = pb::int64_message(1, 30);
    pb::int64_field(&mut delay, 2, 500_000_000);
    let mut violation = text(&[(1, "project:p")]);
    pb::int64_field(&mut violation, 7, 100);
    let mut field_violation = text(&[(1, "rows"), (9, "a field added later")]);
    field_violation.extend(pb::message(4, &text(&[(1, "en"), (2, "bad")])));
    let mut bad_request = pb::message(1, &field_violation);
    bad_request.extend(pb::message(1, &text(&[(1, "schema")])));
    let mut storage = pb::int64_message(1, 3);
    storage.extend(text(&[(2, "streams/s"), (3, "gone")]));

    let mut status = pb::int64_message(1, 8);
    for (name, value) in [
        ("google.rpc.ErrorInfo", info),
        ("google.rpc.RetryInfo", pb::message(1, &delay)),
        ("google.rpc.QuotaFailure", pb::message(1, &violation)),
        ("example.Unknown", text(&[(1, "x")])),
        ("google.rpc.Help", vec![0xff]),
        // A string field that holds a number, and a length beyond the end.
        ("google.rpc.DebugInfo", pb::int64_message(2, 1)),
        ("google.rpc.RequestInfo", vec![0x0a, 5, b'x']),
        ("google.rpc.BadRequest", bad_request),
        ("google.cloud.bigquery.storage.v1.StorageError", storage),
    ] {
        status.extend(detail(name, &value));
    }
    let status = Status::decode(&*status).unwrap();
    assert_eq!(status.code(), Code::ResourceExhausted);
    let reason = status.detail("google.rpc.ErrorInfo", "reason");
    assert_eq!(reason.as_deref(), Some("RATE_LIMIT_EXCEEDED"));
    assert_eq!(status.detail("google.rpc.ErrorInfo", "code"), None);
    let details: Vec<_> = status.json_details().map(|json| json.to_string()).collect();
    let expected = [
        (
            "google.rpc.ErrorInfo",
            r#""domain":"googleapis.com","metadata":{"quota_limit":"AppendRows"},"reason":"RATE_LIMIT_EXCEEDED""#,
        ),
        ("google.rpc.RetryInfo", r#""retryDelay":"30.5s""#),
        (
            "google.rpc.QuotaFailure",
            r#""violations":[{"quotaValue":"100","subject":"project:p"}]"#,
        ),
        (
            "google.rpc.BadRequest",
            r#""fieldViolations":[{"field":"rows","localizedMessage":{"locale":"en","message":"bad"}},{"field":"schema"}]"#,
        ),
        (
            "google.cloud.bigquery.storage.v1.StorageError",
            r#""code":"STREAM_NOT_FOUND","entity":"streams/s","errorMessage":"gone""#,
        ),
    ]
    .map(|(name, fields)| format!(r#"{{"@type":"type.googleapis.com/{name}",{fields}}}"#));
    assert_eq!(details, expected);
}

/// The message is percent-encoded, and the details are a whole status in base64, padded or not.
#[test]
fn a_status_is_read_from_the_trailers() {
    use base64::Engine as _;
    use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD};

    const STORAGE_ERROR: &str = "google.cloud.bigquery.storage.v1.StorageError";

    let mut encoded = pb::int64_message(1, 5);
    encoded.extend(detail(STORAGE_ERROR, &pb::int64_message(1, 1)));
    for details in [STANDARD.encode(&encoded), STANDARD_NO_PAD.encode(&encoded)] {
        let status = trailers_status(&[
            ("grpc-status", "5"),
            ("grpc-message", "no%20such%20t%C3%A4ble"),
            ("grpc-status-details-bin", &details),
        ])
        .unwrap();
        assert_eq!(
            (status.code(), status.message.as_str()),
            (Code::NotFound, "no such täble")
        );
        assert_eq!(status.detail(STORAGE_ERROR, "code").unwrap(), "TABLE_NOT_FOUND");
    }
    // Details are optional, so ones that do not decode leave the verdict as it is.
    let status = trailers_status(&[("grpc-status", "5"), ("grpc-status-details-bin", "!")]).unwrap();
    assert_eq!(status.code(), Code::NotFound);
    for code in ["", "x", "+0", "-0", "99999999999"] {
        assert_eq!(
            trailers_status(&[("grpc-status", code)]).unwrap().code(),
            Code::Unknown,
            "{code}"
        );
    }
    assert!(trailers_status(&[]).is_none());
}

#[test]
fn only_a_private_host_is_replaced_in_the_request() {
    for endpoint in [
        "https://bigquerystorage.googleapis.com",
        // A location is served by its own host.
        "https://europe-west1-bigquerystorage.googleapis.com",
        "https://bigquerystorage.us-east4.rep.googleapis.com",
        // Not Google's, so it serves whatever it is asked for.
        "http://localhost:9060",
        "https://private.googleapis.com.example",
    ] {
        assert_eq!(destination(endpoint), Some((endpoint.to_owned(), None)));
    }
    for (endpoint, port, host) in [
        ("https://private.googleapis.com", "", "private.googleapis.com"),
        ("https://Restricted.googleapis.com.", "", "restricted.googleapis.com"),
        ("https://name.p.googleapis.com:8443", ":8443", "name.p.googleapis.com"),
    ] {
        let service = format!("https://bigquerystorage.googleapis.com{port}");
        assert_eq!(destination(endpoint), Some((service, Some(host.to_owned()))));
    }
}

/// A client that takes 127.0.0.1 for a private host, and `endpoint` for what its requests name.
fn private_client(endpoint: String) -> StorageClient {
    let host = Some("127.0.0.1".to_owned());
    StorageClient::connecting_to(host, endpoint, Credentials::anonymous(), "test").unwrap()
}

/// The connection goes to the private host, while the request still names the service.
#[test]
fn requests_to_a_private_host_name_the_service() {
    let runtime = new_runtime().unwrap();
    let mock = StorageMock::start(&runtime, MockPlan::default());
    let port = mock.endpoint().rsplit_once(':').unwrap().1;
    let authority = format!("bigquerystorage.googleapis.com:{port}");
    let mut client = private_client(format!("http://{authority}"));
    runtime.block_on(client.create_pending_stream(TABLE)).unwrap();
    assert_eq!(mock.authorities(), [authority]);
}

/// A proxy cannot carry cleartext gRPC, and would resolve the name of the service itself instead of
/// the private host's.
#[test]
fn plain_and_private_endpoints_bypass_proxies() {
    let test = "storage_api::tests::plain_and_private_endpoints_bypass_proxies";
    assert_bypasses_proxies(test, || {
        let runtime = new_runtime().unwrap();
        let mock = StorageMock::start(&runtime, MockPlan::default());
        let mut plain = client(mock.endpoint());
        runtime.block_on(plain.create_pending_stream(TABLE)).unwrap();
        // The mock does not speak TLS, so the call fails once it has connected.
        let port = mock.endpoint().rsplit_once(':').unwrap().1;
        let mut private = private_client(format!("https://bigquerystorage.googleapis.com:{port}"));
        runtime.block_on(private.create_pending_stream(TABLE)).unwrap_err();
    });
}
