use std::cell::Cell;
use std::sync::Arc;
use std::time::Duration;

use adbc_core::CancelHandle as _;
use adbc_core::error::Status;
use google_cloud_auth::credentials::{CacheableResource, Credentials, CredentialsProvider, EntityTag, anonymous};
use google_cloud_gax::error::CredentialsError;
use http::{Extensions, HeaderMap};
use serde_json::{Value as JsonValue, json};
use tokio::sync::Notify;
use tokio::time::Instant;

use super::{Delivery, LroPoller, PollBackoff, operation_failure, resource_name};
use crate::cancellation::{Cancellation, Operation, OperationCancelHandle};
use crate::clients::ClientState;
use crate::rest::client::rest_client;
use crate::rest::request::Request;
use crate::rest::retry::{MAX_ATTEMPTS, Timing};
use crate::runtime::SharedRuntime;
use crate::test_support::cancellation::operation;
use crate::test_support::errors::{assert_failure, assert_message_omits};
use crate::test_support::http::{capture_requests, capture_requests_until_stopped, error_body, ok};
use crate::test_support::{UNREACHABLE_ENDPOINT, short_timing};

/// A runtime, an operation begun on it that is cancelled when the returned scope drops, and
/// anonymous credentials.
fn fixture() -> (SharedRuntime, Arc<Cancellation>, Operation, Credentials) {
    let runtime = crate::runtime::new_runtime().unwrap();
    let (cancellation, operation) = operation(&runtime, ClientState::for_test());
    (runtime, cancellation, operation, anonymous::Builder::new().build())
}

/// A poller whose delays are short enough that a whole budget of failures costs milliseconds.
fn test_poller<'a>(operation: &'a Operation, credentials: &'a Credentials, endpoint: &str) -> LroPoller<'a> {
    LroPoller::new(
        operation,
        credentials,
        rest_client("poll budget test").unwrap(),
        endpoint.to_owned(),
        "test wait",
        PollBackoff::new(Duration::from_millis(1), Duration::from_millis(1), 0),
        short_timing(),
    )
}

/// A runtime whose clock only the test advances.
fn paused_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap()
}

fn unavailable(status: u16) -> (u16, JsonValue) {
    (status, error_body("backendError", "unavailable"))
}

#[test]
fn the_poll_backoff_doubles_up_to_the_deadline() {
    let (_driver_runtime, _cancellation, operation, _) = fixture();
    paused_runtime().block_on(async {
        let mut backoff = PollBackoff::new(Duration::from_millis(1), Duration::from_millis(4), 0);
        for expected in [1, 2, 4, 4] {
            let before = Instant::now();
            assert!(backoff.pause(&operation, Duration::ZERO).await.unwrap());
            assert_eq!(before.elapsed(), Duration::from_millis(expected));
        }

        // A quota delay does not extend the deadline.
        let mut backoff = PollBackoff::new(Duration::from_secs(10), Duration::from_secs(10), 5);
        let before = Instant::now();
        assert!(!backoff.pause(&operation, Duration::from_secs(60)).await.unwrap());
        assert!(!backoff.pause(&operation, Duration::ZERO).await.unwrap());
        assert_eq!(before.elapsed(), Duration::from_secs(5));
    });
    // A deadline the clock cannot represent is none.
    let unbounded = PollBackoff::new(Duration::ZERO, Duration::ZERO, i64::MAX);
    assert_eq!(unbounded.deadline, None);
}

#[test]
fn resends_stop_at_the_deadline() {
    use std::future::Future as _;
    use std::task::{Context, Waker};

    let (_driver_runtime, _cancellation, operation, credentials) = fixture();
    paused_runtime().block_on(async {
        let mut poller = test_poller(&operation, &credentials, UNREACHABLE_ENDPOINT);
        poller.timing = Timing::default();
        // Tokio rounds sleep deadlines to milliseconds. Start between ticks so even zero
        // retry jitter yields a pending timer, then expire on the next tick.
        tokio::time::advance(Duration::from_micros(1)).await;
        let started = Instant::now();
        let budget = Duration::from_micros(999);
        poller.backoff.deadline = Some(started + budget);
        let attempts = Cell::new(0);
        // An invalid URL fails synchronously as a retryable transport error, so the first
        // pending poll is the retry sleep. No sockets or wall-clock timing are involved.
        let factory = || {
            attempts.set(attempts.get() + 1);
            Request::get("invalid-url", "test the retry deadline")
        };
        let request = poller.request(Delivery::Idempotent, &factory);
        tokio::pin!(request);
        let mut context = Context::from_waker(Waker::noop());
        assert!(request.as_mut().poll(&mut context).is_pending());
        assert_eq!(attempts.get(), 1);

        tokio::time::advance(budget).await;
        let failure = request.await.unwrap_err();
        assert_failure(&failure, Status::Timeout, &["pooling_timeout"]);
        assert_eq!(attempts.get(), 1);
        assert_eq!(started.elapsed(), budget);
    });
}

/// A malformed `done` fails without a poll; an absent, null or false one polls until true.
#[test]
fn a_poll_ends_at_a_true_or_malformed_done_flag() {
    let (runtime, _cancellation, operation, credentials) = fixture();
    let (endpoint, captured) = capture_requests(vec![
        ok(json!({"done": null})),
        ok(json!({"done": false})),
        ok(json!({"done": true})),
    ]);
    let mut poller = test_poller(&operation, &credentials, &endpoint);
    let url = format!("{endpoint}/v1/operations/1");
    let mut wait = |latest| runtime.block_on(poller.wait_until_done(&url, "poll it", latest, "unused"));

    for done in [json!("true"), json!(0), json!({})] {
        let failure = wait(json!({"done": done})).unwrap_err();
        assert_failure(&failure, Status::InvalidData, &["non-boolean done field"]);
    }
    assert_eq!(wait(json!({})).unwrap(), json!({"done": true}));
    captured.served(3);
}

/// Transient poll failures end the wait only once they exhaust the attempt budget and outlast the
/// outage limit, since the work goes on with nothing watching it. A gateway timeout is such a
/// failure and not an expired deadline, so it never cancels the work.
#[test]
fn a_wait_outlasts_gateway_timeouts() {
    let attempts = MAX_ATTEMPTS as usize;
    for (failures, outage, answered) in [
        (attempts - 1, Duration::ZERO, true),
        (attempts, Duration::ZERO, false),
        (attempts + 2, Duration::from_secs(60), true),
    ] {
        let (runtime, _cancellation, operation, credentials) = fixture();
        let mut responses = vec![unavailable(504); failures];
        responses.push(ok(json!({"done": true})));
        let (endpoint, server) = capture_requests_until_stopped(responses);
        let mut poller = test_poller(&operation, &credentials, &endpoint);
        poller.timing.outage = outage;

        let url = format!("{endpoint}/v1/operations/1");
        let waited = runtime.block_on(poller.wait_until_done(&url, "poll it", json!({}), &url));
        if answered {
            assert_eq!(waited.unwrap(), json!({"done": true}));
        } else {
            assert_failure(&waited.unwrap_err(), Status::Timeout, &["unavailable"]);
        }
        let requests = server.stop();
        assert_eq!(requests.len(), failures + usize::from(answered));
        assert!(requests.iter().all(|request| request.line.starts_with("GET ")));
    }
}

/// The poll count depends on jitter, so only the deadline's hold on the quota delay is checked.
#[test]
fn a_rate_limited_poll_does_not_outlive_the_deadline() {
    let (runtime, _cancellation, operation, credentials) = fixture();
    let slow_down = (429, error_body("rateLimitExceeded", "slow down"));
    let (endpoint, server) = capture_requests_until_stopped(vec![slow_down; MAX_ATTEMPTS as usize]);
    let url = format!("{endpoint}/v1/operations/1");

    let (failure, waited) = runtime.block_on(async {
        let mut poller = test_poller(&operation, &credentials, &endpoint);
        let started = Instant::now();
        poller.backoff.deadline = Some(started + Duration::from_millis(20));
        let failure = poller.poll(&url, "poll it").await.unwrap_err();
        (failure, started.elapsed())
    });

    assert_failure(&failure, Status::Timeout, &["test wait", "pooling_timeout"]);
    assert!(waited < Duration::from_secs(1), "{waited:?}");
    assert!(!server.stop().is_empty());
}

/// The caller's failure keeps its status whatever the cancel does. A refusal is final; a transient
/// failure leaves work to stop, so it is resent. The mock would refuse every further cancel, so one
/// sent too often shows.
#[test]
fn a_remote_cancel_says_what_became_of_the_work() {
    let denied = || (403, error_body("accessDenied", "denied"));
    for (mut responses, expected) in [
        (vec![ok(json!({}))], "was asked to stop"),
        (vec![unavailable(503), ok(json!({}))], "was asked to stop"),
        (vec![denied()], "may keep running"),
    ] {
        let (runtime, _cancellation, operation, credentials) = fixture();
        let count = responses.len();
        responses.resize(count + MAX_ATTEMPTS as usize, denied());
        let (endpoint, server) = capture_requests_until_stopped(responses);
        let poller = test_poller(&operation, &credentials, &endpoint);
        let url = format!("{endpoint}/v1/operations/1:cancel");

        let failure = runtime.block_on(poller.cancel(&url, poller.timeout()));

        assert_eq!(server.stop().len(), count, "the cancel was sent again");
        assert_failure(&failure, Status::Timeout, &["test wait", expected]);
    }
}

/// Credentials that hold every request in its token mint until the test releases them.
#[derive(Debug)]
struct HeldToken(Arc<Notify>);

impl CredentialsProvider for HeldToken {
    async fn headers(&self, _extensions: Extensions) -> Result<CacheableResource<HeaderMap>, CredentialsError> {
        self.0.notified().await;
        Ok(CacheableResource::New {
            entity_tag: EntityTag::default(),
            data: HeaderMap::new(),
        })
    }

    async fn universe_domain(&self) -> Option<String> {
        None
    }
}

/// Nothing exists while a request mints its token, so a cancel stops even a submission there. The
/// token arrives late enough that a request outliving the cancel would go on to send.
#[test]
fn a_cancel_during_the_token_mint_sends_nothing() {
    for delivery in [Delivery::Idempotent, Delivery::Deduplicated, Delivery::Once] {
        let (runtime, _cancellation, operation, _) = fixture();
        let token = Arc::new(Notify::new());
        let credentials = Credentials::from(HeldToken(token.clone()));
        let (endpoint, server) = capture_requests_until_stopped(vec![ok(json!({"name": "operations/1"}))]);
        let poller = test_poller(&operation, &credentials, &endpoint);
        let url = format!("{endpoint}/v1/submit");
        let factory = || Request::post_json(&url, &b"{}"[..], "submit the work");

        let answer = runtime.block_on(async {
            let cancel = async {
                tokio::time::sleep(Duration::from_millis(50)).await;
                operation.finish();
                tokio::time::sleep(Duration::from_millis(50)).await;
                token.notify_one();
            };
            tokio::join!(poller.request(delivery, &factory), cancel).0
        });

        assert_eq!(answer.unwrap_err().status, Status::Cancelled);
        assert!(server.stop().is_empty());
    }
}

/// A cancel that finds a submission connecting waits for its answer, since a sent request may have
/// started work only that answer names. A connection that then cannot be established sent nothing,
/// so the caller sees the cancellation.
#[test]
fn a_cancel_outranks_a_failed_connection() {
    for delivery in [Delivery::Once, Delivery::Deduplicated] {
        let (runtime, cancellation, operation, credentials) = fixture();
        let (endpoint, connecting, release) = crate::test_support::http::stalled_tls_handshake();
        let poller = test_poller(&operation, &credentials, &endpoint);
        let url = format!("{endpoint}/v1/submit");
        let factory = || Request::post_json(&url, &b"{}"[..], "submit the work");
        let canceller = std::thread::spawn(move || {
            connecting.recv().unwrap();
            OperationCancelHandle(cancellation).try_cancel().unwrap();
            release.send(()).unwrap();
        });

        let failure = runtime.block_on(poller.request(delivery, &factory)).unwrap_err();
        canceller.join().unwrap();

        assert_eq!(failure.status, Status::Cancelled, "{}", failure.message);
        assert_message_omits(&failure, &["may have started"]);
    }
}

/// A failed submission may have started work only if it was sent, and one the service cannot
/// deduplicate is resent only if it was not.
#[test]
fn a_submission_that_was_sent_may_have_started() {
    for (delivery, sent, attempts) in [
        (Delivery::Deduplicated, true, MAX_ATTEMPTS),
        (Delivery::Once, true, 1),
        (Delivery::Deduplicated, false, MAX_ATTEMPTS),
        (Delivery::Once, false, MAX_ATTEMPTS),
    ] {
        let (runtime, _cancellation, operation, credentials) = fixture();
        let (reachable, server) = capture_requests_until_stopped(vec![unavailable(503); MAX_ATTEMPTS as usize]);
        let endpoint = if sent { &reachable } else { UNREACHABLE_ENDPOINT };
        let poller = test_poller(&operation, &credentials, endpoint);
        let url = format!("{endpoint}/v1/submit");
        let sends = Cell::new(0);
        let factory = || {
            sends.set(sends.get() + 1);
            Request::post_json(&url, &b"{}"[..], "submit the work")
        };

        let failure = runtime.block_on(poller.request(delivery, &factory)).unwrap_err();

        assert_eq!(failure.status, Status::IO, "{}", failure.message);
        assert_eq!(
            failure.message.contains("may have started"),
            sent,
            "{}",
            failure.message
        );
        assert_eq!(sends.get(), attempts, "{}", failure.message);
        server.stop();
    }
}

#[test]
fn a_returned_name_cannot_change_the_request_path() {
    for name in [
        "",
        "..",
        "/operations/1",
        "operations/",
        "operations//1",
        "projects/p/../operations/1",
        "projects/./operations/1",
    ] {
        let failure = resource_name(&json!({"name": name}), "operation").unwrap_err();
        assert_eq!(failure.status, Status::InvalidData, "{name:?}");
    }
    for name in ["operations/1", "projects/p/locations/r/operations/a.b"] {
        assert_eq!(resource_name(&json!({"name": name}), "operation").unwrap(), name);
    }
}

/// A finished operation's `google.rpc.Status` forwards its code, then its details: keyed by type
/// name, valued with the ProtoJSON the service sent.
#[test]
fn a_failed_operation_forwards_its_status_details() {
    for completed in [json!({}), json!({"error": null, "response": {}})] {
        operation_failure(&completed, "operation", "no message").unwrap();
    }
    let error_info = json!({"@type": "type.googleapis.com/google.rpc.ErrorInfo", "reason": "QUOTA_EXCEEDED"});
    let completed = json!({"error": {
        "code": 8,
        "message": "Insufficient CPUS quota",
        "details": [error_info, {"reason": "untyped, so skipped"}],
    }});
    let failure = operation_failure(&completed, "operation", "no message").unwrap_err();
    assert_failure(&failure, Status::IO, &["Insufficient CPUS quota"]);
    let details = failure.details.unwrap();
    assert_eq!(details.len(), 2, "{details:?}");
    assert_eq!(details[0], ("bigquery.error.rpc_code".to_owned(), b"8".to_vec()));
    assert_eq!(details[1].0, "google.rpc.ErrorInfo");
    let forwarded: JsonValue = serde_json::from_slice(&details[1].1).unwrap();
    assert_eq!(forwarded, error_info);
}
