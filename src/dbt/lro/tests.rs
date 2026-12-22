use std::sync::Arc;
use std::time::Duration;

use adbc_core::CancelHandle as _;
use adbc_core::error::Status;
use google_cloud_auth::credentials::{CacheableResource, Credentials, CredentialsProvider, EntityTag};
use google_cloud_gax::error::CredentialsError;
use http::{Extensions, HeaderMap};
use serde_json::{Value as JsonValue, json};
use tokio::sync::Notify;
use tokio::time::Instant;

use super::{LroPoller, PollBackoff, operation_failure, resource_name};
use crate::cancellation::{Cancellation, Operation, OperationCancelHandle};
use crate::clients::ClientState;
use crate::rest::client::RestClient;
use crate::rest::request::Request;
use crate::rest::retry::MAX_ATTEMPTS;
use crate::runtime::SharedRuntime;
use crate::test_support::UNREACHABLE_ENDPOINT;
use crate::test_support::cancellation::operation;
use crate::test_support::errors::{assert_failure, assert_message_omits};
use crate::test_support::http::{capture_requests, error_body, ok};

/// A runtime, an operation begun on it that is cancelled when the returned scope drops, and an
/// anonymous client.
fn fixture() -> (SharedRuntime, Arc<Cancellation>, Operation, RestClient) {
    let runtime = crate::runtime::new_runtime().unwrap();
    let (cancellation, operation) = operation(&runtime, ClientState::for_test());
    (
        runtime,
        cancellation,
        operation,
        RestClient::for_test(UNREACHABLE_ENDPOINT),
    )
}

/// A poller whose delays are short enough that a whole budget of failures costs milliseconds.
fn test_poller<'a>(operation: &'a Operation, client: &'a RestClient, endpoint: &str) -> LroPoller<'a> {
    LroPoller {
        operation,
        client,
        endpoint: endpoint.to_owned(),
        backoff: PollBackoff::new(Duration::from_millis(1), Duration::from_millis(1), 0),
        what: "test wait",
        name: None,
    }
}

/// A submission, whose answer alone names the work it starts.
fn submission(url: &str, replayable: bool) -> Request<'_> {
    let request = Request::post_json(url, &b"{}"[..]).run_to_answer();
    if replayable { request.replayable() } else { request }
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
            assert!(backoff.pause(&operation).await.unwrap());
            assert_eq!(before.elapsed(), Duration::from_millis(expected));
        }

        // A nap ends at the deadline.
        let mut backoff = PollBackoff::new(Duration::from_secs(10), Duration::from_secs(10), 5);
        let before = Instant::now();
        assert!(!backoff.pause(&operation).await.unwrap());
        assert!(!backoff.pause(&operation).await.unwrap());
        assert_eq!(before.elapsed(), Duration::from_secs(5));
    });
    // Some clocks cannot represent the deadline and others can, but it never passes.
    assert!(!PollBackoff::new(Duration::ZERO, Duration::ZERO, i64::MAX).expired());
}

#[test]
fn nothing_is_sent_after_the_deadline() {
    let (runtime, _cancellation, operation, client) = fixture();
    let (endpoint, server) = capture_requests(vec![ok(json!({}))]);
    let mut poller = test_poller(&operation, &client, &endpoint);
    poller.backoff.deadline = Some(Instant::now());
    let failure = runtime
        .block_on(poller.request(Request::get(&endpoint), "test the deadline"))
        .unwrap_err();
    assert_failure(&failure, Status::Timeout, &["pooling_timeout"]);
    assert!(server.stop().is_empty());
}

/// A malformed `done` fails without a poll; an absent, null or false one polls until true.
#[test]
fn a_poll_ends_at_a_true_or_malformed_done_flag() {
    let (runtime, _cancellation, operation, client) = fixture();
    let (endpoint, captured) = capture_requests(vec![
        ok(json!({"done": null})),
        ok(json!({"done": false})),
        ok(json!({"done": true})),
    ]);
    let mut poller = test_poller(&operation, &client, &endpoint);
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
        let (runtime, _cancellation, operation, mut client) = fixture();
        client.timing.outage = outage;
        let mut responses = vec![unavailable(504); failures];
        responses.push(ok(json!({"done": true})));
        let (endpoint, server) = capture_requests(responses);
        let mut poller = test_poller(&operation, &client, &endpoint);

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

/// Valid JSON to the mock, which serializes it, but nested past the decoder's limit, like an answer
/// that was cut short.
fn unreadable() -> (u16, JsonValue) {
    ok((0..200).fold(json!(0), |value, _| json!([value])))
}

/// An unreadable answer says nothing about the work: a poll is repeated, and so is a submission that
/// may be, but what the first one started is not undone by the refusal of the second.
#[test]
fn an_unreadable_answer_settles_nothing() {
    let (runtime, _cancellation, operation, mut client) = fixture();
    client.timing.outage = Duration::from_secs(60);
    let (endpoint, server) = capture_requests(vec![unreadable(), ok(json!({"done": true}))]);
    let polled = runtime.block_on(test_poller(&operation, &client, &endpoint).poll(&endpoint, "poll it"));
    assert_eq!(polled.unwrap(), json!({"done": true}));
    server.served(2);

    let denied = || (403, error_body("accessDenied", "denied"));
    for (replayable, status, sends) in [(true, Status::Unauthorized, 2), (false, Status::InvalidData, 1)] {
        let (endpoint, server) = capture_requests(vec![unreadable(), denied()]);
        let poller = test_poller(&operation, &client, &endpoint);
        let failure = runtime
            .block_on(poller.request(submission(&endpoint, replayable), "submit the work"))
            .unwrap_err();
        assert_failure(&failure, status, &["may have started"]);
        assert_eq!(server.stop().len(), sends);
    }
}

/// The poll count depends on jitter, so only the deadline's hold on the quota delay is checked.
#[test]
fn a_rate_limited_poll_does_not_outlive_the_deadline() {
    let (runtime, _cancellation, operation, mut client) = fixture();
    client.timing.outage = Duration::from_secs(60);
    let slow_down = (429, error_body("rateLimitExceeded", "slow down"));
    let (endpoint, server) = capture_requests(vec![slow_down; MAX_ATTEMPTS as usize]);
    let url = format!("{endpoint}/v1/operations/1");

    let (failure, waited) = runtime.block_on(async {
        let mut poller = test_poller(&operation, &client, &endpoint);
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
        let (runtime, _cancellation, operation, client) = fixture();
        let count = responses.len();
        responses.resize(count + MAX_ATTEMPTS as usize, denied());
        let (endpoint, server) = capture_requests(responses);
        let poller = test_poller(&operation, &client, &endpoint);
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
    for (replayable, run_to_answer) in [(true, false), (true, true), (false, true)] {
        let (runtime, _cancellation, operation, _) = fixture();
        let token = Arc::new(Notify::new());
        let client = RestClient::for_test_with(Credentials::from(HeldToken(token.clone())), UNREACHABLE_ENDPOINT);
        let (endpoint, server) = capture_requests(vec![ok(json!({"name": "operations/1"}))]);
        let poller = test_poller(&operation, &client, &endpoint);
        let url = format!("{endpoint}/v1/submit");
        let mut request = submission(&url, replayable);
        request.run_to_answer = run_to_answer;

        let answer = runtime.block_on(async {
            let cancel = async {
                tokio::time::sleep(Duration::from_millis(50)).await;
                operation.finish();
                tokio::time::sleep(Duration::from_millis(50)).await;
                token.notify_one();
            };
            tokio::join!(poller.request(request, "submit the work"), cancel).0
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
    for replayable in [false, true] {
        let (runtime, cancellation, operation, client) = fixture();
        let (endpoint, connecting, release) = crate::test_support::http::stalled_tls_handshake();
        let poller = test_poller(&operation, &client, &endpoint);
        let url = format!("{endpoint}/v1/submit");
        let canceller = std::thread::spawn(move || {
            connecting.recv().unwrap();
            OperationCancelHandle(cancellation).try_cancel().unwrap();
            release.send(()).unwrap();
        });

        let failure = runtime
            .block_on(poller.request(submission(&url, replayable), "submit the work"))
            .unwrap_err();
        canceller.join().unwrap();

        assert_eq!(failure.status, Status::Cancelled, "{}", failure.message);
        assert_message_omits(&failure, &["may have started"]);
    }
}

/// A failed submission may have started work only if it was sent, and one the service cannot
/// deduplicate is then not sent again.
#[test]
fn a_submission_that_was_sent_may_have_started() {
    for (replayable, reachable, sends) in [(true, true, MAX_ATTEMPTS as usize), (false, true, 1), (false, false, 0)] {
        let (runtime, _cancellation, operation, client) = fixture();
        let (endpoint, server) = capture_requests(vec![unavailable(503); MAX_ATTEMPTS as usize]);
        let endpoint = if reachable { &endpoint } else { UNREACHABLE_ENDPOINT };
        let poller = test_poller(&operation, &client, endpoint);
        let url = format!("{endpoint}/v1/submit");

        let failure = runtime
            .block_on(poller.request(submission(&url, replayable), "submit the work"))
            .unwrap_err();

        assert_failure(&failure, Status::IO, &["failed to submit the work: "]);
        assert_eq!(
            failure.message.contains("may have started"),
            reachable,
            "{}",
            failure.message
        );
        assert_eq!(server.stop().len(), sends, "{}", failure.message);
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
