//! Tests for the shared wait: the backoff's growth and deadline, and the failure budget.

use std::sync::Arc;
use std::time::Duration;

use adbc_core::CancelHandle as _;
use adbc_core::error::Status;
use google_cloud_auth::credentials::{
    CacheableResource, Credentials, CredentialsProvider, EntityTag, anonymous,
};
use google_cloud_gax::error::CredentialsError;
use http::{Extensions, HeaderMap};
use serde_json::json;
use tokio::sync::Notify;
use tokio::time::Instant;

use super::{Delivery, PollBackoff};
use crate::cancellation::{Cancellation, Operation};
use crate::clients::ClientState;
use crate::rest::client::rest_client;
use crate::rest::request::Request;
use crate::rest::retry::{MAX_ATTEMPTS, RetryDelays};
use crate::runtime::SharedRuntime;
use crate::test_support::cancellation::operation;
use crate::test_support::errors::assert_failure;
use crate::test_support::http::{capture_requests, capture_requests_until_stopped, ok};

#[test]
fn an_expired_request_budget_sends_nothing() {
    let (runtime, _cancellation, operation, credentials) = fixture();
    let mut poller = test_poller(&operation, &credentials, "http://unused".to_owned());
    poller.backoff.deadline = Some(Instant::now());
    let attempts = std::cell::Cell::new(0);

    for delivery in [Delivery::Idempotent, Delivery::Once] {
        let failure = runtime
            .block_on(poller.request(delivery, &|| {
                attempts.set(attempts.get() + 1);
                Request::get("invalid-url", "test the deadline")
            }))
            .unwrap_err();
        assert_failure(&failure, Status::Timeout, &["pooling_timeout"]);
    }
    assert_eq!(attempts.get(), 0);
}

#[test]
fn request_retries_stop_when_the_deadline_expires_during_backoff() {
    use std::future::Future as _;
    use std::task::{Context, Waker};

    let (_driver_runtime, _cancellation, operation, credentials) = fixture();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    runtime.block_on(async {
        let mut poller = test_poller(&operation, &credentials, "http://unused".to_owned());
        // Tokio rounds sleep deadlines to milliseconds. Start between ticks so even zero
        // retry jitter yields a pending timer, then expire on the next tick.
        tokio::time::advance(Duration::from_micros(1)).await;
        let started = Instant::now();
        let budget = Duration::from_micros(999);
        poller.backoff.deadline = Some(started + budget);
        let attempts = std::cell::Cell::new(0);
        // An invalid URL fails synchronously as a retryable transport error, so the first
        // pending poll is the retry sleep. No sockets or wall-clock timing are involved.
        let factory = || {
            attempts.set(attempts.get() + 1);
            Request::get("invalid-url", "test the retry deadline")
        };
        let request = poller.request(Delivery::Idempotent, &factory);
        tokio::pin!(request);
        assert!(
            request
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert_eq!(attempts.get(), 1);

        tokio::time::advance(budget).await;
        let failure = request.await.unwrap_err();
        assert_eq!(failure.status, Status::Timeout);
        assert_eq!(attempts.get(), 1);
        assert_eq!(started.elapsed(), budget);
    });
}

/// A malformed `done` fails without a poll; an absent, null or false one polls until true.
#[test]
fn completion_flags_poll_until_done_and_malformed_ones_fail() {
    let (runtime, _cancellation, operation, credentials) = fixture();
    let (endpoint, captured) = capture_requests(vec![
        ok(json!({"done": null})),
        ok(json!({"done": false})),
        ok(json!({"done": true})),
    ]);
    let mut poller = test_poller(&operation, &credentials, endpoint.clone());
    let url = format!("{endpoint}/v1/operations/1");
    let mut wait = |latest| {
        runtime.block_on(poller.wait_until_done(&url, "poll the operation", latest, "unused"))
    };

    for done in [json!("true"), json!(0), json!([]), json!({})] {
        let failure = wait(json!({"done": done})).unwrap_err();
        assert_failure(&failure, Status::InvalidData, &["non-boolean done field"]);
    }
    assert_eq!(wait(json!({})).unwrap(), json!({"done": true}));
    assert_eq!(captured.join().unwrap().len(), 3);
}

#[test]
fn response_resource_names_cannot_change_the_request_path() {
    for name in [
        "",
        ".",
        "..",
        "/operations/1",
        "operations/",
        "operations//1",
        "projects/p/../operations/1",
        "projects/./operations/1",
        "operations/..",
    ] {
        let failure = super::resource_name(&json!({"name": name}), "operation").unwrap_err();
        assert_eq!(failure.status, Status::InvalidData, "{name:?}");
    }
    for name in [
        "operations/1",
        "projects/p/locations/r/operations/1",
        "operations/a.b",
    ] {
        assert_eq!(
            super::resource_name(&json!({"name": name}), "operation").unwrap(),
            name,
        );
    }
}

#[test]
fn the_poll_backoff_doubles_caps_and_stops_exactly_at_the_deadline() {
    let (_driver_runtime, _cancellation, operation, _) = fixture();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();

    runtime.block_on(async {
        let mut backoff = PollBackoff::new(Duration::from_millis(1), Duration::from_millis(4), 0);
        for expected in [2, 4, 4, 4] {
            let before = Instant::now();
            let delay = backoff.delay;
            assert!(backoff.pause(&operation, Duration::ZERO).await.unwrap());
            assert_eq!(before.elapsed(), delay);
            assert_eq!(backoff.delay, Duration::from_millis(expected));
        }
        assert!(!backoff.expired());

        let budget = Duration::from_millis(5);
        let mut backoff = PollBackoff {
            deadline: Some(Instant::now() + budget),
            ..PollBackoff::new(Duration::from_secs(10), Duration::from_secs(10), 0)
        };
        let before = Instant::now();
        assert!(
            !backoff
                .pause(&operation, Duration::from_secs(10))
                .await
                .unwrap()
        );
        assert_eq!(before.elapsed(), budget);
        assert!(backoff.expired());
        assert!(!backoff.pause(&operation, Duration::ZERO).await.unwrap());
        assert_eq!(before.elapsed(), budget);
    });
}

/// Transient poll failures end the wait only once they exhaust the attempt budget and outlast the
/// outage limit: the work goes on, and a failed wait would leave it running with nothing watching
/// it. Both sides of the budget are pinned.
#[test]
fn a_poll_outlasts_transient_failures_within_its_budget_and_outage_limit() {
    let attempts = usize::try_from(MAX_ATTEMPTS).unwrap();
    for (failures, outage, answered) in [
        (attempts - 1, Duration::ZERO, true),
        // The budget is a count of attempts, not of retries after the first.
        (attempts, Duration::ZERO, false),
        (attempts + 2, Duration::from_secs(60), true),
    ] {
        let (runtime, _cancellation, operation, credentials) = fixture();
        let unavailable = (
            500,
            json!({"error": {"message": "the service is unavailable"}}),
        );
        let mut responses = vec![unavailable; failures];
        responses.push(ok(json!({"done": true})));
        let (endpoint, server) = capture_requests_until_stopped(responses);
        let mut poller = test_poller(&operation, &credentials, endpoint.clone());
        poller.outage = outage;

        let polled =
            runtime.block_on(poller.poll(&format!("{endpoint}/v1/operations/1"), "poll it"));
        if answered {
            assert_eq!(polled.unwrap(), json!({"done": true}));
        } else {
            let failure = polled.unwrap_err();
            assert_failure(&failure, Status::IO, &["the service is unavailable"]);
        }
        assert_eq!(server.stop().len(), failures + usize::from(answered));
    }
}

/// A rate-limited poll uses the shared quota backoff, bounded by `pooling_timeout`.
///
/// Create the 20 ms budget inside the task so runtime startup cannot exhaust it before the first
/// request. The deadline is shorter than the quota delay cap, but jitter can allow multiple polls;
/// assert that a 429 was received and the deadline ended the wait, without fixing the poll count.
#[test]
fn a_rate_limited_poll_waits_the_quota_window_without_outliving_the_deadline() {
    let (runtime, _cancellation, operation, credentials) = fixture();
    let (endpoint, server) = capture_requests_until_stopped(
        (0..MAX_ATTEMPTS)
            .map(|_| (429, json!({"error": {"message": "slow down"}})))
            .collect(),
    );

    let (failure, waited) = runtime.block_on(async {
        let mut poller = test_poller(&operation, &credentials, endpoint.clone());
        poller.backoff.deadline = Some(Instant::now() + Duration::from_millis(20));
        let started = Instant::now();
        let failure = poller
            .poll(&format!("{endpoint}/v1/operations/1"), "poll it")
            .await
            .unwrap_err();
        (failure, started.elapsed())
    });
    let polls = server.stop();

    assert_eq!(failure.status, Status::Timeout);
    assert_eq!(
        failure.message,
        "the BigQuery test wait did not complete within the \
         adbc.bigquery.dataproc.pooling_timeout option's 0 s"
    );
    assert!(
        waited < Duration::from_secs(1),
        "the quota window was clamped to the deadline, not slept in full"
    );
    assert!(
        !polls.is_empty(),
        "the 429 that raises the wait to the quota window has to reach the poller"
    );
}

/// Credentials that hold every request in its token mint until the test releases them.
#[derive(Debug)]
struct HeldToken(Arc<Notify>);

impl CredentialsProvider for HeldToken {
    async fn headers(
        &self,
        _extensions: Extensions,
    ) -> Result<CacheableResource<HeaderMap>, CredentialsError> {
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

/// Nothing exists while a request mints its token, so a cancel stops even a submission there
/// instead of starting work after the caller cancelled. The token arrives late enough that a
/// request outliving the cancel would go on to send.
#[test]
fn a_cancel_during_the_token_mint_sends_nothing() {
    for delivery in [Delivery::Idempotent, Delivery::Deduplicated, Delivery::Once] {
        let (runtime, _cancellation, operation, _) = fixture();
        let token = Arc::new(Notify::new());
        let credentials = Credentials::from(HeldToken(token.clone()));
        let (endpoint, server) =
            capture_requests_until_stopped(vec![ok(json!({"name": "operations/1"}))]);
        let poller = test_poller(&operation, &credentials, endpoint.clone());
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

/// A cancel that finds a submission connecting waits for its answer, since a sent request may
/// have started work only that answer names. A connection that then cannot be established sent
/// nothing, so the cancel won: the caller sees `CANCELLED`, not the connect failure, and no
/// claim that the work may have started.
#[test]
fn a_cancel_during_a_connection_that_then_fails_reports_the_cancellation() {
    for delivery in [Delivery::Once, Delivery::Deduplicated] {
        let (runtime, cancellation, operation, credentials) = fixture();
        let (endpoint, connecting, release) = crate::test_support::http::stalled_tls_handshake();
        let poller = test_poller(&operation, &credentials, endpoint.clone());
        let url = format!("{endpoint}/v1/submit");
        let factory = || Request::post_json(&url, &b"{}"[..], "submit the work");
        let canceller = std::thread::spawn(move || {
            connecting.recv().unwrap();
            crate::cancellation::OperationCancelHandle(cancellation)
                .try_cancel()
                .unwrap();
            release.send(()).unwrap();
        });

        let failure = runtime
            .block_on(poller.request(delivery, &factory))
            .unwrap_err();
        canceller.join().unwrap();

        assert_eq!(failure.status, Status::Cancelled, "{}", failure.message);
        assert!(
            !failure.message.contains("may have started"),
            "{}",
            failure.message
        );
    }
}

/// A submission whose connections could not be established sent nothing, so it started nothing:
/// its error never says the work may have started, and even a submission that is never resent
/// after a failure that may have reached the service is resent after this one.
#[test]
fn an_unconnected_submission_started_nothing_and_is_resent() {
    let endpoint = crate::test_support::UNREACHABLE_ENDPOINT;
    for delivery in [Delivery::Once, Delivery::Deduplicated] {
        let (runtime, _cancellation, operation, credentials) = fixture();
        let mut poller = test_poller(&operation, &credentials, endpoint.to_owned());
        poller.resend_delays = RetryDelays::flat(Duration::from_millis(1));
        let url = format!("{endpoint}/v1/submit");
        let attempts = std::cell::Cell::new(0);
        let factory = || {
            attempts.set(attempts.get() + 1);
            Request::post_json(&url, &b"{}"[..], "submit the work")
        };

        let failure = runtime
            .block_on(poller.request(delivery, &factory))
            .unwrap_err();

        assert_eq!(failure.status, Status::IO, "{}", failure.message);
        assert!(
            !failure.message.contains("may have started"),
            "{}",
            failure.message
        );
        assert_eq!(attempts.get(), MAX_ATTEMPTS, "{}", failure.message);
    }
}

/// A runtime, an operation begun on it that is cancelled when the returned scope drops, and
/// anonymous credentials.
fn fixture() -> (SharedRuntime, Arc<Cancellation>, Operation, Credentials) {
    let runtime = crate::runtime::new_runtime().unwrap();
    let (cancellation, operation) = operation(&runtime, ClientState::for_test());
    (
        runtime,
        cancellation,
        operation,
        anonymous::Builder::new().build(),
    )
}

/// A poller whose backoff is short enough that a whole budget of failures costs milliseconds.
fn test_poller<'a>(
    operation: &'a Operation,
    credentials: &'a Credentials,
    endpoint: String,
) -> super::LroPoller<'a> {
    super::LroPoller::new(
        operation,
        credentials,
        rest_client("poll budget test").unwrap(),
        endpoint,
        "test wait",
        PollBackoff::new(Duration::from_millis(1), Duration::from_millis(1), 0),
    )
}

/// A finished operation's `google.rpc.Status` forwards its details after the code, as a generated
/// client does: keyed by type name, valued with the ProtoJSON the service sent.
#[test]
fn a_failed_operation_forwards_its_status_details() {
    for completed in [
        json!({"done": true}),
        json!({"done": true, "error": null, "response": {}}),
    ] {
        super::operation_failure(&completed, "operation", "no message").unwrap();
    }
    let error_info = json!({
        "@type": "type.googleapis.com/google.rpc.ErrorInfo",
        "reason": "QUOTA_EXCEEDED",
        "domain": "dataproc.googleapis.com",
    });
    let completed = json!({
        "done": true,
        "error": {
            "code": 8,
            "message": "Insufficient CPUS quota",
            "details": [error_info, {"reason": "untyped, so skipped"}],
        },
    });
    let failure = super::operation_failure(&completed, "the Dataproc batch failed", "no message")
        .unwrap_err();
    assert_eq!(failure.status, Status::IO);
    let details = failure.details.expect("the code and the typed detail");
    assert_eq!(details.len(), 2, "{details:?}");
    assert_eq!(details[0].0, "bigquery.error.rpc_code");
    assert_eq!(details[1].0, "google.rpc.ErrorInfo");
    let forwarded: serde_json::Value = serde_json::from_slice(&details[1].1).unwrap();
    assert_eq!(forwarded, error_info);

    // A status without details records only the code.
    let bare = super::operation_failure(
        &json!({"done": true, "error": {"code": 5, "message": "gone"}}),
        "the Dataproc batch failed",
        "no message",
    )
    .unwrap_err();
    assert_eq!(
        bare.details,
        Some(vec![("bigquery.error.rpc_code".to_owned(), b"5".to_vec())])
    );
}
