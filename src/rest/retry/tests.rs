//! What is sent again and when, and what a failure tells.

use std::collections::HashSet;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::mpsc;
use std::time::Duration;

use adbc_core::CancelHandle as _;
use adbc_core::error::{Error, Status};
use reqwest::StatusCode;
use serde_json::{Value as JsonValue, json};

use super::{MAX_ATTEMPTS, RetryClass, RetryDelays, Schedule, Timing, retry_class};
use crate::cancellation::{OperationCancelHandle, UNCANCELLABLE};
use crate::error::error;
use crate::rest::rejection::service_error;
use crate::rest::request::{Body, Request};
use crate::test_support::UNREACHABLE_ENDPOINT;
use crate::test_support::cancellation::{job_client, operation_at};
use crate::test_support::http::{capture_requests, capture_requests_responding, error_body};

fn rejection(status: u16, body: &str) -> Error {
    service_error("", StatusCode::from_u16(status).unwrap(), body.as_bytes())
}

/// The error table decides which rejections pass, by HTTP status and reason together: a reason that
/// BigQuery documents for another status, or that this driver has never seen, says nothing. No
/// reason makes a 409 pass, since a dry run's is about what the job would write.
#[test]
fn a_rejection_is_classified_by_its_status_and_reason() {
    use RetryClass::{Final, RateLimited, Transient};

    for (status, reason, expected) in [
        (403, "rateLimitExceeded", RateLimited),
        (403, "jobRateLimitExceeded", RateLimited),
        (403, "quotaExceeded", RateLimited),
        (403, "accessDenied", Final),
        (403, "billingNotEnabled", Final),
        (403, "blocked", Final),
        (403, "responseTooLarge", Final),
        (403, "someFutureReason", Final),
        (400, "jobRateLimitExceeded", RateLimited),
        (400, "jobBackendError", Transient),
        (400, "jobInternalError", Transient),
        (400, "tableUnavailable", Transient),
        (400, "invalidQuery", Final),
        (400, "resourcesExceeded", Final),
        (400, "badRequest", Final),
        (400, "timeout", Final),
        (400, "rateLimitExceeded", Final),
        (400, "backendError", Final),
        (400, "someFutureReason", Final),
        (409, "duplicate", Final),
        (409, "rateLimitExceeded", Final),
        (409, "backendError", Final),
    ] {
        let failure = rejection(status, &error_body(reason, "refused").to_string());
        assert_eq!(retry_class(&failure), expected, "{status} {reason}: {failure:?}");
    }
    let cancelled = error("the statement was cancelled", Status::Cancelled);
    assert_eq!(retry_class(&cancelled), Final);
}

/// A job stopped by `bigquery.query.job_timeout` answers HTTP 499 `stopped`. It reads TIMEOUT,
/// not a cancel, and unlike other timeouts is not retried: a retry would hit the same deadline.
#[test]
fn a_stopped_job_timed_out_or_was_cancelled() {
    for (message, expected) in [
        (
            "Job execution was cancelled: Job timed out after 2 sec",
            Status::Timeout,
        ),
        (
            "Job execution was cancelled: User requested cancellation",
            Status::Cancelled,
        ),
    ] {
        let failure = rejection(499, &error_body("stopped", message).to_string());
        assert_eq!(failure.status, expected, "{message}");
        assert_eq!(retry_class(&failure), RetryClass::Final, "{message}");
    }
}

/// A body that is no Google error document (a proxy's HTML page, a document cut short, nothing)
/// is classified by its HTTP status alone, which its message names without quoting the body.
#[test]
fn a_bare_rejection_is_classified_by_its_status() {
    for (status, body, class, expected) in [
        (
            502,
            "<html><body>502 Bad Gateway: secret-upstream</body></html>",
            RetryClass::Transient,
            "Bad Gateway",
        ),
        (
            503,
            r#"{"error":{"code":503,"errors":[{"reason":"accessDenied","message":"secret-"#,
            RetryClass::Transient,
            "Service Unavailable",
        ),
        (500, "", RetryClass::Transient, "Internal Server Error"),
        (400, "", RetryClass::Final, "Bad Request"),
        (409, "not a Google API error", RetryClass::Final, "Conflict"),
        (
            429,
            "<html>secret-throttle</html>",
            RetryClass::RateLimited,
            "Too Many Requests",
        ),
        // A cut-short rate limit is no rate limit: only a reason could make a 403 retryable.
        (
            403,
            r#"{"error":{"code":403,"errors":[{"reason":"rateLimitExceeded","message":"secret-"#,
            RetryClass::Final,
            "Forbidden",
        ),
    ] {
        let failure = rejection(status, body);
        assert_eq!(retry_class(&failure), class, "{body}");
        assert_eq!(failure.message, format!("{expected} (HTTP {status})"));
        assert_eq!(failure.vendor_code, i32::from(status));
    }
}

/// `None` closes the connection once the request is read.
type Answer = Option<(u16, JsonValue)>;

/// A request that must not run twice is sent again only while every attempt certainly had no effect.
/// Whether one may have had an effect is remembered, whatever the attempts after it are answered.
#[test]
fn an_attempt_that_may_have_taken_effect_is_replayed_only_if_harmless() {
    let lost = || None;
    let unavailable = || Some((503, error_body("backendError", "later")));
    let timed_out = || Some((408, json!({})));
    let limited = || Some((429, error_body("rateLimitExceeded", "slow down")));
    let refused = || Some((400, error_body("jobInternalError", "try again")));
    let denied = || Some((403, error_body("accessDenied", "denied")));
    let exists = || Some((409, error_body("duplicate", "Already Exists")));
    let all = usize::try_from(MAX_ATTEMPTS).unwrap();
    let cases: [(bool, Vec<Answer>, Status, bool); 14] = [
        (false, vec![lost()], Status::IO, true),
        (false, vec![unavailable()], Status::IO, true),
        (false, vec![timed_out()], Status::Timeout, true),
        (false, vec![limited(), unavailable()], Status::IO, true),
        (false, vec![refused(), limited(), denied()], Status::Unauthorized, false),
        (false, vec![limited(); all], Status::IO, false),
        (false, vec![exists()], Status::AlreadyExists, false),
        (true, vec![lost(); all], Status::IO, true),
        (true, vec![timed_out(), denied()], Status::Unauthorized, true),
        (true, vec![lost(), denied()], Status::Unauthorized, true),
        (
            true,
            vec![unavailable(), limited(), exists()],
            Status::AlreadyExists,
            true,
        ),
        (true, vec![limited(); all], Status::IO, false),
        (true, vec![denied()], Status::Unauthorized, false),
        (true, vec![exists()], Status::AlreadyExists, false),
    ];
    for (replayable, answers, status, unsettled) in cases {
        let sent = answers.len();
        let what = format!("replayable={replayable}, {answers:?}");
        // One more request than expected would succeed.
        let mut answers = answers.into_iter();
        let (endpoint, server) = capture_requests_responding(sent + 1, move |_| match answers.next() {
            Some(answer) => answer,
            None => Some((200, json!({}))),
        });
        let (runtime, client) = job_client(&endpoint);
        let mut request = Request::post_json(&endpoint, "{}");
        request.replayable = replayable;
        let failure = runtime
            .block_on(client.call(&UNCANCELLABLE, &request, client.timing.service))
            .expect_err(&what);
        assert_eq!(server.stop().len(), sent, "{what}");
        assert_eq!(failure.error.status, status, "{what}");
        assert_eq!(failure.unsettled, unsettled, "{what}");
        assert_eq!(failure.replayed, sent > 1, "{what}");
    }
}

/// A connection that is never established sends nothing, so even a request that must not run twice
/// is tried again, each time with a body of its own, and in the end changed nothing.
#[test]
fn an_attempt_that_never_left_is_settled() {
    let (runtime, mut client) = job_client(UNREACHABLE_ENDPOINT);
    let opened = AtomicU32::new(0);
    let open = || {
        opened.fetch_add(1, Ordering::Relaxed);
        Ok(bytes::Bytes::from_static(b"{}").into())
    };
    let request = Request::post_media(UNREACHABLE_ENDPOINT, "text/csv", Body::Stream(&open));
    let pause = Duration::from_millis(20);
    client.timing.service = RetryDelays::uniform(Schedule::new(pause, pause, 1.0));
    let failure = runtime
        .block_on(client.call(&UNCANCELLABLE, &request, client.timing.service))
        .unwrap_err();
    assert_eq!(failure.error.status, Status::IO);
    assert!(failure.rejection.is_none() && !failure.unsettled && !failure.replayed);
    assert_eq!(opened.into_inner(), MAX_ATTEMPTS);
}

/// A body that cannot be opened is the caller's mistake: nothing is sent, then or later.
#[test]
fn an_unreadable_body_ends_the_request() {
    let (endpoint, server) = capture_requests(vec![(200, json!({}))]);
    let (runtime, client) = job_client(&endpoint);
    let opened = AtomicU32::new(0);
    let open = || {
        opened.fetch_add(1, Ordering::Relaxed);
        Err(error("no such file", Status::InvalidArguments))
    };
    let request = Request::post_media(&endpoint, "text/csv", Body::Stream(&open)).replayable();
    let failure = runtime
        .block_on(client.call(&UNCANCELLABLE, &request, client.timing.service))
        .unwrap_err();
    assert_eq!(failure.error.message, "no such file");
    assert!(!failure.unsettled);
    assert_eq!(opened.into_inner(), 1);
    assert!(server.stop().is_empty());
}

/// A deadline ends the attempts, not the one in flight, and the failure is the service's.
#[test]
fn no_attempt_starts_after_the_deadline() {
    let (endpoint, server) = capture_requests(vec![(503, error_body("backendError", "later")); 2]);
    let (runtime, client) = job_client(&endpoint);
    let request = Request::get(&endpoint).until(Some(tokio::time::Instant::now()));
    let failure = runtime
        .block_on(client.call(&UNCANCELLABLE, &request, client.timing.service))
        .unwrap_err();
    assert_eq!(server.stop().len(), 1);
    assert_eq!(failure.error.message, "backendError: later (HTTP 503)");
}

/// A cancel ends the wait for an answer at once, unless only the answer says what was started.
#[test]
fn a_cancel_ends_a_request_in_flight() {
    for run_to_answer in [false, true] {
        let (submitting, submitted) = mpsc::channel::<OperationCancelHandle>();
        let (returning, returned) = mpsc::channel::<()>();
        let (endpoint, server) = capture_requests_responding(1, move |_| {
            submitted.recv().unwrap().try_cancel().unwrap();
            if !run_to_answer {
                returned.recv().unwrap();
            }
            Some((200, json!({})))
        });
        let (runtime, client) = job_client(&endpoint);
        let (cancellation, operation) = operation_at(&runtime, &endpoint);
        submitting.send(OperationCancelHandle(cancellation)).unwrap();
        let mut request = Request::post_json(&endpoint, "{}");
        request.run_to_answer = run_to_answer;
        let answer = runtime.block_on(client.call(&operation, &request, client.timing.service));
        let _ = returning.send(());
        if run_to_answer {
            assert_eq!(answer.unwrap(), "{}");
        } else {
            let failure = answer.unwrap_err();
            assert_eq!(failure.error.status, Status::Cancelled);
            assert!(failure.unsettled);
        }
        server.served(1);
    }
}

/// The hour between the attempts would otherwise outlast the test, and no kind of request is sent
/// again once cancelled.
#[test]
fn a_cancel_ends_the_wait_between_attempts() {
    for run_to_answer in [false, true] {
        let (endpoint, server) = capture_requests(vec![(503, error_body("backendError", "later"))]);
        let (runtime, client) = job_client(&endpoint);
        let (cancellation, operation) = operation_at(&runtime, &endpoint);
        let hour = Duration::from_secs(3600);
        let mut request = Request::post_json(&endpoint, "{}").replayable();
        request.run_to_answer = run_to_answer;
        let sending = client.call(
            &operation,
            &request,
            RetryDelays::uniform(Schedule::new(hour, hour, 2.0)),
        );
        let cancelling = async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            OperationCancelHandle(cancellation).try_cancel().unwrap();
        };
        let both = async { tokio::join!(sending, cancelling) };
        let (answer, ()) = runtime
            .block_on(async { tokio::time::timeout(Duration::from_secs(30), both).await })
            .expect("a cancel must end the backoff");
        let failure = answer.unwrap_err();
        assert_eq!(failure.error.status, Status::Cancelled);
        assert!(failure.unsettled && failure.rejection.is_none());
        server.served(1);
    }
}

/// Pins the documented schedule numbers. Each maximum must be reached within the four retries,
/// or it bounds nothing, and the total window must stay bounded because the loops have an
/// attempt count but no deadline.
#[test]
fn retry_schedules_reach_their_maximum_and_end() {
    let retries = MAX_ATTEMPTS - 1;
    let timing = Timing::default();

    for (name, schedule, window) in [
        ("service transient", timing.service.transient, 5.25),
        ("service rate limited", timing.service.rate_limited, 21.0),
        ("prompt transient", timing.prompt.transient, 1.05),
        ("prompt rate limited", timing.prompt.rate_limited, 1.05),
        ("poll transient", timing.poll.transient, 1.5),
        ("poll rate limited", timing.poll.rate_limited, 21.0),
    ] {
        let maximum = schedule.maximum.as_secs_f64();
        let nominal = |retry: u32| {
            (schedule.initial.as_secs_f64() * schedule.scaling.powi(i32::try_from(retry).unwrap())).min(maximum)
        };
        let last = retries - 1;
        assert!(
            nominal(last) >= maximum,
            "the {name} schedule never reaches its {maximum} s ceiling in {retries} retries"
        );
        let total: f64 = (0..retries).map(nominal).sum();
        assert!(
            (total - window).abs() < 0.001,
            "the {name} schedule spends at most {total} s, not the documented {window} s"
        );
    }
}

/// Calls that one outage broke must not all be repeated at once, so each wait is drawn anew, below a
/// limit that doubles up to the maximum.
#[test]
fn retry_waits_are_spread_below_a_doubling_limit() {
    let schedule = Schedule::new(Duration::from_millis(250), Duration::from_secs(1), 2.0);
    for (failures, limit) in [(1, 250), (2, 500), (3, 1_000), (4, 1_000)] {
        let waits: HashSet<Duration> = (0..32).map(|_| schedule.delay(failures)).collect();
        let longest = waits.iter().max().unwrap();
        assert!(waits.len() > 1 && *longest <= Duration::from_millis(limit), "{waits:?}");
    }
}
