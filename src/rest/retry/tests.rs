//! The retry classification and the schedules, pinned against the tables they depend on.

use std::collections::HashSet;
use std::time::Duration;

use adbc_core::error::Status;

use super::{MAX_ATTEMPTS, RATE_LIMIT_REASONS, RetryClass, Schedule, Timing, retry_class};

/// 403 pacing depends on [`RATE_LIMIT_REASONS`] agreeing with `service_status` in `crate::error`,
/// which sets the status [`retry_class`] checks first. Every rate-limit reason must refine to a
/// retryable status and classify as `RateLimited`; every other documented 403 reason is final.
#[test]
fn only_rate_limit_reasons_make_a_403_retryable() {
    let forbidden = reqwest::StatusCode::FORBIDDEN;
    for reason in [
        "rateLimitExceeded",
        "jobRateLimitExceeded",
        "quotaExceeded",
        "accessDenied",
        "billingNotEnabled",
        "blocked",
        "responseTooLarge",
        "someFutureReason",
    ] {
        let status = crate::error::service_status(forbidden, Some(reason));
        let expected = if RATE_LIMIT_REASONS.contains(&reason) {
            RetryClass::RateLimited
        } else {
            RetryClass::Final
        };
        assert_eq!(
            retry_class(Some(forbidden), Some(reason), status),
            expected,
            "{reason} reported as {status:?}"
        );
    }
}

/// Only the four retryable 400 reasons in the error table are retried; any other 400 is final.
/// `jobRateLimitExceeded` takes the rate-limit schedule, the three backend failures the transient
/// one.
#[test]
fn only_four_reasons_make_a_400_retryable() {
    let bad_request = reqwest::StatusCode::BAD_REQUEST;
    for (reason, expected) in [
        ("jobRateLimitExceeded", RetryClass::RateLimited),
        ("jobBackendError", RetryClass::Transient),
        ("jobInternalError", RetryClass::Transient),
        ("tableUnavailable", RetryClass::Transient),
        ("invalidQuery", RetryClass::Final),
        ("resourcesExceeded", RetryClass::Final),
        ("badRequest", RetryClass::Final),
        ("timeout", RetryClass::Final),
        // A reason BigQuery documents for another code may not reclassify this one, and neither
        // may a reason this driver has never seen.
        ("rateLimitExceeded", RetryClass::Final),
        ("backendError", RetryClass::Final),
        ("someFutureReason", RetryClass::Final),
    ] {
        let status = crate::error::service_status(bad_request, Some(reason));
        assert_eq!(
            retry_class(Some(bad_request), Some(reason), status),
            expected,
            "{reason} reported as {status:?}"
        );
    }
    // A 400 with no structured reason at all stays the malformed request its code claims.
    let status = crate::error::service_status(bad_request, None);
    assert_eq!(status, Status::InvalidArguments);
    assert_eq!(retry_class(Some(bad_request), None, status), RetryClass::Final);
}

/// A job stopped by `bigquery.query.job_timeout` answers HTTP 499 `stopped`. It reads TIMEOUT,
/// not a cancel, and unlike other timeouts is not retried: a retry would hit the same deadline.
#[test]
fn a_stopped_job_timed_out_or_was_cancelled() {
    let stopped = reqwest::StatusCode::from_u16(499).unwrap();
    let body = |message: &str| {
        bytes::Bytes::from(format!(
            r#"{{"error":{{"errors":[{{"reason":"stopped","message":"{message}"}}]}}}}"#
        ))
    };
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
        let (class, failure) =
            super::classify(Ok((stopped, body(message))), "BigQuery rejected the query").unwrap_err();
        assert_eq!(failure.status, expected, "{message}");
        assert_eq!(class, RetryClass::Final, "{message}");
    }
}

/// `RestClient::retrying` has no cancellation arm of its own: it relies on a cancelled attempt
/// classifying as final, with the failure as raised.
#[test]
fn a_cancelled_attempt_is_final_and_keeps_its_failure() {
    assert_eq!(retry_class(None, None, Status::Cancelled), RetryClass::Final);
    let cancelled = crate::error::error("the statement was cancelled", Status::Cancelled);
    let (class, failure) = super::classify(Err(cancelled), "BigQuery rejected the job").unwrap_err();
    assert_eq!(class, RetryClass::Final);
    assert_eq!(failure.status, Status::Cancelled);
    assert_eq!(failure.message, "the statement was cancelled");
}

/// Only a 400 or 403 is refined by its reason, so no body can make a 409 retryable. A dry run
/// depends on this: its 409 is about what the job would write, and repeats on every attempt.
#[test]
fn a_conflict_is_final_whatever_its_body_says() {
    for body in [
        r#"{"error":{"errors":[{"reason":"duplicate","message":"Already Exists"}]}}"#,
        r#"{"error":{"errors":[{"reason":"rateLimitExceeded","message":"slow down"}]}}"#,
        r#"{"error":{"errors":[{"reason":"backendError","message":"later"}]}}"#,
        r#"{"error":{"message":"no entries"}}"#,
        "not a Google API error",
        "",
    ] {
        let answer = Ok((reqwest::StatusCode::CONFLICT, bytes::Bytes::from(body)));
        let (class, failure) = super::classify(answer, "BigQuery rejected the job").unwrap_err();
        assert_eq!(class, RetryClass::Final, "{body}");
        assert_eq!(failure.status, Status::AlreadyExists, "{body}");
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
        let answer = Ok((reqwest::StatusCode::from_u16(status).unwrap(), bytes::Bytes::from(body)));
        let (actual, failure) = super::classify(answer, "failed to read it").unwrap_err();
        assert_eq!(actual, class, "{body}");
        assert_eq!(
            failure.message,
            format!("failed to read it: {expected} (HTTP {status})")
        );
        assert_eq!(failure.vendor_code, i32::from(status));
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
