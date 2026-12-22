//! Failure classification and backoff for directly issued REST requests.

use std::time::Duration;

use adbc_core::error::{Error, Result, Status};
use bytes::Bytes;
use google_cloud_gax::backoff_policy::BackoffPolicy;
use google_cloud_gax::exponential_backoff::ExponentialBackoffBuilder;
use google_cloud_gax::retry_state::RetryState;

use crate::rest::rejection::service_failure;

#[cfg(test)]
mod tests;

/// Maximum consecutive attempts, including the first. Exhaustion reports the last failure.
/// Request timeouts and backoff bound each attempt; the loop has no separate deadline.
pub(crate) const MAX_ATTEMPTS: u32 = 5;

/// Candidate failures for retry; HTTP status and reason may still rule them out.
pub(crate) fn retryable_failure(status: Status) -> bool {
    matches!(status, Status::IO | Status::Timeout)
}

/// Retry eligibility and backoff class.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RetryClass {
    /// Not retryable.
    Final,
    /// A server/transport failure, timeout, or propagation delay.
    Transient,
    /// HTTP 429, or a 400/403 quota reason. Uses a longer backoff.
    RateLimited,
}

/// Capacity limits; `jobRateLimitExceeded` can accompany HTTP 400.
const RATE_LIMIT_REASONS: [&str; 3] = ["rateLimitExceeded", "jobRateLimitExceeded", "quotaExceeded"];

/// HTTP status and reason are absent for transport failures.
pub(crate) fn retry_class(http: Option<reqwest::StatusCode>, reason: Option<&str>, status: Status) -> RetryClass {
    // Retrying a job that ran out of time would hit the same deadline.
    if !retryable_failure(status) || matches!(reason, Some("stopped" | "timeout")) {
        return RetryClass::Final;
    }
    let Some(http) = http else {
        return RetryClass::Transient;
    };
    let rate_limited = reason.is_some_and(|reason| RATE_LIMIT_REASONS.contains(&reason));
    match http {
        reqwest::StatusCode::TOO_MANY_REQUESTS => RetryClass::RateLimited,
        reqwest::StatusCode::FORBIDDEN | reqwest::StatusCode::BAD_REQUEST if rate_limited => RetryClass::RateLimited,
        reqwest::StatusCode::FORBIDDEN => RetryClass::Final,
        _ => RetryClass::Transient,
    }
}

/// Return a successful response body or a classified failure, rendered under `context`.
pub(crate) fn classify(
    answer: Result<(reqwest::StatusCode, Bytes)>,
    context: &str,
) -> std::result::Result<Bytes, (RetryClass, Error)> {
    let (status, body) = answer.map_err(|failure| (retry_class(None, None, failure.status), failure))?;
    if status.is_success() {
        return Ok(body);
    }
    let (failure, reason) = service_failure(context, status, &body);
    Err((retry_class(Some(status), reason.as_deref(), failure.status), failure))
}

/// Exponential backoff with full jitter to spread concurrent retries.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Schedule {
    initial: Duration,
    maximum: Duration,
    scaling: f64,
}

impl Schedule {
    pub(crate) const fn new(initial: Duration, maximum: Duration, scaling: f64) -> Self {
        Self {
            initial,
            maximum,
            scaling,
        }
    }

    /// The jittered delay to wait after `failures` failed attempts.
    pub(crate) fn delay(self, failures: u32) -> Duration {
        ExponentialBackoffBuilder::new()
            .with_initial_delay(self.initial)
            .with_maximum_delay(self.maximum)
            .with_scaling(self.scaling)
            .build()
            .expect("a BigQuery retry schedule names a valid backoff")
            .on_failure(&RetryState::new(true).set_attempt_count(failures))
    }
}

/// Backoff schedules per failure class.
#[derive(Clone, Copy, Debug)]
pub(crate) struct RetryDelays {
    transient: Schedule,
    rate_limited: Schedule,
}

impl RetryDelays {
    pub(crate) const fn uniform(schedule: Schedule) -> Self {
        Self {
            transient: schedule,
            rate_limited: schedule,
        }
    }

    pub(crate) fn delay(self, class: RetryClass, failures: u32) -> Duration {
        match class {
            RetryClass::RateLimited => self.rate_limited.delay(failures),
            _ => self.transient.delay(failures),
        }
    }
}

/// How long REST work waits. No option sets these. A database hands them to its clients, so that a
/// test can fail every attempt, or sit out an outage, in milliseconds.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Timing {
    /// Between attempts of submission, result retrieval and metadata requests. Four retries wait
    /// at most 5.25 s for transient failures or 21 s for rate limits shared by concurrent dbt
    /// models.
    pub(crate) service: RetryDelays,
    /// Between attempts of a synchronous `jobs.cancel` or of the search for a job whose submission
    /// was lost: at most 1.05 s in all.
    pub(crate) prompt: RetryDelays,
    /// Between attempts of one job or LRO poll: at most 1.5 s transient or 21 s rate-limited,
    /// matching the poll cadence and [`Self::service`]'s quota window respectively.
    pub(crate) poll: RetryDelays,
    /// How long a wait for a job outlasts consecutive retryable failures. A request's own retries
    /// span seconds, far less than a network blip, and ending the wait cancels the job. Go waits
    /// until its context ends; this bound keeps a network that never returns from blocking,
    /// forever, a caller that has no way to cancel.
    pub(crate) outage: Duration,
    /// How long a caller waits for its session to end. The job keeps running after that, but no
    /// caller needs its answer, and it queues behind whatever the session is still running.
    pub(crate) session_end: Duration,
    /// Covers connection setup through the last response byte for control-plane requests. For query
    /// results, bounds the wait for response headers and each gap between response-body bytes
    /// instead. Must exceed the server's wait,
    /// [`QUERY_COMPLETION_WAIT_MS`](crate::rest::jobs::QUERY_COMPLETION_WAIT_MS).
    pub(crate) request: Duration,
    /// Bounds gaps between upload frames and the wait for response headers after the last frame.
    /// Gigabyte CSV seeds need no whole-request deadline; reqwest's read timeout ignores body
    /// progress.
    pub(crate) upload_progress: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        let rate_limited = Schedule::new(Duration::from_secs(1), Duration::from_secs(8), 4.0);
        Self {
            service: RetryDelays {
                transient: Schedule::new(Duration::from_millis(250), Duration::from_secs(2), 4.0),
                rate_limited,
            },
            prompt: RetryDelays::uniform(Schedule::new(
                Duration::from_millis(50),
                Duration::from_millis(400),
                4.0,
            )),
            poll: RetryDelays {
                transient: Schedule::new(Duration::from_millis(100), Duration::from_millis(800), 2.0),
                rate_limited,
            },
            outage: Duration::from_secs(600),
            session_end: Duration::from_secs(10),
            request: Duration::from_secs(60),
            upload_progress: Duration::from_secs(120),
        }
    }
}
