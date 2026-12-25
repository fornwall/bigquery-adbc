//! The one loop that sends REST requests, what it resends and when, and what a failure tells.

use std::hash::{BuildHasher as _, Hasher as _, RandomState};
use std::time::Duration;

use adbc_core::error::{Error, Status};
use bytes::Bytes;
use reqwest::StatusCode;
use tokio::time::Instant;

use crate::cancellation::Operation;
use crate::diag::diag;
use crate::error::{failure_reason, named, with_remedy};
use crate::rest::client::RestClient;
use crate::rest::rejection::service_error;
use crate::rest::request::Request;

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

/// Classifies `failure` by the HTTP status and the reason it carries, if the service answered.
fn retry_class(failure: &Error) -> RetryClass {
    let reason = failure_reason(failure);
    // Retrying a job that ran out of time would hit the same deadline.
    if !retryable_failure(failure.status) || matches!(reason, Some("stopped" | "timeout")) {
        return RetryClass::Final;
    }
    let rate_limited = reason.is_some_and(|reason| RATE_LIMIT_REASONS.contains(&reason));
    match failure.vendor_code {
        429 => RetryClass::RateLimited,
        400 | 403 if rate_limited => RetryClass::RateLimited,
        403 => RetryClass::Final,
        _ => RetryClass::Transient,
    }
}

/// Why a request came to nothing.
#[derive(Debug)]
pub(crate) struct RequestFailure {
    /// Names neither the request nor its purpose: [`Self::into_error`] adds the caller's words.
    pub(crate) error: Error,
    /// What the service answered the last attempt, if it rejected that.
    pub(crate) rejection: Option<(StatusCode, Bytes)>,
    /// Whether any attempt may have taken effect unseen: it was sent, and was answered with nothing,
    /// a 408 or a 5xx. A later rejection says nothing about such an attempt.
    pub(crate) unsettled: bool,
    /// Whether an attempt before the last one was sent. A 409 may then name what that one created,
    /// even if it was refused: BigQuery also answers `jobs.query` with the failure of a job that ran,
    /// such as a 403 `rateLimitExceeded`.
    pub(crate) replayed: bool,
}

impl RequestFailure {
    /// The service rejected the only attempt. A 4xx says that it did nothing, or for a 409 that it
    /// was done already, but a 408 can follow work that was begun.
    pub(crate) fn rejected(status: StatusCode, body: Bytes) -> Self {
        Self {
            error: service_error("", status, &body),
            rejection: Some((status, body)),
            unsettled: !status.is_client_error() || status == StatusCode::REQUEST_TIMEOUT,
            replayed: false,
        }
    }

    /// The body of the rejection, if its status was `status`.
    pub(crate) fn answered(&self, status: StatusCode) -> Option<&Bytes> {
        let (rejected, body) = self.rejection.as_ref()?;
        (*rejected == status).then_some(body)
    }

    /// The error, led by the caller's `context` ("failed to get BigQuery table metadata for p.d.t").
    pub(crate) fn into_error(self, context: &str) -> Error {
        let mut error = self.error;
        error.message = named(context, &error.message);
        error
    }
}

/// A 2xx answer that could not be read, or a request body that could not be encoded.
impl From<Error> for RequestFailure {
    fn from(error: Error) -> Self {
        Self {
            error,
            rejection: None,
            unsettled: true,
            replayed: false,
        }
    }
}

impl RestClient {
    /// Sends a request and returns the body of its 2xx answer. A failure that another attempt may
    /// not meet is retried, up to [`MAX_ATTEMPTS`] in all and `delays` apart.
    ///
    /// A request that is not [replayable](Request::replayable) is sent again only after attempts
    /// that certainly had no effect: they were never sent, or were refused, as for a rate limit.
    /// BigQuery allows about five metadata updates per table or dataset every ten seconds, and dbt
    /// sends them back to back.
    ///
    /// A cancel of `operation` ends the wait for an answer, within the limit
    /// [`Request::run_to_answer`] sets, and the wait between attempts.
    pub(crate) async fn call(
        &self,
        operation: &Operation,
        request: &Request<'_>,
        delays: RetryDelays,
    ) -> Result<Bytes, RequestFailure> {
        let (mut unsettled, mut replayed) = (false, false);
        let mut attempt = 1;
        loop {
            let mut sent = None;
            let mut failure = match self.send(operation, request, &mut sent).await {
                Ok((status, body)) if status.is_success() => return Ok(body),
                Ok((status, body)) => RequestFailure::rejected(status, body),
                Err(error) => RequestFailure {
                    error,
                    rejection: None,
                    unsettled: sent.is_some(),
                    replayed: false,
                },
            };
            if failure.answered(StatusCode::UNAUTHORIZED).is_some()
                && let Some(remedy) = self.unauthenticated_remedy.as_deref()
            {
                failure.error.message = named("BigQuery refused the credentials", &failure.error.message);
                failure.error = with_remedy(failure.error, remedy);
            }
            let class = match failure.error.vendor_code {
                // BigQuery accepted the job, which can take a moment to appear.
                404 if request.existing_job => RetryClass::Transient,
                // The job's own failure, mapped onto the read: asking again only repeats it.
                400 if request.existing_job => RetryClass::Final,
                _ => retry_class(&failure.error),
            };
            let resend = class != RetryClass::Final && (request.replayable || !failure.unsettled);
            unsettled |= failure.unsettled;
            failure.unsettled = unsettled;
            failure.replayed = replayed;
            if let Some(time) = sent {
                replayed = true;
                request.first_sent.get_or_init(|| time);
            }
            let delay = delays.delay(class, attempt);
            let late = request
                .deadline
                .is_some_and(|deadline| Instant::now() + delay >= deadline);
            if !resend || late || attempt == MAX_ATTEMPTS {
                return Err(failure);
            }
            diag!(
                Debug,
                "resending a BigQuery request to {} after attempt {attempt} ({:?})",
                request.url,
                failure.error.status
            );
            if let Err(cancelled) = operation.sleep(delay).await {
                failure.error = cancelled;
                failure.rejection = None;
                return Err(failure);
            }
            if request.has_expired() {
                return Err(failure);
            }
            attempt += 1;
        }
    }
}

/// Exponential backoff with full jitter to spread concurrent retries.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Schedule {
    initial: Duration,
    maximum: Duration,
    scaling: u32,
}

impl Schedule {
    pub(crate) const fn new(initial: Duration, maximum: Duration, scaling: u32) -> Self {
        Self {
            initial,
            maximum,
            scaling,
        }
    }

    /// The longest [`Self::delay`] after `failures` failed attempts, and the plain delay of a poll that
    /// follows `failures` others.
    pub(crate) fn limit(self, failures: u32) -> Duration {
        let scaled = self.scaling.saturating_pow(failures.saturating_sub(1));
        self.initial.saturating_mul(scaled).min(self.maximum)
    }

    /// The jittered delay to wait after `failures` failed attempts.
    pub(crate) fn delay(self, failures: u32) -> Duration {
        // Every `RandomState` has keys of its own, so the hash of nothing is a random number.
        let random = RandomState::new().build_hasher().finish();
        self.limit(failures).mul_f64(random as f64 / u64::MAX as f64)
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
    /// How long a `jobs.query` may be sent again. BigQuery forgets its request ID after 15 minutes
    /// and would then run the statement a second time. The attempts end long before, unless the
    /// machine is suspended or an answer trickles in.
    pub(crate) replay: Duration,
    /// How long a caller waits for its session to end. The work goes on after that, but no caller
    /// needs its result.
    pub(crate) session_end: Duration,
    /// Between attempts to end a transaction in which a cancelled statement still runs.
    pub(crate) session_busy: Schedule,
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
        let rate_limited = Schedule::new(Duration::from_secs(1), Duration::from_secs(8), 4);
        Self {
            service: RetryDelays {
                transient: Schedule::new(Duration::from_millis(250), Duration::from_secs(2), 4),
                rate_limited,
            },
            prompt: RetryDelays::uniform(Schedule::new(Duration::from_millis(50), Duration::from_millis(400), 4)),
            poll: RetryDelays {
                transient: Schedule::new(Duration::from_millis(100), Duration::from_millis(800), 2),
                rate_limited,
            },
            outage: Duration::from_secs(600),
            replay: Duration::from_secs(600),
            session_end: Duration::from_secs(10),
            session_busy: Schedule::new(Duration::from_millis(250), Duration::from_secs(1), 2),
            request: Duration::from_secs(60),
            upload_progress: Duration::from_secs(120),
        }
    }
}
