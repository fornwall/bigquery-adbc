//! BigQuery job submission and control over the JSON REST API.
//!
//! There is no full `Job` model: callers serialize only the configuration they send, through
//! [`JobRequest`], and decode only the response fields they need, so a copy job does not link
//! every other job model.

use std::time::Duration;

use adbc_core::error::Result;

use crate::cancellation::{Operation, UNCANCELLABLE};
use crate::error::{failure_reason, job_name, with_remedy};
use crate::rest::client::RestClient;
use crate::rest::request::Request;
use crate::rest::retry::{RetryClass, retryable_failure};
use crate::rest::{append_parameter, escape_url_component};

mod reference;
mod submission;

pub(crate) use reference::{JobReference, duplicate, next_identity};
pub(crate) use submission::{JobRequest, QueryAnswer, existing_job, may_still_run};

/// The server-side wait for a query whose job reference is already registered.
///
/// Sent by [`RestClient::query_results_url`]. Initial `jobs.query` submission waits up to ten
/// seconds for inline results. This completion wait must stay below the REST
/// client's 60 s response-header timeout; `crate::query::wait`'s poll floor assumes this
/// value.
pub(crate) const QUERY_COMPLETION_WAIT_MS: u32 = 45_000;

/// Which read of a query's results one [`RestClient::get_query_results`] call is.
///
/// Rendered into "failed to get the BigQuery {read}".
#[derive(Clone, Copy, Debug)]
pub(crate) enum QueryResultsRead {
    /// Waiting for the query to complete, which also returns its first page.
    Completion,
    /// One sequential page of an already completed query's results.
    Page,
}

impl std::fmt::Display for QueryResultsRead {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Completion => "query results",
            Self::Page => "query result page",
        })
    }
}

/// The `reason` values a rejected completion read can carry only as the query job's own
/// failure. `notFound`, `accessDenied` and `responseTooLarge` are left out: each may be about the
/// read itself, the last when one row exceeds the read's row limit.
const JOB_VERDICT_REASONS: [&str; 7] = [
    "billingTierLimitExceeded",
    "bytesBilledLimitExceeded",
    "invalid",
    "invalidQuery",
    "resourcesExceeded",
    "stopped",
    "timeout",
];

/// The failed requests of one wait for a job to finish. See [`Timing::outage`](crate::rest::retry::Timing::outage).
pub(crate) struct WaitOutage {
    limit: Duration,
    since: Option<tokio::time::Instant>,
    /// Whether ending the wait cancels the job: only an operation tracks one.
    cancels: bool,
}

impl WaitOutage {
    /// Records an answer about the job, which ends any outage.
    pub(crate) fn end(&mut self) {
        self.since = None;
    }

    /// Lets the wait for `job` continue past `failure`, or returns the failure that ends it. Only
    /// a retryable failure can be outlasted, and once it cannot, the error says the job's outcome
    /// is unknown: ending the wait cancels an unfinished job, but that request can fail too.
    ///
    /// An outage opens at `round_started`, when the failed requests began, since requests that
    /// hang spend minutes before they fail. It is only checked here, between rounds, so a wait can
    /// run over by one round.
    pub(crate) fn outlast(
        &mut self,
        failure: adbc_core::error::Error,
        job: &JobReference,
        round_started: tokio::time::Instant,
    ) -> Result<()> {
        if !retryable_failure(failure.status) {
            return Err(failure);
        }
        let waited = self.since.get_or_insert(round_started).elapsed();
        if waited < self.limit {
            return Ok(());
        }
        let cancelling = if self.cancels {
            " and is cancelling it if unfinished"
        } else {
            ""
        };
        Err(with_remedy(
            failure,
            &format!(
                "the driver stopped waiting for BigQuery job {} after {} s of failed \
                 requests{cancelling}; check the job before running this again",
                job_name(job),
                waited.as_secs()
            ),
        ))
    }
}

/// BigQuery's job collection.
impl RestClient {
    /// How long to wait before running a failed job's SQL again, after `reissues` earlier reruns.
    pub(crate) fn reissue_delay(&self, reissues: u32) -> Duration {
        self.timing.service.delay(RetryClass::RateLimited, reissues + 1)
    }

    /// The outage state of a new wait for a job to finish.
    pub(crate) fn wait_outage(&self, operation: &Operation) -> WaitOutage {
        WaitOutage {
            limit: self.timing.outage,
            since: None,
            cancels: operation.is_cancellable(),
        }
    }

    /// Long-polls completion or fetches one sequential result page.
    ///
    /// Every call requests integer-microsecond timestamps, as the row decoder expects. A
    /// metadata-only completion passes zero `max_results` so the service serializes no rows.
    pub(crate) async fn get_query_results(
        &self,
        operation: &Operation,
        reference: &JobReference,
        page_token: Option<&str>,
        max_results: u32,
        read: QueryResultsRead,
    ) -> Result<bytes::Bytes> {
        let url = self.query_results_url(reference, page_token, max_results);
        let request = || Request::get(&url, "").with_query_result().of_existing_job();
        self.call(operation, &request, self.timing.service)
            .await
            .map_err(|failure| {
                // BigQuery maps a failed job's `errorResult` onto every read of its results, so a
                // completion read rejected with a job-only reason reports the job's failure.
                let job_failed = matches!(read, QueryResultsRead::Completion)
                    && failure_reason(&failure.error).is_some_and(|reason| JOB_VERDICT_REASONS.contains(&reason));
                failure.into_error(&if job_failed {
                    format!("BigQuery query job {} failed", job_name(reference))
                } else {
                    format!("failed to get the BigQuery {read}")
                })
            })
    }

    /// Polls one job. A failed read says nothing about the job and a 404 means it is not yet
    /// visible, so both are retried on [`Timing::poll`](crate::rest::retry::Timing::poll).
    pub(crate) async fn poll_job(
        &self,
        operation: &Operation,
        reference: &JobReference,
        what: &str,
    ) -> Result<bytes::Bytes> {
        let url = self.job_url(reference, "");
        let request = || Request::get(&url, "").of_existing_job();
        self.call(operation, &request, self.timing.poll)
            .await
            .map_err(|failure| {
                failure.into_error(&format!(
                    "failed to poll the BigQuery {what} job {}",
                    job_name(reference)
                ))
            })
    }

    /// Lists the most recent child job of a script or procedure job; `jobs.list` sorts newest
    /// first. The full projection includes `statementType` and `transactionInfo`.
    pub(crate) async fn latest_child_job(&self, operation: &Operation, parent: &JobReference) -> Result<bytes::Bytes> {
        let url = format!(
            "{}?parentJobId={}&maxResults=1&projection=full",
            self.jobs_url(parent),
            escape_url_component(&parent.job_id)
        );
        self.call(operation, &|| Request::get(&url, ""), self.timing.poll)
            .await
            .map_err(|failure| {
                failure.into_error(&format!(
                    "failed to list the child jobs of BigQuery job {}",
                    job_name(parent)
                ))
            })
    }

    /// Requests cancellation of one exact job, ungated: a remote cancel is issued because the
    /// local operation was cancelled, so that same signal cannot stop it.
    pub(crate) async fn cancel_job(&self, reference: &JobReference, what: &str) -> Result<()> {
        let url = self.job_url(reference, "/cancel");
        // BigQuery answers an unframed POST with 411 Length Required; an empty body makes reqwest
        // send `Content-Length: 0`.
        let request = || {
            Request::post_json(&url, bytes::Bytes::new(), "")
                .replayable()
                .of_existing_job()
        };
        match self.call(&UNCANCELLABLE, &request, self.timing.prompt).await {
            Ok(_) => Ok(()),
            Err(failure) => Err(failure.into_error(&format!("failed to cancel the BigQuery {what} job"))),
        }
    }

    fn jobs_url(&self, reference: &JobReference) -> String {
        format!("{}/{}/jobs", self.projects, escape_url_component(&reference.project_id))
    }

    fn job_url(&self, reference: &JobReference, suffix: &str) -> String {
        let mut url = format!(
            "{}/{}/jobs/{}{}",
            self.projects,
            escape_url_component(&reference.project_id),
            escape_url_component(&reference.job_id),
            suffix
        );
        append_parameter(&mut url, "location", reference.location.as_deref().unwrap_or_default());
        url
    }

    fn query_results_url(&self, reference: &JobReference, page_token: Option<&str>, max_results: u32) -> String {
        let mut url = format!(
            "{}/{}/queries/{}?maxResults={max_results}&timeoutMs={QUERY_COMPLETION_WAIT_MS}&formatOptions.useInt64Timestamp=true",
            self.projects,
            escape_url_component(&reference.project_id),
            escape_url_component(&reference.job_id),
        );
        append_parameter(&mut url, "location", reference.location.as_deref().unwrap_or_default());
        append_parameter(&mut url, "pageToken", page_token.unwrap_or_default());
        url
    }
}

#[cfg(test)]
mod tests;
