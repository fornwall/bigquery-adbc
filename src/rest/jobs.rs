//! BigQuery job submission and control over the JSON REST API.
//!
//! There is no full `Job` model: callers serialize only the configuration they send, through
//! [`JobRequest`], and decode only the response fields they need, so a copy job does not link
//! every other job model.

use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Duration;

use adbc_core::error::{Result, Status};
use google_cloud_auth::credentials::Credentials;

use crate::cancellation::{self, Operation};
use crate::clients::DatasetLocations;
use crate::diag::diag;
use crate::error::{failure_reason, job_name, with_remedy};
use crate::rest::client::RestClient;
use crate::rest::escape_url_component;
use crate::rest::projects_prefix;
use crate::rest::request::{Request, send};
use crate::rest::retry::{MAX_ATTEMPTS, RetryClass, RetryDelays, classify, retryable_failure};

mod reference;
mod submission;

pub(crate) use reference::{JobReference, duplicate, next_identity};
#[cfg(test)]
pub(crate) use submission::MAX_RECONCILIATION_ATTEMPTS;
pub(crate) use submission::{JobRequest, QueryAnswer, existing_job, may_have_created, may_still_run};

/// The server-side wait for a query whose job reference is already registered.
///
/// Sent by [`JobClient::query_results_url`]. Initial `jobs.query` submission waits up to ten
/// seconds for inline results. This completion wait must stay below the REST
/// client's 60 s response-header timeout; `crate::query::direct::poll`'s poll floor assumes this
/// value.
pub(crate) const QUERY_COMPLETION_WAIT_MS: u32 = 45_000;

/// Which read of a query's results one [`JobClient::get_query_results`] call is.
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

/// How long a wait for a job outlasts consecutive retryable failures. A request's own retries span
/// seconds, far less than a network blip, and ending the wait cancels the job. Go waits until its
/// context ends; this bound keeps a network that never returns from blocking, forever, a caller
/// that has no way to cancel. Tests give up at once unless they set their own limit.
pub(crate) const JOB_WAIT_OUTAGE: Duration = if cfg!(test) {
    Duration::ZERO
} else {
    Duration::from_secs(600)
};

/// The failed requests of one wait for a job to finish. See [`JOB_WAIT_OUTAGE`].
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

/// A database-scoped transport for BigQuery's job collection.
#[derive(Clone)]
pub(crate) struct JobClient {
    credentials: Credentials,
    http: RestClient,
    /// The prefix every job URL is built on. See [`projects_prefix`].
    projects: Arc<str>,
    /// Retry schedules. See [`RetryDelays`].
    service_delays: RetryDelays,
    prompt_delays: RetryDelays,
    poll_delays: RetryDelays,
    /// See [`JOB_WAIT_OUTAGE`].
    wait_outage: Duration,
    /// Where to look for a job submitted without a location. See [`Self::insert`].
    dataset_locations: Option<DatasetLocations>,
}

impl JobClient {
    pub(crate) fn new(credentials: Credentials, configured_endpoint: Option<&str>, http: RestClient) -> Self {
        Self {
            credentials,
            http,
            projects: projects_prefix(configured_endpoint),
            service_delays: RetryDelays::SERVICE,
            prompt_delays: RetryDelays::PROMPT,
            poll_delays: RetryDelays::POLL,
            wait_outage: JOB_WAIT_OUTAGE,
            dataset_locations: None,
        }
    }

    /// Lets an ambiguous submission without a location look for its job in the locations of
    /// [`JobRequest::locatable_in`]'s datasets.
    pub(crate) fn with_dataset_locations(mut self, locations: DatasetLocations) -> Self {
        self.dataset_locations = Some(locations);
        self
    }

    /// An anonymous client on `endpoint` whose retries wait a millisecond.
    #[cfg(test)]
    pub(crate) fn for_test(endpoint: &str) -> Self {
        crate::runtime::install_crypto_provider();
        Self::new(
            google_cloud_auth::credentials::anonymous::Builder::new().build(),
            Some(endpoint),
            crate::rest::client::rest_client("job client test").unwrap(),
        )
        .with_flat_delays(Duration::from_millis(1))
    }

    /// Replaces every retry schedule with one flat, `delay`-bounded one. See
    /// [`RetryDelays::flat`].
    #[cfg(test)]
    pub(crate) fn with_flat_delays(mut self, delay: Duration) -> Self {
        self.service_delays = RetryDelays::flat(delay);
        self.prompt_delays = RetryDelays::flat(delay);
        self.poll_delays = RetryDelays::flat(delay);
        self
    }

    /// Sets how long a wait outlasts failed requests. See [`JOB_WAIT_OUTAGE`].
    #[cfg(test)]
    pub(crate) fn with_wait_outage(mut self, limit: Duration) -> Self {
        self.wait_outage = limit;
        self
    }

    /// The outage state of a new wait for a job to finish.
    pub(crate) fn wait_outage(&self, operation: Option<&Operation>) -> WaitOutage {
        WaitOutage {
            limit: self.wait_outage,
            since: None,
            cancels: operation.is_some(),
        }
    }

    /// Long-polls completion or fetches one sequential result page.
    ///
    /// Every call requests integer-microsecond timestamps, as the row decoder expects. A
    /// metadata-only completion passes zero `max_results` so the service serializes no rows.
    pub(crate) async fn get_query_results(
        &self,
        operation: Option<&Operation>,
        reference: &JobReference,
        page_token: Option<&str>,
        max_results: u32,
        read: QueryResultsRead,
    ) -> Result<bytes::Bytes> {
        let url = self.query_results_url(reference, page_token, max_results);
        let send_context = format!("get the BigQuery {read}");
        let error_context = format!("failed to get the BigQuery {read}");
        let plan = Retry::for_job(self.service_delays, &error_context);
        let mut failure = match self
            .retrying(operation, plan, &mut || {
                Request::get(&url, &send_context).with_query_result()
            })
            .await
        {
            Ok(body) => return Ok(body),
            Err(failure) => failure,
        };
        // BigQuery maps a failed job's `errorResult` onto every read of its results, so a
        // completion read rejected with a job-only reason reports the job's failure.
        if matches!(read, QueryResultsRead::Completion)
            && failure_reason(&failure).is_some_and(|reason| JOB_VERDICT_REASONS.contains(&reason))
        {
            let lead = format!("BigQuery query job {} failed", job_name(reference));
            relead(&mut failure, &error_context, &lead);
        }
        Err(failure)
    }

    /// Polls one job. A failed read says nothing about the job and a 404 means it is not yet
    /// visible, so both are retried on [`RetryDelays::POLL`].
    pub(crate) async fn poll(
        &self,
        operation: Option<&Operation>,
        reference: &JobReference,
        what: &str,
    ) -> Result<bytes::Bytes> {
        let url = self.job_url(reference, "");
        let send_context = format!("poll the BigQuery {what} job {}", job_name(reference));
        let error_context = format!("failed to {send_context}");
        let plan = Retry::for_job(self.poll_delays, &error_context);
        self.retrying(operation, plan, &mut || Request::get(&url, &send_context))
            .await
    }

    /// Lists the most recent child job of a script or procedure job; `jobs.list` sorts newest
    /// first. The full projection includes `statementType` and `transactionInfo`.
    pub(crate) async fn latest_child_job(
        &self,
        operation: Option<&Operation>,
        parent: &JobReference,
    ) -> Result<bytes::Bytes> {
        let url = format!(
            "{}?parentJobId={}&maxResults=1&projection=full",
            self.jobs_url(parent),
            escape_url_component(&parent.job_id)
        );
        let send_context = format!("list the child jobs of BigQuery job {}", job_name(parent));
        let error_context = format!("failed to {send_context}");
        let plan = Retry::new(self.poll_delays, &error_context);
        self.retrying(operation, plan, &mut || Request::get(&url, &send_context))
            .await
    }

    /// Requests cancellation of one exact job, ungated: a remote cancel is issued because the
    /// local operation was cancelled, so that same signal cannot stop it.
    pub(crate) async fn cancel(&self, reference: &JobReference, what: &str) -> Result<()> {
        let url = self.job_url(reference, "/cancel");
        let send_context = format!("cancel the BigQuery {what} job");
        let error_context = format!("failed to {send_context}");
        let plan = Retry::for_job(self.prompt_delays, &error_context);
        // BigQuery answers an unframed POST with 411 Length Required; an empty body makes reqwest
        // send `Content-Length: 0`.
        self.retrying(None, plan, &mut || {
            Request::post_json(&url, bytes::Bytes::new(), &send_context)
        })
        .await
        .map(|_| ())
    }

    /// One bounded send/[`classify`]/retry loop, each backoff gated by `operation`.
    /// The borrowed request factory shares this async state machine across REST endpoints.
    ///
    /// A dry run creates no job, so it uses this loop. The loops that may create one stay
    /// separate from it and each other, because what each does around an attempt is its purpose:
    ///
    /// - [`JobClient::insert`] moves the cancellation identity through every outcome, and
    ///   reconciles a submission whose attempts end after one that may have created its job.
    /// - [`InferredSubmission::run`] sends and sleeps ungated, so that it can outlive a cancelled
    ///   caller, stops resubmitting once cancelled, and takes the job's location from a 409.
    /// - [`JobClient::query`] retains ambiguous attempts after cancellation, reads a replay's
    ///   409 as the job to read, and repeats a `responseTooLarge` once without a backoff.
    async fn retrying<'r>(
        &self,
        operation: Option<&Operation>,
        plan: Retry<'_>,
        request: &mut (dyn FnMut() -> Request<'r> + Send),
    ) -> Result<bytes::Bytes> {
        let mut invisible = plan.invisible;
        for attempt in 1..=plan.attempts {
            let attempted = request();
            let url = attempted.url;
            let response = send(operation, &self.credentials, &self.http, attempted).await;
            let (rejected, failure) = match classify(response, plan.error_context) {
                Ok(body) => return Ok(body),
                Err(rejected) => rejected,
            };
            // A 404 for an accepted job is propagation delay; only `existing_job` callers know
            // one was accepted.
            let invisible_job = plan.existing_job && failure.status == Status::NotFound;
            let class = if invisible_job {
                RetryClass::Transient
            } else if plan.existing_job && failure.vendor_code == 400 {
                // On an existing job, a 400 is the job's own failure mapped onto the read, so a
                // repeat only repeats the verdict. The Go client also retries these reasons only
                // on submission.
                RetryClass::Final
            } else {
                rejected
            };
            if class == RetryClass::Final {
                return Err(failure);
            }
            if attempt == plan.attempts {
                // A job that never became visible was not accepted; report the original
                // submission failure.
                return Err(match invisible.take() {
                    Some(original) if invisible_job => original,
                    _ => failure,
                });
            }
            diag!(
                Debug,
                "resending a BigQuery request to {url} after attempt {attempt} ({:?})",
                failure.status
            );
            cancellation::sleep(operation, plan.delays.delay(class, attempt)).await?;
        }
        unreachable!("the bounded retry loop returns on its final attempt")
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
        append_parameter(&mut url, '?', "location", reference.location.as_deref());
        url
    }

    fn query_results_url(&self, reference: &JobReference, page_token: Option<&str>, max_results: u32) -> String {
        let mut url = format!(
            "{}/{}/queries/{}?maxResults={max_results}&timeoutMs={QUERY_COMPLETION_WAIT_MS}&formatOptions.useInt64Timestamp=true",
            self.projects,
            escape_url_component(&reference.project_id),
            escape_url_component(&reference.job_id),
        );
        append_parameter(&mut url, '&', "location", reference.location.as_deref());
        append_parameter(&mut url, '&', "pageToken", page_token);
        url
    }
}

/// Parameters of one [`JobClient::retrying`] loop.
struct Retry<'a> {
    /// Total attempts, including the first.
    attempts: u32,
    /// How the attempts are spaced. See [`RetryDelays`].
    delays: RetryDelays,
    /// The loop addresses a job known to be accepted, so a 404 means not yet visible and a 400
    /// is final.
    existing_job: bool,
    /// How a rejected attempt is reported: "failed to cancel the BigQuery copy job".
    error_context: &'a str,
    /// The failure to report instead when every attempt found no such job. See
    /// [`JobClient::reconcile_submission`].
    invisible: Option<adbc_core::error::Error>,
}

impl<'a> Retry<'a> {
    fn new(delays: RetryDelays, error_context: &'a str) -> Self {
        Self {
            attempts: MAX_ATTEMPTS,
            delays,
            existing_job: false,
            error_context,
            invisible: None,
        }
    }

    fn for_job(delays: RetryDelays, error_context: &'a str) -> Self {
        Self {
            existing_job: true,
            ..Self::new(delays, error_context)
        }
    }
}

/// Replaces the `from` that leads a rejection's message; a transport failure's has none.
fn relead(failure: &mut adbc_core::error::Error, from: &str, to: &str) {
    if failure.message.starts_with(from) {
        failure.message.replace_range(..from.len(), to);
    }
}

/// Appends `{separator}{name}={value}` (`separator` is `?` or `&`) when `value` is non-empty.
fn append_parameter(url: &mut String, separator: char, name: &str, value: Option<&str>) {
    if let Some(value) = value.filter(|value| !value.is_empty()) {
        write!(url, "{separator}{name}={}", escape_url_component(value)).expect("writing to a String cannot fail");
    }
}

#[cfg(test)]
mod tests;
