//! Waits for a submitted job, and tells its failure from a failed request or a warning.
//!
//! Neither HTTP errors nor a successful response's `errors` field prove that the job failed.
//! Confirm terminal errors with `jobs.get` before running a query again; rerunning a running or
//! successful job could duplicate DML. Nor does running out of a request's retries end the wait:
//! that would cancel a job nothing is known to be wrong with.

use std::time::Duration;

use adbc_core::error::{Result, Status};
use tokio::time::Instant;

use crate::cancellation::{self, Operation};
use crate::error::{failure_reason, query_error};
use crate::rest::client::RestClient;
use crate::rest::jobs::{JobReference, QueryResultsRead};
use crate::rest::json::decode_json;
use crate::rest::retry::retryable_failure;

use super::execute::{Execution, JobFailure, QueryFailure};
use super::request::{FIRST_JOB_PAGE_ROWS, ResultMode};
use super::response::{JobResponse, QueryMetadata, QueryPage, QueryResponse, decode_response};

/// Minimum interval between completion polls.
///
/// BigQuery normally holds each request for
/// [`QUERY_COMPLETION_WAIT_MS`](crate::rest::jobs::QUERY_COMPLETION_WAIT_MS). Pace early
/// `jobComplete:false` responses to avoid exhausting permits and API quota. No failure occurred,
/// so this uses a fixed interval rather than retry backoff.
const MINIMUM_POLL_INTERVAL: Duration = Duration::from_secs(1);

impl Execution<'_> {
    /// Polls the job's results until it completes, and returns their first page.
    pub(super) async fn wait(
        self,
        reference: &JobReference,
        results: ResultMode,
        metadata: &mut QueryMetadata,
    ) -> std::result::Result<QueryPage, QueryFailure> {
        let mut reference = reference.clone();
        let mut max_results = results.max_results(FIRST_JOB_PAGE_ROWS);
        let mut outage = self.client.wait_outage(self.operation);
        async {
            loop {
                let started = Instant::now();
                let read = self.client.get_query_results(
                    self.operation,
                    &reference,
                    None,
                    max_results,
                    QueryResultsRead::Completion,
                );
                let body = match read.await {
                    Ok(body) => body,
                    // BigQuery refuses any page holding a row over 20 MiB, so wait for completion
                    // without rows and leave them to Storage Read.
                    Err(failure) if max_results > 0 && failure_reason(&failure) == Some("responseTooLarge") => {
                        max_results = 0;
                        metadata.rows_exceed_rest = true;
                        continue;
                    }
                    Err(failure) if failure.status == Status::Cancelled => return Err(failure.into()),
                    // BigQuery maps a failed job's `status.errorResult.reason` onto the HTTP status
                    // of reads of its results, so most job failures arrive here rather than as the
                    // HTTP-200 `errors` that `check_errors` handles (`stopped` is the only reason
                    // documented at 200). Every reason `JobFailure::may_reissue` accepts arrives as
                    // `Status::IO`: HTTP 400 reasons after one read, 403 and 5xx reasons after the
                    // transport retries are spent.
                    //
                    // The rejection's own reason is not trusted, since a `rateLimitExceeded` may
                    // concern the read itself. Only `verify` decides.
                    Err(failure) => {
                        let running = match self.verify(&reference, &metadata.statement_type).await? {
                            JobVerdict::Failed(failed) => return Err(QueryFailure::Job(failed)),
                            JobVerdict::Succeeded(mut job) => {
                                metadata.absorb_job(&mut job);
                                if read_adds_nothing(metadata, max_results) {
                                    metadata.job_reference = job.job_reference;
                                    self.progress.complete(metadata.total_bytes_processed);
                                    return Ok(QueryPage::default());
                                }
                                false
                            }
                            JobVerdict::Running => true,
                            JobVerdict::Unverified => false,
                        };
                        // Waiting cannot fix a denial, a malformed request or a missing job.
                        if !retryable_failure(failure.status) {
                            return Err(failure.into());
                        }
                        if running {
                            // The job's end bounds this wait.
                            outage.end();
                        } else {
                            outage.outlast(failure, &reference, started)?;
                        }
                        self.pace(started).await?;
                        continue;
                    }
                };
                outage.end();
                let mut response = decode_response(
                    &self.runtime.result_conversion_permits,
                    results,
                    body,
                    "the BigQuery jobs.getQueryResults response",
                    self.operation,
                )
                .await?;
                let canonical = response.confirm_polled_job(&reference)?;
                metadata.absorb_query(&mut response);
                metadata.job_reference = Some(canonical.clone());
                self.progress.publish_current(metadata.total_bytes_processed);
                if response.job_complete || canonical != reference {
                    cancellation::register_job(self.operation, &canonical, response.job_complete)?;
                }
                reference = canonical;
                self.check_errors(&response, Some(&reference), &metadata.statement_type)
                    .await?;
                if response.job_complete {
                    self.progress.complete(response.total_bytes_processed);
                    metadata.completed_by_poll = true;
                    return Ok(response.page());
                }
                self.pace(started).await?;
            }
        }
        .await
        .map_err(|failure: QueryFailure| failure.with_job_link(Some(&reference)))
    }

    /// Paces only an answer that came back early.
    async fn pace(self, started: Instant) -> Result<()> {
        match MINIMUM_POLL_INTERVAL.checked_sub(started.elapsed()) {
            Some(remaining) => cancellation::sleep(self.operation, remaining).await,
            None => Ok(()),
        }
    }

    /// Fails for a response whose `errors` are the job's failure rather than warnings.
    ///
    /// An incomplete response carries only warnings. A complete job-backed response is verified
    /// against `status.errorResult`; if verification is unavailable, the HTTP-200 error is reported
    /// without permitting a rerun.
    pub(super) async fn check_errors(
        self,
        response: &QueryResponse,
        reference: Option<&JobReference>,
        statement_type: &str,
    ) -> std::result::Result<(), QueryFailure> {
        if response.errors.is_empty() || !response.job_complete {
            return Ok(());
        }
        let Some(reference) = reference else {
            // `jobs.query` reports validation failures as HTTP errors, so a complete jobless 200
            // response succeeded, even for DDL and scripts without a result schema; its `errors`
            // are warnings.
            return Ok(());
        };
        match self.verify(reference, statement_type).await? {
            JobVerdict::Failed(failed) => Err(QueryFailure::Job(failed)),
            // A DONE job without `errorResult` succeeded; its `errors` are warnings.
            JobVerdict::Succeeded(_) => Ok(()),
            JobVerdict::Running | JobVerdict::Unverified => {
                Err(query_error(self.what, Some(reference), &response.errors).into())
            }
        }
    }

    /// Asks `jobs.get` whether the job failed. A results read cannot tell (a rejection maps the
    /// job's reason onto the read, and a 200 body's `errors` may be warnings), and rerunning DML on
    /// either could duplicate writes. Uses a retried poll so one 503 cannot decide the verdict.
    /// Only cancellation fails, replacing the failure being verified.
    ///
    /// `statement_type` applies when the job resource names none.
    async fn verify(self, reference: &JobReference, statement_type: &str) -> Result<JobVerdict> {
        let mut job = match fetch_job(self.client, self.operation, reference, "failed query").await {
            Ok(job) if job.is_done() => job,
            Ok(_) => return Ok(JobVerdict::Running),
            Err(source) if source.status == Status::Cancelled => return Err(source),
            Err(_) => return Ok(JobVerdict::Unverified),
        };
        let Some(errors) = job.take_terminal_errors() else {
            return Ok(JobVerdict::Succeeded(Box::new(job)));
        };
        let reference = job.job_reference.take();
        let statement_type = match job.statement_type() {
            "" => statement_type,
            reported => reported,
        };
        Ok(JobVerdict::Failed(JobFailure::new(errors, reference, statement_type)))
    }
}

/// Whether reading the results of a job proven successful could add nothing the caller needs, so
/// the read's failure must not decide a statement that already succeeded.
///
/// A read returns the rows, so asking for them needs one unless the statement cannot return any.
/// With no rows asked for, it can still supply a schema: a `SELECT` requires one, and Storage Read
/// needs one for the rows it is left to read. The job resource may not carry either.
fn read_adds_nothing(metadata: &QueryMetadata, max_results: u32) -> bool {
    let statement = metadata.statement_type.as_str();
    if max_results > 0 {
        return !matches!(statement, "" | "SELECT" | "SCRIPT" | "CALL");
    }
    metadata.schema.is_some() || !(metadata.rows_exceed_rest || statement == "SELECT")
}

/// What one `jobs.get` established about a job whose results answered ambiguously.
enum JobVerdict {
    /// The job is `DONE` with a `status.errorResult`.
    Failed(JobFailure),
    /// The job is `DONE` with no `errorResult`.
    Succeeded(Box<JobResponse>),
    Running,
    /// The fetch failed or was undecodable, or the resource named another job.
    Unverified,
}

/// Fetches the job `reference` names with a retried `jobs.get`, as `what` names it, confirming
/// the resource is that job before recording its canonical identity and terminal status.
pub(super) async fn fetch_job(
    client: &RestClient,
    operation: Option<&Operation>,
    reference: &JobReference,
    what: &str,
) -> Result<JobResponse> {
    const RESPONSE: &str = "the BigQuery jobs.get response";
    let body = client.poll_job(operation, reference, what).await?;
    let mut job: JobResponse = decode_json(&body, RESPONSE)?;
    let reference = reference.confirm(job.job_reference.as_ref(), RESPONSE)?;
    cancellation::register_job(operation, &reference, job.is_done())?;
    job.job_reference = Some(reference);
    Ok(job)
}

#[cfg(test)]
mod tests;
