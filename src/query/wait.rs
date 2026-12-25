//! Waits for a submitted job, and tells its failure from a failed request or a warning.
//!
//! Neither HTTP errors nor a successful response's `errors` field prove that the job failed.
//! Confirm terminal errors with `jobs.get` before running a query again; rerunning a running or
//! successful job could duplicate DML. Nor does running out of a request's retries end the wait:
//! that would cancel a job nothing is known to be wrong with.

use std::time::Duration;

use adbc_core::error::{Result, Status};
use tokio::time::Instant;

use crate::diag::diag;
use crate::error::{failure_reason, invalid_data, query_error, with_job_link};
use crate::rest::jobs::{JobReference, may_have_run, undecided};
use crate::rest::json::decode_message;
use crate::rest::retry::retryable_failure;

use super::execute::{Execution, JobFailure, QueryFailure};
use super::request::{FIRST_JOB_PAGE_ROWS, ResultMode};
use super::response::{JobResponse, QueryResponse, decode_response};

/// Minimum interval between completion polls.
///
/// BigQuery normally holds each request for
/// [`QUERY_COMPLETION_WAIT_MS`](crate::rest::jobs::QUERY_COMPLETION_WAIT_MS). Pace early
/// `jobComplete:false` responses to avoid exhausting permits and API quota. No failure occurred,
/// so this uses a fixed interval rather than retry backoff.
const MINIMUM_POLL_INTERVAL: Duration = Duration::from_secs(1);

impl Execution<'_> {
    /// Polls the results of the job `complete` names until it completes, adding what the polls
    /// report and the first page of rows.
    ///
    /// The job is `known` if BigQuery has accepted it or told something about it. Only then does the
    /// wait outlast an outage. Before that, BigQuery is more likely out of reach.
    pub(super) async fn wait(
        self,
        results: ResultMode,
        complete: &mut QueryResponse,
        mut known: bool,
    ) -> std::result::Result<(), QueryFailure> {
        let mut reference = complete.job_reference.clone().ok_or_else(|| {
            let failure = "an incomplete BigQuery jobs.query response has no job reference to poll";
            may_have_run(invalid_data(failure))
        })?;
        let mut max_results = results.max_results(FIRST_JOB_PAGE_ROWS);
        let mut outage = self.client.wait_outage(self.operation);
        async {
            loop {
                let started = Instant::now();
                let read = self
                    .client
                    .get_query_results(self.operation, &reference, None, max_results);
                let body = match read.await {
                    Ok(body) => body,
                    // BigQuery refuses any page holding a row over 20 MiB, so wait for completion
                    // without rows and leave them to Storage Read.
                    Err(failure) if max_results > 0 && failure_reason(&failure) == Some("responseTooLarge") => {
                        max_results = 0;
                        complete.rows_exceed_rest = true;
                        continue;
                    }
                    // BigQuery maps a failed job's `status.errorResult.reason` onto the HTTP status
                    // of reads of its results, so most job failures arrive here rather than as the
                    // HTTP-200 `errors` that `check_errors` handles (`stopped` is the only reason
                    // documented at 200). Every reason `JobFailure::may_reissue` accepts arrives as
                    // `Status::IO`: HTTP 400 reasons after one read, 403 and 5xx reasons after the
                    // transport retries are spent.
                    //
                    // The rejection's own reason is not trusted, since a `rateLimitExceeded` may
                    // concern the read itself. Only `verify` decides. It fails if the caller
                    // cancelled, which a `stopped` read does not say: someone else may have.
                    Err(failure) => {
                        let running = match self.verify(&reference, &complete.statement_type).await? {
                            JobOutcome::Failed(failed) => return Err(QueryFailure::Job(failed)),
                            JobOutcome::Succeeded(mut job) => {
                                let canonical = job.job_reference.take();
                                complete.absorb_job(*job);
                                if read_adds_nothing(complete, max_results) {
                                    complete.job_reference = canonical;
                                    self.progress.complete(complete.total_bytes_processed);
                                    return Ok(());
                                }
                                false
                            }
                            JobOutcome::Running => true,
                            JobOutcome::Unverified if !known => return Err(failure.into()),
                            JobOutcome::Unverified => false,
                        };
                        known = true;
                        // Waiting cannot fix a denial, a malformed request or a missing job.
                        if !retryable_failure(failure.status) {
                            return Err(undecided(failure).into());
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
                known = true;
                outage.end();
                let mut response = decode_response(
                    &self.context.runtime.result_conversion_permits,
                    results,
                    body,
                    "the BigQuery jobs.getQueryResults response",
                    self.operation,
                )
                .await
                .map_err(undecided)?;
                let canonical = response.confirm_polled_job(&reference).map_err(undecided)?;
                response.job_reference = Some(canonical.clone());
                let processed = response.total_bytes_processed;
                complete.absorb(response);
                self.progress.publish_current(processed);
                if complete.job_complete || canonical != reference {
                    self.operation.register_job(&canonical, complete.job_complete)?;
                }
                reference = canonical;
                self.check_errors(complete).await?;
                if complete.job_complete {
                    self.progress.complete(processed);
                    complete.completed_by_poll = true;
                    return Ok(());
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
            Some(remaining) => self.operation.sleep(remaining).await,
            None => Ok(()),
        }
    }

    /// Fails if the `errors` of the latest response are the job's failure rather than warnings.
    ///
    /// An incomplete response carries only warnings. A complete job-backed response is verified
    /// against `status.errorResult`; if verification is unavailable, the errors are reported as
    /// ones that a job that succeeded may have.
    pub(super) async fn check_errors(self, response: &QueryResponse) -> std::result::Result<(), QueryFailure> {
        if response.errors.is_empty() || !response.job_complete {
            return Ok(());
        }
        let Some(reference) = &response.job_reference else {
            // `jobs.query` reports validation failures as HTTP errors, so a complete jobless 200
            // response succeeded, even for DDL and scripts without a result schema; its `errors`
            // are warnings.
            return Ok(());
        };
        match self.verify(reference, &response.statement_type).await? {
            JobOutcome::Failed(failed) => Err(QueryFailure::Job(failed)),
            // A DONE job without `errorResult` succeeded; its `errors` are warnings.
            JobOutcome::Succeeded(_) => Ok(()),
            JobOutcome::Running | JobOutcome::Unverified => {
                let what = "BigQuery reported errors, but not whether the query failed";
                Err(undecided(query_error(what, Some(reference), &response.errors)).into())
            }
        }
    }

    /// Asks `jobs.get` whether the job failed. A results read cannot tell (a rejection maps the
    /// job's reason onto the read, and a 200 body's `errors` may be warnings), and rerunning DML on
    /// either could duplicate writes. Uses a retried poll so one 503 cannot decide the verdict.
    /// Only cancellation fails, replacing the failure being verified.
    ///
    /// `statement_type` applies when the job resource names none.
    async fn verify(self, reference: &JobReference, statement_type: &str) -> Result<JobOutcome> {
        let mut job = match self.fetch_job(reference, "failed query").await {
            Ok(job) if job.is_done() => job,
            Ok(_) => return Ok(JobOutcome::Running),
            Err(_) => return self.operation.check().map(|()| JobOutcome::Unverified),
        };
        let Some(errors) = job.take_terminal_errors() else {
            return Ok(JobOutcome::Succeeded(Box::new(job)));
        };
        let reference = job.job_reference.take();
        let statement_type = match job.statement_type() {
            "" => statement_type,
            reported => reported,
        };
        Ok(JobOutcome::Failed(JobFailure::new(errors, reference, statement_type)))
    }

    /// Adds to a completed query what its job says and `jobs.getQueryResults` does not: the
    /// statement type, session, statistics and result table.
    ///
    /// Only cancellation fails, since anything else must not report executed DML as failed. The
    /// request is retried, so that one transient error does not cost a large result its Storage
    /// Read.
    pub(super) async fn describe_job(self, complete: &mut QueryResponse) -> Result<()> {
        let Some(reference) = &complete.job_reference else {
            return Ok(());
        };
        match self.fetch_job(reference, "query metadata").await {
            Ok(job) => complete.absorb_job(job),
            Err(source) => {
                self.operation
                    .check()
                    .map_err(|cancelled| with_job_link(cancelled, Some(reference)))?;
                // Storage Read needs this request for its table, and a denial would recur on every
                // query, so stop trying for the project rather than pay for the denial per query.
                if source.status == Status::Unauthorized {
                    self.context.state.disable_storage_read(&reference.project_id);
                }
                diag!(
                    Warn,
                    "the statement type, session or statistics of a BigQuery query are unknown: {source}"
                );
            }
        }
        Ok(())
    }

    /// Fetches the job `reference` names with a retried `jobs.get`, as `what` names it, confirming
    /// the resource is that job before recording its canonical identity and terminal status.
    async fn fetch_job(self, reference: &JobReference, what: &str) -> Result<JobResponse> {
        const RESPONSE: &str = "the BigQuery jobs.get response";
        let body = self.client.poll_job(self.operation, reference, what).await?;
        let mut job: JobResponse = decode_message(&body, RESPONSE)?;
        let reference = reference.confirm(job.job_reference.as_ref(), RESPONSE)?;
        self.operation.register_job(&reference, job.is_done())?;
        job.job_reference = Some(reference);
        Ok(job)
    }
}

/// Whether reading the results of a job proven successful could add nothing the caller needs, so
/// the read's failure must not decide a statement that already succeeded.
///
/// A read returns the rows, so asking for them needs one unless the statement cannot return any.
/// With no rows asked for, it can still supply a schema: a `SELECT` requires one, and Storage Read
/// needs one for the rows it is left to read. The job resource may not carry either.
fn read_adds_nothing(complete: &QueryResponse, max_results: u32) -> bool {
    let statement = complete.statement_type.as_str();
    if max_results > 0 {
        return !matches!(statement, "" | "SELECT" | "SCRIPT" | "CALL");
    }
    complete.schema.is_some() || !(complete.rows_exceed_rest || statement == "SELECT")
}

/// What one `jobs.get` established about a job whose results answered ambiguously.
enum JobOutcome {
    /// The job is `DONE` with a `status.errorResult`.
    Failed(JobFailure),
    /// The job is `DONE` with no `errorResult`.
    Succeeded(Box<JobResponse>),
    Running,
    /// The fetch failed or was undecodable, or the resource named another job.
    Unverified,
}

#[cfg(test)]
mod tests;
