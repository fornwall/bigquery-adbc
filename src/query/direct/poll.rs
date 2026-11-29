//! Poll submitted jobs and distinguish terminal failures from warnings.
//!
//! Neither HTTP errors nor a successful response's `errors` field prove that the job failed.
//! Confirm terminal errors with `jobs.get` before reissuing a query; retrying a running or
//! successful job could duplicate DML. Nor does running out of a request's retries end the wait:
//! that would cancel a job nothing is known to be wrong with.

use std::time::Duration;

use adbc_core::error::{Result, Status};
use tokio::time::Instant;

use crate::cancellation::{self, Operation};
use crate::error::{failure_reason, query_error};
use crate::rest::jobs::{JobClient, JobReference, QueryResultsRead};
use crate::rest::json::decode_json;
use crate::rest::retry::retryable_failure;

use crate::query::response::{JobResponse, QueryMetadata, QueryPage, QueryResponse};

use super::{Attempt, AttemptFailure, TerminalFailure, register_query_job};

/// Minimum interval between completion polls.
///
/// BigQuery normally holds each request for
/// [`QUERY_COMPLETION_WAIT_MS`](crate::rest::jobs::QUERY_COMPLETION_WAIT_MS). Pace early
/// `jobComplete:false` responses to avoid exhausting permits and API quota. No failure occurred,
/// so this uses a fixed interval rather than retry backoff.
pub(super) const MINIMUM_POLL_INTERVAL: Duration = if cfg!(test) {
    Duration::from_millis(20)
} else {
    Duration::from_secs(1)
};

pub(super) async fn poll_until_complete(
    attempt: Attempt<'_>,
    reference: &JobReference,
    metadata: &mut QueryMetadata,
) -> std::result::Result<QueryPage, AttemptFailure> {
    let Attempt {
        client,
        operation,
        progress,
        ..
    } = attempt;
    let mut reference = reference.clone();
    let mut max_results = attempt.decoder.result_mode.max_results();
    let mut outage = client.wait_outage(operation);
    async {
        loop {
            let started = Instant::now();
            let body = match client
                .get_query_results(
                    operation,
                    &reference,
                    None,
                    max_results,
                    QueryResultsRead::Completion,
                )
                .await
            {
                Ok(body) => body,
                // BigQuery refuses any page holding a row over 20 MiB, so wait for completion
                // without rows and leave them to Storage Read.
                Err(failure)
                    if max_results > 0 && failure_reason(&failure) == Some("responseTooLarge") =>
                {
                    max_results = 0;
                    metadata.rows_exceed_rest = true;
                    continue;
                }
                // A fresh job cannot fix a denial, a malformed request or a missing job, so these
                // are not worth verifying. Nor is cancellation, which is not retryable either.
                Err(failure) if !retryable_failure(failure.status) => {
                    return Err(AttemptFailure::Request(failure));
                }
                // BigQuery maps a failed job's `status.errorResult.reason` onto the HTTP status of
                // reads of its results, so most terminal failures arrive here rather than as the
                // HTTP-200 `errors` that `confirmed_terminal_query_errors` handles (`stopped` is
                // the only reason documented at 200). Every reason
                // `crate::query::response::retryable_job_errors` reruns a job for arrives as
                // `Status::IO`: HTTP 400 reasons after one read, 403 and 5xx reasons after the
                // transport retries are spent.
                //
                // The rejection's own reason is not trusted, since a `rateLimitExceeded` may
                // concern the read itself. Only `verify_job` decides.
                Err(failure) => {
                    match verify_job(attempt, &reference, &metadata.statement_type).await? {
                        JobVerdict::Failed(terminal) => {
                            return Err(AttemptFailure::Terminal(terminal));
                        }
                        // The job's end bounds this wait.
                        JobVerdict::Running => outage.end(),
                        JobVerdict::Succeeded(mut job) => {
                            metadata.absorb_job(&mut job);
                            if read_adds_nothing(metadata, max_results) {
                                metadata.job_reference = job.job_reference;
                                if let Some(progress) = progress {
                                    progress.complete(metadata.total_bytes_processed);
                                }
                                return Ok(QueryPage::default());
                            }
                            outage.outlast(failure, &reference, started)?;
                        }
                        JobVerdict::Unverified => outage.outlast(failure, &reference, started)?,
                    }
                    pace(operation, started).await?;
                    continue;
                }
            };
            outage.end();
            let mut response = attempt
                .decoder
                .decode(
                    body,
                    "the BigQuery jobs.getQueryResults response",
                    operation,
                )
                .await?;
            let canonical = metadata.absorb_polled_query(&mut response, &reference)?;
            if let Some(progress) = progress
                && let Some(value) = metadata.total_bytes_processed
            {
                progress.publish_current(value);
            }
            if response.job_complete || canonical != reference {
                register_query_job(operation, &canonical, response.job_complete)?;
            }
            reference = canonical;
            if let Some(terminal) = confirmed_terminal_query_errors(
                attempt,
                &mut response,
                Some(&reference),
                &metadata.statement_type,
            )
            .await?
            {
                return Err(AttemptFailure::Terminal(terminal));
            }
            if response.job_complete {
                if let Some(progress) = progress {
                    progress.complete(response.total_bytes_processed);
                }
                metadata.completed_by_poll = true;
                return Ok(response.page());
            }
            pace(operation, started).await?;
        }
    }
    .await
    .map_err(|failure: AttemptFailure| failure.with_job_link(Some(&reference)))
}

/// Paces only an answer that came back early.
async fn pace(operation: Option<&Operation>, started: Instant) -> Result<()> {
    match MINIMUM_POLL_INTERVAL.checked_sub(started.elapsed()) {
        Some(remaining) => cancellation::sleep(operation, remaining).await,
        None => Ok(()),
    }
}

/// Whether reading the results of a job proven successful could add nothing the caller needs, so
/// the read's failure must not decide a statement that already succeeded.
///
/// A read returns the rows, so asking for them needs one unless the statement cannot return any.
/// With no rows asked for, it can still supply a schema: `result_schema` requires a `SELECT`'s, and
/// Storage Read one for the rows it is left to read. The job resource may not carry either.
fn read_adds_nothing(metadata: &QueryMetadata, max_results: u32) -> bool {
    let statement = metadata.statement_type.as_str();
    if max_results > 0 {
        return !matches!(statement, "" | "SELECT" | "SCRIPT" | "CALL");
    }
    metadata.schema.is_some() || !(metadata.rows_exceed_rest || statement == "SELECT")
}

/// Distinguishes terminal job failures from the warnings carried in the same `errors` field.
///
/// An incomplete response carries only warnings. A complete job-backed response is verified
/// against `status.errorResult`; if verification is unavailable, the HTTP-200 error is reported
/// without reissuing the query.
pub(super) async fn confirmed_terminal_query_errors(
    attempt: Attempt<'_>,
    response: &mut QueryResponse,
    reference: Option<&JobReference>,
    statement_type: &str,
) -> std::result::Result<Option<TerminalFailure>, AttemptFailure> {
    if response.errors.is_empty() || !response.job_complete {
        return Ok(None);
    }
    let unverified = std::mem::take(&mut response.errors);
    let Some(reference) = reference else {
        // `jobs.query` reports validation failures as HTTP errors, so a complete jobless 200
        // response succeeded, even for DDL and scripts without a result schema; its `errors` are
        // warnings.
        return Ok(None);
    };
    match verify_job(attempt, reference, statement_type).await? {
        JobVerdict::Failed(terminal) => Ok(Some(terminal)),
        // A DONE job without `errorResult` succeeded; its `errors` are warnings.
        JobVerdict::Succeeded(_) => Ok(None),
        JobVerdict::Running | JobVerdict::Unverified => Err(AttemptFailure::Request(query_error(
            attempt.context,
            Some(reference),
            &unverified,
        ))),
    }
}

/// What one verification `jobs.get` established about a job whose results answered ambiguously.
enum JobVerdict {
    /// The fetched resource is the same job, `DONE`, with a `status.errorResult` (which leads
    /// `errors`).
    Failed(TerminalFailure),
    /// The same job, `DONE`, with no `errorResult`.
    Succeeded(Box<JobResponse>),
    /// The same job, not yet `DONE`.
    Running,
    /// The fetch failed or was undecodable, or the resource named another job.
    Unverified,
}

/// Fetches the job `reference` names with a retried `jobs.get`, as `what` names it, confirming
/// the resource is that job before recording its canonical identity and terminal status.
pub(in crate::query) async fn fetch_job(
    client: &JobClient,
    operation: Option<&Operation>,
    reference: &JobReference,
    what: &str,
) -> Result<JobResponse> {
    const RESPONSE: &str = "the BigQuery jobs.get response";
    let body = client.poll(operation, reference, what).await?;
    let mut job: JobResponse = decode_json(&body, RESPONSE)?;
    let reference = reference.confirm(job.job_reference.as_ref(), RESPONSE)?;
    register_query_job(operation, &reference, job.is_done())?;
    job.job_reference = Some(reference);
    Ok(job)
}

/// Asks `jobs.get` whether the job failed. A results read cannot tell (a rejection maps the job's
/// reason onto the read, and a 200 body's `errors` may be warnings), and rerunning DML on either
/// could duplicate writes. Uses a retried poll so one 503 cannot decide the verdict. Only
/// cancellation fails, replacing the failure being verified.
async fn verify_job(
    attempt: Attempt<'_>,
    reference: &JobReference,
    statement_type: &str,
) -> Result<JobVerdict> {
    let fetched = fetch_job(attempt.client, attempt.operation, reference, "failed query").await;
    let mut job = match fetched {
        Ok(job) if job.is_done() => job,
        Ok(_) => return Ok(JobVerdict::Running),
        Err(source) if source.status == Status::Cancelled => return Err(source),
        Err(_) => return Ok(JobVerdict::Unverified),
    };
    Ok(match job.take_terminal_errors() {
        Some(errors) => JobVerdict::Failed(TerminalFailure::new(
            errors,
            job.job_reference.take(),
            job.statement_type(),
            statement_type,
        )),
        None => JobVerdict::Succeeded(Box::new(job)),
    })
}

#[cfg(test)]
mod tests;
