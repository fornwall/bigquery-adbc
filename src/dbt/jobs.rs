//! Submission, polling, and result checks shared by CSV load and table copy jobs.

use std::time::Duration;

use adbc_core::error::Result;
use serde::{Deserialize, Serialize};

use super::csv_seed::LoadConfiguration;
use super::statement::Run;
use super::table_copy::CopyConfiguration;
use crate::cancellation::Operation;
use crate::error::{invalid_data, job_error, job_name, with_job_link, with_remedy};
use crate::options::BigQueryDatabaseOption;
use crate::query::{QualifiedTableName, StatementQueryOptions};
use crate::rest::client::RestClient;
use crate::rest::jobs::{JobReference, may_still_run, next_identity};
use crate::rest::json::decode_json;
use crate::rest::model::{JobOptions, JobStatus};
use crate::rest::retry::Schedule;

/// Submits a fresh job billed to the connection's billing project, or the destination's project.
///
/// Without `bigquery.location` it runs in the destination dataset's location, which polling,
/// reconciliation and cancellation need outside US/EU. Any failure forgets the cached location, in
/// case the dataset was recreated elsewhere, so the next job looks it up again. The failed job is
/// not resubmitted, since a failure does not show that the location was wrong.
pub(super) fn in_job_location<T>(
    run: &Run<'_>,
    destination: &QualifiedTableName,
    kind: &str,
    submit: impl FnOnce(JobReference) -> Result<T>,
) -> Result<T> {
    let context = run.context;
    let dataset = destination.dataset_key();
    let location = match &context.location {
        Some(location) => location.clone(),
        None => {
            let location = context
                .state
                .find_dataset_location(&context.runtime, run.operation, &dataset);
            context.runtime.block_on(location).map_err(|failure| {
                with_remedy(
                    failure.into_error(&format!(
                        "failed to find the location of BigQuery dataset {}.{} for the {} job",
                        dataset.0.as_str(),
                        dataset.1,
                        run.what
                    )),
                    &format!(
                        "set BigQuery option {} to submit the job without this lookup",
                        BigQueryDatabaseOption::Location.as_str()
                    ),
                )
            })?
        }
    };
    let project_id = context.billing_project_id.as_ref().unwrap_or(&dataset.0).as_str();
    let job_id = next_identity(&format!("adbc_{kind}_"));
    let result = submit(JobReference::new(project_id, Some(&location), job_id));
    if result.is_err() {
        context.state.forget_dataset_location(&dataset);
    }
    result
}

/// BigQuery accepts `reservation` for both operations: loads use it; copies only record it.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct JobConfiguration<'a> {
    #[serde(flatten)]
    operation: JobOperation<'a>,
    #[serde(flatten)]
    options: JobOptions<'a>,
}

/// Exactly one operation block is required in a submitted job's configuration. The variants hold
/// structs because serde buffers a flattened struct variant, with 10 KB more code.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) enum JobOperation<'a> {
    Load(LoadConfiguration<'a>),
    Copy(CopyConfiguration<'a>),
}

impl<'a> JobConfiguration<'a> {
    pub(super) fn new(options: &'a StatementQueryOptions, operation: JobOperation<'a>) -> Self {
        Self {
            operation,
            options: JobOptions::new(
                options.job_timeout_ms,
                options.labels.as_deref(),
                options.reservation.as_deref(),
            ),
        }
    }
}

/// Fields read from load and copy job responses.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct LoadOrCopyJob {
    job_reference: Option<JobReference>,
    status: Option<JobStatus>,
    statistics: Option<JobStatistics>,
}

#[derive(Debug, Deserialize)]
struct JobStatistics {
    load: Option<RowStatistics>,
    copy: Option<RowStatistics>,
}

#[derive(Debug, Deserialize)]
struct RowStatistics {
    #[serde(
        default,
        alias = "outputRows",
        alias = "copiedRows",
        deserialize_with = "crate::rest::json::optional_json_int"
    )]
    rows: Option<i64>,
}

impl LoadOrCopyJob {
    /// The rows a load or copy wrote, which become adbc.h's `rows_affected`. BigQuery omits the
    /// count for a metadata-only copy, and a negative count is as unknown as an absent one.
    pub(super) fn rows(&self) -> Option<i64> {
        let statistics = self.statistics.as_ref()?;
        let rows = statistics.load.as_ref().or(statistics.copy.as_ref())?.rows?;
        (rows >= 0).then_some(rows)
    }
}

/// Waits for the job whose `jobs.insert` answered `body`, and checks that it succeeded.
///
/// A 2xx proves the job was accepted, but its body may be truncated or malformed. A response that
/// does not decode or names another job is reconciled by fetching the requested job ID, never by
/// resubmitting; if that fails too, the job may still run. A wait that fails links the job, as a
/// query's does.
pub(super) async fn wait_for_submitted(
    client: &RestClient,
    operation: &Operation,
    requested: &JobReference,
    body: &[u8],
    what: &str,
) -> Result<LoadOrCopyJob> {
    let (job, reference) = match decode_resolved_job(body, requested, what) {
        Ok(resolved) => resolved,
        Err(failure) => {
            let recovered = client.recover_job(operation, requested, what, failure).await?;
            decode_resolved_job(&recovered, requested, what).map_err(|failure| may_still_run(failure, requested))?
        }
    };
    // Retain the canonical identity before polling or a later cancellation addresses it.
    operation.register_job(&reference, false)?;
    let mut job = Box::pin(wait_for_job(client, operation, &reference, job, what))
        .await
        .map_err(|failure| with_job_link(failure, Some(&reference)))?;
    if let Some(errors) = job.status.as_mut().and_then(JobStatus::take_terminal_errors) {
        return Err(job_error(
            &format!("BigQuery {what} job failed"),
            job.job_reference.as_ref(),
            &errors,
        ));
    }
    Ok(job)
}

fn decode_resolved_job(body: &[u8], requested: &JobReference, what: &str) -> Result<(LoadOrCopyJob, JobReference)> {
    let context = format!("the BigQuery {what} job response");
    let job: LoadOrCopyJob = decode_json(body, &context)?;
    let reference = requested.confirm(job.job_reference.as_ref(), &context)?;
    Ok((job, reference))
}

const POLL_DELAYS: Schedule = Schedule::new(Duration::from_millis(100), Duration::from_secs(1), 2);

/// [`RestClient::poll_job`] handles transient failures, including a newly submitted job's 404, for one
/// poll. This loop sets the polling cadence and outlasts polls that run out of retries, since
/// ending the wait cancels the job.
async fn wait_for_job(
    client: &RestClient,
    operation: &Operation,
    reference: &JobReference,
    mut job: LoadOrCopyJob,
    what: &str,
) -> Result<LoadOrCopyJob> {
    let mut polls = 0;
    let mut outage = client.wait_outage(operation);
    loop {
        if job.status.as_ref().is_some_and(JobStatus::is_done) {
            operation.register_job(reference, true)?;
            return Ok(job);
        }
        polls += 1;
        operation.sleep(POLL_DELAYS.limit(polls)).await?;
        let started = tokio::time::Instant::now();
        match client.poll_job(operation, reference, what).await {
            Ok(body) => {
                outage.end();
                job = decode_polled_job(&body, reference, what)?;
            }
            Err(failure) => outage.outlast(failure, reference, started)?,
        }
    }
}

fn decode_polled_job(body: &[u8], reference: &JobReference, what: &str) -> Result<LoadOrCopyJob> {
    let (job, _) = decode_resolved_job(body, reference, what)?;
    let problem = match job.status.as_ref().map(|status| status.state.as_str()) {
        Some("PENDING" | "RUNNING" | "DONE") => return Ok(job),
        Some(state) if !state.is_empty() => {
            format!("returned unknown state {state:?}; expected PENDING, RUNNING, or DONE")
        }
        _ => "contained no state".to_owned(),
    };
    Err(invalid_data(format!(
        "BigQuery {what} job {} poll {problem}",
        job_name(reference)
    )))
}

#[cfg(test)]
mod tests;
