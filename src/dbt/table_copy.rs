//! The table copy: one copy job from `adbc.bigquery.copy_table.source` to `.destination`.
//!
//! A copy job bills no bytes, keeps the source's partitioning, clustering, and column metadata,
//! and can address one partition with a `table$20240101` decorator, which GoogleSQL cannot name.
//! dbt's `bq_copy_partitions` macro relies on that.

use adbc_core::error::Result;
use serde::Serialize;

use super::jobs::{JobConfiguration, JobOperation, in_job_location, wait_for_submitted};
use super::statement::Run;
use crate::connection::Namespace;
use crate::options::BigQueryStatementOption as Key;
use crate::query::QualifiedTableName;
use crate::rest::jobs::JobRequest;
use crate::rest::metadata::TableId;
use crate::statement::OptionOnlyOutcome;

/// Submits the copy job and waits for it, answering the rows BigQuery reports copying, if any, and
/// the job.
pub(crate) fn run(run: &Run<'_>) -> Result<OptionOnlyOutcome> {
    let table =
        |option: Key| QualifiedTableName::parse_option(option.as_str(), run.required(option)?, &Namespace::default());
    let source = table(Key::CopyTableSource)?;
    let destination = table(Key::CopyTableDestination)?;
    // The copy runs where its destination is; a source elsewhere fails with BigQuery's own error.
    in_job_location(run, &destination, "copy", |reference| {
        let configuration = JobConfiguration::new(
            run.query_options,
            JobOperation::Copy(CopyConfiguration {
                source_table: source.id(),
                destination_table: destination.id(),
                create_disposition: run.query_options.create_disposition.as_str(),
                write_disposition: run.required(Key::CopyTableWriteDisposition)?,
            }),
        );
        let request =
            JobRequest::new(reference, &configuration, "the BigQuery table copy job")?.writing(destination.id());
        let context = run.context;
        context.runtime.block_on(async {
            let client = context.state.rest_client(&context.runtime)?;
            let (reference, body) = client.insert_job(run.operation, request, run.what).await?;
            let job = wait_for_submitted(client, run.operation, &reference, &body, run.what).await?;
            Ok(OptionOnlyOutcome::job(job.rows(), reference.job_id))
        })
    })
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct CopyConfiguration<'a> {
    source_table: TableId<'a>,
    destination_table: TableId<'a>,
    create_disposition: &'static str,
    write_disposition: &'a str,
}

#[cfg(test)]
mod tests;
