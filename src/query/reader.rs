//! The reader for a completed query's rows: Storage Read for a paginated result or a row too
//! large for REST, and the resident REST response for a complete result.

use adbc_core::error::{Result, Status};
use arrow_array::RecordBatchReader;
use arrow_schema::SchemaRef;

use crate::diag::diag;
use crate::error::{error, invalid_argument, job_name, with_job_link};
use crate::pipeline::spawn_result_reader;
use crate::rest::jobs::JobReference;
use crate::storage_read::{self, ResultTable, Unopened};

use super::ExecutionContext;
use super::execute::Execution;
use super::response::{INLINE_RESULT_BYTES, JobResponse, QueryResponse};
use super::rest_reader::{Pager, ResidentReader, deliver_pages, empty_reader};

/// Returns the reader for a completed query's rows.
pub(super) fn result_reader(
    execution: Execution<'_>,
    complete: QueryResponse,
) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
    let reference = complete.job_reference.clone();
    open(execution, complete).map_err(|failure| with_job_link(failure, reference.as_ref()))
}

fn open(execution: Execution<'_>, mut complete: QueryResponse) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
    let ExecutionContext {
        runtime,
        state,
        result_options,
        ..
    } = execution.context;
    let reference = complete.job_reference.clone();
    let rows_exceed_rest = complete.rows_exceed_rest;
    let last_page = complete.page_token.is_empty();
    // Later rows can exceed REST's row limit even when the first page is narrow. Choose the
    // reader before emitting any rows: switching midway would require matching row order across
    // the two APIs to avoid omissions or duplicates.
    let storage_read = reference.as_ref().filter(|reference| {
        (rows_exceed_rest || !last_page)
            && result_options.use_storage_read
            && complete.schema.as_ref().is_some_and(|schema| !schema.fields.is_empty())
            && !state.storage_read_disabled(&reference.project_id)
    });

    // The job names the table that Storage Read reads, the statement type if no response did, and
    // the costs that a completing poll omits. BigQuery omits zero-valued statistics, so a missing
    // cost alone does not justify the request and stays unreported.
    if complete.job.is_none()
        && (storage_read.is_some() || complete.statement_type.is_empty() || complete.completed_by_poll)
    {
        runtime.block_on(execution.describe_job(&mut complete))?;
        if let Some(job) = complete.job.as_ref().filter(|job| job.is_done()) {
            execution.progress.complete(job.total_bytes_processed());
        }
    }
    let schema = complete.described_schema()?;
    let mut rows = complete.rows;

    // DML, DDL, metadata-only and empty SELECT results need no producer, queue or conversion
    // permits. An empty page with a continuation token can still lead to rows.
    if rows.is_empty() && last_page && !rows_exceed_rest {
        return Ok(empty_reader(schema));
    }

    let mut refusal = None;
    if let Some(reference) = storage_read {
        match open_storage_read(execution, reference, complete.job.as_ref(), &schema) {
            Ok(reader) => {
                diag!(
                    Debug,
                    "reading BigQuery job {} through Storage Read",
                    job_name(reference)
                );
                return Ok(reader);
            }
            Err(Unopened::Failed(failure)) => return Err(failure),
            Err(Unopened::Refused(reason)) => refusal = Some(reason),
        }
    }
    if rows_exceed_rest {
        return Err(rows_exceed_rest_error(refusal));
    }
    if let Some(reason) = refusal {
        diag!(Warn, "reading BigQuery results over REST: {}", reason.message);
    }

    // Only a terminal page proves that all rows are resident; totalRows may be stale.
    if last_page
        && let [batch] = rows.as_slice()
        && batch.allocated_bytes() <= INLINE_RESULT_BYTES
    {
        return Ok(Box::new(ResidentReader {
            runtime: runtime.clone(),
            schema,
            operation: execution.operation.clone(),
            rows: rows.pop(),
        }));
    }

    if !last_page && let Some(reference) = &reference {
        diag!(
            Debug,
            "fetching further REST pages of BigQuery job {}",
            job_name(reference)
        );
    }
    let pager = Pager {
        client: execution.client.clone(),
        reference,
        rows: rows.into_iter(),
        page_token: complete.page_token,
    };
    Ok(spawn_result_reader(
        runtime.clone(),
        schema,
        execution.operation.clone(),
        |sink| deliver_pages(pager, sink, *result_options),
    ))
}

/// Opens the table that holds the results of `job`.
fn open_storage_read(
    execution: Execution<'_>,
    reference: &JobReference,
    job: Option<&JobResponse>,
    schema: &SchemaRef,
) -> std::result::Result<Box<dyn RecordBatchReader + Send + 'static>, Unopened> {
    let table = job.and_then(|job| {
        Some(ResultTable {
            table: job.destination_table()?.clone(),
            job_end: job.end_time(),
        })
    });
    let Some(table) = table else {
        return Err(Unopened::Refused(error(
            "the table that holds the result is unknown",
            Status::IO,
        )));
    };
    storage_read::reader(
        &execution.context.runtime,
        &execution.context.state,
        execution.operation,
        storage_read::max_stream_count(execution.context.result_options.unordered_read),
        reference,
        &table,
        schema.clone(),
    )
}

/// Reports a result only Storage Read can return, when it did not. With the reason a read session
/// failed, the error keeps that reason's status, so a transient refusal stays retryable; without
/// one, Storage Read was disabled.
fn rows_exceed_rest_error(storage_read_failure: Option<adbc_core::error::Error>) -> adbc_core::error::Error {
    const CONTEXT: &str = "BigQuery cannot return this result over REST because a row exceeds its 20 MiB limit";
    match storage_read_failure {
        Some(mut reason) => {
            reason.message = format!("{CONTEXT}, and Storage Read could not read it: {}", reason.message);
            reason
        }
        None => invalid_argument(format!("{CONTEXT}; {}", storage_read_remedy())),
    }
}

/// How to read a result that has a row too large for REST.
pub(super) fn storage_read_remedy() -> String {
    format!(
        "it can only be read through the Storage Read API: set {} to false and grant \
         bigquery.readsessions.create",
        crate::options::BigQueryStatementOption::UseStorageApiDisabledClient.as_str()
    )
}

#[cfg(test)]
mod tests;
