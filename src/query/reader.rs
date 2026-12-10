//! The reader for a completed query's rows: Storage Read for a paginated result or a row too
//! large for REST, and the resident REST response for a complete result.

use adbc_core::error::{Result, Status};
use arrow_array::RecordBatchReader;
use arrow_schema::SchemaRef;

use crate::cancellation::Operation;
use crate::diag::diag;
use crate::error::{error, invalid_argument, job_name, with_job_link};
use crate::pipeline::spawn_result_reader;
use crate::rest::jobs::JobReference;
use crate::storage_read::{self, Opened, ResultTable};

use super::execute::CompletedQuery;
use super::response::{INLINE_RESULT_BYTES, INLINE_RESULT_ROWS, JobResponse};
use super::rest_reader::{Pager, deliver_pages, empty_reader, resident_reader};
use super::wait::fetch_job;
use super::{ExecutionContext, ExecutionProgress};

/// Returns the reader for a completed query's rows.
pub(super) fn result_reader(
    execution: &ExecutionContext,
    complete: CompletedQuery,
    operation: &Operation,
    progress: Option<&ExecutionProgress>,
) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
    let reference = complete.metadata.job_reference.clone();
    open(execution, complete, operation, progress).map_err(|failure| with_job_link(failure, reference.as_ref()))
}

fn open(
    execution: &ExecutionContext,
    complete: CompletedQuery,
    operation: &Operation,
    progress: Option<&ExecutionProgress>,
) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
    let CompletedQuery {
        mut metadata,
        page,
        mut job,
    } = complete;
    let reference = metadata.job_reference.clone();
    let rows_exceed_rest = metadata.rows_exceed_rest;
    // Later rows can exceed REST's row limit even when the first page is narrow. Choose the
    // reader before emitting any rows: switching midway would require matching row order across
    // the two APIs to avoid omissions or duplicates.
    let storage_read = reference.as_ref().filter(|reference| {
        (rows_exceed_rest || page.page_token.is_some())
            && execution.result_options.use_storage_read
            && metadata.schema.as_ref().is_some_and(|schema| !schema.fields.is_empty())
            && !execution.state.storage_read_disabled(&reference.project_id)
    });

    // The job names the table that Storage Read reads, the statement type if no response did, and
    // the costs that a completing poll omits. BigQuery omits zero-valued statistics, so a missing
    // cost alone does not justify the request and stays unreported.
    if job.is_none()
        && let Some(reference) = &reference
        && (storage_read.is_some() || metadata.statement_type.is_empty() || metadata.completed_by_poll)
    {
        job = describe_job(execution, operation, reference)?;
        if let Some(job) = &mut job {
            metadata.absorb_job(job);
            if job.is_done()
                && let Some(progress) = progress
            {
                progress.complete(job.total_bytes_processed());
            }
        }
    }
    let schema = metadata.described_schema()?;

    // DML, DDL, metadata-only and empty SELECT results need no producer, queue or conversion
    // permits. An empty page with a continuation token can still lead to rows.
    if page.rows.is_empty() && page.page_token.is_none() && !rows_exceed_rest {
        return Ok(empty_reader(schema));
    }

    let refusal = match storage_read {
        None => None,
        Some(reference) => match open_storage_read(execution, operation, reference, job.as_ref(), &schema)? {
            Opened::Reader(reader) => {
                diag!(
                    Debug,
                    "reading BigQuery job {} through Storage Read",
                    job_name(reference)
                );
                return Ok(reader);
            }
            Opened::Fallback(reason) => Some(reason),
        },
    };
    if rows_exceed_rest {
        return Err(rows_exceed_rest_error(refusal));
    }
    if let Some(reason) = refusal {
        diag!(Warn, "reading BigQuery results over REST: {}", reason.message);
    }

    // Only a terminal page proves that all rows are resident; totalRows may be stale. Bound
    // both rows and encoded bytes so a wide single row still uses the buffered pipeline.
    if page.page_token.is_none() && page.rows.len() <= INLINE_RESULT_ROWS && page.encoded_len <= INLINE_RESULT_BYTES {
        return Ok(resident_reader(
            execution.runtime.clone(),
            schema,
            Some(operation.clone()),
            page.rows,
        ));
    }

    if page.page_token.is_some()
        && let Some(reference) = &reference
    {
        diag!(
            Debug,
            "fetching further REST pages of BigQuery job {}",
            job_name(reference)
        );
    }
    let pager = Pager {
        client: execution.state.rest_job_client(&execution.runtime)?,
        reference,
        operation: Some(operation.clone()),
        rows: page.rows.into_iter(),
        page_token: page.page_token,
    };
    Ok(spawn_result_reader(
        execution.runtime.clone(),
        schema,
        Some(operation.clone()),
        |sink| deliver_pages(pager, sink, execution.result_options),
    ))
}

/// Opens the table that holds the results of `job`.
fn open_storage_read(
    execution: &ExecutionContext,
    operation: &Operation,
    reference: &JobReference,
    job: Option<&JobResponse>,
    schema: &SchemaRef,
) -> Result<Opened> {
    let table = job.and_then(|job| {
        Some(ResultTable {
            table: job.destination_table()?.clone(),
            job_end: job.end_time(),
        })
    });
    let Some(table) = table else {
        return Ok(Opened::Fallback(error(
            "the table that holds the result is unknown",
            Status::IO,
        )));
    };
    storage_read::reader(
        &execution.runtime,
        &execution.state,
        Some(operation),
        storage_read::max_stream_count(execution.result_options.unordered_read),
        reference,
        table,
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

/// Fetches the job of a query that has already run, so only cancellation fails: anything else must
/// not report executed DML as failed. The request is retried, so that one transient error does not
/// cost a large result its Storage Read.
fn describe_job(
    execution: &ExecutionContext,
    operation: &Operation,
    reference: &JobReference,
) -> Result<Option<JobResponse>> {
    let client = execution.state.rest_job_client(&execution.runtime)?;
    let job = fetch_job(&client, Some(operation), reference, "query metadata");
    match execution.runtime.block_on(job) {
        Ok(job) => Ok(Some(job)),
        Err(source) if source.status == Status::Cancelled => Err(source),
        Err(source) => {
            // Storage Read needs this request for its table, and a denial would recur on every
            // query, so stop trying for the project rather than pay for the denial per query.
            if source.status == Status::Unauthorized {
                execution.state.disable_storage_read(&reference.project_id);
            }
            diag!(Warn, "a BigQuery result lacks some of its job's statistics: {source}");
            Ok(None)
        }
    }
}

#[cfg(test)]
mod tests;
