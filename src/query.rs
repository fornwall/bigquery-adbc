//! BigQuery query execution: building and sending queries, describing their jobs, and turning
//! their results into readers.
//!
//! REST result schemas and rows are converted to Arrow by [`crate::rows`]; large results are
//! served as Arrow directly by [`crate::storage_read`], and [`reader`] picks one per query. Small
//! complete REST results convert lazily; other results use the pipeline in [`crate::pipeline`].

use std::sync::Arc;

use adbc_core::error::Result;
use arrow_array::RecordBatchReader;
use arrow_schema::Schema;

use crate::cancellation::Operation;
use crate::clients::ClientState;
use crate::error::invalid_data;
use crate::identifiers::ProjectIdentifier;
use crate::options::ParameterMode;
use crate::parameters::{QueryParameters, parameter_schema};
use crate::runtime::SharedRuntime;

mod context;
mod execute;
mod job_metadata;
mod options;
mod pager;
mod partition;
mod progress;
mod reader;
mod request;
mod response;
mod rest_buffer;
mod transaction_end;
mod wait;

#[cfg(feature = "benchmark")]
pub(crate) mod benchmark;

use job_metadata::{result_schema, schema_with_rest_metadata};
use partition::{decode_partition, encode_partition};
use reader::reader_from_rest_query;
use request::ResultMode;

pub(crate) use context::{ExecutionContext, QueryScope, StatementQueryContext};
pub(crate) use options::{QualifiedTableName, QueryDefaults, StatementQueryOptions};
pub(crate) use progress::ExecutionProgress;
pub(crate) use rest_buffer::empty_reader;

/// Runs a statement's query, returning its reader and the row count `AdbcStatementExecuteQuery`
/// reports (see [`reported_rows`]). The count is `None` for DDL, a dry run, and a query that
/// writes to a destination table.
pub(crate) fn execute_query(
    context: StatementQueryContext<'_>,
    sql: &Arc<str>,
    parameters: Option<QueryParameters>,
) -> Result<(Box<dyn RecordBatchReader + Send + 'static>, Option<i64>)> {
    let complete = execute::execute_statement(
        context,
        sql,
        parameters,
        if context.options.dry_run || context.options.destination_table.is_some() {
            ResultMode::Metadata
        } else {
            ResultMode::Rows
        },
    )?;
    let rows_affected = reported_rows(&complete.metadata, context.options);
    if context.options.dry_run {
        return Ok((empty_reader(dry_run_schema(&complete.metadata)?), None));
    }
    let reader = reader_from_rest_query(
        context.execution,
        complete,
        Some(context.operation.clone()),
        context.progress,
    )?;
    Ok((reader, rows_affected))
}

#[derive(Debug)]
pub(crate) struct QueryPartition {
    pub(crate) descriptor: Vec<u8>,
    pub(crate) schema: Schema,
    pub(crate) rows_affected: Option<i64>,
}

pub(crate) fn execute_query_partition_with_parameters(
    context: StatementQueryContext<'_>,
    sql: &Arc<str>,
    parameters: Option<QueryParameters>,
) -> Result<QueryPartition> {
    let complete = execute::execute_statement(context, sql, parameters, ResultMode::Job)?;
    let metadata = &complete.metadata;
    let job_reference = metadata
        .job_reference
        .as_ref()
        .expect("`ResultMode::Job` rejects a response that names no job");
    let descriptor = encode_partition(job_reference, context.execution.result_options)?;
    let schema = result_schema(
        metadata.schema.as_ref(),
        &metadata.statement_type,
        "BigQuery partitioned query",
    )?;
    Ok(QueryPartition {
        descriptor,
        schema: schema.as_ref().clone(),
        rows_affected: reported_rows(metadata, context.options),
    })
}

/// The row count a completed, non-dry query reports: DML's `numDmlAffectedRows` (0 included), else
/// the result's `totalRows`, as PEP 249 defines `cursor.rowcount` for a result set.
///
/// BigQuery sends `totalRows` on every completed response that describes a result, including
/// `maxResults=0` and a script's final `SELECT`, and omits it for DML, DDL and other scripts. For a
/// query with a destination table it counts the whole table (observed, not documented), so that
/// count is unknown.
fn reported_rows(metadata: &response::QueryMetadata, options: &StatementQueryOptions) -> Option<i64> {
    if let Some(affected) = metadata.num_dml_affected_rows {
        return known_count(affected);
    }
    if options.destination_table.is_some() {
        return None;
    }
    // A count past `i64::MAX` is reported as unknown.
    metadata
        .total_rows
        .and_then(|total_rows| i64::try_from(total_rows).ok())
}

/// A count from the wire, unless it is negative: adbc.h's `rows_affected` is a count or -1 for
/// unknown, so no other negative value may reach the caller.
fn known_count(count: i64) -> Option<i64> {
    (count >= 0).then_some(count)
}

/// Reads a partition with the result options of the statement that created it, not the reading
/// connection's.
pub(crate) fn read_query_partition(
    execution: &ExecutionContext,
    operation: &Operation,
    partition: &[u8],
) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
    let (reference, result_options) = decode_partition(partition)?;
    let execution = &ExecutionContext {
        result_options,
        ..execution.clone()
    };
    let complete = execute::attach(execution, &reference, operation)?;
    reader_from_rest_query(execution, complete, Some(operation.clone()), None)
}

/// Runs a statement the driver issues itself (session control, ingest DDL) for its effect.
/// A nonzero `job_timeout_ms` has BigQuery stop the job at that age.
///
/// Session control runs as a named job. BigQuery does not deduplicate `BEGIN`, `COMMIT` or
/// `ROLLBACK TRANSACTION` by `jobs.query` request ID, so replaying one whose answer was lost runs
/// it again, and that run's failure hides that the first took effect. A replayed job ID answers
/// 409, which leaves the first job's own verdict to read.
pub(crate) fn execute_driver_statement(
    runtime: &SharedRuntime,
    state: &Arc<ClientState>,
    scope: QueryScope<'_>,
    operation: Option<&Operation>,
    sql: &str,
    job_timeout_ms: i64,
) -> Result<()> {
    let options = StatementQueryOptions {
        job_timeout_ms,
        named_job: scope.session_id.is_some(),
        ..StatementQueryOptions::default()
    };
    execute::execute_driver_query(
        runtime,
        state,
        scope,
        operation,
        sql,
        &options,
        "BigQuery query execution failed",
    )?;
    Ok(())
}

pub(crate) fn execute_update_with_parameters(
    context: StatementQueryContext<'_>,
    sql: &Arc<str>,
    parameters: Option<QueryParameters>,
) -> Result<Option<i64>> {
    let complete = execute::execute_statement(context, sql, parameters, ResultMode::Metadata)?;
    Ok(complete
        .metadata
        .num_dml_affected_rows
        .and_then(known_count)
        .filter(|_| !context.options.dry_run))
}

pub(crate) fn execute_schema(
    context: StatementQueryContext<'_>,
    sql: &Arc<str>,
    parameters: Option<QueryParameters>,
) -> Result<Schema> {
    let metadata = describe_query(context, sql, parameters)?;
    dry_run_schema(&metadata).map(|schema| schema.as_ref().clone())
}

pub(crate) fn execute_parameter_schema(
    context: StatementQueryContext<'_>,
    sql: &Arc<str>,
    mode: ParameterMode,
) -> Result<Schema> {
    let metadata = describe_query(
        context,
        sql,
        Some(QueryParameters {
            mode,
            values: Vec::new(),
        }),
    )?;
    let parameters = metadata
        .undeclared_query_parameters
        .as_deref()
        .ok_or_else(|| invalid_data("BigQuery parameter schema dry run completed without query statistics"))?;
    parameter_schema(parameters)
}

/// Both schema discovery calls describe the query without consuming rows or changing the
/// statement's configured dry-run setting. An empty parameter list leaves placeholders for
/// BigQuery to infer; typed parameters constrain the result schema.
fn describe_query(
    context: StatementQueryContext<'_>,
    sql: &Arc<str>,
    parameters: Option<QueryParameters>,
) -> Result<response::QueryMetadata> {
    let options = StatementQueryOptions {
        dry_run: true,
        ..context.options.clone()
    };
    execute::execute_statement(
        StatementQueryContext {
            options: &options,
            ..context
        },
        sql,
        parameters,
        ResultMode::Metadata,
    )
    .map(|complete| complete.metadata)
}

fn dry_run_schema(metadata: &response::QueryMetadata) -> Result<arrow_schema::SchemaRef> {
    const CONTEXT: &str = "BigQuery dry run";
    if metadata.schema.is_none() && metadata.statement_type.is_empty() {
        return Err(invalid_data(format!("{CONTEXT} completed without a result schema")));
    }
    result_schema(metadata.schema.as_ref(), &metadata.statement_type, CONTEXT)
        .map(|schema| schema_with_rest_metadata(schema, metadata))
}

/// Creates a BigQuery session with `BEGIN TRANSACTION` as its first statement, outside any
/// cancellation, and returns the session's ID: one job both creates the session and begins the
/// transaction in it.
///
/// The job is named, as the driver's other session control is (see [`execute_driver_statement`]),
/// so a lost answer recovers this job and its session rather than creating another. Its response
/// names the session while the job still runs, and a recovered job resource names it too.
pub(crate) fn begin_in_new_session(
    runtime: &SharedRuntime,
    state: &Arc<ClientState>,
    billing_project_id: Option<&ProjectIdentifier>,
    location: Option<&str>,
) -> Result<Arc<str>> {
    let options = StatementQueryOptions {
        create_session: true,
        named_job: true,
        ..StatementQueryOptions::default()
    };
    let metadata = execute::execute_driver_query(
        runtime,
        state,
        QueryScope {
            billing_project_id,
            location,
            ..QueryScope::default()
        },
        None,
        "BEGIN TRANSACTION",
        &options,
        "beginning a BigQuery transaction in a new session failed",
    )?;
    metadata
        .session_id
        .as_deref()
        .map(Arc::from)
        .ok_or_else(|| invalid_data("BigQuery began a transaction in a new session without returning the session's ID"))
}

#[cfg(test)]
mod tests;
