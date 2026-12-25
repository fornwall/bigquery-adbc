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

use crate::cancellation::{Operation, UNCANCELLABLE};
use crate::error::invalid_data;
use crate::options::ParameterMode;
use crate::parameters::{QueryParameters, parameter_schema};

mod context;
mod execute;
mod options;
mod partition;
mod progress;
mod reader;
mod request;
mod response;
mod rest_reader;
mod transaction_end;
mod wait;

#[cfg(feature = "internals")]
pub(crate) mod benchmark;

use execute::{Execution, QUERY_FAILED};
use partition::{decode_partition, encode_partition};
use reader::result_reader;
use request::ResultMode;

pub(crate) use context::{ExecutionContext, StatementQueryContext};
pub(crate) use options::{QualifiedTableName, StatementQueryOptions};
pub(crate) use progress::ExecutionProgress;
pub(crate) use rest_reader::empty_reader;

/// Runs a statement's query, returning its reader and the row count `AdbcStatementExecuteQuery`
/// reports (see [`reported_rows`]). The count is `None` for DDL, a dry run, and a query that
/// writes to a destination table.
pub(crate) fn execute_query(
    context: StatementQueryContext<'_>,
    sql: &str,
    parameters: QueryParameters,
) -> Result<(Box<dyn RecordBatchReader + Send + 'static>, Option<i64>)> {
    let complete = execute::execute_statement(
        context,
        sql,
        parameters,
        if context.options.destination_table.is_some() {
            ResultMode::Metadata
        } else {
            ResultMode::Rows
        },
    )?;
    let rows_affected = reported_rows(&complete, context.options);
    if context.options.dry_run {
        return Ok((empty_reader(dry_run_schema(&complete)?), None));
    }
    let execution = Execution::new(context.execution, context.operation, context.progress, QUERY_FAILED)?;
    let reader = result_reader(execution, complete)?;
    Ok((reader, rows_affected))
}

#[derive(Debug)]
pub(crate) struct QueryPartition {
    pub(crate) descriptor: Vec<u8>,
    pub(crate) schema: Schema,
    pub(crate) rows_affected: Option<i64>,
}

pub(crate) fn execute_partition(
    context: StatementQueryContext<'_>,
    sql: &str,
    parameters: QueryParameters,
) -> Result<QueryPartition> {
    let complete = execute::execute_statement(context, sql, parameters, ResultMode::Job)?;
    let job_reference = complete
        .job_reference
        .as_ref()
        .expect("`ResultMode::Job` rejects a response that names no job");
    let descriptor = encode_partition(job_reference, context.execution.result_options)?;
    Ok(QueryPartition {
        descriptor,
        schema: complete.result_schema()?.as_ref().clone(),
        rows_affected: reported_rows(&complete, context.options),
    })
}

/// The row count a completed, non-dry query reports: DML's `numDmlAffectedRows` (0 included), else
/// the result's `totalRows`, as PEP 249 defines `cursor.rowcount` for a result set.
///
/// BigQuery sends `totalRows` on every completed response that describes a result, including
/// `maxResults=0` and a script's final `SELECT`, and omits it for DML, DDL and other scripts. For a
/// query with a destination table it counts the whole table, so the result's count is unknown.
fn reported_rows(metadata: &response::QueryResponse, options: &StatementQueryOptions) -> Option<i64> {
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
    context: &ExecutionContext,
    operation: &Operation,
    partition: &[u8],
) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
    let (reference, result_options) = decode_partition(partition)?;
    let context = ExecutionContext {
        result_options,
        ..context.clone()
    };
    let progress = ExecutionProgress::default();
    let execution = Execution::new(
        &context,
        operation,
        &progress,
        "reading BigQuery query partition failed",
    )?;
    result_reader(execution, execution.attach(reference)?)
}

/// Runs a statement the driver issues itself (session control, ingest DDL) for its effect. Without
/// `wait`, one in a session is only submitted.
/// A nonzero `job_timeout_ms` has BigQuery stop the job at that age.
pub(crate) fn execute_driver_statement(
    context: &ExecutionContext,
    operation: &Operation,
    session_id: Option<&str>,
    sql: &str,
    job_timeout_ms: i64,
    wait: bool,
) -> Result<()> {
    let options = StatementQueryOptions {
        job_timeout_ms,
        ..StatementQueryOptions::default()
    };
    let results = if wait { ResultMode::Outcome } else { ResultMode::Nothing };
    execute::execute_driver_query(context, operation, session_id, sql, &options, results, QUERY_FAILED).map(drop)
}

pub(crate) fn execute_update(
    context: StatementQueryContext<'_>,
    sql: &str,
    parameters: QueryParameters,
) -> Result<Option<i64>> {
    let complete = execute::execute_statement(context, sql, parameters, ResultMode::Metadata)?;
    Ok(complete
        .num_dml_affected_rows
        .and_then(known_count)
        .filter(|_| !context.options.dry_run))
}

pub(crate) fn execute_schema(
    context: StatementQueryContext<'_>,
    sql: &str,
    parameters: QueryParameters,
) -> Result<Schema> {
    let metadata = execute::execute_statement(context, sql, parameters, ResultMode::DryRun)?;
    dry_run_schema(&metadata).map(|schema| schema.as_ref().clone())
}

pub(crate) fn execute_parameter_schema(
    context: StatementQueryContext<'_>,
    sql: &str,
    mode: ParameterMode,
) -> Result<Schema> {
    // Without values, BigQuery infers the type of every placeholder.
    let placeholders = QueryParameters {
        mode: Some(mode),
        values: Vec::new(),
    };
    let metadata = execute::execute_statement(context, sql, placeholders, ResultMode::DryRun)?;
    let parameters = metadata
        .undeclared_query_parameters
        .as_deref()
        .ok_or_else(|| invalid_data("BigQuery parameter schema dry run completed without query statistics"))?;
    parameter_schema(parameters)
}

fn dry_run_schema(metadata: &response::QueryResponse) -> Result<arrow_schema::SchemaRef> {
    if metadata.schema.is_none() && metadata.statement_type.is_empty() {
        return Err(invalid_data("a BigQuery dry run completed without a result schema"));
    }
    metadata.described_schema()
}

/// Creates a BigQuery session with `BEGIN TRANSACTION` as its first statement, outside any
/// cancellation, and returns the session's ID: one job both creates the session and begins the
/// transaction in it.
///
/// The job is named, so a lost answer recovers this job and its session rather than creating
/// another. Its response names the session while the job still runs, and a recovered job resource
/// names it too.
pub(crate) fn begin_in_new_session(context: &ExecutionContext) -> Result<Arc<str>> {
    let options = StatementQueryOptions {
        create_session: true,
        ..StatementQueryOptions::default()
    };
    let metadata = execute::execute_driver_query(
        context,
        &UNCANCELLABLE,
        None,
        "BEGIN TRANSACTION",
        &options,
        ResultMode::Outcome,
        "beginning a BigQuery transaction in a new session failed",
    )?;
    metadata
        .session_id()
        .map(Arc::from)
        .ok_or_else(|| invalid_data("BigQuery began a transaction in a new session without returning the session's ID"))
}

#[cfg(test)]
mod tests;
