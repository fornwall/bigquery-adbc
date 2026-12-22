//! ADBC statement construction and execution.
//!
//! [`options`] implements ADBC `Optionable` and dispatches statement option keys.

mod operations;
mod options;
mod parameter_stream;
pub(crate) mod sql_text;

use std::cell::RefCell;
use std::sync::Arc;

use adbc_core::constants::ADBC_CONNECTION_OPTION_AUTOCOMMIT;
use adbc_core::error::Result;
use adbc_core::{CancelHandle, PartitionedResult, Statement};
use arrow_array::{RecordBatch, RecordBatchIterator, RecordBatchReader};
use arrow_schema::{Schema, SchemaRef};

use crate::cancellation::{Cancellation, Operation, OperationCancelHandle, operation_reader};
use crate::connection::{CurrentNamespace, Namespace};
use crate::dbt::statement::DbtOptions;
use crate::error::{invalid_state, not_implemented};
use crate::ingest::{IngestContext, IngestOptions};
use crate::metadata;
use crate::options::{BigQueryStatementOption, ParameterMode};
use crate::parameters::{QueryParameters, parameters_for_schema};
use crate::query::{
    ExecutionContext, ExecutionProgress, QueryDefaults, StatementQueryContext, StatementQueryOptions, empty_reader,
    execute_parameter_schema, execute_partition, execute_query, execute_schema, execute_update,
};
use crate::transaction::TransactionState;
use crate::types::validate_schema_nesting;

use operations::OptionOnlyOperation;
pub(crate) use operations::OptionOnlyOutcome;
use parameter_stream::{
    BoundStream, ParameterBinding, ParameterRows, ParameterizedRecordBatchReader, add_rows_affected,
    explain_parameters, require_same_result_schema,
};
use sql_text::{normalize_sql, require_sql};

struct CachedParameterSchema {
    namespace: Namespace,
    session_id: Option<Arc<str>>,
    schema: Schema,
}

/// An ADBC statement: GoogleSQL text or a bulk ingest, with its bound data and options.
///
/// Created by [`Connection::new_statement`](adbc_core::Connection::new_statement).
pub struct BigQueryStatement {
    /// A snapshot of the connection's context, which statement options shadow. Its current
    /// catalog and schema are refreshed from `namespace` on each use.
    context: ExecutionContext,
    namespace: Arc<CurrentNamespace>,
    query_options: StatementQueryOptions,
    transaction: Arc<TransactionState>,
    cancellation: Arc<Cancellation>,
    sql: Option<Arc<str>>,
    ingest: IngestOptions,
    dbt: DbtOptions,
    parameter_mode: ParameterMode,
    parameters: ParameterBinding,
    /// The memoized [`Statement::get_parameter_schema`] dry run, with the namespace and session it
    /// resolved names against. `set_option` and `set_sql_query` drop it; a cell because the
    /// accessor takes `&self`.
    parameter_schema: RefCell<Option<CachedParameterSchema>>,
    /// Published through `adbc.statement.exec.progress` and `adbc.statement.exec.max_progress`.
    /// Shared with the export layer, which reads it without taking the statement's state lock.
    pub(crate) progress: Arc<ExecutionProgress>,
    /// Stored and read back but inert: a failed job's error carries its console link regardless.
    /// It cannot be refused, because dbt 2.0 sets it on every BigQuery statement it executes.
    link_failed_job: bool,
}

impl std::fmt::Debug for BigQueryStatement {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("BigQueryStatement")
            .field("context", &self.context)
            .field("query_options", &self.query_options)
            .field("sql", &self.sql)
            .field("ingest", &self.ingest)
            .field("dbt", &self.dbt)
            .field("parameter_mode", &self.parameter_mode)
            .field("parameters", &self.parameters)
            .field("progress", &self.progress.current())
            .field("max_progress", &self.progress.maximum())
            .finish()
    }
}

impl BigQueryStatement {
    pub(crate) fn new(
        context: ExecutionContext,
        namespace: Arc<CurrentNamespace>,
        transaction: Arc<TransactionState>,
    ) -> Self {
        let cancellation = Cancellation::new(context.runtime.clone(), context.state.clone(), "statement");
        Self {
            context,
            namespace,
            query_options: StatementQueryOptions::default(),
            transaction,
            cancellation,
            sql: None,
            ingest: IngestOptions::default(),
            dbt: DbtOptions::default(),
            parameter_mode: ParameterMode::default(),
            parameters: ParameterBinding::default(),
            parameter_schema: RefCell::new(None),
            progress: Arc::default(),
            link_failed_job: false,
        }
    }

    /// Brings the context up to date with the connection's current catalog and schema. Every
    /// `&mut self` entry point that resolves a name calls this first.
    fn refresh_namespace(&mut self) {
        self.context.namespace = self.namespace.get();
    }

    /// The context as [`Self::refresh_namespace`] would leave it, for the `&self` entry points.
    fn current_context(&self) -> ExecutionContext {
        ExecutionContext {
            namespace: self.namespace.get(),
            ..self.context.clone()
        }
    }

    /// Begins every execute entry point: the previous execution's progress no longer applies, and
    /// names resolve in the connection's current namespace. Returns the option-only operation that
    /// runs instead of SQL, if any.
    fn start_execution(&mut self) -> Option<OptionOnlyOperation> {
        self.progress.reset();
        self.refresh_namespace();
        self.active_option_only_operation()
    }

    /// The SQL a query, update or partitioned execute runs and the parameters it runs it with, which
    /// consume the binding unless this is a dry run.
    fn take_query(&mut self) -> Result<(Arc<str>, ParameterRows)> {
        let sql = require_sql(self.sql.as_ref(), "execute")?.clone();
        self.refuse_session_creation()?;
        let rows = self.parameters.rows(self.parameter_mode, self.query_options.dry_run)?;
        Ok((sql, rows))
    }

    /// Refuses `bigquery.query.create_session` in manual-commit mode, where every query runs in
    /// the transaction's session. BigQuery rejects a job that names a session and asks for a new
    /// one, but only after the driver has begun the transaction. Query entry points check this
    /// before consuming bound parameters.
    fn refuse_session_creation(&self) -> Result<()> {
        if self.query_options.create_session && !self.transaction.is_autocommit()? {
            let option = BigQueryStatementOption::CreateSession.as_str();
            return Err(invalid_state(format!(
                "BigQuery option {option} cannot be enabled while \
                 {ADBC_CONNECTION_OPTION_AUTOCOMMIT} is disabled: the statement runs in the \
                 transaction's BigQuery session; set {option} to false or re-enable autocommit",
            )));
        }
        Ok(())
    }

    fn query_defaults(&self) -> QueryDefaults<'_> {
        self.context.statement_defaults(&self.query_options)
    }

    fn query_context<'a>(&'a self, operation: &'a Operation) -> StatementQueryContext<'a> {
        StatementQueryContext {
            execution: &self.context,
            operation,
            options: &self.query_options,
            transaction: &self.transaction,
            progress: Some(&self.progress),
        }
    }

    /// An unqualified ingest target lands where an unqualified name in this statement's SQL
    /// resolves, so the statement's default project and dataset shadow the connection's.
    fn ingest_context<'a>(&'a self, operation: &'a Operation) -> IngestContext<'a> {
        let defaults = self.query_defaults();
        IngestContext {
            runtime: &self.context.runtime,
            state: &self.context.state,
            billing_project_id: self.context.billing_project_id.as_ref(),
            current_catalog: defaults.catalog,
            current_schema: defaults.db_schema,
            location: self.context.location.as_deref(),
            operation,
        }
    }

    /// Runs the statement and returns the result stream with the affected-row count
    /// `AdbcStatementExecuteQuery` reports: a query's result size, DML's affected rows, or -1 when
    /// unknown (DDL, a dry run, a destination-table query, or parameter rows still to run).
    ///
    /// An option-only statement (bulk ingest, table copy, python model) returns an empty-schema
    /// stream rather than a refusal: adbc.h asks such a caller to pass `NULL` for `out`, but the
    /// Rust `ManagedStatement::execute` never does.
    pub(crate) fn execute_with_rows_affected(&mut self) -> Result<(Box<dyn RecordBatchReader + Send + 'static>, i64)> {
        const UNKNOWN_ROWS_AFFECTED: i64 = -1;
        if let Some(operation) = self.start_execution() {
            return self
                .execute_option_only_operation(operation)
                .map(OptionOnlyOutcome::into_result);
        }
        let (sql, mut rows) = self.take_query()?;
        let operation = self.cancellation.begin();
        let Some(parameters) = rows.next(&operation)? else {
            // No parameter row means nothing executed, so the count is known: none, as
            // `execute_update` and `execute_partitions` report it.
            let schema = self.describe(&operation, &sql, rows.schema())?;
            operation.finish();
            return Ok((empty_reader(Arc::new(schema)), 0));
        };
        // The query completes before this returns, and the completing response carries `totalRows`
        // for a result and `numDmlAffectedRows` for DML.
        let (current, mut rows_affected) = execute_query(self.query_context(&operation), &sql, parameters)
            .map_err(|failure| rows.failed_row(failure))?;
        let schema = current.schema();
        if self.query_options.destination_table.is_some() || !returns_rows(&schema) {
            // DML, DDL and destination writes return no rows: run every binding before returning,
            // because callers need not drain an empty stream.
            rows.for_each(&operation, |parameters| {
                let (reader, affected) = execute_query(self.query_context(&operation), &sql, parameters)?;
                require_same_result_schema(&schema, &reader.schema())?;
                rows_affected = add_rows_affected(rows_affected, affected);
                Ok(())
            })?;
        } else if rows.has_next(&operation)? {
            // Later parameter rows execute while the reader is drained, after this call returns, so
            // the reader owns its SQL, and the total is unknown.
            let reader = Box::new(ParameterizedRecordBatchReader {
                context: self.context.clone(),
                query_options: self.query_options.clone(),
                transaction: Arc::clone(&self.transaction),
                sql,
                rows,
                current,
                schema,
                operation: operation.clone(),
            });
            return Ok((operation_reader(reader, operation), UNKNOWN_ROWS_AFFECTED));
        }
        // Draining still issues requests (`jobs.getQueryResults` pages, Storage Read `ReadRows`), so
        // the reader takes prompt cancellation: a cancelled drain must report itself, not end cleanly
        // over a partial result.
        Ok((
            operation_reader(current, operation),
            rows_affected.unwrap_or(UNKNOWN_ROWS_AFFECTED),
        ))
    }

    /// The result schema that a dry run reports for typed nulls of the bound `schema`, so no row is
    /// read. Without one the placeholders are left undeclared for the dry run to type, as
    /// `get_parameter_schema` does; without the parameter mode BigQuery refuses `?`.
    fn describe(&self, operation: &Operation, sql: &Arc<str>, schema: Option<&SchemaRef>) -> Result<Schema> {
        let mode = Some(self.parameter_mode);
        let values = match schema {
            Some(schema) => parameters_for_schema(schema, self.parameter_mode)?,
            None => Vec::new(),
        };
        execute_schema(self.query_context(operation), sql, QueryParameters { mode, values })
            .map_err(|failure| explain_parameters(mode, schema, failure))
    }
}

impl Statement for BigQueryStatement {
    fn bind(&mut self, batch: RecordBatch) -> Result<()> {
        let schema = batch.schema();
        self.bind_stream(Box::new(RecordBatchIterator::new(std::iter::once(Ok(batch)), schema)))
    }

    fn bind_stream(&mut self, reader: BoundStream) -> Result<()> {
        // The bound used everywhere the binding is read later, checked here as the C ABI's import
        // checks it, so a refused schema keeps the previous binding instead of failing at execute.
        validate_schema_nesting(reader.schema().fields(), "bound Arrow")?;
        self.parameters = ParameterBinding::Bound(reader);
        Ok(())
    }

    fn execute(&mut self) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
        // The C ABI entry point calls `execute_with_rows_affected` to report the count.
        self.execute_with_rows_affected().map(|(reader, _)| reader)
    }

    fn execute_update(&mut self) -> Result<Option<i64>> {
        if let Some(operation) = self.start_execution() {
            return self
                .execute_option_only_operation(operation)
                .map(|outcome| outcome.rows_affected);
        }
        let (sql, mut rows) = self.take_query()?;
        self.cancellation.run(|operation| {
            // An empty binding runs nothing, so it affects no row and opens no transaction.
            let mut total = Some(0_i64);
            rows.for_each(operation, |parameters| {
                let affected = execute_update(self.query_context(operation), &sql, parameters)?;
                total = add_rows_affected(total, affected);
                Ok(())
            })?;
            Ok(total)
        })
    }

    fn execute_schema(&mut self) -> Result<Schema> {
        if let Some(operation) = self.start_execution() {
            let schema = operation.result_schema().ok_or_else(|| {
                invalid_state(format!(
                    "a BigQuery {} statement returns no rows, so it has no result schema; clear \
                     {} to describe a SQL query instead",
                    operation.subject(),
                    operation.options(),
                ))
            })?;
            self.cancellation.begin().finish();
            return Ok(schema);
        }
        let sql = require_sql(self.sql.as_ref(), "describe")?;
        self.refuse_session_creation()?;
        self.cancellation
            .run(|operation| self.describe(operation, sql, self.parameters.schema().as_ref()))
    }

    fn execute_partitions(&mut self) -> Result<PartitionedResult> {
        if let Some(operation) = self.start_execution() {
            // Refused rather than run: its rows have no job for a partition to read back.
            if operation.result_schema().is_some() {
                return Err(invalid_state(format!(
                    "a BigQuery {} creates no job to partition; clear {} or use \
                     AdbcStatementExecuteQuery",
                    operation.subject(),
                    operation.options(),
                )));
            }
            let outcome = self.execute_option_only_operation(operation)?;
            return Ok(PartitionedResult {
                partitions: Vec::new(),
                schema: outcome.schema(),
                rows_affected: outcome.rows_affected.unwrap_or(-1),
            });
        }
        // Refused before the binding is read, including an empty stream's schema dry run.
        if self.query_options.dry_run {
            return Err(invalid_state(format!(
                "BigQuery option {} is set, and a dry run creates no job to partition; unset it, or \
                 validate the query with AdbcStatementExecuteSchema",
                BigQueryStatementOption::DryRun.as_str()
            )));
        }
        let (sql, mut rows) = self.take_query()?;
        self.cancellation.run(|operation| {
            let mut partitions = Vec::new();
            let mut schema: Option<Schema> = None;
            let mut rows_affected = Some(0_i64);
            rows.for_each(operation, |parameters| {
                let partition = execute_partition(self.query_context(operation), &sql, parameters)?;
                match &schema {
                    Some(first) => require_same_result_schema(first, &partition.schema)?,
                    None => schema = Some(partition.schema),
                }
                partitions.push(partition.descriptor);
                rows_affected = add_rows_affected(rows_affected, partition.rows_affected);
                Ok(())
            })?;
            // An empty binding runs no job, so a dry run describes the result.
            let schema = match schema {
                Some(schema) => schema,
                None => self.describe(operation, &sql, rows.schema())?,
            };
            Ok(PartitionedResult {
                partitions,
                schema,
                rows_affected: rows_affected.unwrap_or(-1),
            })
        })
    }

    /// The schema of the statement's undeclared query parameters, from a dry run. A driver
    /// manager may ask before every execute, so the answer is memoized until the next
    /// `set_option` or `set_sql_query`, or until the connection's current catalog or schema
    /// or BigQuery session changes.
    fn get_parameter_schema(&self) -> Result<Schema> {
        let namespace = self.namespace.get();
        self.refuse_session_creation()?;
        let session_id = self.transaction.session_id()?;
        if let Some(cached) = &*self.parameter_schema.borrow()
            && cached.namespace == namespace
            && cached.session_id == session_id
        {
            return Ok(cached.schema.clone());
        }
        let sql = require_sql(self.sql.as_ref(), "describe the parameters of")?;
        let execution = ExecutionContext {
            namespace: namespace.clone(),
            ..self.context.clone()
        };
        // Concurrent, not superseding: adbc.h lets only ExecuteQuery, ExecuteSchema and Prepare
        // invalidate prior result sets, and a parameterized execute's lazy reader may still be
        // draining.
        let operation = self.cancellation.begin_concurrent();
        let context = StatementQueryContext {
            execution: &execution,
            ..self.query_context(&operation)
        };
        let result = execute_parameter_schema(context, sql, self.parameter_mode)
            .map_err(|failure| explain_parameters(Some(self.parameter_mode), None, failure));
        operation.finish();
        let schema = result?;
        // Another thread may have begun or ended a transaction meanwhile.
        if self.transaction.session_id().is_ok_and(|current| current == session_id) {
            *self.parameter_schema.borrow_mut() = Some(CachedParameterSchema {
                namespace,
                session_id,
                schema: schema.clone(),
            });
        }
        Ok(schema)
    }

    /// BigQuery has no server-side prepare, so this only validates that a query is set. The dry run
    /// [`Self::get_parameter_schema`] needs is left to that call, so prepare-then-execute costs no
    /// extra round trip.
    fn prepare(&mut self) -> Result<()> {
        require_sql(self.sql.as_ref(), "prepare")?;
        // adbc.h: preparing a statement "invalidates any prior result sets", exactly as executing
        // one does, so it supersedes whatever is still running on this statement.
        self.cancellation.begin().finish();
        Ok(())
    }

    fn set_sql_query(&mut self, query: impl AsRef<str>) -> Result<()> {
        let query = normalize_sql(query.as_ref());
        *self.parameter_schema.get_mut() = None;
        // A previous execute's consumed binding does not apply to new SQL.
        self.parameters.reset_consumed();
        if self.dbt.is_placeholder(query) {
            // Not stored: were the operation's options cleared, executing must report a missing
            // query rather than send the placeholder to BigQuery.
            self.sql = None;
        } else {
            self.enter_mode(None);
            self.sql = Some(Arc::from(query));
        }
        Ok(())
    }

    fn set_substrait_plan(&mut self, _plan: impl AsRef<[u8]>) -> Result<()> {
        Err(not_implemented(
            "BigQuery Substrait plans are not implemented; set the statement's GoogleSQL text \
             with AdbcStatementSetSqlQuery instead",
        ))
    }

    fn get_cancel_handle(&self) -> Box<dyn CancelHandle> {
        Box::new(OperationCancelHandle(self.cancellation.clone()))
    }
}

/// Whether a query, script or procedure returns rows. DML and DDL return no rows, though BigQuery
/// reports DML with its target table's schema.
///
/// The statement type is missing when a job outlasted the `jobs.query` wait
/// (`jobs.getQueryResults` never carries it) and the follow-up `jobs.get` failed; a DML count
/// still identifies DML then.
fn returns_rows(schema: &Schema) -> bool {
    let metadata = schema.metadata();
    !schema.fields().is_empty()
        && match metadata.get(metadata::STATEMENT_TYPE) {
            Some(statement_type) => matches!(statement_type.as_str(), "SELECT" | "SCRIPT" | "CALL"),
            None => !metadata.contains_key(metadata::NUM_DML_AFFECTED_ROWS),
        }
}

#[cfg(test)]
mod tests;
