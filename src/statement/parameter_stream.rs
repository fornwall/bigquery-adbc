//! Bound Arrow data: its ownership across statement executions, its iteration as parameter rows,
//! and the lazy execution of a query bound to them.

use std::sync::Arc;

use adbc_core::error::{Error, Result, Status};
use arrow_array::{RecordBatch, RecordBatchOptions, RecordBatchReader};
use arrow_schema::{ArrowError, Schema, SchemaRef};

use crate::cancellation::Operation;
use crate::error::{error, invalid_state};
use crate::parameters::{ParameterMode, ParameterPlan, QueryParameters, explain_untyped_null};
use crate::query::{ExecutionContext, StatementQueryContext, StatementQueryOptions, execute_query};
use crate::rest::model::QueryParameter;
use crate::transaction::{TransactionContext, TransactionState};

/// Bound Arrow data, as `bind_stream` receives it.
pub(super) type BoundStream = Box<dyn RecordBatchReader + Send>;

#[derive(Default)]
pub(super) enum ParameterBinding {
    #[default]
    Unbound,
    Bound(BoundStream),
    Consumed,
}

impl ParameterBinding {
    /// Describing or dry-running a statement borrows only the schema and keeps the binding.
    pub(super) fn schema(&self) -> Option<SchemaRef> {
        match self {
            Self::Bound(reader) => Some(reader.schema()),
            Self::Unbound | Self::Consumed => None,
        }
    }

    /// Taking a binding also records that it cannot be executed again, including after failure.
    pub(super) fn take(&mut self) -> Option<BoundStream> {
        match std::mem::replace(self, Self::Consumed) {
            Self::Bound(reader) => Some(reader),
            state => {
                *self = state;
                None
            }
        }
    }

    pub(super) fn require_available(&self) -> Result<()> {
        if matches!(self, Self::Consumed) {
            return Err(invalid_state(
                "BigQuery parameters were consumed by the previous execute; bind them again with AdbcStatementBind or AdbcStatementBindStream before executing again",
            ));
        }
        Ok(())
    }

    /// New SQL can run without a previous query's consumed binding, but keeps unread data.
    pub(super) fn reset_consumed(&mut self) {
        if matches!(self, Self::Consumed) {
            *self = Self::Unbound;
        }
    }
}

impl std::fmt::Debug for ParameterBinding {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Unbound => "Unbound",
            Self::Bound(_) => "Bound",
            Self::Consumed => "Consumed",
        })
    }
}

pub(super) struct ParameterRows {
    batches: Batches,
    /// Rows yielded across batches: the stream position of the next row, which errors name.
    yielded: usize,
    plan: ParameterPlan,
}

impl ParameterRows {
    pub(super) fn new(reader: BoundStream, parameter_mode: ParameterMode) -> Result<Self> {
        let schema = reader.schema();
        let plan = ParameterPlan::try_new(schema.as_ref(), parameter_mode)?;
        Ok(Self {
            batches: Batches {
                reader,
                schema,
                current: None,
                row: 0,
            },
            yielded: 0,
            plan,
        })
    }

    pub(super) fn schema(&self) -> &SchemaRef {
        &self.batches.schema
    }

    /// Runs `body` for every remaining parameter row in the stream.
    pub(super) fn for_each(
        &mut self,
        operation: &Operation,
        mut body: impl FnMut(Vec<QueryParameter>) -> Result<()>,
    ) -> Result<()> {
        while let Some(parameters) = self.next(operation)? {
            body(parameters).map_err(|failure| self.failed_row(failure))?;
        }
        Ok(())
    }

    /// Identifies a failed execution of the last yielded row and the earlier rows that ran, and
    /// an untyped NULL it bound.
    pub(super) fn failed_row(&self, failure: Error) -> Error {
        after_executed_rows(
            self.yielded.saturating_sub(1),
            explain_untyped_null(&self.batches.schema, failure),
        )
    }

    /// Converts the next parameter row, or `None` at the end of the stream.
    pub(super) fn next(&mut self, operation: &Operation) -> Result<Option<Vec<QueryParameter>>> {
        let next = match self.batches.peek(operation) {
            Ok(Some((batch, row))) => self.plan.row(batch, row, self.yielded),
            Ok(None) => return Ok(None),
            Err(failure) => Err(failure),
        };
        let parameters = next.map_err(|failure| after_executed_rows(self.yielded, failure))?;
        self.batches.row += 1;
        if self
            .batches
            .current
            .as_ref()
            .is_some_and(|batch| self.batches.row == batch.num_rows())
        {
            // Converted values own their data, so the final row's remote execution need not
            // retain its input buffers, including allocations shared by a short Arrow slice.
            self.batches.current = None;
        }
        self.yielded += 1;
        Ok(Some(parameters))
    }

    /// Whether the stream holds another row. Reads ahead past empty batches, but converts nothing.
    pub(super) fn has_next(&mut self, operation: &Operation) -> Result<bool> {
        match self.batches.peek(operation) {
            Ok(next) => Ok(next.is_some()),
            Err(failure) => Err(after_executed_rows(self.yielded, failure)),
        }
    }
}

/// A bound stream, read one row at a time.
struct Batches {
    reader: BoundStream,
    schema: SchemaRef,
    /// The batch holding row `row`, unless none has been read or it is exhausted.
    current: Option<RecordBatch>,
    row: usize,
}

impl Batches {
    /// The batch holding the next unread row and that row's index in it, reading past empty
    /// batches; `None` at the end of the stream.
    fn peek(&mut self, operation: &Operation) -> Result<Option<(&RecordBatch, usize)>> {
        loop {
            operation.check()?;
            if self
                .current
                .as_ref()
                .is_some_and(|batch| self.row < batch.num_rows())
            {
                break;
            }
            // Empty batches can still own large sliced buffers; drop them before the next
            // input callback allocates or waits for another batch.
            self.current = None;
            let next = self.reader.next();
            operation.check()?;
            match next {
                Some(Ok(batch)) if batch.schema_ref() == &self.schema => {
                    self.current = Some(batch);
                    self.row = 0;
                }
                Some(Ok(batch)) => {
                    return Err(error(
                        format!(
                            "a bound BigQuery parameter stream returned a batch whose schema \
                             differs from the one it declared: expected {}, got {}; every batch \
                             of bound parameters must match the stream schema",
                            describe_schema(&self.schema),
                            describe_schema(batch.schema_ref())
                        ),
                        Status::InvalidData,
                    ));
                }
                Some(Err(source)) => {
                    return Err(error(
                        format!("failed to read the bound BigQuery parameter stream: {source}"),
                        Status::InvalidData,
                    ));
                }
                None => return Ok(None),
            }
        }
        Ok(self.current.as_ref().map(|batch| (batch, self.row)))
    }
}

/// Prefixes the failure of the bound row at stream position `row` with the rows before it, which
/// already executed: a statement they modified is partly applied.
fn after_executed_rows(row: usize, mut failure: Error) -> Error {
    if row > 0 {
        let plural = if row == 1 { "" } else { "s" };
        failure.message = format!(
            "bound BigQuery parameter row {row} failed after {row} earlier row{plural} had \
             already executed: {}",
            failure.message
        );
    }
    failure
}

/// Wrapped by `operation_reader`, which drops this reader on error or EOF.
pub(super) struct ParameterizedRecordBatchReader {
    pub(super) context: ExecutionContext,
    pub(super) query_options: StatementQueryOptions,
    pub(super) transaction: Arc<TransactionState>,
    pub(super) sql: Arc<str>,
    pub(super) parameter_mode: ParameterMode,
    pub(super) rows: ParameterRows,
    pub(super) current: Box<dyn RecordBatchReader + Send>,
    pub(super) schema: SchemaRef,
    pub(super) operation: Operation,
}

impl Iterator for ParameterizedRecordBatchReader {
    type Item = std::result::Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.next_batch().transpose()
    }
}

impl ParameterizedRecordBatchReader {
    fn next_batch(&mut self) -> std::result::Result<Option<RecordBatch>, ArrowError> {
        loop {
            if let Some(batch) = self.current.next() {
                let batch = batch.map_err(|source| match source {
                    ArrowError::ExternalError(source) => {
                        ArrowError::ExternalError(match source.downcast::<Error>() {
                            Ok(failure) => Box::new(self.rows.failed_row(*failure)),
                            Err(source) => source,
                        })
                    }
                    source => source,
                })?;
                if batch.schema_ref() == &self.schema {
                    return Ok(Some(batch));
                }
                // Each parameter row runs as its own job. Keep the reader's metadata while
                // preserving the columns, whose compatibility was checked below.
                let (_, columns, row_count) = batch.into_parts();
                return RecordBatch::try_new_with_options(
                    self.schema.clone(),
                    columns,
                    &RecordBatchOptions::new().with_row_count(Some(row_count)),
                )
                .map(Some);
            }

            let Some(parameters) = self
                .rows
                .next(&self.operation)
                .map_err(|source| ArrowError::ExternalError(Box::new(source)))?
            else {
                return Ok(None);
            };
            self.current = TransactionContext::new(
                &self.context,
                self.context.statement_defaults(&self.query_options),
            )
            .execution_session(
                &self.transaction,
                &self.operation,
                self.query_options.dry_run,
            )
            .and_then(|session_id| {
                execute_query(
                    StatementQueryContext {
                        execution: &self.context,
                        session_id: session_id.as_deref(),
                        operation: &self.operation,
                        options: &self.query_options,
                        transaction: &self.transaction,
                        // Keep progress tied to the initial execute call.
                        progress: None,
                    },
                    &self.sql,
                    Some(QueryParameters {
                        mode: self.parameter_mode,
                        values: parameters,
                    }),
                )
            })
            .and_then(|(reader, _)| {
                require_same_result_schema(&self.schema, &reader.schema())?;
                Ok(reader)
            })
            .map_err(|source| ArrowError::ExternalError(Box::new(self.rows.failed_row(source))))?;
        }
    }
}

impl RecordBatchReader for ParameterizedRecordBatchReader {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

/// One execute runs every bound parameter row into one result stream, so every row has to produce
/// the same result fields. Each runs as its own job, so identical results legitimately differ in
/// their schema metadata, which carries only the query ID and job statistics.
/// [`ParameterRows::failed_row`] adds which row broke the rule.
pub(super) fn require_same_result_schema(expected: &Schema, found: &Schema) -> Result<()> {
    if expected.fields() == found.fields() {
        return Ok(());
    }
    Err(error(
        format!(
            "its result schema differs from that of parameter row 0: expected {}, got {}; every \
             parameter row bound to one execute must yield the same result schema",
            describe_schema(expected),
            describe_schema(found)
        ),
        Status::InvalidData,
    ))
}

/// A result schema as a diagnostic names it: its fields, in order, as `name: type`. Only the
/// shape is rendered, never a value.
fn describe_schema(schema: &Schema) -> String {
    let fields = schema
        .fields()
        .iter()
        .map(|field| format!("{}: {}", field.name(), field.data_type()))
        .collect::<Vec<_>>()
        .join(", ");
    format!("({fields})")
}

/// Sums two affected-row counts; either one unknown (`None`, or adbc.h's negative) makes the sum
/// unknown rather than a partial total, as does a sum no `i64` holds.
pub(super) fn add_rows_affected(total: Option<i64>, affected: Option<i64>) -> Option<i64> {
    let known = |count: Option<i64>| count.filter(|count| *count >= 0);
    known(total)?.checked_add(known(affected)?)
}

#[cfg(test)]
mod tests;
