//! Bound Arrow data: its ownership across statement executions, its iteration as parameter rows,
//! and the lazy execution of a query bound to them.

use std::sync::Arc;

use adbc_core::error::{Error, Result};
use arrow_array::{RecordBatch, RecordBatchOptions, RecordBatchReader};
use arrow_schema::{ArrowError, Schema, SchemaRef};

use crate::cancellation::Operation;
use crate::error::{invalid_data, invalid_state};
use crate::options::ParameterMode;
use crate::parameters::{ParameterPlan, QueryParameters, explain_untyped_null, parameters_for_schema};
use crate::query::{ExecutionContext, ExecutionProgress, StatementQueryContext, StatementQueryOptions, execute_query};
use crate::transaction::TransactionState;

/// Bound Arrow data, as `bind_stream` receives it.
pub(super) type BoundStream = Box<dyn RecordBatchReader + Send>;

#[derive(Default)]
pub(super) enum ParameterBinding {
    #[default]
    Unbound,
    Bound {
        reader: BoundStream,
        /// Whether an execution was given the data and left it bound: a dry run, a description or a
        /// refused one.
        used: bool,
    },
    Consumed,
}

impl ParameterBinding {
    /// Describing or dry-running a statement borrows only the schema and keeps the binding.
    pub(super) fn schema(&self) -> Option<SchemaRef> {
        match self {
            Self::Bound { reader, .. } => Some(reader.schema()),
            Self::Unbound | Self::Consumed => None,
        }
    }

    /// Taking a binding also records that it cannot be executed again, including after failure.
    pub(super) fn take(&mut self) -> Option<BoundStream> {
        match std::mem::replace(self, Self::Consumed) {
            Self::Bound { reader, .. } => Some(reader),
            state => {
                *self = state;
                None
            }
        }
    }

    /// The parameters an execute runs its query with: those of each bound row, or none without a
    /// binding. A dry run reads no row. It sends typed nulls instead, and keeps the binding.
    pub(super) fn rows(&mut self, mode: ParameterMode, dry_run: bool) -> Result<ParameterRows> {
        if matches!(self, Self::Consumed) {
            return Err(invalid_state(
                "BigQuery parameters were consumed by the previous execute; bind them again with AdbcStatementBind or AdbcStatementBindStream before executing again",
            ));
        }
        if !dry_run && let Some(reader) = self.take() {
            return ParameterRows::new(reader, mode);
        }
        let schema = self.schema();
        let values = match &schema {
            Some(schema) => parameters_for_schema(schema, mode)?,
            None => Vec::new(),
        };
        let mode = schema.is_some().then_some(mode);
        Ok(ParameterRows {
            single: Some(QueryParameters { mode, values }),
            bound: None,
            mode,
            schema,
            yielded: 0,
        })
    }

    pub(super) fn mark_used(&mut self) {
        if let Self::Bound { used, .. } = self {
            *used = true;
        }
    }

    /// Drops what an earlier execution consumed or left unread: a new query would run once for each of
    /// its rows. Setting the same query again keeps unread rows.
    pub(super) fn reset_used(&mut self, same_query: bool) {
        if !matches!(self, Self::Bound { used, .. } if same_query || !*used) {
            *self = Self::Unbound;
        }
    }
}

impl std::fmt::Debug for ParameterBinding {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Unbound => "Unbound",
            Self::Bound { .. } => "Bound",
            Self::Consumed => "Consumed",
        })
    }
}

/// The parameters of each query an execute runs.
pub(super) struct ParameterRows {
    /// The parameters of the only query, if there are no `bound` rows to read them from.
    single: Option<QueryParameters>,
    bound: Option<(Batches, ParameterPlan)>,
    mode: Option<ParameterMode>,
    /// The schema of the binding that types the parameters.
    schema: Option<SchemaRef>,
    /// Rows yielded across batches: the stream position of the next row, which errors name.
    yielded: usize,
}

impl ParameterRows {
    fn new(reader: BoundStream, mode: ParameterMode) -> Result<Self> {
        let schema = reader.schema();
        let plan = ParameterPlan::try_new(schema.as_ref(), mode)?;
        let batches = Batches {
            reader,
            schema: schema.clone(),
            current: None,
            row: 0,
        };
        Ok(Self {
            single: None,
            bound: Some((batches, plan)),
            mode: Some(mode),
            schema: Some(schema),
            yielded: 0,
        })
    }

    pub(super) fn schema(&self) -> Option<&SchemaRef> {
        self.schema.as_ref()
    }

    /// Runs `body` with the parameters of every remaining query.
    pub(super) fn for_each(
        &mut self,
        operation: &Operation,
        mut body: impl FnMut(QueryParameters) -> Result<()>,
    ) -> Result<()> {
        while let Some(parameters) = self.next(operation)? {
            body(parameters).map_err(|failure| self.failed_row(failure))?;
        }
        Ok(())
    }

    /// Explains the failure of the query run last, which names its row and the earlier rows that
    /// ran.
    pub(super) fn failed_row(&self, failure: Error) -> Error {
        after_executed_rows(
            self.yielded.saturating_sub(1),
            explain_parameters(self.mode, self.schema(), failure),
        )
    }

    /// Converts the parameters of the next query, or `None` after the last one.
    pub(super) fn next(&mut self, operation: &Operation) -> Result<Option<QueryParameters>> {
        let Some((batches, plan)) = &mut self.bound else {
            return Ok(self.single.take());
        };
        let next = match batches.peek(operation) {
            Ok(Some((batch, row))) => plan.row(batch, row, self.yielded),
            Ok(None) => return Ok(None),
            Err(failure) => Err(failure),
        };
        let values = next.map_err(|failure| after_executed_rows(self.yielded, failure))?;
        batches.row += 1;
        if batches
            .current
            .as_ref()
            .is_some_and(|batch| batches.row == batch.num_rows())
        {
            // Converted values own their data, so the final row's remote execution need not
            // retain its input buffers, including allocations shared by a short Arrow slice.
            batches.current = None;
        }
        self.yielded += 1;
        Ok(Some(QueryParameters {
            mode: self.mode,
            values,
        }))
    }

    /// Whether there is another query to run. Reads ahead past empty batches, but converts nothing.
    pub(super) fn has_next(&mut self, operation: &Operation) -> Result<bool> {
        let Some((batches, _)) = &mut self.bound else {
            return Ok(self.single.is_some());
        };
        match batches.peek(operation) {
            Ok(next) => Ok(next.is_some()),
            Err(failure) => Err(after_executed_rows(self.yielded, failure)),
        }
    }
}

/// Says what to change when BigQuery refused parameters sent in `mode` and typed by the bound
/// `schema`.
pub(super) fn explain_parameters(mode: Option<ParameterMode>, schema: Option<&SchemaRef>, failure: Error) -> Error {
    let failure = ParameterMode::explain_refusal(mode, failure);
    match schema {
        Some(schema) => explain_untyped_null(schema, failure),
        None => failure,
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
            if self.current.as_ref().is_some_and(|batch| self.row < batch.num_rows()) {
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
                    return Err(invalid_data(format!(
                        "a bound BigQuery parameter stream returned a batch whose schema \
                         differs from the one it declared: expected {}, got {}; every batch \
                         of bound parameters must match the stream schema",
                        describe_schema(&self.schema),
                        describe_schema(batch.schema_ref())
                    )));
                }
                Some(Err(source)) => {
                    return Err(invalid_data(format!(
                        "failed to read the bound BigQuery parameter stream: {source}"
                    )));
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
                    ArrowError::ExternalError(source) => ArrowError::ExternalError(match source.downcast::<Error>() {
                        Ok(failure) => Box::new(self.rows.failed_row(*failure)),
                        Err(source) => source,
                    }),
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
            let context = StatementQueryContext {
                execution: &self.context,
                operation: &self.operation,
                options: &self.query_options,
                transaction: &self.transaction,
                // The statement keeps reporting the progress of the execute call itself.
                progress: &ExecutionProgress::default(),
            };
            self.current = execute_query(context, &self.sql, parameters)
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
    Err(invalid_data(format!(
        "its result schema differs from that of parameter row 0: expected {}, got {}; every \
         parameter row bound to one execute must yield the same result schema",
        describe_schema(expected),
        describe_schema(found)
    )))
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
