//! Statement mode switching and execution of operations configured through options.

use std::sync::Arc;

use adbc_core::error::Result;
use arrow_array::{RecordBatch, RecordBatchIterator, RecordBatchReader};
use arrow_schema::{Fields, Metadata, Schema};

use crate::dbt::statement::Run;
use crate::dbt::{
    csv_seed, dataproc, dataset_authorization, dataset_location, gcs, table_copy, table_mutation, vertex,
};
use crate::error::{invalid_state, not_implemented};
use crate::ingest::{IngestContext, execute_ingest, validate_ingest};
use crate::metadata;
use crate::options::BigQueryStatementOption as Key;
use crate::query::empty_reader;

use super::BigQueryStatement;
use super::sql_text::has_no_statement;

/// What a statement runs instead of a SQL query: an operation that options alone configure. They
/// can select several, and the first in this order runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum OptionOnlyOperation {
    /// An ADBC bulk ingest into `adbc.ingest.target_table`. The others are dbt's.
    Ingest,
    DatasetAuthorization,
    DatasetLocation,
    CsvSeed,
    TableCopy,
    DataprocBatch,
    DataprocJob,
    Notebook,
    GcsWrite,
    /// Unlike the others it is not exclusive: no option or query clears it, because it shares
    /// `bigquery.query.destination_table` with queries. Executing it beside another operation or a
    /// query is refused instead.
    TableMutation,
}

impl OptionOnlyOperation {
    pub(crate) fn runs_python_model(self) -> bool {
        matches!(
            self,
            Self::DataprocBatch | Self::DataprocJob | Self::Notebook | Self::GcsWrite
        )
    }

    /// The operation's name in messages.
    pub(super) fn subject(self) -> &'static str {
        match self {
            Self::Ingest => "bulk ingest",
            Self::DatasetAuthorization => "authorized-view update",
            Self::DatasetLocation => "dataset location lookup",
            Self::CsvSeed => "CSV load",
            Self::TableCopy => "table copy",
            Self::DataprocBatch => "Dataproc batch",
            Self::DataprocJob => "Dataproc job",
            Self::Notebook => "Vertex AI notebook execution job",
            Self::GcsWrite => "Cloud Storage object write",
            Self::TableMutation => "table metadata update",
        }
    }

    /// The options that select the operation, and that clearing deselects it.
    pub(super) fn options(self) -> &'static str {
        match self {
            Self::Ingest => "adbc.ingest.*",
            Self::DatasetAuthorization => Key::AuthorizeViewToDatasets.as_str(),
            Self::DatasetLocation => Key::GetDatasetLocation.as_str(),
            Self::CsvSeed => "adbc.bigquery.ingest.csv_*",
            Self::TableCopy => "adbc.bigquery.copy_table.*",
            Self::DataprocBatch => "adbc.bigquery.create_batch.*",
            Self::DataprocJob => "adbc.bigquery.dataproc.submit_job.*",
            Self::Notebook => "adbc.bigquery.notebook_execute_job.*",
            Self::GcsWrite => "adbc.bigquery.write_gcs.*",
            Self::TableMutation => "adbc.bigquery.table.update_*",
        }
    }

    /// The schema of the rows this operation returns; `None` when it returns none.
    pub(super) fn result_schema(self) -> Option<Schema> {
        (self == Self::DatasetLocation).then(dataset_location::schema)
    }
}

pub(crate) struct OptionOnlyOutcome {
    /// `None` becomes ADBC's unknown row count, -1.
    pub(crate) rows_affected: Option<i64>,
    /// The job it ran, which only a result schema can carry: a load or copy job's BigQuery job
    /// ID, or a python model's remote job.
    pub(crate) job: Option<String>,
    /// What a lookup read. Every other operation returns no rows.
    pub(crate) rows: Option<RecordBatch>,
}

impl OptionOnlyOutcome {
    pub(crate) fn rows(rows_affected: Option<i64>) -> Self {
        Self {
            rows_affected,
            job: None,
            rows: None,
        }
    }

    pub(crate) fn job(rows_affected: Option<i64>, job: String) -> Self {
        Self {
            rows_affected,
            job: Some(job),
            rows: None,
        }
    }

    /// The result stream of an execute that returns one, with its ADBC row count. A lookup counts
    /// the rows it returns, as a query does.
    pub(super) fn into_result(self) -> (Box<dyn RecordBatchReader + Send + 'static>, i64) {
        match self.rows {
            Some(rows) => {
                let count = i64::try_from(rows.num_rows()).unwrap_or(-1);
                let schema = rows.schema();
                let rows = std::iter::once(Ok(rows));
                (Box::new(RecordBatchIterator::new(rows, schema)), count)
            }
            None => (empty_reader(Arc::new(self.schema())), self.rows_affected.unwrap_or(-1)),
        }
    }

    /// Empty schema carrying the job ID as `BIGQUERY:query_id` for dbt 2.0.
    pub(super) fn schema(&self) -> Schema {
        let metadata = self
            .job
            .as_ref()
            .map_or_default(|job| Metadata::new().with(metadata::QUERY_ID, job.clone()));
        Schema::new_with_metadata(Fields::empty(), metadata)
    }
}

impl BigQueryStatement {
    /// The operation this statement runs, or `None` when it runs its SQL query. Shared by every
    /// execute entry point.
    pub(super) fn active_option_only_operation(&self) -> Option<OptionOnlyOperation> {
        let ingest = self.ingest.target_table.is_some();
        ingest
            .then_some(OptionOnlyOperation::Ingest)
            .or_else(|| self.dbt.active_operation())
    }

    /// Runs `operation`, which [`Self::active_option_only_operation`] selected.
    pub(super) fn execute_option_only_operation(
        &mut self,
        operation: OptionOnlyOperation,
    ) -> Result<OptionOnlyOutcome> {
        use OptionOnlyOperation::{CsvSeed, DatasetLocation, Ingest, TableMutation};
        // No setter clears a metadata update for another operation or the reverse, and running one
        // would silently drop the other.
        let updates = self.dbt.table_mutation_options();
        if operation == TableMutation {
            if self.sql.as_deref().is_some_and(|sql| !has_no_statement(sql)) {
                return Err(invalid_state(format!(
                    "a SQL query cannot be combined with {updates} on one BigQuery statement; clear the query or the \
                     option"
                )));
            }
        } else if !updates.is_empty() {
            return Err(invalid_state(format!(
                "the {} options cannot be combined with {updates} on one BigQuery statement",
                operation.options()
            )));
        }
        // None of these can join a transaction: Storage Write has no session, for one. A read has
        // nothing for a later commit or rollback to appear to cover.
        if operation != DatasetLocation {
            self.transaction.require_autocommit(operation.subject())?;
        }
        // A dry run validates without executing, and only these have something to validate.
        if self.query_options.dry_run && !matches!(operation, Ingest | DatasetLocation | CsvSeed) {
            return Err(not_implemented(format!(
                "a BigQuery {} cannot be dry-run, since only running it can validate it; clear BigQuery option {} to \
                 run it",
                operation.subject(),
                Key::DryRun.as_str()
            )));
        }
        let run = match operation {
            Ingest => {
                let rows_affected = self.execute_ingest()?;
                return Ok(OptionOnlyOutcome::rows(Some(rows_affected)));
            }
            OptionOnlyOperation::DatasetAuthorization => dataset_authorization::run,
            DatasetLocation => dataset_location::run,
            CsvSeed => csv_seed::run,
            OptionOnlyOperation::TableCopy => table_copy::run,
            OptionOnlyOperation::DataprocBatch => dataproc::run_batch,
            OptionOnlyOperation::DataprocJob => dataproc::run_cluster_job,
            OptionOnlyOperation::Notebook => vertex::run,
            OptionOnlyOperation::GcsWrite => gcs::run,
            TableMutation => table_mutation::run,
        };
        self.cancellation.run(|cancel| {
            run(&Run {
                what: operation.subject(),
                options: &self.dbt,
                query_options: &self.query_options,
                context: &self.context,
                operation: cancel,
            })
        })
    }

    fn execute_ingest(&mut self) -> Result<i64> {
        let execution = &self.context;
        // A dry run borrows the bound reader for its schema, so the statement stays bound for
        // the real ingest.
        if self.query_options.dry_run {
            let schema = self.parameters.schema().ok_or_else(unbound_ingest_data)?;
            return self
                .cancellation
                .run(|operation| validate_ingest(IngestContext { execution, operation }, &self.ingest, &schema))
                .map(|()| 0);
        }
        let parameters = self.parameters.take().ok_or_else(unbound_ingest_data)?;
        self.cancellation
            .run(|operation| execute_ingest(IngestContext { execution, operation }, &self.ingest, parameters))
    }

    /// Makes `selected` the statement's one execution mode, `None` being a SQL query, by clearing
    /// the options and the query of every other.
    ///
    /// Selecting an ingest keeps its target's catalog and schema, which the caller is about to
    /// complete with a table name; every other mode clears the whole target rather than leaving a
    /// stale catalog or schema behind for a later ingest.
    pub(super) fn enter_mode(&mut self, selected: Option<OptionOnlyOperation>) {
        if selected != Some(OptionOnlyOperation::Ingest) {
            self.ingest.target_table = None;
            self.ingest.target_catalog = None;
            self.ingest.target_db_schema = None;
        }
        self.dbt.keep_only(selected);
        if selected.is_some() {
            self.sql = None;
        }
    }
}

fn unbound_ingest_data() -> adbc_core::error::Error {
    invalid_state(
        "no Arrow data is bound to the BigQuery bulk ingest statement; bind it with AdbcStatementBind or AdbcStatementBindStream first",
    )
}
