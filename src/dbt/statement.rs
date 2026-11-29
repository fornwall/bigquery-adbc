//! The dbt state of one statement, which `BigQueryStatement` holds as a single field.

use std::sync::Arc;

use adbc_core::error::Result;
use adbc_core::options::OptionValue;
use arrow_schema::Schema;

use crate::BigQueryStatementOption;
use crate::cancellation::Cancellation;
use crate::error::{
    invalid_argument, invalid_state, not_implemented, option_value_json, wrong_option_type,
};
use crate::options::{bytes_value, enum_value, integer_value, json_object_value, string_value};
use crate::query::{ExecutionContext, QualifiedTableName, QueryDefaults, StatementQueryOptions};
use crate::statement::OptionOnlyOutcome;
use crate::statement::sql_text::{has_no_statement, skip_comments};
use crate::transaction::TransactionState;

use super::csv_load::execute_csv_load;
use super::csv_seed::CsvSeedOptions;
use super::dataset_authorization::{DatasetAuthorizationOptions, parse_view_authorizations};
use super::dataset_location::{DatasetLocationOptions, location_schema};
use super::table_copy::TableCopyOptions;
use super::table_mutation::TableMutationOptions;
use super::{FinishedJob, missing_option};

/// A pattern matching every statement option [`DbtStatementState`] serves, which lets the generic
/// option dispatch route them without naming them and still match exhaustively.
macro_rules! dbt_statement_option {
    () => {
        $crate::BigQueryStatementOption::AuthorizeViewToDatasets
            | $crate::BigQueryStatementOption::GetDatasetLocation
            | $crate::BigQueryStatementOption::CsvDelimiter
            | $crate::BigQueryStatementOption::CsvFilepath
            | $crate::BigQueryStatementOption::CsvSchema
            | $crate::BigQueryStatementOption::CopyTableSource
            | $crate::BigQueryStatementOption::CopyTableDestination
            | $crate::BigQueryStatementOption::CopyTableWriteDisposition
            | $crate::BigQueryStatementOption::UpdateColumnsDescription
            | $crate::BigQueryStatementOption::UpdateColumnsPolicyTags
            | $crate::BigQueryStatementOption::UpdateDescription
            | $crate::BigQueryStatementOption::DataprocPoolingTimeout
            | $crate::BigQueryStatementOption::WriteGcsBucket
            | $crate::BigQueryStatementOption::WriteGcsObjectName
            | $crate::BigQueryStatementOption::WriteGcsContent
            | $crate::BigQueryStatementOption::DataprocComputeRegion
            | $crate::BigQueryStatementOption::DataprocProject
            | $crate::BigQueryStatementOption::DataprocSubmitJobClusterName
            | $crate::BigQueryStatementOption::DataprocSubmitJobGcsPath
            | $crate::BigQueryStatementOption::CreateBatchParent
            | $crate::BigQueryStatementOption::CreateBatchBatchYml
            | $crate::BigQueryStatementOption::CreateBatchBatchId
            | $crate::BigQueryStatementOption::NotebookExecuteJobGscPath
            | $crate::BigQueryStatementOption::NotebookExecuteJobGscBucket
            | $crate::BigQueryStatementOption::NotebookExecuteJobModelFileName
            | $crate::BigQueryStatementOption::NotebookExecuteJobModelName
            | $crate::BigQueryStatementOption::NotebookExecuteJobParent
            | $crate::BigQueryStatementOption::NotebookExecuteJobProject
            | $crate::BigQueryStatementOption::NotebookExecuteJobRegion
            | $crate::BigQueryStatementOption::NotebookExecuteJobServiceAccount
            | $crate::BigQueryStatementOption::NotebookExecuteJobTemplateId
    };
}

pub(crate) use dbt_statement_option;

/// Mutually exclusive dbt execution modes, which also exclude ingest and a SQL query.
///
/// A table metadata update is not one of these: it names the statement's own destination table,
/// so combining it with another operation is rejected at execution instead; see `DBT.md`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DbtMode {
    CsvSeed,
    DatasetAuthorization,
    DatasetLocation,
    TableCopy,
    /// Any python-model operation.
    PythonModel,
}

/// Operations a dbt statement runs without SQL, in execution precedence order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DbtOperation {
    DatasetAuthorization,
    DatasetLocation,
    CsvSeed,
    TableMutation,
    TableCopy,
    PythonModel(PythonModelOperation),
}

impl DbtOperation {
    pub(crate) fn subject(self) -> &'static str {
        match self {
            Self::DatasetAuthorization => "authorized-view update",
            Self::DatasetLocation => "dataset location lookup",
            Self::CsvSeed => "CSV seed load",
            Self::TableMutation => "table metadata update",
            Self::TableCopy => "table copy",
            Self::PythonModel(_) => "python model",
        }
    }

    /// Options to clear when an operation conflicts with another setting.
    pub(crate) fn selecting_options(self) -> &'static str {
        match self {
            Self::DatasetAuthorization => "adbc.bigquery.dataset.authorize_view_to_datasets",
            Self::DatasetLocation => "bigquery.dataset.get_location",
            Self::CsvSeed => "adbc.bigquery.ingest.csv_filepath",
            Self::TableMutation => "the adbc.bigquery.table.update_* options",
            Self::TableCopy => "adbc.bigquery.copy_table.source or .destination",
            Self::PythonModel(_) => {
                "the adbc.bigquery.write_gcs.*, adbc.bigquery.dataproc.* and \
                 adbc.bigquery.notebook_execute_job.* options"
            }
        }
    }

    /// The schema of the rows this operation returns; `None` when it returns none.
    pub(crate) fn result_schema(self) -> Option<Schema> {
        (self == Self::DatasetLocation).then(location_schema)
    }
}

/// What setting a SQL query does, given the dbt operation configured on the statement.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SqlDisposition {
    /// A dbt placeholder, dropped rather than stored: were the option cleared afterwards,
    /// executing must report a missing query, not send the placeholder to BigQuery.
    Drop,
    /// Stored without leaving the configured operation.
    Store,
    /// Real SQL, which leaves every other execution mode.
    Replace,
}

/// The selected Python-model operation, shared by execution and conflict diagnostics, declared in
/// execution precedence order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum PythonModelOperation {
    DataprocBatch,
    DataprocClusterJob,
    Notebook,
    GcsWrite,
}

impl PythonModelOperation {
    /// The operation `option` selects. The Dataproc region, project and batch ID select none,
    /// since the notebook job reads them too (see [`crate::dbt::dataproc`]).
    fn selected_by(option: BigQueryStatementOption) -> Option<Self> {
        use BigQueryStatementOption as Key;
        Some(match option {
            Key::CreateBatchParent | Key::CreateBatchBatchYml => Self::DataprocBatch,
            Key::DataprocSubmitJobClusterName | Key::DataprocSubmitJobGcsPath => {
                Self::DataprocClusterJob
            }
            Key::NotebookExecuteJobGscPath
            | Key::NotebookExecuteJobGscBucket
            | Key::NotebookExecuteJobModelFileName
            | Key::NotebookExecuteJobModelName
            | Key::NotebookExecuteJobParent
            | Key::NotebookExecuteJobProject
            | Key::NotebookExecuteJobRegion
            | Key::NotebookExecuteJobServiceAccount
            | Key::NotebookExecuteJobTemplateId => Self::Notebook,
            Key::WriteGcsBucket | Key::WriteGcsObjectName | Key::WriteGcsContent => Self::GcsWrite,
            _ => return None,
        })
    }

    fn subject(self) -> &'static str {
        match self {
            Self::DataprocBatch => "Dataproc batch submission",
            Self::DataprocClusterJob => "Dataproc job submission",
            Self::Notebook => "Vertex AI notebook execution",
            Self::GcsWrite => "Cloud Storage object write",
        }
    }

    fn option_family(self) -> &'static str {
        match self {
            Self::DataprocBatch => "adbc.bigquery.create_batch.*",
            Self::DataprocClusterJob => "adbc.bigquery.dataproc.submit_job.*",
            Self::Notebook => "adbc.bigquery.notebook_execute_job.*",
            Self::GcsWrite => "adbc.bigquery.write_gcs.*",
        }
    }
}

/// The text options of every python-model operation, whose families share keys, and the
/// `adbc.bigquery.dataproc.pooling_timeout` that bounds them.
#[derive(Debug, Default)]
pub(crate) struct PythonModelOptions {
    /// The options set, each to a non-empty value: an empty one clears it.
    text: Vec<(BigQueryStatementOption, String)>,
    /// Zero disables the client-side deadline.
    pub(super) pooling_timeout_seconds: i64,
}

impl PythonModelOptions {
    pub(super) fn get(&self, option: BigQueryStatementOption) -> Option<&str> {
        self.text
            .iter()
            .find_map(|(set, value)| (*set == option).then_some(value.as_str()))
    }

    fn set(&mut self, option: BigQueryStatementOption, value: String) {
        self.text.retain(|(set, _)| *set != option);
        if !value.is_empty() {
            self.text.push((option, value));
        }
    }

    /// A required option's value, or the [`missing_option`] error naming it.
    pub(super) fn required(
        &self,
        operation: &str,
        option: BigQueryStatementOption,
    ) -> Result<&str> {
        self.get(option)
            .ok_or_else(|| missing_option(operation, option))
    }

    /// The operation of highest precedence that any option set selects. A half-configured one
    /// stays selected, so that it fails naming the missing option rather than falling through to
    /// the SQL path.
    fn operation(&self) -> Option<PythonModelOperation> {
        self.text
            .iter()
            .filter_map(|(option, _)| PythonModelOperation::selected_by(*option))
            .min()
    }
}

/// What a dbt operation needs of the statement running it.
pub(crate) struct DbtExecution<'a> {
    pub(crate) context: &'a ExecutionContext,
    pub(crate) query_options: &'a StatementQueryOptions,
    pub(crate) transaction: &'a TransactionState,
    pub(crate) cancellation: &'a Arc<Cancellation>,
    pub(crate) sql: Option<&'a str>,
}

/// The configuration of every dbt operation a statement can run.
#[derive(Debug, Default)]
pub(crate) struct DbtStatementState {
    csv_seed: CsvSeedOptions,
    dataset_authorization: DatasetAuthorizationOptions,
    dataset_location: DatasetLocationOptions,
    table_mutation: TableMutationOptions,
    table_copy: TableCopyOptions,
    /// The python-model operations share one mode because their option families overlap.
    python_model: PythonModelOptions,
}

impl DbtStatementState {
    /// Applies one of the [`dbt_statement_option`] options, answering the mode the statement must
    /// now enter, if any. A failure leaves the statement's mode as it was.
    pub(crate) fn set_option(
        &mut self,
        option: BigQueryStatementOption,
        key: &str,
        value: OptionValue,
        defaults: QueryDefaults<'_>,
    ) -> Result<Option<DbtMode>> {
        Ok(match option {
            BigQueryStatementOption::AuthorizeViewToDatasets => {
                let value = string_value(key, value)?;
                self.dataset_authorization.views =
                    parse_view_authorizations(&value, defaults.catalog, defaults.db_schema)?;
                self.dataset_authorization
                    .is_active()
                    .then_some(DbtMode::DatasetAuthorization)
            }
            BigQueryStatementOption::GetDatasetLocation => {
                self.dataset_location.set(string_value(key, value)?)?;
                self.dataset_location
                    .is_active()
                    .then_some(DbtMode::DatasetLocation)
            }
            BigQueryStatementOption::CsvDelimiter => {
                let value = string_value(key, value)?;
                self.csv_seed.set_delimiter(&value)?;
                None
            }
            BigQueryStatementOption::CsvFilepath => {
                let value = string_value(key, value)?;
                self.csv_seed.filepath = (!value.is_empty()).then_some(value);
                self.csv_seed.filepath.is_some().then_some(DbtMode::CsvSeed)
            }
            BigQueryStatementOption::CsvSchema => {
                self.csv_seed.set_schema(bytes_value(key, value)?)?;
                None
            }
            BigQueryStatementOption::CopyTableSource => {
                let value = string_value(key, value)?;
                self.table_copy.source = defaults.table_option(option.as_str(), &value)?;
                self.table_copy_mode()
            }
            BigQueryStatementOption::CopyTableDestination => {
                let value = string_value(key, value)?;
                self.table_copy.destination = defaults.table_option(option.as_str(), &value)?;
                self.table_copy_mode()
            }
            BigQueryStatementOption::CopyTableWriteDisposition => {
                self.table_copy.write_disposition = enum_value(key, value)?;
                None
            }
            BigQueryStatementOption::UpdateColumnsDescription => {
                let value = string_value(key, value)?;
                self.table_mutation.descriptions = json_object_value(
                    key,
                    &value,
                    "a JSON object mapping column paths to string descriptions",
                )?;
                None
            }
            BigQueryStatementOption::UpdateColumnsPolicyTags => {
                let value = string_value(key, value)?;
                self.table_mutation.policy_tags = json_object_value(
                    key,
                    &value,
                    "a JSON object mapping column paths to arrays of policy tag names",
                )?;
                None
            }
            BigQueryStatementOption::UpdateDescription => {
                let value = string_value(key, value)?;
                self.table_mutation.description = (!value.is_empty()).then_some(value);
                None
            }
            BigQueryStatementOption::DataprocPoolingTimeout => {
                self.python_model.pooling_timeout_seconds = parse_pooling_timeout(key, value)?;
                self.python_model_mode()
            }
            // The python-model text options.
            _ => {
                self.python_model.set(option, string_value(key, value)?);
                self.python_model_mode()
            }
        })
    }

    /// Reads one of the [`dbt_statement_option`] options as a string: `None` while it is unset,
    /// the effective value when it has a default.
    pub(crate) fn option_string(
        &self,
        option: BigQueryStatementOption,
        key: &str,
    ) -> Result<Option<String>> {
        Ok(match option {
            BigQueryStatementOption::AuthorizeViewToDatasets => {
                return self.dataset_authorization.option_value();
            }
            BigQueryStatementOption::GetDatasetLocation => {
                self.dataset_location.option_value().map(str::to_owned)
            }
            BigQueryStatementOption::CsvDelimiter => Some(self.csv_seed.delimiter.to_string()),
            BigQueryStatementOption::CsvFilepath => self.csv_seed.filepath.clone(),
            BigQueryStatementOption::CopyTableSource => self
                .table_copy
                .source
                .as_ref()
                .map(QualifiedTableName::as_option_value),
            BigQueryStatementOption::CopyTableDestination => self
                .table_copy
                .destination
                .as_ref()
                .map(QualifiedTableName::as_option_value),
            BigQueryStatementOption::CopyTableWriteDisposition => {
                Some(self.table_copy.write_disposition.as_str().to_owned())
            }
            BigQueryStatementOption::UpdateColumnsDescription => self
                .table_mutation
                .descriptions
                .as_deref()
                .map(|value| option_value_json(value, "column descriptions"))
                .transpose()?,
            BigQueryStatementOption::UpdateColumnsPolicyTags => self
                .table_mutation
                .policy_tags
                .as_deref()
                .map(|value| option_value_json(value, "column policy tags"))
                .transpose()?,
            BigQueryStatementOption::UpdateDescription => self.table_mutation.description.clone(),
            // These read back through `option_bytes` and `option_int`.
            BigQueryStatementOption::CsvSchema
            | BigQueryStatementOption::DataprocPoolingTimeout => {
                return Err(wrong_option_type(key, option.option_kind(), "a string"));
            }
            _ => self.python_model.get(option).map(str::to_owned),
        })
    }

    pub(crate) fn csv_schema(&self) -> Option<&[u8]> {
        self.csv_seed.encoded_schema()
    }

    pub(crate) fn pooling_timeout_seconds(&self) -> i64 {
        self.python_model.pooling_timeout_seconds
    }

    /// Enters `mode`, clearing the options of every other dbt mode; `None` clears them all. A
    /// table metadata update is no mode, so it is kept.
    pub(crate) fn enter_mode(&mut self, mode: Option<DbtMode>) {
        let previous = std::mem::take(self);
        self.table_mutation = previous.table_mutation;
        match mode {
            Some(DbtMode::CsvSeed) => self.csv_seed = previous.csv_seed,
            Some(DbtMode::DatasetAuthorization) => {
                self.dataset_authorization = previous.dataset_authorization;
            }
            Some(DbtMode::DatasetLocation) => self.dataset_location = previous.dataset_location,
            Some(DbtMode::TableCopy) => self.table_copy = previous.table_copy,
            Some(DbtMode::PythonModel) => self.python_model = previous.python_model,
            None => {}
        }
    }

    /// A configured copy endpoint leaves every other execution mode, exactly as a CSV seed does.
    fn table_copy_mode(&self) -> Option<DbtMode> {
        self.table_copy.is_active().then_some(DbtMode::TableCopy)
    }

    /// A configured python-model operation leaves every other execution mode. The python-model
    /// families do not clear one another: execution precedence picks between them.
    fn python_model_mode(&self) -> Option<DbtMode> {
        self.python_model
            .operation()
            .is_some()
            .then_some(DbtMode::PythonModel)
    }

    /// Classifies a query set while this state is configured.
    pub(crate) fn sql_disposition(&self, query: &str) -> SqlDisposition {
        if (self.dataset_authorization.is_active() || self.dataset_location.is_active())
            && (has_no_statement(query) || matches_placeholder(query, &["none"]))
        {
            return SqlDisposition::Drop;
        }
        let python_model = self.python_model.operation().is_some();
        if python_model && matches_placeholder(query, &["select", "1"]) {
            return SqlDisposition::Drop;
        }
        // dbt 2.0 finalizes option-only operations with empty SQL, which its query-comment
        // machinery may turn into a lone comment. Neither may discard the CSV seed, table copy or
        // python-model state configured before it; otherwise, setting SQL still exits ingest.
        if has_no_statement(query)
            && (self.csv_seed.filepath.is_some() || self.table_copy.is_active() || python_model)
        {
            return SqlDisposition::Store;
        }
        SqlDisposition::Replace
    }

    /// The dbt operation this statement runs, if any. The one place their precedence is written.
    pub(crate) fn active_operation(&self) -> Option<DbtOperation> {
        if self.dataset_authorization.is_active() {
            Some(DbtOperation::DatasetAuthorization)
        } else if self.dataset_location.is_active() {
            Some(DbtOperation::DatasetLocation)
        } else if self.csv_seed.filepath.is_some() {
            Some(DbtOperation::CsvSeed)
        } else if self.table_mutation.is_active() {
            Some(DbtOperation::TableMutation)
        } else if self.table_copy.is_active() {
            Some(DbtOperation::TableCopy)
        } else {
            self.python_model.operation().map(DbtOperation::PythonModel)
        }
    }

    /// Runs `operation`, which [`Self::active_operation`] selected.
    pub(crate) fn execute(
        &self,
        operation: DbtOperation,
        statement: &DbtExecution<'_>,
    ) -> Result<OptionOnlyOutcome> {
        match operation {
            DbtOperation::DatasetAuthorization => self.execute_dataset_authorization(statement),
            DbtOperation::TableMutation => self.execute_table_mutation(statement),
            DbtOperation::DatasetLocation => self.execute_dataset_location(statement),
            DbtOperation::CsvSeed => self.execute_csv_seed(statement),
            DbtOperation::TableCopy => self.execute_table_copy(statement),
            DbtOperation::PythonModel(selected) => self.execute_python_model(selected, statement),
        }
    }

    /// Rejects the `family` operation while a table metadata update is also configured: no setter
    /// clears one for the other, and running one would silently drop the other.
    pub(crate) fn reject_pending_table_mutation(&self, family: &str) -> Result<()> {
        if self.table_mutation.is_active() {
            return Err(invalid_state(format!(
                "the {family} options cannot be combined with {} on one BigQuery statement",
                self.table_mutation.active_option_keys().join(" or "),
            )));
        }
        Ok(())
    }

    fn execute_csv_seed(&self, statement: &DbtExecution<'_>) -> Result<OptionOnlyOutcome> {
        self.reject_pending_table_mutation("adbc.bigquery.ingest.csv_*")?;
        statement
            .transaction
            .require_autocommit("CSV seed ingest")?;
        let destination = destination_table(statement, DbtOperation::CsvSeed)?;
        let (csv, schema) = self.csv_seed.open_seed()?;
        // A dry run stops at the seed's schema, reading and sending nothing; nothing is loaded, so
        // the count is unknown rather than 0.
        if statement.query_options.dry_run {
            return Ok(OptionOnlyOutcome::rows(None));
        }
        statement
            .cancellation
            .run(|operation| {
                execute_csv_load(
                    statement.context,
                    statement.query_options,
                    destination,
                    operation,
                    csv,
                    schema,
                    self.csv_seed.delimiter,
                )
            })
            .map(OptionOnlyOutcome::from)
    }

    fn execute_dataset_authorization(
        &self,
        statement: &DbtExecution<'_>,
    ) -> Result<OptionOnlyOutcome> {
        self.reject_pending_table_mutation(
            BigQueryStatementOption::AuthorizeViewToDatasets.as_str(),
        )?;
        statement
            .transaction
            .require_autocommit("view authorization")?;
        refuse_dry_run(statement, DbtOperation::DatasetAuthorization.subject())?;
        statement
            .cancellation
            .run(|operation| {
                self.dataset_authorization
                    .execute(statement.context, operation)
            })
            .map(|()| OptionOnlyOutcome::rows(Some(0)))
    }

    /// Reads the configured dataset's location. Unlike the operations that change something it
    /// needs no autocommit: a read has nothing for a later commit or rollback to appear to cover.
    fn execute_dataset_location(&self, statement: &DbtExecution<'_>) -> Result<OptionOnlyOutcome> {
        self.reject_pending_table_mutation(BigQueryStatementOption::GetDatasetLocation.as_str())?;
        let rows = statement
            .cancellation
            .run(|operation| self.dataset_location.execute(statement.context, operation))?;
        Ok(OptionOnlyOutcome {
            rows_affected: None,
            job: None,
            rows: Some(rows),
        })
    }

    /// Updates the configured table's metadata, refusing a configured python model, table copy
    /// or SQL query rather than silently dropping it. Operations of higher precedence refuse
    /// through [`Self::reject_pending_table_mutation`].
    fn execute_table_mutation(&self, statement: &DbtExecution<'_>) -> Result<OptionOnlyOutcome> {
        let competing = self
            .python_model
            .operation()
            .map(PythonModelOperation::option_family)
            .or_else(|| {
                self.table_copy
                    .is_active()
                    .then_some("adbc.bigquery.copy_table.*")
            });
        if let Some(family) = competing {
            self.reject_pending_table_mutation(family)?;
        }
        // dbt 2.0 finalizes an option-only statement with a comment-only placeholder.
        if statement.sql.is_some_and(|sql| !has_no_statement(sql)) {
            return Err(invalid_state(format!(
                "a SQL query cannot be combined with {} on one BigQuery statement; clear the \
                 query or the option",
                self.table_mutation.active_option_keys().join(" or "),
            )));
        }
        statement
            .transaction
            .require_autocommit("table metadata updates")?;
        refuse_dry_run(statement, DbtOperation::TableMutation.subject())?;
        let table = destination_table(statement, DbtOperation::TableMutation)?;
        statement
            .cancellation
            .run(|operation| {
                self.table_mutation
                    .execute(statement.context, table, operation)
            })
            .map(|()| OptionOnlyOutcome::rows(Some(0)))
    }

    fn execute_table_copy(&self, statement: &DbtExecution<'_>) -> Result<OptionOnlyOutcome> {
        statement.transaction.require_autocommit("table copy")?;
        // BigQuery answers `dryRun` on a copy job with `400 Dry run not supported for copy job`.
        refuse_dry_run(statement, DbtOperation::TableCopy.subject())?;
        statement
            .cancellation
            .run(|operation| {
                self.table_copy
                    .execute(statement.context, statement.query_options, operation)
            })
            .map(OptionOnlyOutcome::from)
    }

    /// Runs the selected Python-model operation, answering its remote job; a Cloud Storage
    /// write runs no job. None of them touches a table, so the row count is unknown.
    fn execute_python_model(
        &self,
        selected: PythonModelOperation,
        statement: &DbtExecution<'_>,
    ) -> Result<OptionOnlyOutcome> {
        statement
            .transaction
            .require_autocommit(selected.subject())?;
        refuse_dry_run(statement, selected.subject())?;
        let options = &self.python_model;
        let context = statement.context;
        let job = statement.cancellation.run(|operation| match selected {
            PythonModelOperation::DataprocBatch => {
                options.execute_batch(context, operation).map(Some)
            }
            PythonModelOperation::DataprocClusterJob => {
                options.execute_cluster_job(context, operation).map(Some)
            }
            PythonModelOperation::Notebook => {
                options.execute_notebook(context, operation).map(Some)
            }
            PythonModelOperation::GcsWrite => {
                options.write_gcs_object(context, operation).map(|()| None)
            }
        })?;
        Ok(OptionOnlyOutcome {
            rows_affected: None,
            job,
            rows: None,
        })
    }
}

/// dbt 2.0 releases send the timeout as a string and dbt main as an integer. Empty and zero both
/// disable the deadline.
fn parse_pooling_timeout(key: &str, value: OptionValue) -> Result<i64> {
    if matches!(&value, OptionValue::String(value) if value.trim().is_empty()) {
        return Ok(0);
    }
    let seconds = integer_value(key, value)?;
    if seconds < 0 {
        return Err(invalid_argument(format!(
            "BigQuery option {key} must not be a negative number of seconds; zero and the empty string clear it"
        )));
    }
    Ok(seconds)
}

/// Refuses an operation that changes something under `bigquery.query.dry_run`, before any
/// request: a dry run validates without executing, and none of these services can validate such
/// a change without making it. A CSV seed validates locally instead.
fn refuse_dry_run(statement: &DbtExecution<'_>, subject: &str) -> Result<()> {
    if statement.query_options.dry_run {
        return Err(not_implemented(format!(
            "a BigQuery {subject} cannot be dry-run, since only running it can validate it; clear \
             BigQuery option {} to run it",
            BigQueryStatementOption::DryRun.as_str()
        )));
    }
    Ok(())
}

/// The `bigquery.query.destination_table` that `operation` writes.
fn destination_table<'a>(
    statement: &DbtExecution<'a>,
    operation: DbtOperation,
) -> Result<&'a QualifiedTableName> {
    statement
        .query_options
        .destination_table
        .as_ref()
        .ok_or_else(|| {
            missing_option(
                operation.subject(),
                BigQueryStatementOption::DestinationTable,
            )
        })
}

impl From<FinishedJob> for OptionOnlyOutcome {
    fn from(job: FinishedJob) -> Self {
        Self {
            rows_affected: job.rows,
            job: Some(job.job_id),
            rows: None,
        }
    }
}

/// Accept dbt's placeholder tokens with comments and an optional final semicolon.
fn matches_placeholder(mut query: &str, words: &[&str]) -> bool {
    for word in words {
        let Some((token, tail)) = next_token(query) else {
            return false;
        };
        if !token.eq_ignore_ascii_case(word) {
            return false;
        }
        query = tail;
    }
    has_no_statement(skip_comments(query).trim_prefix(';'))
}

/// Reads a token ending at whitespace, a semicolon or a comment; returns the unconsumed suffix.
fn next_token(query: &str) -> Option<(&str, &str)> {
    let rest = skip_comments(query);
    if rest.is_empty() {
        return None;
    }
    let end = rest
        .char_indices()
        .find(|(index, character)| {
            character.is_whitespace()
                || matches!(character, '#' | ';')
                || rest
                    .get(*index..)
                    .is_some_and(|tail| tail.starts_with("--") || tail.starts_with("/*"))
        })
        .map_or(rest.len(), |(index, _)| index);
    Some(rest.split_at(end))
}

#[cfg(test)]
mod tests;
