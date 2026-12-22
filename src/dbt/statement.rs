//! Which operation a statement's options select, and running it.

use std::sync::Arc;

use adbc_core::error::Result;
use adbc_core::options::OptionValue;
use arrow_schema::Schema;

use super::csv_seed::CsvSeedOptions;
use super::dataset_authorization::{
    ViewAuthorizations, authorize_views, parse_view_authorizations, view_authorizations_value,
};
use super::dataset_location::{DatasetLookup, location_schema};
use super::missing_option;
use super::python_model::PythonModelOptions;
use super::table_copy::TableCopyOptions;
use super::table_mutation::TableMutationOptions;
use crate::cancellation::Cancellation;
use crate::error::{invalid_state, not_implemented, option_get_refusal, option_value_json};
use crate::options::{
    BigQueryStatementOption, OptionKind, STATEMENT, bytes_value, enum_value, json_object_value, string_value,
};
use crate::query::{ExecutionContext, QualifiedTableName, QueryDefaults, StatementQueryOptions};
use crate::statement::OptionOnlyOutcome;
use crate::statement::sql_text::{has_no_statement, skip_comments};
use crate::transaction::TransactionState;

/// A pattern matching every statement option [`DbtStatementState`] serves, which lets the generic
/// option dispatch route them without naming them and still match exhaustively.
macro_rules! dbt_statement_option {
    () => {
        $crate::options::BigQueryStatementOption::AuthorizeViewToDatasets
            | $crate::options::BigQueryStatementOption::GetDatasetLocation
            | $crate::options::BigQueryStatementOption::CsvDelimiter
            | $crate::options::BigQueryStatementOption::CsvFilepath
            | $crate::options::BigQueryStatementOption::CsvSchema
            | $crate::options::BigQueryStatementOption::CopyTableSource
            | $crate::options::BigQueryStatementOption::CopyTableDestination
            | $crate::options::BigQueryStatementOption::CopyTableWriteDisposition
            | $crate::options::BigQueryStatementOption::UpdateColumnsDescription
            | $crate::options::BigQueryStatementOption::UpdateColumnsPolicyTags
            | $crate::options::BigQueryStatementOption::UpdateDescription
            | $crate::options::BigQueryStatementOption::DataprocPoolingTimeout
            | $crate::options::BigQueryStatementOption::WriteGcsBucket
            | $crate::options::BigQueryStatementOption::WriteGcsObjectName
            | $crate::options::BigQueryStatementOption::WriteGcsContent
            | $crate::options::BigQueryStatementOption::DataprocComputeRegion
            | $crate::options::BigQueryStatementOption::DataprocProject
            | $crate::options::BigQueryStatementOption::DataprocSubmitJobClusterName
            | $crate::options::BigQueryStatementOption::DataprocSubmitJobGcsPath
            | $crate::options::BigQueryStatementOption::CreateBatchParent
            | $crate::options::BigQueryStatementOption::CreateBatchBatchYml
            | $crate::options::BigQueryStatementOption::CreateBatchBatchId
            | $crate::options::BigQueryStatementOption::NotebookExecuteJobGscPath
            | $crate::options::BigQueryStatementOption::NotebookExecuteJobGscBucket
            | $crate::options::BigQueryStatementOption::NotebookExecuteJobModelFileName
            | $crate::options::BigQueryStatementOption::NotebookExecuteJobModelName
            | $crate::options::BigQueryStatementOption::NotebookExecuteJobParent
            | $crate::options::BigQueryStatementOption::NotebookExecuteJobProject
            | $crate::options::BigQueryStatementOption::NotebookExecuteJobRegion
            | $crate::options::BigQueryStatementOption::NotebookExecuteJobServiceAccount
            | $crate::options::BigQueryStatementOption::NotebookExecuteJobTemplateId
    };
}

pub(crate) use dbt_statement_option;

/// An operation that options alone configure. Several python-model operations can be configured at
/// once; the first in this order runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum DbtOperation {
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

impl DbtOperation {
    /// The operation's name in error messages.
    pub(crate) fn subject(self) -> &'static str {
        match self {
            Self::DatasetAuthorization => "authorized-view update",
            Self::DatasetLocation => "dataset location lookup",
            Self::CsvSeed => "CSV seed load",
            Self::TableCopy => "table copy",
            Self::DataprocBatch => "Dataproc batch submission",
            Self::DataprocJob => "Dataproc job submission",
            Self::Notebook => "Vertex AI notebook execution",
            Self::GcsWrite => "Cloud Storage object write",
            Self::TableMutation => "table metadata update",
        }
    }

    /// The options that select the operation, and that clearing deselects it.
    pub(crate) fn options(self) -> &'static str {
        match self {
            Self::DatasetAuthorization => BigQueryStatementOption::AuthorizeViewToDatasets.as_str(),
            Self::DatasetLocation => BigQueryStatementOption::GetDatasetLocation.as_str(),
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
    pub(crate) fn result_schema(self) -> Option<Schema> {
        (self == Self::DatasetLocation).then(location_schema)
    }
}

/// What an operation needs of the statement running it.
pub(crate) struct DbtExecution<'a> {
    pub(crate) context: &'a ExecutionContext,
    pub(crate) query_options: &'a StatementQueryOptions,
    pub(crate) transaction: &'a TransactionState,
    pub(crate) cancellation: &'a Arc<Cancellation>,
    pub(crate) sql: Option<&'a str>,
}

impl<'a> DbtExecution<'a> {
    /// The `bigquery.query.destination_table` that `operation` writes.
    pub(super) fn destination_table(&self, operation: DbtOperation) -> Result<&'a QualifiedTableName> {
        self.query_options
            .destination_table
            .as_ref()
            .ok_or_else(|| missing_option(operation.subject(), BigQueryStatementOption::DestinationTable))
    }
}

/// The options of every operation.
#[derive(Debug, Default)]
pub(crate) struct DbtStatementState {
    dataset_authorization: Option<ViewAuthorizations>,
    dataset_location: Option<DatasetLookup>,
    pub(crate) csv_seed: CsvSeedOptions,
    table_copy: TableCopyOptions,
    pub(crate) python_model: PythonModelOptions,
    table_mutation: TableMutationOptions,
}

impl DbtStatementState {
    /// Applies one of the [`dbt_statement_option`] options, answering the exclusive operation it
    /// leaves selected, if any, which the statement must then enter with [`Self::keep_only`]. A
    /// failure changes nothing.
    pub(crate) fn set_option(
        &mut self,
        option: BigQueryStatementOption,
        key: &str,
        value: OptionValue,
        defaults: QueryDefaults<'_>,
    ) -> Result<Option<DbtOperation>> {
        use BigQueryStatementOption as Key;
        match option {
            Key::AuthorizeViewToDatasets => {
                let value = string_value(key, value)?;
                self.dataset_authorization = parse_view_authorizations(&value, defaults.catalog, defaults.db_schema)?;
                Ok(self
                    .dataset_authorization
                    .is_some()
                    .then_some(DbtOperation::DatasetAuthorization))
            }
            Key::GetDatasetLocation => {
                self.dataset_location = DatasetLookup::parse(string_value(key, value)?)?;
                Ok(self.dataset_location.is_some().then_some(DbtOperation::DatasetLocation))
            }
            Key::CsvDelimiter => {
                self.csv_seed.set_delimiter(&string_value(key, value)?)?;
                Ok(None)
            }
            Key::CsvFilepath => {
                let value = string_value(key, value)?;
                self.csv_seed.filepath = (!value.is_empty()).then_some(value);
                Ok(self.csv_seed.filepath.is_some().then_some(DbtOperation::CsvSeed))
            }
            Key::CsvSchema => {
                self.csv_seed.set_schema(bytes_value(key, value)?)?;
                Ok(None)
            }
            Key::CopyTableSource => {
                self.table_copy.source = defaults.table_option(key, &string_value(key, value)?)?;
                Ok(self.table_copy.is_active().then_some(DbtOperation::TableCopy))
            }
            Key::CopyTableDestination => {
                self.table_copy.destination = defaults.table_option(key, &string_value(key, value)?)?;
                Ok(self.table_copy.is_active().then_some(DbtOperation::TableCopy))
            }
            Key::CopyTableWriteDisposition => {
                self.table_copy.write_disposition = enum_value(key, value)?;
                Ok(None)
            }
            Key::UpdateColumnsDescription => {
                self.table_mutation.descriptions = json_object_value(
                    key,
                    &string_value(key, value)?,
                    "a JSON object mapping column paths to string descriptions",
                )?;
                Ok(None)
            }
            Key::UpdateColumnsPolicyTags => {
                self.table_mutation.policy_tags = json_object_value(
                    key,
                    &string_value(key, value)?,
                    "a JSON object mapping column paths to arrays of policy tag names",
                )?;
                Ok(None)
            }
            Key::UpdateDescription => {
                let value = string_value(key, value)?;
                self.table_mutation.description = (!value.is_empty()).then_some(value);
                Ok(None)
            }
            Key::DataprocPoolingTimeout => {
                self.python_model.set_pooling_timeout(key, value)?;
                Ok(self.python_model.operation())
            }
            // The python-model text options.
            _ => {
                self.python_model.set(option, string_value(key, value)?);
                Ok(self.python_model.operation())
            }
        }
    }

    /// Reads one of the [`dbt_statement_option`] options as a string: `None` while it is unset,
    /// the effective value when it has a default.
    pub(crate) fn option_string(&self, option: BigQueryStatementOption, key: &str) -> Result<Option<String>> {
        use BigQueryStatementOption as Key;
        let table_name = |table: &Option<QualifiedTableName>| table.as_ref().map(QualifiedTableName::as_option_value);
        Ok(match option {
            Key::AuthorizeViewToDatasets => self
                .dataset_authorization
                .as_ref()
                .map(view_authorizations_value)
                .transpose()?,
            Key::GetDatasetLocation => self.dataset_location.as_ref().map(|lookup| lookup.payload.clone()),
            Key::CsvDelimiter => Some(self.csv_seed.delimiter.to_string()),
            Key::CsvFilepath => self.csv_seed.filepath.clone(),
            Key::CopyTableSource => table_name(&self.table_copy.source),
            Key::CopyTableDestination => table_name(&self.table_copy.destination),
            Key::CopyTableWriteDisposition => Some(self.table_copy.write_disposition.as_str().to_owned()),
            Key::UpdateColumnsDescription => self
                .table_mutation
                .descriptions
                .as_deref()
                .map(|value| option_value_json(value, "column descriptions"))
                .transpose()?,
            Key::UpdateColumnsPolicyTags => self
                .table_mutation
                .policy_tags
                .as_deref()
                .map(|value| option_value_json(value, "column policy tags"))
                .transpose()?,
            Key::UpdateDescription => self.table_mutation.description.clone(),
            // These read back as bytes and as an integer.
            Key::CsvSchema | Key::DataprocPoolingTimeout => {
                return Err(option_get_refusal(&STATEMENT, key, OptionKind::String));
            }
            _ => self.python_model.get(option).map(str::to_owned),
        })
    }

    /// Clears the options of every exclusive operation but `selected`. The python-model operations
    /// share options, so they are kept or cleared together.
    pub(crate) fn keep_only(&mut self, selected: Option<DbtOperation>) {
        let previous = std::mem::take(self);
        self.table_mutation = previous.table_mutation;
        match selected {
            Some(DbtOperation::DatasetAuthorization) => self.dataset_authorization = previous.dataset_authorization,
            Some(DbtOperation::DatasetLocation) => self.dataset_location = previous.dataset_location,
            Some(DbtOperation::CsvSeed) => self.csv_seed = previous.csv_seed,
            Some(DbtOperation::TableCopy) => self.table_copy = previous.table_copy,
            Some(
                DbtOperation::DataprocBatch
                | DbtOperation::DataprocJob
                | DbtOperation::Notebook
                | DbtOperation::GcsWrite,
            ) => self.python_model = previous.python_model,
            Some(DbtOperation::TableMutation) | None => {}
        }
    }

    /// The selected exclusive operation. [`Self::keep_only`] leaves at most one of these set.
    fn exclusive_operation(&self) -> Option<DbtOperation> {
        if self.dataset_authorization.is_some() {
            Some(DbtOperation::DatasetAuthorization)
        } else if self.dataset_location.is_some() {
            Some(DbtOperation::DatasetLocation)
        } else if self.csv_seed.filepath.is_some() {
            Some(DbtOperation::CsvSeed)
        } else if self.table_copy.is_active() {
            Some(DbtOperation::TableCopy)
        } else {
            self.python_model.operation()
        }
    }

    /// The operation this statement runs instead of a SQL query, if any.
    pub(crate) fn active_operation(&self) -> Option<DbtOperation> {
        self.exclusive_operation()
            .or_else(|| self.table_mutation.is_active().then_some(DbtOperation::TableMutation))
    }

    /// Whether `query` is the placeholder that dbt sets on a statement whose options select an
    /// exclusive operation, rather than a query that replaces the operation: nothing, a comment,
    /// `none` for the dataset operations, or `select 1` for the python-model ones.
    pub(crate) fn is_placeholder(&self, query: &str) -> bool {
        let words: &[&str] = match self.exclusive_operation() {
            None => return false,
            Some(DbtOperation::DatasetAuthorization | DbtOperation::DatasetLocation) => &["none"],
            Some(DbtOperation::CsvSeed | DbtOperation::TableCopy | DbtOperation::TableMutation) => &[],
            Some(
                DbtOperation::DataprocBatch
                | DbtOperation::DataprocJob
                | DbtOperation::Notebook
                | DbtOperation::GcsWrite,
            ) => &["select", "1"],
        };
        has_no_statement(query) || consists_of(query, words)
    }

    /// Runs `operation`, which [`Self::active_operation`] selected.
    pub(crate) fn execute(&self, operation: DbtOperation, statement: &DbtExecution<'_>) -> Result<OptionOnlyOutcome> {
        if operation != DbtOperation::TableMutation {
            self.reject_pending_table_mutation(operation.options())?;
        } else if statement.sql.is_some_and(|sql| !has_no_statement(sql)) {
            return Err(invalid_state(format!(
                "a SQL query cannot be combined with {} on one BigQuery statement; clear the query or the option",
                self.table_mutation.active_option_keys().join(" or "),
            )));
        }
        // A read has nothing for a later commit or rollback to appear to cover.
        if operation != DbtOperation::DatasetLocation {
            statement.transaction.require_autocommit(operation.subject())?;
        }
        // A dry run validates without executing, and none of these services can validate such a
        // change without making it. A seed has its file and schema to check locally.
        if statement.query_options.dry_run
            && !matches!(operation, DbtOperation::DatasetLocation | DbtOperation::CsvSeed)
        {
            return Err(not_implemented(format!(
                "a BigQuery {} cannot be dry-run, since only running it can validate it; clear \
                 BigQuery option {} to run it",
                operation.subject(),
                BigQueryStatementOption::DryRun.as_str()
            )));
        }
        let context = statement.context;
        statement.cancellation.run(|cancel| match operation {
            DbtOperation::DatasetAuthorization => {
                let views = self.dataset_authorization.as_deref().unwrap_or_default();
                authorize_views(views, context, cancel)
            }
            DbtOperation::DatasetLocation => self
                .dataset_location
                .as_ref()
                .ok_or_else(|| missing_option(operation.subject(), BigQueryStatementOption::GetDatasetLocation))?
                .execute(context, cancel),
            DbtOperation::CsvSeed => self.csv_seed.execute(statement, cancel),
            DbtOperation::TableCopy => self.table_copy.execute(statement, cancel),
            DbtOperation::DataprocBatch => self.python_model.execute_batch(context, cancel),
            DbtOperation::DataprocJob => self.python_model.execute_cluster_job(context, cancel),
            DbtOperation::Notebook => self.python_model.execute_notebook(context, cancel),
            DbtOperation::GcsWrite => self.python_model.write_gcs_object(context, cancel),
            DbtOperation::TableMutation => self.table_mutation.execute(statement, cancel),
        })
    }

    /// Rejects the operation that `options` select while a table metadata update is also
    /// configured: no setter clears one for the other, and running one would silently drop the
    /// other.
    pub(crate) fn reject_pending_table_mutation(&self, options: &str) -> Result<()> {
        if self.table_mutation.is_active() {
            return Err(invalid_state(format!(
                "the {options} options cannot be combined with {} on one BigQuery statement",
                self.table_mutation.active_option_keys().join(" or "),
            )));
        }
        Ok(())
    }
}

/// Whether `query` is exactly `words` in any case, with comments and an optional final semicolon.
fn consists_of(mut query: &str, words: &[&str]) -> bool {
    for word in words {
        let Some((token, tail)) = skip_comments(query).split_at_checked(word.len()) else {
            return false;
        };
        // A token ends at whitespace, a semicolon or a comment.
        let ended = tail.is_empty()
            || tail.starts_with(|character: char| character.is_whitespace())
            || tail.starts_with(['#', ';'])
            || tail.starts_with("--")
            || tail.starts_with("/*");
        if !ended || !token.eq_ignore_ascii_case(word) {
            return false;
        }
        query = tail;
    }
    has_no_statement(skip_comments(query).trim_prefix(';'))
}

#[cfg(test)]
mod tests;
