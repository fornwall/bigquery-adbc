//! The dbt options set on a statement, the operation they select, and running it.

use std::sync::Arc;

use adbc_core::error::{Error, Result};
use adbc_core::options::OptionValue;
use arrow_schema::Schema;

use super::csv_schema::load_schema;
use super::{csv_seed, dataproc, dataset_authorization, dataset_location, gcs, table_copy, table_mutation, vertex};
use crate::cancellation::{Cancellation, Operation};
use crate::error::{invalid_argument, invalid_state, not_implemented};
use crate::options::{
    BigQueryStatementOption as Key, WriteDisposition, bytes_value, enum_value, integer_value, string_value,
};
use crate::query::{ExecutionContext, QualifiedTableName, QueryDefaults, StatementQueryOptions};
use crate::statement::OptionOnlyOutcome;
use crate::statement::sql_text::{has_no_statement, skip_comments};
use crate::transaction::TransactionState;

/// An operation that options alone configure. The options can select several, and the first in this
/// order runs.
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
    /// The operation `option` configures, and whether setting the option selects it.
    ///
    /// The options of one operation can also be read by another that runs a python model.
    fn configured_by(option: Key) -> (Self, bool) {
        match option {
            Key::AuthorizeViewToDatasets => (Self::DatasetAuthorization, true),
            Key::GetDatasetLocation => (Self::DatasetLocation, true),
            Key::CsvFilepath => (Self::CsvSeed, true),
            Key::CsvDelimiter | Key::CsvSchema => (Self::CsvSeed, false),
            Key::CopyTableSource | Key::CopyTableDestination => (Self::TableCopy, true),
            Key::CopyTableWriteDisposition => (Self::TableCopy, false),
            Key::CreateBatchParent | Key::CreateBatchBatchYml => (Self::DataprocBatch, true),
            Key::CreateBatchBatchId
            | Key::DataprocComputeRegion
            | Key::DataprocProject
            | Key::DataprocPoolingTimeout => (Self::DataprocBatch, false),
            Key::DataprocSubmitJobClusterName | Key::DataprocSubmitJobGcsPath => (Self::DataprocJob, true),
            Key::NotebookExecuteJobGscPath
            | Key::NotebookExecuteJobGscBucket
            | Key::NotebookExecuteJobModelFileName
            | Key::NotebookExecuteJobModelName
            | Key::NotebookExecuteJobParent
            | Key::NotebookExecuteJobProject
            | Key::NotebookExecuteJobRegion
            | Key::NotebookExecuteJobServiceAccount
            | Key::NotebookExecuteJobTemplateId => (Self::Notebook, true),
            Key::WriteGcsBucket | Key::WriteGcsObjectName | Key::WriteGcsContent => (Self::GcsWrite, true),
            Key::UpdateDescription | Key::UpdateColumnsDescription | Key::UpdateColumnsPolicyTags => {
                (Self::TableMutation, true)
            }
            _ => unreachable!("{option:?} configures no dbt operation"),
        }
    }

    fn runs_python_model(self) -> bool {
        matches!(
            self,
            Self::DataprocBatch | Self::DataprocJob | Self::Notebook | Self::GcsWrite
        )
    }

    /// The operation's name in messages.
    pub(crate) fn subject(self) -> &'static str {
        match self {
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
    pub(crate) fn options(self) -> &'static str {
        match self {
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
    pub(crate) fn result_schema(self) -> Option<Schema> {
        (self == Self::DatasetLocation).then(dataset_location::schema)
    }
}

/// The dbt options set on a statement. Each value was checked when it was set and is kept as it
/// reads back, which is also what the operation parses when it runs.
#[derive(Debug, Default)]
pub(crate) struct DbtOptions(Vec<(Key, OptionValue)>);

impl DbtOptions {
    /// Sets `option`, or clears it if `value` is empty, and returns the exclusive operation this
    /// selects, which the statement must then enter with [`Self::keep_only`]. A failure changes
    /// nothing.
    pub(crate) fn set(
        &mut self,
        option: Key,
        value: OptionValue,
        defaults: QueryDefaults<'_>,
    ) -> Result<Option<DbtOperation>> {
        let key = option.as_str();
        let value = match option {
            Key::CsvSchema => {
                let encoded = bytes_value(key, value)?;
                if !encoded.is_empty() {
                    load_schema(&encoded)?;
                }
                OptionValue::Bytes(encoded)
            }
            Key::DataprocPoolingTimeout => OptionValue::Int(pooling_timeout(key, value)?),
            Key::CopyTableWriteDisposition => {
                OptionValue::String(enum_value::<WriteDisposition>(key, value)?.as_str().to_owned())
            }
            _ => OptionValue::String(checked_text(option, string_value(key, value)?, defaults)?),
        };
        self.0.retain(|(set, _)| *set != option);
        if matches!(&value, OptionValue::String(text) if text.is_empty())
            || matches!(&value, OptionValue::Bytes(bytes) if bytes.is_empty())
        {
            return Ok(None);
        }
        self.0.push((option, value));
        let (operation, selects) = DbtOperation::configured_by(option);
        Ok((selects && operation != DbtOperation::TableMutation).then_some(operation))
    }

    fn get(&self, option: Key) -> Option<&OptionValue> {
        self.0.iter().find_map(|(set, value)| (*set == option).then_some(value))
    }

    /// The value of a text option, or its default if it has one.
    pub(crate) fn text(&self, option: Key) -> Option<&str> {
        match self.get(option) {
            Some(OptionValue::String(value)) => Some(value),
            _ => match option {
                Key::CsvDelimiter => Some(","),
                Key::CopyTableWriteDisposition => Some(WriteDisposition::default().as_str()),
                _ => None,
            },
        }
    }

    pub(crate) fn csv_schema(&self) -> Option<&[u8]> {
        match self.get(Key::CsvSchema) {
            Some(OptionValue::Bytes(encoded)) => Some(encoded),
            _ => None,
        }
    }

    /// The seconds a python model may take, or zero for no limit.
    pub(crate) fn pooling_timeout(&self) -> i64 {
        match self.get(Key::DataprocPoolingTimeout) {
            Some(OptionValue::Int(seconds)) => *seconds,
            _ => 0,
        }
    }

    /// Clears the options of every exclusive operation but `selected`. The operations that run a
    /// python model share options, so they are kept or cleared together.
    pub(crate) fn keep_only(&mut self, selected: Option<DbtOperation>) {
        self.0.retain(|(option, _)| {
            let (operation, _) = DbtOperation::configured_by(*option);
            operation == DbtOperation::TableMutation
                || selected.is_some_and(|selected| {
                    operation == selected || (operation.runs_python_model() && selected.runs_python_model())
                })
        });
    }

    /// The operation this statement runs instead of a SQL query, if any. A half-configured one is
    /// selected too, so that it fails naming the missing option.
    pub(crate) fn active_operation(&self) -> Option<DbtOperation> {
        let selected = self.0.iter().filter_map(|(option, _)| {
            let (operation, selects) = DbtOperation::configured_by(*option);
            selects.then_some(operation)
        });
        selected.min()
    }

    /// Whether `query` is the placeholder that dbt sets on a statement whose options select an
    /// exclusive operation, rather than a query that replaces the operation: nothing, a comment,
    /// `none` for the dataset operations, or `select 1` for the python-model ones.
    pub(crate) fn is_placeholder(&self, query: &str) -> bool {
        let words: &[&str] = match self.active_operation() {
            None | Some(DbtOperation::TableMutation) => return false,
            Some(DbtOperation::DatasetAuthorization | DbtOperation::DatasetLocation) => &["none"],
            Some(operation) if operation.runs_python_model() => &["select", "1"],
            Some(_) => &[],
        };
        consists_of(query, words) || has_no_statement(query)
    }

    /// Runs `operation`, which [`Self::active_operation`] selected.
    pub(crate) fn execute(&self, operation: DbtOperation, statement: &DbtExecution<'_>) -> Result<OptionOnlyOutcome> {
        if operation != DbtOperation::TableMutation {
            self.reject_pending_table_mutation(operation.options())?;
        } else if statement.sql.is_some_and(|sql| !has_no_statement(sql)) {
            return Err(invalid_state(format!(
                "a SQL query cannot be combined with {} on one BigQuery statement; clear the query or the option",
                self.table_mutation_options(),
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
                Key::DryRun.as_str()
            )));
        }
        let run = match operation {
            DbtOperation::DatasetAuthorization => dataset_authorization::run,
            DbtOperation::DatasetLocation => dataset_location::run,
            DbtOperation::CsvSeed => csv_seed::run,
            DbtOperation::TableCopy => table_copy::run,
            DbtOperation::DataprocBatch => dataproc::run_batch,
            DbtOperation::DataprocJob => dataproc::run_cluster_job,
            DbtOperation::Notebook => vertex::run,
            DbtOperation::GcsWrite => gcs::run,
            DbtOperation::TableMutation => table_mutation::run,
        };
        statement.cancellation.run(|cancel| {
            run(&Run {
                what: operation.subject(),
                options: self,
                query_options: statement.query_options,
                context: statement.context,
                operation: cancel,
            })
        })
    }

    /// Rejects the operation that `options` select while a table metadata update is also
    /// configured: no setter clears one for the other, and running one would silently drop the
    /// other.
    pub(crate) fn reject_pending_table_mutation(&self, options: &str) -> Result<()> {
        let updates = self.table_mutation_options();
        if updates.is_empty() {
            return Ok(());
        }
        Err(invalid_state(format!(
            "the {options} options cannot be combined with {updates} on one BigQuery statement"
        )))
    }

    fn table_mutation_options(&self) -> String {
        let options: Vec<_> = self
            .0
            .iter()
            .filter(|(option, _)| DbtOperation::configured_by(*option).0 == DbtOperation::TableMutation)
            .map(|(option, _)| option.as_str())
            .collect();
        options.join(" or ")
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

/// One run of an operation.
pub(super) struct Run<'a> {
    /// The operation's name in messages.
    pub(super) what: &'static str,
    pub(super) options: &'a DbtOptions,
    pub(super) query_options: &'a StatementQueryOptions,
    pub(super) context: &'a ExecutionContext,
    pub(super) operation: &'a Operation,
}

impl<'a> Run<'a> {
    pub(super) fn required(&self, option: Key) -> Result<&'a str> {
        self.options.text(option).ok_or_else(|| self.missing(option))
    }

    /// The table that `bigquery.query.destination_table` names.
    pub(super) fn destination_table(&self) -> Result<&'a QualifiedTableName> {
        let table = self.query_options.destination_table.as_ref();
        table.ok_or_else(|| self.missing(Key::DestinationTable))
    }

    /// The error for an unset option. It names the operation because operations share options: the
    /// key alone would tell a bigframes model to set a Dataproc option.
    #[cold]
    pub(super) fn missing(&self, option: Key) -> Error {
        invalid_state(format!(
            "BigQuery option {} is required by the BigQuery {}",
            option.as_str(),
            self.what
        ))
    }
}

/// Checks the value of a text option and returns it as it reads back, empty if it clears the option.
fn checked_text(option: Key, text: String, defaults: QueryDefaults<'_>) -> Result<String> {
    let key = option.as_str();
    match option {
        Key::AuthorizeViewToDatasets => return dataset_authorization::checked(&text, defaults),
        Key::CopyTableSource | Key::CopyTableDestination => {
            let table = defaults.table_option(key, &text)?;
            return Ok(table.map_or_default(|table| table.as_option_value()));
        }
        Key::UpdateColumnsDescription => return table_mutation::checked_descriptions(&text),
        Key::UpdateColumnsPolicyTags => return table_mutation::checked_policy_tags(&text),
        Key::GetDatasetLocation if !text.is_empty() => {
            dataset_location::parse(&text)?;
        }
        Key::CsvDelimiter if text.len() > 1 => {
            return Err(invalid_argument(format!(
                "BigQuery option {key} must be one ASCII character"
            )));
        }
        _ => {}
    }
    Ok(text)
}

/// dbt 2.0 releases send the timeout as a string and dbt main as an integer. Empty and zero both
/// disable the deadline.
fn pooling_timeout(key: &str, value: OptionValue) -> Result<i64> {
    let seconds = match &value {
        OptionValue::String(value) if value.trim().is_empty() => 0,
        _ => integer_value(key, value)?,
    };
    if seconds < 0 {
        return Err(invalid_argument(format!(
            "BigQuery option {key} must not be a negative number of seconds; zero and the empty string clear it"
        )));
    }
    Ok(seconds)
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
