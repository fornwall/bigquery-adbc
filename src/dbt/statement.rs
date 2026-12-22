//! The dbt options set on a statement, the operation they select, and running it.

use adbc_core::error::{Error, Result};
use adbc_core::options::OptionValue;

use super::csv_schema::load_schema;
use super::{dataset_authorization, dataset_location, table_mutation};
use crate::cancellation::Operation;
use crate::error::{invalid_argument, invalid_state};
use crate::options::{
    BigQueryStatementOption as Key, WriteDisposition, bytes_value, enum_value, integer_value, string_value,
};
use crate::query::{ExecutionContext, QualifiedTableName, QueryDefaults, StatementQueryOptions};
use crate::statement::OptionOnlyOperation;
use crate::statement::sql_text::{has_no_statement, skip_comments};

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
    ) -> Result<Option<OptionOnlyOperation>> {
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
        let (operation, selects) = configured_by(option);
        Ok((selects && operation != OptionOnlyOperation::TableMutation).then_some(operation))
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
    pub(crate) fn keep_only(&mut self, selected: Option<OptionOnlyOperation>) {
        self.0.retain(|(option, _)| {
            let (operation, _) = configured_by(*option);
            operation == OptionOnlyOperation::TableMutation
                || selected.is_some_and(|selected| {
                    operation == selected || (operation.runs_python_model() && selected.runs_python_model())
                })
        });
    }

    /// The operation this statement runs instead of a SQL query, if any. A half-configured one is
    /// selected too, so that it fails naming the missing option.
    pub(crate) fn active_operation(&self) -> Option<OptionOnlyOperation> {
        let selected = self.0.iter().filter_map(|(option, _)| {
            let (operation, selects) = configured_by(*option);
            selects.then_some(operation)
        });
        selected.min()
    }

    /// Whether `query` is the placeholder that dbt sets on a statement whose options select an
    /// exclusive operation, rather than a query that replaces the operation: nothing, a comment,
    /// `none` for the dataset operations, or `select 1` for the python-model ones.
    pub(crate) fn is_placeholder(&self, query: &str) -> bool {
        let words: &[&str] = match self.active_operation() {
            None | Some(OptionOnlyOperation::TableMutation) => return false,
            Some(OptionOnlyOperation::DatasetAuthorization | OptionOnlyOperation::DatasetLocation) => &["none"],
            Some(operation) if operation.runs_python_model() => &["select", "1"],
            Some(_) => &[],
        };
        consists_of(query, words) || has_no_statement(query)
    }

    /// The table metadata update's options that are set, joined with "or".
    pub(crate) fn table_mutation_options(&self) -> String {
        let configures = |option| configured_by(option).0 == OptionOnlyOperation::TableMutation;
        let options: Vec<_> = self
            .0
            .iter()
            .filter(|(option, _)| configures(*option))
            .map(|(option, _)| option.as_str())
            .collect();
        options.join(" or ")
    }
}

/// One run of an operation.
pub(crate) struct Run<'a> {
    /// The operation's name in messages.
    pub(crate) what: &'static str,
    pub(crate) options: &'a DbtOptions,
    pub(crate) query_options: &'a StatementQueryOptions,
    pub(crate) context: &'a ExecutionContext,
    pub(crate) operation: &'a Operation,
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

/// The operation `option` configures, and whether setting the option selects it.
///
/// The options of one operation can also be read by another that runs a python model.
fn configured_by(option: Key) -> (OptionOnlyOperation, bool) {
    use OptionOnlyOperation as Operation;
    match option {
        Key::AuthorizeViewToDatasets => (Operation::DatasetAuthorization, true),
        Key::GetDatasetLocation => (Operation::DatasetLocation, true),
        Key::CsvFilepath => (Operation::CsvSeed, true),
        Key::CsvDelimiter | Key::CsvSchema => (Operation::CsvSeed, false),
        Key::CopyTableSource | Key::CopyTableDestination => (Operation::TableCopy, true),
        Key::CopyTableWriteDisposition => (Operation::TableCopy, false),
        Key::CreateBatchParent | Key::CreateBatchBatchYml => (Operation::DataprocBatch, true),
        Key::CreateBatchBatchId | Key::DataprocComputeRegion | Key::DataprocProject | Key::DataprocPoolingTimeout => {
            (Operation::DataprocBatch, false)
        }
        Key::DataprocSubmitJobClusterName | Key::DataprocSubmitJobGcsPath => (Operation::DataprocJob, true),
        Key::NotebookExecuteJobGscPath
        | Key::NotebookExecuteJobGscBucket
        | Key::NotebookExecuteJobModelFileName
        | Key::NotebookExecuteJobModelName
        | Key::NotebookExecuteJobParent
        | Key::NotebookExecuteJobProject
        | Key::NotebookExecuteJobRegion
        | Key::NotebookExecuteJobServiceAccount
        | Key::NotebookExecuteJobTemplateId => (Operation::Notebook, true),
        Key::WriteGcsBucket | Key::WriteGcsObjectName | Key::WriteGcsContent => (Operation::GcsWrite, true),
        Key::UpdateDescription | Key::UpdateColumnsDescription | Key::UpdateColumnsPolicyTags => {
            (Operation::TableMutation, true)
        }
        _ => unreachable!("{option:?} configures no dbt operation"),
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
        Key::UpdateColumnsDescription => return table_mutation::checked::<String>(option, &text),
        Key::UpdateColumnsPolicyTags => return table_mutation::checked::<Vec<String>>(option, &text),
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
