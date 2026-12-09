//! The options shared by the operations that run a dbt python model: the Cloud Storage upload of
//! its source, then a Dataproc batch, a Dataproc cluster job or a Vertex AI notebook.

use adbc_core::error::Result;
use adbc_core::options::OptionValue;

use super::missing_option;
use super::statement::DbtOperation;
use crate::error::invalid_argument;
use crate::options::{BigQueryStatementOption, integer_value};

/// The text options of every python-model operation, whose families share keys, and the
/// `adbc.bigquery.dataproc.pooling_timeout` that bounds them.
#[derive(Debug, Default)]
pub(crate) struct PythonModelOptions {
    /// The options set, each to a non-empty value: an empty one clears it.
    text: Vec<(BigQueryStatementOption, String)>,
    /// Zero disables the client-side deadline.
    pub(crate) pooling_timeout_seconds: i64,
}

impl PythonModelOptions {
    pub(super) fn get(&self, option: BigQueryStatementOption) -> Option<&str> {
        self.text
            .iter()
            .find_map(|(set, value)| (*set == option).then_some(value.as_str()))
    }

    pub(super) fn set(&mut self, option: BigQueryStatementOption, value: String) {
        self.text.retain(|(set, _)| *set != option);
        if !value.is_empty() {
            self.text.push((option, value));
        }
    }

    /// dbt 2.0 releases send the timeout as a string and dbt main as an integer. Empty and zero
    /// both disable the deadline.
    pub(super) fn set_pooling_timeout(&mut self, key: &str, value: OptionValue) -> Result<()> {
        let seconds = match &value {
            OptionValue::String(value) if value.trim().is_empty() => 0,
            _ => integer_value(key, value)?,
        };
        if seconds < 0 {
            return Err(invalid_argument(format!(
                "BigQuery option {key} must not be a negative number of seconds; zero and the empty string clear it"
            )));
        }
        self.pooling_timeout_seconds = seconds;
        Ok(())
    }

    /// A required option's value, or the [`missing_option`] error naming it.
    pub(super) fn required(&self, operation: &str, option: BigQueryStatementOption) -> Result<&str> {
        self.get(option).ok_or_else(|| missing_option(operation, option))
    }

    /// The operation the options select, the first in [`DbtOperation`] order when several are. A
    /// half-configured one stays selected, so that it fails naming the missing option rather than
    /// falling through to the SQL path.
    pub(super) fn operation(&self) -> Option<DbtOperation> {
        self.text.iter().filter_map(|(option, _)| selected_by(*option)).min()
    }
}

/// The operation `option` selects. The Dataproc region and project select none, since both
/// Dataproc submissions read them, nor does the batch ID, which the notebook job reads too.
fn selected_by(option: BigQueryStatementOption) -> Option<DbtOperation> {
    use BigQueryStatementOption as Key;
    Some(match option {
        Key::CreateBatchParent | Key::CreateBatchBatchYml => DbtOperation::DataprocBatch,
        Key::DataprocSubmitJobClusterName | Key::DataprocSubmitJobGcsPath => DbtOperation::DataprocJob,
        Key::NotebookExecuteJobGscPath
        | Key::NotebookExecuteJobGscBucket
        | Key::NotebookExecuteJobModelFileName
        | Key::NotebookExecuteJobModelName
        | Key::NotebookExecuteJobParent
        | Key::NotebookExecuteJobProject
        | Key::NotebookExecuteJobRegion
        | Key::NotebookExecuteJobServiceAccount
        | Key::NotebookExecuteJobTemplateId => DbtOperation::Notebook,
        Key::WriteGcsBucket | Key::WriteGcsObjectName | Key::WriteGcsContent => DbtOperation::GcsWrite,
        _ => return None,
    })
}

/// Rejects an option value that would change the shape of the URL it is interpolated into.
///
/// Dataproc, Vertex AI and Cloud Storage options reach the request path, where a query, fragment,
/// escape, or whitespace would address a different resource. `\` matters most: the WHATWG URL
/// parser `reqwest` uses ends a special scheme's host at a backslash, so one that reaches a host
/// name redirects the request. Empty, `.`, and `..` segments are refused because they reshape the
/// path.
pub(super) fn resource_path(value: &str, key: BigQueryStatementOption) -> Result<&str> {
    let reshapes = value.contains(['?', '#', '%', '\\'])
        || value.chars().any(char::is_whitespace)
        || value.split('/').any(|segment| matches!(segment, "" | "." | ".."));
    if reshapes {
        return Err(invalid_argument(format!(
            "BigQuery option {} must be a Google Cloud resource path without `?`, `#`, `%`, \
             `\\`, whitespace, or empty, `.` or `..` segments",
            key.as_str()
        )));
    }
    Ok(value)
}

/// Like [`resource_path`], for a value that is one path segment rather than several.
pub(super) fn resource_segment(value: &str, key: BigQueryStatementOption) -> Result<&str> {
    let value = resource_path(value, key)?;
    if value.contains('/') {
        return Err(invalid_argument(format!(
            "BigQuery option {} must be a single Google Cloud resource name",
            key.as_str()
        )));
    }
    Ok(value)
}

/// A compute region, interpolated into `https://{region}-{service}.googleapis.com`, a host that
/// receives a bearer token. Only ASCII letters, digits, and hyphens are allowed (an allow list,
/// not a list of characters a WHATWG host forbids); `ServiceEndpoints::dataproc` and `vertex`
/// then check the resulting host.
pub(super) fn region_segment(value: &str, key: BigQueryStatementOption) -> Result<&str> {
    let named = !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'-');
    if !named {
        return Err(invalid_argument(format!(
            "BigQuery option {} must be a Google Cloud region name of ASCII letters, digits \
             and hyphens",
            key.as_str()
        )));
    }
    Ok(value)
}

#[cfg(test)]
mod tests;
