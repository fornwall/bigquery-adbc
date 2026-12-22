//! The `bigquery.dataset.get_location` lookup behind dbt's `adapter.get_dataset_location`.
//!
//! It reads the dataset with `datasets.get`, so it runs no job.

use std::sync::Arc;

use adbc_core::error::Result;
use arrow_array::{RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};

use super::statement::Run;
use super::{dataset_reference, parse_json_object};
use crate::error::invalid_argument;
use crate::identifiers::{ProjectIdentifier, is_dot_segment};
use crate::options::BigQueryStatementOption;
use crate::rest::metadata::DatasetId;
use crate::statement::OptionOnlyOutcome;

const OPTION: BigQueryStatementOption = BigQueryStatementOption::GetDatasetLocation;

/// Parses `{"project": ..., "dataset": ...}`.
///
/// The dataset ID is not held to BigQuery's naming rules: `datasets.get` reports an ID it could
/// never hold as a missing dataset, which is this lookup's answer for it. `.` and `..` are refused
/// because URL parsing would resolve them, addressing a different resource.
pub(super) fn parse(payload: &str) -> Result<(ProjectIdentifier, String)> {
    let object = parse_json_object(payload, OPTION, || {
        invalid_argument(format!(
            "BigQuery option {} must be a JSON object {{\"project\": ..., \"dataset\": ...}}",
            OPTION.as_str()
        ))
    })?;
    let (project_id, dataset_id) = dataset_reference(&object, OPTION)?;
    if is_dot_segment(dataset_id) {
        return Err(invalid_argument(format!(
            "the dataset in BigQuery option {} cannot be \".\" or \"..\"",
            OPTION.as_str()
        )));
    }
    Ok((project_id, dataset_id.to_owned()))
}

/// One `location` row for an existing dataset, none for a missing one. Any other failure, including
/// a missing project, is an error: it says nothing about the dataset.
pub(super) fn run(run: &Run<'_>) -> Result<OptionOnlyOutcome> {
    let (project_id, dataset_id) = parse(run.required(OPTION)?)?;
    let dataset = DatasetId {
        project_id: project_id.as_str(),
        dataset_id: &dataset_id,
    };
    let context = run.context;
    let client = context.state.rest_client(&context.runtime)?;
    // Not the connection's location cache, which outlives a dropped dataset: this answers
    // whether the dataset exists now.
    let location = context
        .runtime
        .block_on(Box::pin(client.get_dataset_location(Some(run.operation), dataset)));
    let location = match location {
        Ok(location) => Some(location),
        Err(source) if source.is_missing_dataset() => None,
        Err(source) => {
            return Err(source.into_error(&format!("failed to get the location of BigQuery dataset {dataset}")));
        }
    };
    let rows = RecordBatch::try_new(
        Arc::new(schema()),
        vec![Arc::new(StringArray::from_iter_values(location))],
    )?;
    Ok(OptionOnlyOutcome {
        rows_affected: None,
        job: None,
        rows: Some(rows),
    })
}

/// The result schema of the lookup, known without a request.
pub(super) fn schema() -> Schema {
    Schema::new(vec![Field::new("location", DataType::Utf8, false)])
}

#[cfg(test)]
mod tests;
