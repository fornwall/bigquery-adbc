//! Option-only `adbc.bigquery.*` operations for dbt 2.0.
//!
//! See `docs/DBT.md` for the supported operations and their option contracts.

mod csv_schema;
mod csv_seed;
mod dataproc;
mod dataset_authorization;
mod dataset_location;
mod gcs;
mod jobs;
mod lro;
mod python_model;
pub(crate) mod statement;
mod table_copy;
mod table_mutation;
mod vertex;

use adbc_core::error::{Error, Result};
use serde_json::{Map, Value as JsonValue};

use crate::error::{invalid_argument, invalid_state};
use crate::identifiers::ProjectIdentifier;
use crate::options::BigQueryStatementOption;

/// Reports the option a half-configured operation is missing.
///
/// `operation` ("Dataproc batch", "table copy") must be named because operations share option
/// keys: the key alone would tell a bigframes model to set a Dataproc option.
#[cold]
#[inline(never)]
fn missing_option(operation: &str, key: BigQueryStatementOption) -> Error {
    invalid_state(format!(
        "BigQuery option {} is required by the BigQuery {operation}",
        key.as_str()
    ))
}

/// Parses the JSON object payload of option `key`, failing with `shape()` for any other value. A
/// syntax error reports its position, never the value.
fn parse_json_object(
    value: &str,
    key: BigQueryStatementOption,
    shape: fn() -> Error,
) -> Result<Map<String, JsonValue>> {
    match serde_json::from_slice(value.as_bytes()) {
        Ok(JsonValue::Object(object)) => Ok(object),
        Ok(_) => Err(shape()),
        Err(source) => Err(invalid_argument(format!(
            "BigQuery option {} must be valid JSON: syntax error at line {} column {}",
            key.as_str(),
            source.line(),
            source.column()
        ))),
    }
}

/// The project and dataset of a `{"project": ..., "dataset": ...}` object in the payload of
/// option `key`, each a non-empty string.
fn dataset_reference(
    object: &Map<String, JsonValue>,
    key: BigQueryStatementOption,
) -> Result<(ProjectIdentifier, &str)> {
    let field = |name: &str| {
        object
            .get(name)
            .and_then(JsonValue::as_str)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| {
                invalid_argument(format!(
                    "every dataset in BigQuery option {} must carry a non-empty {name}",
                    key.as_str()
                ))
            })
    };
    let project = ProjectIdentifier::try_new_from(&format!("BigQuery option {}", key.as_str()), field("project")?)?;
    Ok((project, field("dataset")?))
}
