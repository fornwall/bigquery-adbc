//! Option-only `adbc.bigquery.*` operations for dbt 2.0.
//!
//! See `docs/DBT.md` for the supported operations and their option contracts.

mod csv_schema;
pub(crate) mod csv_seed;
pub(crate) mod dataproc;
pub(crate) mod dataset_authorization;
pub(crate) mod dataset_location;
pub(crate) mod gcs;
mod jobs;
mod lro;
mod resource;
pub(crate) mod statement;
pub(crate) mod table_copy;
pub(crate) mod table_mutation;
pub(crate) mod vertex;
mod yaml;

use adbc_core::error::{Error, Result};
use serde_json::{Map, Value as JsonValue};

use crate::error::invalid_argument;
use crate::identifiers::ProjectIdentifier;
use crate::options::BigQueryStatementOption;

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
