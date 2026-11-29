//! Option-only `adbc.bigquery.*` operations for dbt 2.0.
//!
//! See `docs/DBT.md` for the supported operations and their option contracts.

mod csv_load;
mod csv_seed;
mod dataproc;
mod dataset_authorization;
mod dataset_location;
mod gcs;
mod jobs;
mod lro;
pub(crate) mod statement;
mod table_copy;
mod table_mutation;
mod vertex;

use adbc_core::error::{Error, Result};
use serde_json::{Map, Value as JsonValue};

use crate::BigQueryStatementOption;
use crate::error::{invalid_argument, invalid_state};
use crate::identifiers::ProjectIdentifier;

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
    let project = ProjectIdentifier::try_new_from(
        &format!("BigQuery option {}", key.as_str()),
        field("project")?,
    )?;
    Ok((project, field("dataset")?))
}

/// Rejects an option value that would change the shape of the URL it is interpolated into.
///
/// Dataproc, Vertex AI and Cloud Storage options reach the request path, where a query, fragment,
/// escape, or whitespace would address a different resource. `\` matters most: the WHATWG URL
/// parser `reqwest` uses ends a special scheme's host at a backslash, so one that reaches a host
/// name redirects the request. Empty, `.`, and `..` segments are refused because they reshape the
/// path.
fn resource_path(value: &str, key: BigQueryStatementOption) -> Result<&str> {
    let reshapes = value.contains(['?', '#', '%', '\\'])
        || value.chars().any(char::is_whitespace)
        || value
            .split('/')
            .any(|segment| matches!(segment, "" | "." | ".."));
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
fn resource_segment(value: &str, key: BigQueryStatementOption) -> Result<&str> {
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
fn region_segment(value: &str, key: BigQueryStatementOption) -> Result<&str> {
    let named = !value.is_empty()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-');
    if !named {
        return Err(invalid_argument(format!(
            "BigQuery option {} must be a Google Cloud region name of ASCII letters, digits \
             and hyphens",
            key.as_str()
        )));
    }
    Ok(value)
}
