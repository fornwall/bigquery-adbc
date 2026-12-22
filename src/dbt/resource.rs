//! Checks on the option values that reach the URL of a Google Cloud request.

use adbc_core::error::Result;

use crate::error::invalid_argument;
use crate::options::BigQueryStatementOption;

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
