//! BigQuery identifier validation and GoogleSQL quoting. Errors name the source and omit the value.

use std::sync::Arc;

use adbc_core::error::Result;

use crate::error::invalid_argument;

/// An opaque project identifier that remains one segment in a Google resource name.
///
/// BigQuery resolves project IDs, project numbers and legacy domain-scoped IDs. Only structural
/// checks belong here: Storage API resource names interpolate this value without URL encoding.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct ProjectIdentifier(Arc<str>);

impl ProjectIdentifier {
    pub(crate) fn try_new(value: impl Into<Arc<str>>) -> Option<Self> {
        let value = value.into();
        let valid = !value.is_empty()
            && !value.contains(['/', '\\'])
            && !value.bytes().any(|byte| byte.is_ascii_control())
            && !is_dot_segment(&value);
        valid.then_some(Self(value))
    }

    pub(crate) fn try_new_from(source: &str, value: impl Into<Arc<str>>) -> Result<Self> {
        Self::try_new(value).ok_or_else(|| {
            invalid_argument(format!(
                "BigQuery project identifier from {source} must be nonempty, cannot contain \
                 slashes, backslashes or ASCII control characters, and cannot be \".\" or \"..\""
            ))
        })
    }

    /// An empty project option clears its override.
    pub(crate) fn from_option(key: &str, value: String) -> Result<Option<Self>> {
        (!value.is_empty())
            .then(|| Self::try_new_from(&format!("the {key} option"), value))
            .transpose()
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::ops::Deref for ProjectIdentifier {
    type Target = str;

    fn deref(&self) -> &Self::Target {
        self.as_str()
    }
}

impl std::fmt::Display for ProjectIdentifier {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

pub(crate) fn validate_dataset_id(subject: &str, dataset_id: &str) -> Result<()> {
    let length = dataset_id.chars().count();
    if length > 1024 {
        return Err(invalid_argument(format!(
            "{subject} is {length} characters long; it cannot exceed 1,024 characters"
        )));
    }
    if !dataset_id
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
    {
        return Err(invalid_argument(format!(
            "{subject} may contain only ASCII letters, digits, and underscores"
        )));
    }
    Ok(())
}

/// Table IDs can include partition decorators such as `model$20240101`. BigQuery's
/// 1,024-byte limit counts UTF-8 bytes, including for non-ASCII names.
pub(crate) fn validate_table_id(subject: &str, table_id: &str) -> Result<()> {
    if table_id.is_empty() {
        return Err(invalid_argument(format!("{subject} cannot be empty")));
    }
    let length = table_id.len();
    if length > 1024 {
        return Err(invalid_argument(format!(
            "{subject} is {length} bytes long in UTF-8; it cannot exceed 1,024 bytes"
        )));
    }
    if table_id.contains('/') || table_id.chars().any(char::is_control) {
        return Err(invalid_argument(format!(
            "{subject} cannot contain slashes or control characters"
        )));
    }
    if is_dot_segment(table_id) {
        return Err(invalid_argument(format!(
            "{subject} cannot be \".\" or \"..\""
        )));
    }
    Ok(())
}

/// BigLake accepts hyphens in `catalog.namespace`. Check each nonempty component
/// as a resource path segment.
pub(crate) fn validate_catalog_component(subject: &str, component: &str) -> Result<()> {
    if component.contains('/') || component.chars().any(char::is_control) {
        return Err(invalid_argument(format!(
            "{subject} cannot contain slashes or control characters"
        )));
    }
    Ok(())
}

/// Whether `name` is `.` or `..`, which a URL parser resolves away rather than reading as a name.
///
/// A request for such a resource would address its parent instead, and percent-encoding does
/// not help: the URL standard resolves `%2E` and `%2E%2E` the same way.
pub(crate) fn is_dot_segment(name: &str) -> bool {
    matches!(name, "." | "..")
}

/// Writes one backtick-quoted identifier, joining table-path components with dots.
pub(crate) fn write_quoted_identifier(sql: &mut String, components: &[&str]) {
    sql.push('`');
    for (index, name) in components.iter().enumerate() {
        if index != 0 {
            sql.push('.');
        }
        for character in name.chars() {
            if character == '`' || character == '\\' {
                sql.push('\\');
            }
            sql.push(character);
        }
    }
    sql.push('`');
}

#[cfg(test)]
mod tests;
