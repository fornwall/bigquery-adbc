//! BigQuery's own option keys, in addition to the standard ADBC ones, and the values of those that
//! take one of a fixed set.
//!
//! A key enum converts into the matching `adbc_core` key type, and a value enum into
//! [`OptionValue`].

// Errors must not quote option values, since a credential can arrive under any key. serde's error
// messages can quote the input too.

use std::borrow::Borrow;
use std::collections::BTreeMap;
use std::sync::Arc;

use adbc_core::constants::{
    ADBC_INGEST_OPTION_MODE_APPEND, ADBC_INGEST_OPTION_MODE_CREATE, ADBC_INGEST_OPTION_MODE_CREATE_APPEND,
    ADBC_INGEST_OPTION_MODE_REPLACE, ADBC_OPTION_VALUE_DISABLED, ADBC_OPTION_VALUE_ENABLED,
};
use adbc_core::error::{Error, Result};
use adbc_core::options::{IngestMode, OptionValue};
use serde::de::DeserializeOwned;
use serde_json::error::Category;

use crate::error::{invalid_argument, invalid_state, not_implemented};

/// One option the driver takes, or one value of an option.
pub(crate) struct Definition {
    /// The canonical spelling, which the driver reads back, then the aliases it also accepts.
    pub(crate) names: &'static [&'static str],
    /// What the option's getter returns.
    pub(crate) kind: OptionKind,
    /// The Rust name, or the Python one of a standard ADBC option.
    #[cfg(any(test, feature = "python-option-codegen"))]
    pub(crate) variant: &'static str,
    #[cfg(any(test, feature = "python-option-codegen"))]
    pub(crate) doc: &'static str,
}

impl Definition {
    pub(crate) fn name(&self) -> &'static str {
        self.names.first().copied().unwrap_or_default()
    }
}

/// Declares a table of [`Definition`]s. A kind is a string unless it is given.
macro_rules! definitions {
    ($($(#[$($meta:tt)*])* $variant:ident $(: $kind:ident)? => $name:tt $(| $alias:tt)*),+ $(,)?) => {
        &[$(crate::options::Definition {
            names: &[$name $(, $alias)*],
            kind: option_kind!($($kind)?),
            #[cfg(any(test, feature = "python-option-codegen"))]
            variant: stringify!($variant),
            #[cfg(any(test, feature = "python-option-codegen"))]
            doc: concat!($(doc_text!($($meta)*)),*),
        }),+]
    };
}

macro_rules! option_kind {
    () => {
        crate::options::OptionKind::String
    };
    ($kind:ident) => {
        crate::options::OptionKind::$kind
    };
}

/// The text of a doc comment, and nothing for any other attribute.
#[cfg(any(test, feature = "python-option-codegen"))]
macro_rules! doc_text {
    (doc = $text:literal) => {
        $text
    };
    ($($other:tt)*) => {
        ""
    };
}

/// Declares an enum of option keys or values, each with its [`Definition`].
macro_rules! string_enum {
    (
        $(#[$enum_meta:meta])*
        pub enum $name:ident {
            $(
                $(#[$($variant_meta:tt)*])*
                $variant:ident $(: $kind:ident)? => $value:literal $(| $alias:literal)*
            ),+ $(,)?
        }
        into $target:ident::$constructor:ident;
    ) => {
        $(#[$enum_meta])*
        pub enum $name {
            $(
                $(#[$($variant_meta)*])*
                #[doc = ""]
                #[doc = concat!("Spelled `", $value, "`", $(", or `", $alias, "`",)* ".")]
                $variant
            ),+
        }

        impl $name {
            /// The option string, as the driver reads it back.
            pub(crate) const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $value),+
                }
            }
        }

        impl StringEnum for $name {
            const ALL: &'static [Self] = &[$(Self::$variant),+];
            const DEFINITIONS: &'static [crate::options::Definition] =
                definitions!($($(#[$($variant_meta)*])* $variant $(: $kind)? => $value $(| $alias)*),+);
        }

        impl From<$name> for $target {
            fn from(value: $name) -> Self {
                Self::$constructor(value.as_str().to_owned())
            }
        }
    };
}

mod keys;
#[cfg(test)]
mod tests;
mod values;

pub use keys::{BigQueryConnectionOption, BigQueryDatabaseOption, BigQueryStatementOption};
pub(crate) use keys::{CONNECTION, DATABASE, OPTION_BIND_BY_NAME, SCOPES, STATEMENT, Scope};
pub use values::{
    AuthenticationType, CreateDisposition, CredentialsType, ParameterMode, QueryPriority, WriteDisposition,
};

/// The values of a `string_enum!`, whose spellings are distinct ignoring ASCII case.
pub(crate) trait StringEnum: Copy + 'static {
    /// Every value, in declaration order.
    const ALL: &'static [Self];
    /// The definition of each value in [`Self::ALL`].
    const DEFINITIONS: &'static [Definition];

    /// Matches a canonical spelling or alias, ignoring ASCII case.
    fn from_name(value: &str) -> Option<Self> {
        Self::ALL.get(position(Self::DEFINITIONS, value)?).copied()
    }
}

// Outside the trait, so that the enums share one copy of the scan.
fn position(definitions: &[Definition], name: &str) -> Option<usize> {
    let matches = |spelling: &&str| spelling.eq_ignore_ascii_case(name);
    definitions
        .iter()
        .position(|definition| definition.names.iter().any(matches))
}

/// The type of an option's value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OptionKind {
    String,
    Bytes,
    Int,
    Double,
}

impl std::fmt::Display for OptionKind {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::String => "string",
            Self::Bytes => "bytes",
            Self::Int => "integer",
            Self::Double => "double",
        })
    }
}

/// Joins alternatives as `a, b, or c`.
pub(crate) fn or_list<T: Borrow<str>>(values: &[T]) -> String {
    match values {
        [rest @ .., last] if rest.len() > 1 => format!("{}, or {}", rest.join(", "), last.borrow()),
        _ => values.join(" or "),
    }
}

/// Joins alternatives as `"a", "b", or "c"`.
pub(crate) fn quoted_list<'a>(values: impl IntoIterator<Item = &'a str>) -> String {
    or_list(&values.into_iter().map(|value| format!("{value:?}")).collect::<Vec<_>>())
}

/// Every canonical spelling of an enum, as [`quoted_list`] joins them.
pub(crate) fn enum_names<T: StringEnum>() -> String {
    quoted_list(T::DEFINITIONS.iter().map(Definition::name))
}

/// Refuses to set a dataset without a project, which each of `project_options` can supply.
pub(crate) fn dataset_needs_a_project(dataset_option: &str, project_options: &[&str]) -> Error {
    invalid_state(format!(
        "a BigQuery project must be available before setting {dataset_option}; set {}",
        or_list(project_options)
    ))
}

pub(crate) fn string_value(key: &str, value: OptionValue) -> Result<String> {
    match value {
        OptionValue::String(value) => Ok(value),
        value => Err(unexpected_type(key, OptionKind::String, &value)),
    }
}

pub(crate) fn bytes_value(key: &str, value: OptionValue) -> Result<Vec<u8>> {
    match value {
        OptionValue::Bytes(value) => Ok(value),
        value => Err(unexpected_type(key, OptionKind::Bytes, &value)),
    }
}

/// Accepts an integer, or its base-10 string: connection strings, YAML profiles and driver managers
/// without `SetOptionInt` carry only strings, and dbt 2.0 releases send
/// `adbc.bigquery.dataproc.pooling_timeout` as one.
pub(crate) fn integer_value(key: &str, value: OptionValue) -> Result<i64> {
    match value {
        OptionValue::Int(value) => Ok(value),
        OptionValue::String(value) => value
            .trim()
            .parse()
            .map_err(|_| invalid_argument(format!("BigQuery option {key} must be a signed 64-bit integer"))),
        value => Err(unexpected_type(key, OptionKind::Int, &value)),
    }
}

/// [`integer_value`] for an option that must be positive.
pub(crate) fn positive_integer_value(key: &str, value: OptionValue) -> Result<i64> {
    let value = integer_value(key, value)?;
    if value > 0 {
        Ok(value)
    } else {
        Err(invalid_argument(format!(
            "BigQuery option {key} must be a positive integer"
        )))
    }
}

fn unexpected_type(key: &str, expected: OptionKind, value: &OptionValue) -> Error {
    let received = match value {
        OptionValue::String(_) => "string",
        OptionValue::Bytes(_) => "bytes",
        OptionValue::Int(_) => "integer",
        OptionValue::Double(_) => "double",
        _ => "unknown",
    };
    invalid_argument(format!(
        "BigQuery option {key} takes a value of type {expected}, not {received}"
    ))
}

/// Decodes a JSON object into a map, or `None` if it is empty or the string is, which clears the
/// option. `requirement` completes "must be".
pub(crate) fn json_object_value<V: DeserializeOwned>(
    key: &str,
    value: &str,
    requirement: &str,
) -> Result<Option<Arc<BTreeMap<String, V>>>> {
    if value.is_empty() {
        return Ok(None);
    }
    let map: BTreeMap<String, V> = serde_json::from_slice(value.as_bytes()).map_err(|source| {
        let problem = match source.classify() {
            // The position would be the end of the mismatched value, or column 0.
            Category::Data => "it is well-formed JSON of another shape".to_owned(),
            _ => format!(
                "it is not well-formed JSON: parsing stopped at line {} column {}",
                source.line(),
                source.column()
            ),
        };
        invalid_argument(format!("BigQuery option {key} must be {requirement}; {problem}"))
    })?;
    Ok((!map.is_empty()).then(|| Arc::new(map)))
}

pub(crate) fn enum_value<T: StringEnum>(key: &str, value: OptionValue) -> Result<T> {
    T::from_name(&string_value(key, value)?)
        .ok_or_else(|| invalid_argument(format!("BigQuery option {key} must be {}", enum_names::<T>())))
}

/// Decodes `true` or `false`, ignoring ASCII case. An option reads back as `bool::to_string` spells it.
pub(crate) fn boolean_value(key: &str, value: OptionValue) -> Result<bool> {
    let value = string_value(key, value)?;
    if value.eq_ignore_ascii_case(ADBC_OPTION_VALUE_ENABLED) {
        Ok(true)
    } else if value.eq_ignore_ascii_case(ADBC_OPTION_VALUE_DISABLED) {
        Ok(false)
    } else {
        Err(invalid_argument(format!(
            "BigQuery option {key} must be \"true\" or \"false\""
        )))
    }
}

/// Accepts only `false`, for a feature the driver does not have.
pub(crate) fn refuse_enabling(key: &str, value: OptionValue, reason: &str) -> Result<()> {
    if boolean_value(key, value)? {
        return Err(not_implemented(format!(
            "BigQuery option {key} cannot be enabled: {reason}"
        )));
    }
    Ok(())
}

/// The only value `bigquery.bulk_ingest.method` accepts, and the one it reads back as.
pub(crate) const STORAGE_WRITE: &str = "storage_write";

pub(crate) fn validate_ingest_method(key: &str, value: OptionValue) -> Result<()> {
    let value = string_value(key, value)?;
    if value.eq_ignore_ascii_case(STORAGE_WRITE) {
        Ok(())
    } else if value.eq_ignore_ascii_case("load") {
        Err(not_implemented(
            "BigQuery load-job bulk ingestion is not implemented; use storage_write",
        ))
    } else {
        Err(invalid_argument(format!(
            "BigQuery option {key} must be {STORAGE_WRITE:?}"
        )))
    }
}

/// Decodes the standard ingest mode. The error of `adbc_core`'s own conversion quotes the value.
pub(crate) fn ingest_mode_value(key: &str, value: OptionValue) -> Result<IngestMode> {
    string_value(key, value)?.parse().map_err(|_| {
        let modes = [
            ADBC_INGEST_OPTION_MODE_CREATE,
            ADBC_INGEST_OPTION_MODE_APPEND,
            ADBC_INGEST_OPTION_MODE_REPLACE,
            ADBC_INGEST_OPTION_MODE_CREATE_APPEND,
        ];
        invalid_argument(format!("BigQuery option {key} must be {}", quoted_list(modes)))
    })
}
