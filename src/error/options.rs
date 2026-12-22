//! Refusals of an option key: where it belongs, what to use instead, or the nearest one the driver
//! takes.
//!
//! They quote only the key, never the value: a credential sent under the wrong key lands here.

use adbc_core::error::Error;

use crate::options::{BigQueryDatabaseOption, Definition, OptionKind, SCOPES, Scope, StringEnum as _};

use super::{not_found, not_implemented};

/// Where every option is described.
const OPTIONS_URL: &str = "https://github.com/fornwall/bigquery-adbc/blob/main/docs/OPTIONS.md";

/// A setter's refusal of `key`: `NOT_IMPLEMENTED`, as adbc.h asks for an unrecognized option.
#[cold]
pub(crate) fn option_set_refusal(scope: &Scope, key: &str) -> Error {
    not_implemented(refusal(scope, key, false))
}

/// The refusal of a getter for `requested` values: `NOT_FOUND`, the only failure adbc.h documents
/// for one.
#[cold]
pub(crate) fn option_get_refusal(scope: &Scope, key: &str, requested: OptionKind) -> Error {
    not_found(match scope.option_kind(key) {
        Some(actual) => format!("BigQuery option {key} has type {actual}, not {requested}"),
        None => refusal(scope, key, true),
    })
}

/// A getter's failure for an option that has no value.
pub(crate) fn option_not_set(key: &str) -> Error {
    not_found(format!("BigQuery option {key} is not set"))
}

fn refusal(scope: &Scope, key: &str, getter: bool) -> String {
    let name = scope.name;
    let verdict = |verdict: &str, guidance: &str| format!("{verdict} BigQuery {name} option {key:?}; {guidance}");
    if let Some(reason) = namespace_guidance(scope, key).or_else(|| unsupported_reason(key)) {
        return verdict("unsupported", reason);
    }
    let owners: Vec<&str> = SCOPES
        .iter()
        .filter(|owner| owner.option_kind(key).is_some())
        .map(|owner| owner.name)
        .collect();
    if !owners.is_empty() {
        let owners = owners.join(" or ");
        let access = if getter { "read it from" } else { "set it on" };
        return verdict(
            "unsupported",
            &format!("that is a {owners} option, so {access} the {owners}"),
        );
    }
    match nearest_option(scope, key) {
        Some((owner, nearest)) if owner.name == name => verdict("unknown", &format!("did you mean {nearest:?}?")),
        Some((owner, nearest)) => verdict(
            "unknown",
            &format!("did you mean the {} option {nearest:?}?", owner.name),
        ),
        None => verdict("unknown", &format!("for the options see {OPTIONS_URL}")),
    }
}

/// The name of a connection's or statement's own project or dataset, for one of the database's.
fn namespace_guidance(scope: &Scope, key: &str) -> Option<&'static str> {
    use BigQueryDatabaseOption::{DatasetId, ProjectId};
    match (scope.name, BigQueryDatabaseOption::from_name(key)?) {
        ("connection", ProjectId) => Some("a connection has adbc.connection.catalog instead"),
        ("connection", DatasetId) => Some("a connection has adbc.connection.db_schema instead"),
        ("statement", ProjectId) => Some("a statement has bigquery.query.default_project_id instead"),
        ("statement", DatasetId) => Some("a statement has bigquery.query.default_dataset_id instead"),
        _ => None,
    }
}

/// Why the driver takes neither a standard ADBC option nor one of other BigQuery ADBC drivers.
fn unsupported_reason(key: &str) -> Option<&'static str> {
    let key = key.to_ascii_lowercase();
    let own = ["bigquery.", "adbc.bigquery.sql."]
        .iter()
        .find_map(|prefix| key.strip_prefix(prefix));
    Some(match own.unwrap_or(&key) {
        "username" | "password" => {
            "BigQuery has no username/password authentication; set bigquery.auth_type and the credential option it \
             names, such as bigquery.auth.credentials"
        }
        "adbc.statement.exec.progress" | "adbc.statement.exec.max_progress" => {
            "it is read-only; read it from the statement with AdbcStatementGetOptionDouble while an execute runs"
        }
        "query.use_legacy_sql" | "query.disable_flattened_results" => {
            "that is a legacy SQL option, and this driver runs GoogleSQL only"
        }
        "query.allow_large_results" => {
            "that is a legacy SQL option, and this driver runs GoogleSQL only, which needs no flag for large results"
        }
        "query.result_buffer_size" => {
            "the driver buffers results within a fixed memory budget; use bigquery.query.prefetch_concurrency to bound \
             REST conversions in flight"
        }
        "bulk_ingest.compression" => "Storage Write appends are always sent uncompressed",
        "query.job_creation_mode" => {
            "ordinary queries allow optional job creation; partitioned execution requires a job"
        }
        "query.results_format" | "query.arrow_serialization_options.buffer_compression" => {
            "inline Arrow query results are not implemented; results arrive as REST rows or an LZ4-compressed Storage \
             Read stream"
        }
        _ => return None,
    })
}

/// The option of any object closest to `key`, if close enough for `key` to be a typo of it. On a
/// tie `scope`'s own wins. Aliases are never suggested.
fn nearest_option(scope: &Scope, key: &str) -> Option<(&'static Scope, &'static str)> {
    // A quarter of the key, and at most four edits.
    let budget = (key.len() / 4).min(4);
    SCOPES
        .iter()
        .flat_map(|owner| {
            let options = owner.standard.iter().chain(owner.own);
            options.map(move |option| (*owner, Definition::name(option)))
        })
        // The distance is at least the difference in length. The key can be huge.
        .filter(|(_, option)| key.len().abs_diff(option.len()) <= budget)
        .map(|(owner, option)| ((edit_distance(key, option), owner.name != scope.name), owner, option))
        .filter(|((distance, _), ..)| *distance <= budget)
        .min_by_key(|(rank, ..)| *rank)
        .map(|(_, owner, option)| (owner, option))
}

/// The Levenshtein distance between two strings, in bytes.
fn edit_distance(left: &str, right: &str) -> usize {
    // The distances from the bytes of `left` so far to each prefix of `right`.
    let mut row: Vec<usize> = (0..=right.len()).collect();
    for (index, left) in left.bytes().enumerate() {
        let mut diagonal = index;
        let mut previous = index + 1;
        for (cell, right) in row.iter_mut().skip(1).zip(right.bytes()) {
            let substituted = diagonal + usize::from(left != right);
            diagonal = *cell;
            previous = substituted.min(previous + 1).min(diagonal + 1);
            *cell = previous;
        }
    }
    row.last().copied().unwrap_or_default()
}

#[cfg(test)]
mod tests;
