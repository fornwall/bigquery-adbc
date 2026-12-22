use adbc_core::error::Status;

use super::*;
use crate::options::{CONNECTION, DATABASE, STATEMENT};

/// Checks a key that both a setter and a getter refuse with `expected`.
#[track_caller]
fn assert_refused(scope: &Scope, key: &str, expected: &str) {
    let set = option_set_refusal(scope, key);
    let get = option_get_refusal(scope, key, OptionKind::String);
    assert_eq!((set.status, get.status), (Status::NotImplemented, Status::NotFound));
    assert_eq!(set.message, expected);
    assert_eq!(get.message, expected);
}

/// Only a key close enough to be a typo gets a suggestion, which can be an option of another object.
#[test]
fn an_unknown_option_gets_a_suggestion_or_the_documentation() {
    let documentation = format!("for the options see {OPTIONS_URL}");
    for (scope, key, guidance) in [
        (&DATABASE, "bigquery.auth_typ", "did you mean \"bigquery.auth_type\"?"),
        (
            &STATEMENT,
            "bigquery.query.prioritty",
            "did you mean \"bigquery.query.priority\"?",
        ),
        (
            &CONNECTION,
            "adbc.connection.autocomit",
            "did you mean \"adbc.connection.autocommit\"?",
        ),
        (
            &DATABASE,
            "bigquery.query.timeout",
            "did you mean the statement option \"bigquery.query.job_timeout\"?",
        ),
        (&CONNECTION, "adbc.bigquery.nope", documentation.as_str()),
        (&DATABASE, "query.prioirty", documentation.as_str()),
    ] {
        let name = scope.name;
        assert_refused(
            scope,
            key,
            &format!("unknown BigQuery {name} option {key:?}; {guidance}"),
        );
    }
}

/// An alias counts too: the caller's mistake is the object.
#[test]
fn an_option_of_another_object_names_that_object() {
    for (scope, key, owner) in [
        (&DATABASE, "bigquery.query.priority", "statement"),
        (&CONNECTION, "adbc.bigquery.sql.auth_type", "database"),
        (&CONNECTION, "uri", "database"),
        (&DATABASE, "adbc.connection.catalog", "connection"),
        (&CONNECTION, crate::options::OPTION_BIND_BY_NAME, "statement"),
        (&DATABASE, "bigquery.query.unordered_read", "connection or statement"),
    ] {
        let name = scope.name;
        let expected = format!("unsupported BigQuery {name} option {key:?}; that is a {owner} option, so");
        assert_eq!(
            option_set_refusal(scope, key).message,
            format!("{expected} set it on the {owner}")
        );
        assert_eq!(
            option_get_refusal(scope, key, OptionKind::String).message,
            format!("{expected} read it from the {owner}")
        );
    }
}

#[test]
fn a_connection_and_a_statement_name_their_own_project_and_dataset() {
    for (scope, key, own) in [
        (&CONNECTION, "adbc.bigquery.sql.project_id", "adbc.connection.catalog"),
        (&CONNECTION, "bigquery.dataset_id", "adbc.connection.db_schema"),
        (&STATEMENT, "bigquery.project_id", "bigquery.query.default_project_id"),
        (&STATEMENT, "bigquery.dataset_id", "bigquery.query.default_dataset_id"),
    ] {
        let name = scope.name;
        assert_refused(
            scope,
            key,
            &format!("unsupported BigQuery {name} option {key:?}; a {name} has {own} instead"),
        );
    }
}

/// Either prefix and any case will do. A key that only starts like an unsupported one is unknown.
#[test]
fn an_unsupported_option_says_why() {
    for (scope, key, reason) in [
        (&DATABASE, "username", "BigQuery has no username/password"),
        (&STATEMENT, "adbc.statement.exec.progress", "it is read-only"),
        (&STATEMENT, "bigquery.query.use_legacy_sql", "that is a legacy SQL"),
        (
            &STATEMENT,
            "adbc.bigquery.sql.query.use_legacy_sql",
            "that is a legacy SQL",
        ),
        (&STATEMENT, "BigQuery.Query.Allow_Large_Results", "that is a legacy SQL"),
        (&CONNECTION, "bigquery.query.results_format", "inline Arrow"),
    ] {
        let name = scope.name;
        let refusal = option_set_refusal(scope, key).message;
        let expected = format!("unsupported BigQuery {name} option {key:?}; {reason}");
        assert!(refusal.starts_with(&expected), "{refusal}");
    }
    let refusal = option_set_refusal(&STATEMENT, "bigquery.query.use_legacy").message;
    assert!(refusal.starts_with("unknown BigQuery statement option"), "{refusal}");
}

/// Such as a value passed as the key. It is not compared with options of another length, which would
/// take minutes in a debug build.
#[test]
fn a_huge_unknown_key_is_refused_at_once() {
    let key = format!("bigquery.{}", "x".repeat(4 << 20));
    let started = std::time::Instant::now();
    let failure = option_set_refusal(&DATABASE, &key);
    let elapsed = started.elapsed();
    assert!(elapsed < std::time::Duration::from_secs(5), "{elapsed:?}");
    assert!(failure.message.ends_with(OPTIONS_URL));
}

#[test]
fn edit_distance_counts_single_byte_edits() {
    for (left, right, distance) in [
        ("", "abc", 3),
        ("abc", "abc", 0),
        ("kitten", "sitting", 3),
        ("flaw", "lawn", 2),
    ] {
        assert_eq!(edit_distance(left, right), distance, "{left} {right}");
    }
}
