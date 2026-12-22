//! `bigquery.skip_hidden_datasets` and `bigquery.skip_query_result_tables`: what each leaves out
//! of the metadata walks, which requests it saves, and how a database seeds its connections.

use super::*;
use crate::connection::HiddenObjects;
use crate::options::BigQueryConnectionOption;
use crate::test_support::options::{option_string, set_option, set_option_error};

/// A dataset named as BigQuery names the hidden datasets holding cached query results.
const RESULTS: &str = "_0123456789abcdef0123456789abcdef01234567";
/// A user's own hidden dataset, whose `anon…` tables are not query results.
const STAGING: &str = "_staging";
const VISIBLE: &str = "analytics";

/// Serves `count` metadata requests for a project holding [`RESULTS`], [`STAGING`] and
/// [`VISIBLE`], each with the tables `anon1` and `keep`. Every request gets the one document, whose
/// dataset listing names all three whatever `all` says, so a hidden dataset the driver keeps is
/// visible to the test.
fn hidden_project(count: usize) -> Vec<(u16, serde_json::Value)> {
    let mut answer = described_table();
    answer["numRows"] = json!("42");
    answer["datasets"] = json!([dataset(RESULTS), dataset(STAGING), dataset(VISIBLE)]);
    answer["tables"] = json!([listed_table("anon1"), listed_table("keep")]);
    vec![ok(answer); count]
}

fn skip(connection: &mut crate::BigQueryConnection, hidden_datasets: bool, query_result_tables: bool) {
    for (option, enabled) in [
        (BigQueryConnectionOption::SkipHiddenDatasets, hidden_datasets),
        (BigQueryConnectionOption::SkipQueryResultTables, query_result_tables),
    ] {
        set_option(connection, option, if enabled { "true" } else { "false" });
    }
}

/// Each option leaves out its objects from both listings without asking about them: no
/// `all=true` for hidden datasets, and no `tables.get` for a cached query result. A user's own
/// hidden dataset keeps its `anon…` table.
#[test]
fn hidden_objects_are_never_requested() {
    let staging = format!("{STAGING}[anon1, keep], ");
    for (hidden_datasets, query_result_tables, hidden, count) in [
        (false, false, format!("{RESULTS}[anon1, keep], {staging}"), 10),
        (false, true, format!("{RESULTS}[keep], {staging}"), 9),
        (true, false, String::new(), 4),
        (true, true, String::new(), 4),
    ] {
        for depth in [Some(ObjectDepth::Columns), None] {
            let (listed, paths) = answering(hidden_project(count), |connection| {
                skip(connection, hidden_datasets, query_result_tables);
                listing(connection, depth, None, None, None)
            });
            assert_eq!(listed, format!("test-project[{hidden}{VISIBLE}[anon1, keep]]"));
            assert_eq!(paths[0].contains("all=true"), !hidden_datasets);
            let result = format!("/datasets/{RESULTS}/tables/anon1?");
            assert_eq!(
                paths.iter().any(|path| path.contains(&result)),
                !hidden_datasets && !query_result_tables
            );
        }
    }
}

/// An exact name skips the same objects without a request: a hidden dataset is not looked up,
/// and an exact query-result table is not described, though its dataset is still reported.
#[test]
fn exact_names_are_left_out_without_a_lookup() {
    // `_` is a wildcard, so a hidden dataset is exact only with literal filters.
    let literal = BigQueryConnectionOption::GetObjectsDisableWildcards;
    for depth in [ObjectDepth::Schemas, ObjectDepth::Tables, ObjectDepth::Columns] {
        let (listed, _) = answering(Vec::new(), |connection| {
            skip(connection, true, false);
            set_option(connection, literal, "true");
            listing(connection, Some(depth), None, Some(STAGING), None)
        });
        assert_eq!(listed, "test-project[]");
    }

    // Dataset listing, then `tables.get` for the two datasets that are not query results.
    let (listed, paths) = answering(hidden_project(3), |connection| {
        skip(connection, false, true);
        listing(connection, Some(ObjectDepth::Tables), None, None, Some("anon1"))
    });
    assert_eq!(
        listed,
        format!("test-project[{RESULTS}[], {STAGING}[anon1], {VISIBLE}[anon1]]")
    );
    assert!(!paths.iter().any(|path| path.contains(RESULTS)), "{paths:?}");

    // An exact dataset and table: only `datasets.get` proves the dataset exists.
    let (listed, paths) = answering(vec![ok(json!({}))], |connection| {
        skip(connection, false, true);
        set_option(connection, literal, "true");
        listing(
            connection,
            Some(ObjectDepth::Columns),
            None,
            Some(RESULTS),
            Some("anon1"),
        )
    });
    assert_eq!(listed, format!("test-project[{RESULTS}[]]"));
    assert!(
        paths[0].starts_with(&format!("test-project/datasets/{RESULTS}?")),
        "{paths:?}"
    );
}

/// Only the exact query-result shape is skipped: `_` and 40 lowercase hex digits, and a table
/// name starting with `anon`.
#[test]
fn query_result_tables_are_matched_exactly() {
    let hidden = HiddenObjects {
        skip_hidden_datasets: false,
        skip_query_result_tables: true,
    };
    assert!(hidden.hides_table(RESULTS, "anon1"));
    assert!(hidden.hides_table(RESULTS, "anon"));
    for (dataset, table) in [
        (RESULTS, "Anon1"),
        (RESULTS, "keep_anon"),
        (&RESULTS[..RESULTS.len() - 1], "anon1"),
        (&format!("{RESULTS}0"), "anon1"),
        (&RESULTS.to_uppercase(), "anon1"),
        (&RESULTS.replace('_', "x"), "anon1"),
        (&RESULTS.replace('a', "g"), "anon1"),
        (STAGING, "anon1"),
    ] {
        assert!(!hidden.hides_table(dataset, table), "{dataset}.{table}");
    }
    assert!(!HiddenObjects::default().hides_table(RESULTS, "anon1"));
}

/// A database value is each new connection's default, which a connection overrides for itself
/// alone. Both read back, and only the two boolean spellings are accepted.
#[test]
fn connections_inherit_and_override_hidden_objects() {
    let mut driver = BigQueryDriver::try_new().unwrap();
    let mut database = driver
        .new_database_with_opts([(
            BigQueryDatabaseOption::AuthenticationType.into(),
            AuthenticationType::Anonymous.into(),
        )])
        .unwrap();
    for option in [
        BigQueryDatabaseOption::SkipHiddenDatasets,
        BigQueryDatabaseOption::SkipQueryResultTables,
    ] {
        assert_eq!(option_string(&database, option), "false");
        let error = set_option_error(&mut database, option, "yes");
        assert_failure(&error, Status::InvalidArguments, &["must be \"true\" or \"false\""]);
        set_option(&mut database, option, "TRUE");
        assert_eq!(option_string(&database, option), "true");
    }

    let mut connection = database.new_connection().unwrap();
    for option in [
        BigQueryConnectionOption::SkipHiddenDatasets,
        BigQueryConnectionOption::SkipQueryResultTables,
    ] {
        assert_eq!(option_string(&connection, option), "true");
        let error = set_option_error(&mut connection, option, "1");
        assert_failure(&error, Status::InvalidArguments, &["must be \"true\" or \"false\""]);
        set_option(&mut connection, option, "false");
        assert_eq!(option_string(&connection, option), "false");
    }
    assert_eq!(
        connection.hidden_objects,
        HiddenObjects::default(),
        "the connection's own values are the ones its walks use"
    );
    let reopened = database.new_connection().unwrap();
    assert_eq!(
        reopened.hidden_objects,
        HiddenObjects {
            skip_hidden_datasets: true,
            skip_query_result_tables: true,
        }
    );
    assert_eq!(
        option_string(&database, BigQueryDatabaseOption::SkipHiddenDatasets),
        "true"
    );
}
