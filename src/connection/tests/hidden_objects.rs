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

/// The dataset a metadata request path names, if any.
fn dataset_in(path: &str) -> Option<&str> {
    let (_, rest) = path.split_once("/datasets/")?;
    rest.split(['/', '?']).next()
}

/// Serves `count` metadata requests for a project holding [`RESULTS`], [`STAGING`] and
/// [`VISIBLE`], each with the tables `anon1` and `keep`. The dataset listing names all three
/// whatever `all` says, so a hidden dataset the driver keeps is visible to the test.
fn hidden_project(count: usize) -> (String, CapturedServer) {
    crate::test_support::http::capture_requests_responding(count, |request| {
        let path = request.path();
        let answer = match dataset_in(path) {
            None => {
                let datasets =
                    [RESULTS, STAGING, VISIBLE].map(|dataset| json!({"datasetReference": {"datasetId": dataset}}));
                json!({ "datasets": datasets })
            }
            Some(_) if path.contains("/tables/") => {
                let mut table = described_table();
                table["numRows"] = json!("42");
                table
            }
            Some(_) if path.contains("/tables?") => json!({"tables": [listed_table("anon1"), listed_table("keep")]}),
            Some(dataset) => json!({"datasetReference": {"datasetId": dataset}}),
        };
        Some((200, answer))
    })
}

fn connection_with(
    endpoint: &str,
    skip_hidden_datasets: bool,
    skip_query_result_tables: bool,
) -> crate::BigQueryConnection {
    let mut connection = anonymous_connection_at(endpoint);
    for (option, enabled) in [
        (BigQueryConnectionOption::SkipHiddenDatasets, skip_hidden_datasets),
        (
            BigQueryConnectionOption::SkipQueryResultTables,
            skip_query_result_tables,
        ),
    ] {
        set_option(&mut connection, option, if enabled { "true" } else { "false" });
    }
    connection
}

/// Each option leaves out its objects from both listings without asking about them: no
/// `all=true` for hidden datasets, and no `tables.get` for a cached query result. A user's own
/// hidden dataset keeps its `anon…` table.
#[test]
fn each_option_leaves_out_its_objects_without_requesting_them() {
    let both = |tables: &[&str]| -> Vec<String> { tables.iter().map(|table| (*table).to_owned()).collect() };
    for (skip_hidden_datasets, skip_query_result_tables) in [(false, false), (true, false), (false, true), (true, true)]
    {
        let mut expected = Vec::new();
        if !skip_hidden_datasets {
            let results: &[&str] = if skip_query_result_tables {
                &["keep"]
            } else {
                &["anon1", "keep"]
            };
            expected.push((RESULTS.to_owned(), both(results)));
            expected.push((STAGING.to_owned(), both(&["anon1", "keep"])));
        }
        expected.push((VISIBLE.to_owned(), both(&["anon1", "keep"])));
        let describes: usize = expected.iter().map(|(_, tables)| tables.len()).sum();
        let count = 1 + expected.len() + describes;

        for depth in [Some(ObjectDepth::Columns), None] {
            let (endpoint, requests) = hidden_project(count);
            let connection = connection_with(&endpoint, skip_hidden_datasets, skip_query_result_tables);
            let batch = only_batch(discover_metadata(&connection, depth, None, None, None));
            let requests = requests.served(count);
            let reported = reported_names(&batch);
            if depth.is_some() {
                assert_eq!(reported, expected, "{skip_hidden_datasets} {skip_query_result_tables}");
            } else {
                let datasets: Vec<&str> = reported.iter().map(|(dataset, _)| dataset.as_str()).collect();
                let expected: Vec<&str> = expected.iter().map(|(dataset, _)| dataset.as_str()).collect();
                assert_eq!(datasets, expected);
            }
            assert_eq!(requests[0].path().contains("all=true"), !skip_hidden_datasets);
            let result_describe = format!("/datasets/{RESULTS}/tables/anon1?");
            assert_eq!(
                requests.iter().any(|request| request.path().contains(&result_describe)),
                !skip_hidden_datasets && !skip_query_result_tables
            );
        }
    }
}

/// An exact name skips the same objects without a request: a hidden dataset is not looked up,
/// and an exact query-result table is not described, though its dataset is still reported.
#[test]
fn exact_names_are_left_out_without_a_lookup() {
    // `_` is a wildcard, so a hidden dataset is exact only with literal filters.
    let (endpoint, requests) = hidden_project(0);
    let mut connection = connection_with(&endpoint, true, false);
    set_option(
        &mut connection,
        BigQueryConnectionOption::GetObjectsDisableWildcards,
        "true",
    );
    for depth in [ObjectDepth::Schemas, ObjectDepth::Tables, ObjectDepth::Columns] {
        let batch = objects_batch(&connection, depth, Some(STAGING), None, None);
        assert!(reported_names(&batch).is_empty());
    }
    requests.served(0);

    // Dataset listing, then `tables.get` for the two datasets that are not query results.
    let (endpoint, requests) = hidden_project(3);
    let connection = connection_with(&endpoint, false, true);
    let batch = objects_batch(&connection, ObjectDepth::Tables, None, Some("anon1"), None);
    assert_eq!(
        reported_names(&batch),
        [
            (RESULTS.to_owned(), Vec::new()),
            (STAGING.to_owned(), vec!["anon1".to_owned()]),
            (VISIBLE.to_owned(), vec!["anon1".to_owned()]),
        ]
    );
    assert!(
        requests
            .served(3)
            .iter()
            .all(|request| !request.path().contains(&format!("/datasets/{RESULTS}/tables")))
    );

    // An exact dataset and table: only `datasets.get` proves the dataset exists.
    let (endpoint, requests) = hidden_project(1);
    let mut connection = connection_with(&endpoint, false, true);
    set_option(
        &mut connection,
        BigQueryConnectionOption::GetObjectsDisableWildcards,
        "true",
    );
    let batch = objects_batch(&connection, ObjectDepth::Columns, Some(RESULTS), Some("anon1"), None);
    assert_eq!(reported_names(&batch), [(RESULTS.to_owned(), Vec::new())]);
    let requests = requests.served(1);
    assert!(
        requests[0]
            .path()
            .ends_with(&format!("/datasets/{RESULTS}?fields=datasetReference%28datasetId%29"))
    );
}

/// Only the exact query-result shape is skipped: `_` and 40 lowercase hex digits, and a table
/// name starting with `anon`.
#[test]
fn query_result_tables_are_recognized_by_their_exact_names() {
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
fn a_database_value_seeds_each_connection_and_a_connection_can_override_it() {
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
