//! `options.rs` and `namespace.rs`: the current catalog and schema and their `bigquery.*` aliases,
//! the isolation level, and the scope a connection option is allowed to reach.

use super::*;
use crate::options::{BigQueryConnectionOption, BigQueryStatementOption, StringEnum as _};
use crate::test_support::driver::test_connection;
use crate::test_support::http::capture_statements;
use crate::test_support::options::{assert_string_option, option_string, set_option, set_option_error};

const CATALOG: OptionConnection = OptionConnection::CurrentCatalog;
const SCHEMA: OptionConnection = OptionConnection::CurrentSchema;

/// The requests that tell whether `other-project` and its `dataset` exist.
const CATALOG_PROBE: &str = "other-project/datasets?maxResults=1&\
     fields=datasets%28datasetReference%28datasetId%29%29%2CnextPageToken%2Cunreachable&all=true";
const SCHEMA_PROBE: &str = "other-project/datasets/dataset?fields=datasetReference%28datasetId%29";

#[test]
fn every_boolean_option_has_its_own_slot() {
    use BigQueryConnectionOption as O;

    let mut connection = test_connection();
    let options = O::ALL.iter().copied();
    let options = options.filter(|option| !matches!(option, O::BulkIngestMethod | O::PrefetchConcurrency));
    let default = |option: O| option == O::GetObjectsSkipTableMetadata;
    for option in options.clone() {
        assert_eq!(option_string(&connection, option), default(option).to_string());
        set_option(&mut connection, option, !default(option));
    }
    for option in options {
        assert_eq!(option_string(&connection, option), (!default(option)).to_string());
        for failure in [
            connection.get_option_int(option.into()).unwrap_err(),
            connection.get_option_double(option.into()).unwrap_err(),
            connection.get_option_bytes(option.into()).unwrap_err(),
        ] {
            assert_failure(&failure, Status::NotFound, &[option.as_str(), "type string"]);
        }
    }
}

/// A new catalog or schema is proved with one request before it is accepted, and the current one
/// needs none, unless the catalog has changed since the schema was proved.
#[test]
fn a_changed_namespace_is_validated_once() {
    let responses = vec![ok(json!({})), (404, not_found_response()), ok(json!({}))];
    let defaults = (Some("test-project"), Some("dataset"));
    let ((), paths) = answering_with_defaults(defaults, responses, |connection| {
        set_option(connection, CATALOG, "test-project");
        set_option(connection, SCHEMA, "dataset");

        set_option(connection, CATALOG, "other-project");
        let error = set_option_error(connection, SCHEMA, "dataset");
        assert_eq!(error.status, Status::NotFound, "{}", error.message);
        set_option(connection, SCHEMA, "dataset");
        set_option(connection, SCHEMA, "dataset");
        assert_eq!(option_string(connection, CATALOG), "other-project");
        assert_eq!(option_string(connection, SCHEMA), "dataset");

        set_option(connection, SCHEMA, "");
        assert_string_option(connection, SCHEMA, None);
    });
    assert_eq!(paths, [CATALOG_PROBE, SCHEMA_PROBE, SCHEMA_PROBE]);
}

/// The C driver manager replays the options set before Init in hash-map order. The schema is
/// validated in the current catalog, so the catalog goes first.
#[test]
fn catalog_and_schema_options_apply_in_any_order() {
    let (endpoint, requests) = capture_requests(vec![ok(json!({})); 2]);
    let options = [(SCHEMA, "dataset".into()), (CATALOG, "other-project".into())];
    let connection = anonymous_database(&endpoint, None, None)
        .new_connection_with_opts(options)
        .unwrap();
    assert_eq!(option_string(&connection, CATALOG), "other-project");
    assert_eq!(option_string(&connection, SCHEMA), "dataset");
    assert_eq!(paths(requests), [CATALOG_PROBE, SCHEMA_PROBE]);
}

/// A refused catalog or schema keeps BigQuery's status, names the object, and changes nothing.
#[test]
fn a_refused_namespace_names_the_object() {
    let denied = (403, error_body("accessDenied", "Refused"));
    for (option, value, refusal, status, current, object) in [
        (
            CATALOG,
            "other-project",
            denied,
            Status::Unauthorized,
            Some("test-project"),
            "catalog other-project",
        ),
        (
            SCHEMA,
            "dataset",
            (404, not_found_response()),
            Status::NotFound,
            None,
            "schema test-project.dataset",
        ),
    ] {
        let (error, _) = answering(vec![refusal], |connection| {
            let error = set_option_error(connection, option.clone(), value);
            assert_string_option(connection, option, current);
            error
        });
        assert_eq!(error.status, status);
        let context = format!("failed to validate the current BigQuery {object}: ");
        assert!(error.message.starts_with(&context), "{}", error.message);
    }
}

/// On a connection, the database's project and dataset options are read-only names of the current
/// catalog and schema, which a refusal to set them names. With none there is no value to read.
#[test]
fn namespace_aliases_read_the_current_namespace() {
    for (project, dataset) in [
        (None, None),
        (Some("test-project"), None),
        (Some("test-project"), Some("dataset")),
    ] {
        answering_with_defaults((project, dataset), Vec::new(), |connection| {
            for (standard, aliases, expected) in [
                (
                    CATALOG,
                    ["bigquery.project_id", "adbc.bigquery.sql.project_id"],
                    project,
                ),
                (SCHEMA, ["bigquery.dataset_id", "adbc.bigquery.sql.dataset_id"], dataset),
            ] {
                set_option(connection, standard.clone(), expected.unwrap_or_default());
                assert_string_option(connection, standard.clone(), expected);
                for name in aliases {
                    let alias = OptionConnection::Other(name.to_owned());
                    let refusal = set_option_error(connection, alias.clone(), "changed");
                    assert_failure(&refusal, Status::NotImplemented, &[name, standard.as_ref()]);
                    let mistyped = connection.get_option_int(alias.clone()).unwrap_err();
                    assert_failure(&mistyped, Status::NotFound, &[name, standard.as_ref()]);
                    assert_string_option(connection, alias, expected);
                }
            }
        });
    }
}

/// A current catalog or schema change reaches statements created before it; see
/// [`CurrentNamespace`](crate::connection::CurrentNamespace).
#[test]
fn a_namespace_change_reaches_existing_statements() {
    let dry_run = ok(json!({
        "statistics": {"query": {"statementType": "SELECT"}},
        "status": {"state": "DONE"}
    }));
    let (endpoint, requests) = capture_requests(vec![
        dry_run.clone(),
        ok(json!({})),
        dry_run,
        ok(json!({"jobComplete": true, "jobReference": {"projectId": "test-project", "jobId": "job"}})),
    ]);
    let database = anonymous_database(&endpoint, Some("test-project"), Some("old_dataset"));
    let mut connection = database.new_connection().unwrap();
    let mut statement = connection.new_statement().unwrap();
    statement.set_sql_query("SELECT 1").unwrap();
    statement.get_parameter_schema().unwrap();
    set_option(&mut connection, SCHEMA, "new_dataset");
    assert_eq!(
        option_string(&statement, BigQueryStatementOption::DefaultDatasetId),
        "new_dataset"
    );
    // The memoized parameter schema resolved names in the old dataset, so it is derived again.
    statement.get_parameter_schema().unwrap();
    statement.execute_update().unwrap();

    let requests = requests.served(4);
    let default_dataset = |body: &serde_json::Value| body["defaultDataset"]["datasetId"].clone();
    let described = |index: usize| default_dataset(&requests[index].body["configuration"]["query"]);
    assert_eq!(described(0), "old_dataset");
    assert_eq!(described(2), "new_dataset");
    assert_eq!(default_dataset(&requests[3].body), "new_dataset");
}

/// BigQuery refuses a default dataset without an ID, so a connection without a dataset sends none:
/// not with a query, a dry run or the statements that begin and end a transaction.
#[test]
fn a_connection_without_a_dataset_sends_no_default() {
    for dataset in [None, Some("")] {
        let done = ok(json!({"jobComplete": true, "statementType": "INSERT"}));
        let dry_run = ok(json!({
            "statistics": {"query": {"statementType": "INSERT"}},
            "status": {"state": "DONE"}
        }));
        let begun = ok(json!({"jobComplete": true, "sessionInfo": {"sessionId": "mock-session"}}));
        let (endpoint, requests) =
            capture_statements(vec![done.clone(), dry_run, begun, done.clone(), done.clone(), done]);
        let database = anonymous_database(&endpoint, Some("test-project"), dataset);
        let mut connection = database.new_connection().unwrap();
        let mut statement = connection.new_statement().unwrap();
        statement.set_sql_query("INSERT dataset.table VALUES (42)").unwrap();
        statement.execute_update().unwrap();
        statement.execute_schema().unwrap();
        set_option(&mut connection, OptionConnection::AutoCommit, false);
        statement.execute_update().unwrap();
        drop(connection);

        let requests = requests.served(6);
        assert_eq!(requests[2].sql(), "BEGIN TRANSACTION");
        for request in requests {
            let body = String::from_utf8(request.raw_body).unwrap();
            assert!(!body.contains("defaultDataset"), "{body}");
        }
    }
}

/// The configuration is missing, not the ID malformed. The statement counterpart is
/// `statement::tests::options::a_default_dataset_needs_a_project`.
#[test]
fn a_schema_without_a_project_names_the_options() {
    let (error, _) = answering_with_defaults((None, None), Vec::new(), |connection| {
        set_option_error(connection, SCHEMA, "dataset")
    });
    let options = [
        "adbc.connection.db_schema",
        "adbc.connection.catalog",
        "bigquery.project_id",
    ];
    assert_failure(&error, Status::InvalidState, &options);
}

/// BigQuery transactions are snapshot-isolated, whichever of the two accepted levels is set.
#[test]
fn isolation_level_accepts_default_and_snapshot() {
    let mut connection = test_connection();
    let key = OptionConnection::IsolationLevel;
    let levels = [
        ADBC_OPTION_ISOLATION_LEVEL_DEFAULT,
        ADBC_OPTION_ISOLATION_LEVEL_SNAPSHOT,
    ];
    for level in levels {
        set_option(&mut connection, key.clone(), level);
        assert_eq!(
            option_string(&connection, key.clone()),
            ADBC_OPTION_ISOLATION_LEVEL_SNAPSHOT
        );
    }
    let error = set_option_error(&mut connection, key.clone(), ADBC_OPTION_ISOLATION_LEVEL_SERIALIZABLE);
    assert_failure(&error, Status::NotImplemented, &[key.as_ref(), levels[0], levels[1]]);
}

/// A statement-scoped `bigquery.query.use_storage_api_disabled_client` stays inside the
/// statement. The recorded per-project refusal is shared by every connection of the database, so
/// only the connection setter clears it.
#[test]
fn a_statement_option_stays_out_of_its_siblings() {
    let key = BigQueryConnectionOption::UseStorageApiDisabledClient;
    let statement_key = BigQueryStatementOption::UseStorageApiDisabledClient;
    let database = anonymous_database(crate::test_support::UNREACHABLE_ENDPOINT, Some("test-project"), None);
    let mut connection = database.new_connection().unwrap();
    let sibling = database.new_connection().unwrap();
    let refused = || sibling.context.state.storage_read_disabled("test-project");
    connection.context.state.disable_storage_read("test-project");

    let mut statement = connection.new_statement().unwrap();
    for value in [true, false] {
        set_option(&mut statement, statement_key, value);
        assert!(refused());
    }

    set_option(&mut connection, key, true);
    let inherited = connection.new_statement().unwrap();
    assert_eq!(option_string(&inherited, statement_key), "true");
    assert_eq!(option_string(&statement, statement_key), "false");
    assert!(refused());

    set_option(&mut connection, key, false);
    assert!(!refused());
    assert_eq!(option_string(&inherited, statement_key), "true");
    assert_eq!(option_string(&sibling, key), "false");
}

/// With the current catalog cleared, the billing project is the current one: it reads back, names
/// resolve in it, and listings cover it.
#[test]
fn a_cleared_catalog_is_the_billing_project() {
    let responses = vec![
        ok(json!({})),
        ok(described_table()),
        ok(json!({})),
        ok(json!({"datasets": [dataset("dataset")]})),
    ];
    let ((), paths) = answering(responses, |connection| {
        set_option(connection, CATALOG, "other-project");
        set_option(connection, CATALOG, "");
        assert_eq!(option_string(connection, CATALOG), "test-project");
        connection.get_table_schema(None, Some("dataset"), "events").unwrap();
        set_option(connection, SCHEMA, "dataset");
        let listed = listing(connection, Some(ObjectDepth::Schemas), None, None, None);
        assert_eq!(listed, "test-project[dataset]");
    });
    assert!(
        paths[1..].iter().all(|path| path.starts_with("test-project/datasets")),
        "{paths:?}"
    );
}
