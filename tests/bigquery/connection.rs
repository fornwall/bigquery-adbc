//! Authentication, URI configuration, sessions, transactions and connection-level defaults.

use std::time::Duration;

use adbc_core::error::Status;
use adbc_core::options::{OptionConnection, OptionDatabase};
use adbc_core::{Connection, Statement};
use adbc_driver_bigquery::BigQueryConnection;
use adbc_driver_bigquery::options::{BigQueryDatabaseOption, BigQueryStatementOption};

use crate::support::{
    COUNTRY_CODE_ROWS, connect, connect_with, connect_with_dataset, count_rows, db_option, execute_failure,
    execute_sql, int64_batch, int64_column, option_string, prepare_query, project, query_i64, query_string, read_all,
    scratch_fixture, set_option,
};

/// dbt sends these scopes on every connection whose profile names none. An ordinary `gcloud auth
/// application-default login` grants neither BigQuery nor Drive, and Google refuses a refresh that
/// names either; other ADC types can mint all four.
#[test]
#[ignore = "requires Google Cloud ADC and access to the integration project"]
fn dbt_default_scopes_work_with_adc() {
    crate::backend::require_real_bigquery();
    let scopes = ["bigquery", "cloud-platform", "drive", "userinfo.email"]
        .map(|scope| format!("https://www.googleapis.com/auth/{scope}"))
        .join(",");
    let mut connection = connect_with([
        db_option(BigQueryDatabaseOption::ProjectId, project()),
        db_option(BigQueryDatabaseOption::ImpersonationScopes, scopes),
    ]);
    assert_eq!(query_i64(&mut connection, "SELECT 1"), 1);
}

/// BigQuery uses the project and location parsed from the URI: a `US` dataset is reachable from
/// `US` but not from `EU`.
#[test]
#[ignore = "requires Google Cloud ADC and access to the integration project"]
fn queries_through_rich_uri_endpoint_configuration() {
    const US_ONLY: &str = "bigquery-public-data.utility_us.country_code_iso";
    let [mut us, mut eu] = ["US", "EU"].map(|location| {
        let uri = format!(
            "bigquery://bigquery.googleapis.com/{}?OAuthType=0&Location={location}",
            project()
        );
        connect_with([(OptionDatabase::Uri, uri.into())])
    });
    assert_eq!(query_string(&mut us, "SELECT @@project_id"), project());
    assert_eq!(count_rows(&mut us, US_ONLY), COUNTRY_CODE_ROWS);
    // Depending on the principal's access, BigQuery reports the missing regional dataset or a
    // permission error.
    let (status, message) = execute_failure(&mut prepare_query(&mut eu, &format!("SELECT * FROM `{US_ONLY}`")));
    assert!(matches!(status, Status::Unauthorized | Status::NotFound), "{message}");
    assert!(message.contains("utility_us"), "{message}");
}

/// A connection in manual-commit mode.
fn transactional(mut connection: BigQueryConnection) -> BigQueryConnection {
    set_option(&mut connection, OptionConnection::AutoCommit, false);
    connection
}

const SESSION: &str = "SELECT @@session_id AS session_id";

#[test]
#[ignore = "requires Google Cloud ADC and access to the integration project"]
fn manages_transactions_in_a_bigquery_session() {
    let mut connection = transactional(connect(project()));
    let session = query_string(&mut connection, SESSION);
    execute_sql(&mut connection, "CREATE TEMP TABLE adbc_values (value INT64)");
    connection.commit().unwrap();

    // Statements join the open transaction. A script that commits ends it, and the next statement
    // begins another, which a rollback undoes. A script that only reads leaves it open.
    for sql in [
        "INSERT adbc_values VALUES (1)",
        "INSERT adbc_values VALUES (2); SELECT COUNT(*) FROM adbc_values",
        "INSERT adbc_values VALUES (3); COMMIT TRANSACTION; SELECT 1",
        "INSERT adbc_values VALUES (4)",
    ] {
        read_all(&mut prepare_query(&mut connection, sql));
    }
    assert_eq!(count_rows(&mut connection, "adbc_values"), 4);
    connection.rollback().unwrap();

    // Later parameter rows enter a new transaction after the consumer commits.
    let sql = "INSERT adbc_values VALUES (?); SELECT COUNT(*) FROM adbc_values";
    let mut rows = prepare_query(&mut connection, sql);
    rows.bind(int64_batch("value", vec![5, 6])).unwrap();
    let mut reader = rows.execute().unwrap();
    assert_eq!(int64_column(&[reader.next().unwrap().unwrap()]), [4]);
    connection.commit().unwrap();
    assert_eq!(int64_column(&[reader.next().unwrap().unwrap()]), [5]);
    connection.rollback().unwrap();
    assert_eq!(count_rows(&mut connection, "adbc_values"), 4);
    assert_eq!(query_string(&mut connection, SESSION), session);
}

/// BigQuery keeps a transaction open when a statement in it fails, including what a script changed
/// before it failed, so the next statement joins it.
#[test]
#[ignore = "requires Google Cloud ADC and write access to the integration project scratch dataset"]
fn failed_statements_leave_the_transaction_open() {
    let (table, _guard, mut observer) = scratch_fixture("failed_in_transaction");
    execute_sql(&mut observer, &format!("CREATE TABLE `{table}` AS SELECT 0 AS value"));
    let insert = format!("INSERT `{table}` VALUES (1)");
    let update = format!("UPDATE `{table}` SET value = 2 WHERE value = 0");
    let mut other = transactional(connect_with_dataset());
    execute_sql(&mut other, &update);

    let mut connection = transactional(connect_with_dataset());
    execute_sql(&mut connection, &insert);
    for (sql, priority, message) in [
        ("SELEC 1", "INTERACTIVE", "Syntax error"),
        ("SELEC 1", "BATCH", "Syntax error"),
        ("SELECT * FROM no_such_table", "INTERACTIVE", "Not found"),
        (&format!("{insert}; SELECT ERROR('script')"), "INTERACTIVE", "script"),
        (&update, "INTERACTIVE", "concurrent update"),
        ("SELECT ERROR('runtime')", "BATCH", "runtime"),
    ] {
        let mut statement = prepare_query(&mut connection, sql);
        set_option(&mut statement, BigQueryStatementOption::Priority, priority);
        let failure = statement.execute_update().unwrap_err();
        assert!(failure.message.contains(message), "{sql}: {failure}");
    }
    execute_sql(&mut connection, &insert);
    assert_eq!(count_rows(&mut connection, &table), 4);
    assert_eq!(count_rows(&mut observer, &table), 1);
    connection.commit().unwrap();
    assert_eq!(count_rows(&mut observer, &table), 4);
}

#[test]
#[ignore = "requires Google Cloud ADC and write access to the integration project scratch dataset"]
fn script_failing_after_commit_blocks_further_sql() {
    let (table, _guard, mut observer) = scratch_fixture("uncertain_transaction");
    execute_sql(&mut observer, &format!("CREATE TABLE `{table}` (value INT64)"));
    let mut connection = transactional(connect_with_dataset());
    let script = format!("INSERT `{table}` VALUES (1); COMMIT TRANSACTION; SELECT ERROR('after commit')");
    let failure = prepare_query(&mut connection, &script).execute_update().unwrap_err();
    assert_eq!(failure.status, Status::InvalidArguments, "{failure}");
    assert!(failure.message.contains("after commit"), "{failure}");

    let mut insert = prepare_query(&mut connection, &format!("INSERT `{table}` VALUES (2)"));
    assert_eq!(insert.execute_update().unwrap_err().status, Status::InvalidState);
    assert_eq!(connection.rollback().unwrap_err().status, Status::InvalidState);
    insert.execute_update().unwrap();
    connection.rollback().unwrap();
    assert_eq!(count_rows(&mut observer, &table), 1);
}

/// Releasing a manual-commit connection rolls back its open transaction, so another transaction
/// can change the same rows, which BigQuery otherwise refuses as a "concurrent update". That the
/// release waits for the rollback is `release_waits_for_its_rollback` in the offline tests. A
/// transaction that only read refuses nothing while it is open, so its release runs no rollback.
#[test]
#[ignore = "requires Google Cloud ADC and write access to the integration project scratch dataset"]
fn release_rolls_back_the_open_transaction() {
    let (table, _guard, mut setup) = scratch_fixture("released_transaction");
    execute_sql(&mut setup, &format!("CREATE TABLE `{table}` AS SELECT 1 AS value"));
    let update = format!("UPDATE `{table}` SET value = value + 1 WHERE true");
    for commit in [false, true] {
        let mut connection = transactional(connect_with_dataset());
        execute_sql(&mut connection, &update);
        if commit {
            connection.commit().unwrap();
        }
    }
    let select = format!("SELECT value FROM `{table}`");
    let mut reader = transactional(connect_with_dataset());
    assert_eq!(query_i64(&mut reader, &select), 2);
    execute_sql(&mut setup, &update);
    assert_eq!(query_i64(&mut reader, &select), 2);
    execute_sql(&mut setup, &format!("DROP TABLE `{table}`"));
}

/// Checks `ended` once a second until it holds; BigQuery ends a session asynchronously.
fn await_session_end(mut ended: impl FnMut() -> bool) {
    let ended = (0..10).any(|_| {
        std::thread::sleep(Duration::from_secs(1));
        ended()
    });
    assert!(ended, "BigQuery did not end the aborted session");
}

/// A committed transaction leaves its session for the next one. Once BigQuery ends that session
/// (here through `BQ.ABORT_SESSION`; idle sessions end after 24 hours), the next transaction
/// begins in a new session instead of failing.
#[test]
#[ignore = "requires Google Cloud ADC and access to the integration project"]
fn an_ended_session_is_replaced() {
    let mut observer = connect(project());
    let mut connection = transactional(connect(project()));
    execute_sql(
        &mut connection,
        "CREATE TEMP TABLE adbc_session_marker AS SELECT 1 AS value",
    );
    let first = query_string(&mut connection, SESSION);
    connection.commit().unwrap();

    // A dry run describes the session's temporary table until the session ends. Then it is
    // repeated outside the session, where the table does not exist, and the session is forgotten.
    let mut describe = prepare_query(&mut connection, "SELECT value FROM adbc_session_marker");
    describe.execute_schema().unwrap();
    execute_sql(&mut observer, &format!("CALL BQ.ABORT_SESSION('{first}')"));
    await_session_end(|| describe.execute_schema().is_err());
    let second = query_string(&mut connection, SESSION);
    assert_ne!(second, first);
    connection.commit().unwrap();

    // Without a dry run first, `BEGIN` goes to the ended session, which BigQuery refuses.
    execute_sql(&mut observer, &format!("CALL BQ.ABORT_SESSION('{second}')"));
    // The view lists a session with a delay, so a missing row does not mean that it ended.
    let ended = format!(
        "SELECT COUNT(*) FROM `region-us`.INFORMATION_SCHEMA.SESSIONS_BY_USER \
         WHERE session_id = '{second}' AND NOT is_active"
    );
    await_session_end(|| query_i64(&mut observer, &ended) == 1);
    assert_ne!(query_string(&mut connection, SESSION), second);
    connection.commit().unwrap();
}

/// Unqualified names resolve in the current namespace, also for a statement created before it
/// changed, as a Python DB-API cursor is. A namespace that does not exist is refused.
#[test]
#[ignore = "requires Google Cloud ADC and access to the integration project"]
fn uses_current_catalog_and_schema_as_query_defaults() {
    let mut connection = connect_with_dataset();
    let mut early = prepare_query(&mut connection, "SELECT * FROM country_code_iso");
    set_option(
        &mut connection,
        OptionConnection::CurrentCatalog,
        "bigquery-public-data",
    );
    set_option(&mut connection, OptionConnection::CurrentSchema, "utility_us");
    for (key, missing, current) in [
        // Project IDs cannot contain `google`, so this one can never exist and turn the 404 into
        // a 403.
        (
            OptionConnection::CurrentCatalog,
            "google-adbc-no-such-catalog",
            "bigquery-public-data",
        ),
        (
            OptionConnection::CurrentSchema,
            "bigquery_adbc_missing_dataset",
            "utility_us",
        ),
    ] {
        let failure = adbc_core::Optionable::set_option(&mut connection, key.clone(), missing.into()).unwrap_err();
        assert_eq!(failure.status, Status::NotFound, "{failure}");
        assert_eq!(option_string(&connection, key), current);
    }
    let table_schema = connection.get_table_schema(None, None, "country_code_iso").unwrap();
    assert_eq!(table_schema.field(0).name(), "country_name");
    let (_, batches) = read_all(&mut early);
    assert_eq!(batches[0].num_rows(), 278);

    // Without `bigquery.location`, BigQuery would create the transaction session in the US, where
    // a query on this EU dataset fails; the session follows the default dataset.
    set_option(&mut connection, OptionConnection::CurrentSchema, "utility_eu");
    let mut connection = transactional(connection);
    assert_eq!(count_rows(&mut connection, "country_code_iso"), COUNTRY_CODE_ROWS);
    connection.commit().unwrap();

    // Clearing the catalog makes unqualified names resolve in the billing project.
    set_option(&mut connection, OptionConnection::CurrentCatalog, "");
    assert_eq!(option_string(&connection, OptionConnection::CurrentCatalog), project());
}
