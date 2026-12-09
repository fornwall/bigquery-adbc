//! Authentication, URI configuration, sessions and connection-level defaults.

use adbc_core::constants::{ADBC_OPTION_VALUE_DISABLED, ADBC_OPTION_VALUE_ENABLED};
use adbc_core::error::Status;
use adbc_core::options::{OptionConnection, OptionDatabase, OptionStatement};
use adbc_core::{Connection, Database, Optionable, Statement};
use adbc_driver_bigquery::BigQueryConnection;
use adbc_driver_bigquery::options::{BigQueryDatabaseOption, BigQueryStatementOption};
use arrow_schema::DataType;

use crate::support::{
    COUNTRY_CODE_ROWS, SCRATCH_DATASET, connect, connect_with, connect_with_dataset, db_option, execute_failure,
    execute_sql, i64_at, int64_batch, open_database, option_string, prepare_query, project,
    project_and_dataset_options, query_i64, query_string, read_single_i64, read_single_string, scratch_fixture,
    scratch_table, set_option,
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
    let project = project();
    let uri = |location| {
        connect_with([(
            OptionDatabase::Uri,
            format!("bigquery://bigquery.googleapis.com/{project}?OAuthType=0&Location={location}").into(),
        )])
    };
    const US_ONLY: &str = "SELECT COUNT(*) FROM `bigquery-public-data.utility_us.country_code_iso`";

    let mut connection = uri("US");
    assert_eq!(query_string(&mut connection, "SELECT @@project_id"), project);
    assert_eq!(query_i64(&mut connection, US_ONLY), COUNTRY_CODE_ROWS);

    // BigQuery can report either a permission error or a missing regional dataset, depending
    // on the principal's access. Both must reject the same table that was readable in US.
    let mut connection = uri("EU");
    let (status, message) = execute_failure(&mut prepare_query(&mut connection, US_ONLY));
    match status {
        Status::Unauthorized => {
            assert!(message.contains("utility_us.country_code_iso"), "{message}");
        }
        Status::NotFound => {
            assert!(message.contains("utility_us"), "{message}");
            assert!(message.contains("location EU"), "{message}");
        }
        _ => panic!("expected a wrong-region refusal, got {status:?}: {message}"),
    }
}

#[test]
#[ignore = "requires Google Cloud ADC and access to the integration project"]
fn manages_transactions_in_a_bigquery_session() {
    let mut connection = connect(project());
    let mut statement = prepare_query(&mut connection, "SELECT @@session_id AS session_id");

    assert_eq!(
        option_string(&connection, OptionConnection::AutoCommit),
        ADBC_OPTION_VALUE_ENABLED
    );
    set_option(&mut connection, OptionConnection::AutoCommit, false);
    assert_eq!(
        option_string(&connection, OptionConnection::AutoCommit),
        ADBC_OPTION_VALUE_DISABLED
    );

    let first_session = read_single_string(&mut statement);
    assert!(!first_session.is_empty());

    statement
        .set_sql_query("CREATE TEMP TABLE adbc_transaction_values (value INT64)")
        .unwrap();
    statement.execute_update().unwrap();
    connection.commit().unwrap();

    statement
        .set_sql_query("INSERT adbc_transaction_values VALUES (42)")
        .unwrap();
    assert_eq!(statement.execute_update().unwrap(), Some(1));
    // A statement created during the transaction joins it.
    let mut joined = prepare_query(&mut connection, "INSERT adbc_transaction_values VALUES (43)");
    assert_eq!(joined.execute_update().unwrap(), Some(1));
    statement
        .set_sql_query("SELECT COUNT(*) FROM adbc_transaction_values")
        .unwrap();
    assert_eq!(read_single_i64(&mut statement), 2);
    // jobs.query can fail without identifying a job or its statement type. The driver cannot
    // prove that the SQL left the transaction open, so further SQL needs an explicit boundary.
    statement.set_sql_query("SELECT ERROR('fails')").unwrap();
    assert_eq!(statement.execute_update().unwrap_err().status, Status::InvalidArguments);
    statement.set_sql_query("SELECT 1").unwrap();
    assert_eq!(statement.execute_update().unwrap_err().status, Status::InvalidState);
    connection.rollback().unwrap();

    statement
        .set_sql_query("SELECT COUNT(*) FROM adbc_transaction_values")
        .unwrap();
    assert_eq!(read_single_i64(&mut statement), 0);
    statement
        .set_sql_query("INSERT adbc_transaction_values VALUES (7)")
        .unwrap();
    assert_eq!(statement.execute_update().unwrap(), Some(1));
    connection.commit().unwrap();

    statement
        .set_sql_query("SELECT value FROM adbc_transaction_values")
        .unwrap();
    assert_eq!(read_single_i64(&mut statement), 7);

    // The caller's own COMMIT statement ends BigQuery's transaction; the next statement begins a
    // new one, so a later rollback still has a transaction to undo.
    statement.set_sql_query("COMMIT TRANSACTION").unwrap();
    statement.execute_update().unwrap();
    statement
        .set_sql_query("INSERT adbc_transaction_values VALUES (8)")
        .unwrap();
    statement.execute_update().unwrap();
    connection.rollback().unwrap();
    statement
        .set_sql_query("SELECT COUNT(*) FROM adbc_transaction_values")
        .unwrap();
    assert_eq!(read_single_i64(&mut statement), 1);

    // Later parameter rows must enter a new transaction after the consumer commits.
    statement
        .set_sql_query("INSERT adbc_transaction_values VALUES (?); SELECT COUNT(*) FROM adbc_transaction_values")
        .unwrap();
    statement.bind(int64_batch("value", vec![8, 9])).unwrap();
    let mut reader = statement.execute().unwrap();
    assert_eq!(i64_at(&reader.next().unwrap().unwrap(), 0), 2);
    connection.commit().unwrap();
    assert_eq!(i64_at(&reader.next().unwrap().unwrap(), 0), 3);
    assert!(reader.next().is_none());
    connection.rollback().unwrap();
    statement
        .set_sql_query("SELECT COUNT(*) FROM adbc_transaction_values")
        .unwrap();
    assert_eq!(read_single_i64(&mut statement), 2);

    statement.set_sql_query("SELECT @@session_id AS session_id").unwrap();
    assert_eq!(read_single_string(&mut statement), first_session);

    set_option(&mut connection, OptionConnection::AutoCommit, true);
    assert_eq!(
        option_string(&connection, OptionConnection::AutoCommit),
        ADBC_OPTION_VALUE_ENABLED
    );
    assert_eq!(connection.commit().unwrap_err().status, Status::InvalidState);
    assert_eq!(connection.rollback().unwrap_err().status, Status::InvalidState);
}

/// Releasing a manual-commit connection rolls back its open transaction, so another transaction
/// can change the same rows. While the first transaction is open, BigQuery aborts a second one's
/// conflicting `UPDATE` with "concurrent update". The next connection's own round trips leave
/// time for a rollback still running in the background, so that the release waits for it is
/// `release_waits_for_its_rollback` in the offline tests.
#[test]
#[ignore = "requires Google Cloud ADC and write access to the integration project scratch dataset"]
fn release_rolls_back_the_open_transaction() {
    let (table, _guard, mut setup) = scratch_fixture("released_transaction");
    execute_sql(&mut setup, &format!("CREATE TABLE `{table}` AS SELECT 1 AS value"));
    let update = |connection: &mut BigQueryConnection, value: i64| {
        set_option(connection, OptionConnection::AutoCommit, false);
        prepare_query(connection, &format!("UPDATE `{table}` SET value = {value} WHERE true"))
            .execute_update()
            .unwrap()
    };

    let mut released = connect_with_dataset();
    assert_eq!(update(&mut released, 2), Some(1));
    drop(released);

    let mut next = connect_with_dataset();
    assert_eq!(update(&mut next, 3), Some(1));
    next.commit().unwrap();
    let sql = format!("SELECT value FROM `{table}`");
    assert_eq!(query_i64(&mut setup, &sql), 3);
}

/// A committed transaction leaves its session for the next one. Once BigQuery ends that session
/// (here through `BQ.ABORT_SESSION`; idle sessions end after 24 hours), the next transaction
/// begins in a new session instead of failing.
#[test]
#[ignore = "requires Google Cloud ADC and access to the integration project"]
fn an_ended_session_is_replaced() {
    const SESSION: &str = "SELECT @@session_id AS session_id";
    /// Retries `ended` once a second until it holds; BigQuery ends a session asynchronously.
    fn wait_until(mut ended: impl FnMut() -> bool) {
        let ended = (0..10).any(|attempt| {
            if attempt > 0 {
                std::thread::sleep(std::time::Duration::from_secs(1));
            }
            ended()
        });
        assert!(ended, "BigQuery did not end the aborted session");
    }
    let abort = |session: &str| {
        execute_sql(&mut connect(project()), &format!("CALL BQ.ABORT_SESSION('{session}')"));
    };
    let mut connection = connect(project());
    set_option(&mut connection, OptionConnection::AutoCommit, false);
    let mut statement = prepare_query(
        &mut connection,
        "CREATE TEMP TABLE adbc_ended_session_marker AS SELECT 1 AS value",
    );
    statement.execute_update().unwrap();
    statement.set_sql_query(SESSION).unwrap();
    let first = read_single_string(&mut statement);
    connection.commit().unwrap();

    // A dry run of the session's temporary table describes it until the session ends. Then the
    // dry run is repeated outside the session, where the table does not exist, and the session is
    // forgotten, so the next transaction cannot reach it.
    statement
        .set_sql_query("SELECT value FROM adbc_ended_session_marker")
        .unwrap();
    statement.execute_schema().unwrap();
    abort(&first);
    wait_until(|| statement.execute_schema().is_err());
    statement.set_sql_query(SESSION).unwrap();
    let second = read_single_string(&mut statement);
    assert_ne!(second, first);
    connection.commit().unwrap();

    // Without a dry run first, `BEGIN` goes to the ended session. BigQuery refuses it, or accepts
    // it just before ending the session and refuses the statement after it; either way the
    // transaction begins in a new session. Until the session ends, both run in it, and the
    // session may end before the commit, which then reports the transaction lost.
    abort(&second);
    wait_until(|| {
        if read_single_string(&mut statement) != second {
            return true;
        }
        if let Err(failure) = connection.commit() {
            assert!(failure.message.contains("has expired"), "{failure}");
        }
        false
    });
    connection.commit().unwrap();
}

/// Without `bigquery.location`, BigQuery would create the transaction session in the US, where a
/// query on this EU dataset fails with `Access Denied`; the session follows the default dataset.
#[test]
#[ignore = "requires Google Cloud ADC and access to the integration project"]
fn session_starts_where_the_default_dataset_is() {
    let mut connection = connect(project());
    set_option(
        &mut connection,
        OptionConnection::CurrentCatalog,
        "bigquery-public-data",
    );
    set_option(&mut connection, OptionConnection::CurrentSchema, "utility_eu");
    set_option(&mut connection, OptionConnection::AutoCommit, false);
    let sql = "SELECT COUNT(*) FROM country_code_iso";
    assert_eq!(query_i64(&mut connection, sql), COUNTRY_CODE_ROWS);
    connection.commit().unwrap();
}

#[test]
#[ignore = "requires Google Cloud ADC and access to the integration project"]
fn uses_current_catalog_and_schema_as_query_defaults() {
    let database = open_database(project_and_dataset_options());
    assert_eq!(
        option_string(&database, BigQueryDatabaseOption::DatasetId),
        SCRATCH_DATASET
    );

    let mut connection = database.new_connection().unwrap();
    // Created before the namespace changes, as a Python dbapi cursor is: it must still resolve
    // `country_code_iso` in the namespace current when it executes.
    let mut early = prepare_query(&mut connection, "SELECT COUNT(*) FROM country_code_iso");
    assert_eq!(option_string(&connection, OptionConnection::CurrentCatalog), project());
    assert_eq!(
        option_string(&connection, OptionConnection::CurrentSchema),
        SCRATCH_DATASET
    );
    set_option(
        &mut connection,
        OptionConnection::CurrentCatalog,
        "bigquery-public-data",
    );
    set_option(&mut connection, OptionConnection::CurrentSchema, "utility_us");
    // Project IDs cannot contain `google`, so this one can never exist and turn the 404 into a 403.
    assert_eq!(
        connection
            .set_option(OptionConnection::CurrentCatalog, "google-adbc-no-such-catalog".into(),)
            .unwrap_err()
            .status,
        Status::NotFound
    );
    assert_eq!(
        option_string(&connection, OptionConnection::CurrentCatalog),
        "bigquery-public-data"
    );
    assert_eq!(
        connection
            .set_option(OptionConnection::CurrentSchema, "bigquery_adbc_missing_dataset".into(),)
            .unwrap_err()
            .status,
        Status::NotFound
    );
    assert_eq!(
        option_string(&connection, OptionConnection::CurrentSchema),
        "utility_us"
    );

    let table_schema = connection.get_table_schema(None, None, "country_code_iso").unwrap();
    assert_eq!(table_schema.field(0).name(), "country_name");

    let mut statement = prepare_query(&mut connection, "SELECT COUNT(*) FROM country_code_iso");
    assert_eq!(
        statement.execute_schema().unwrap().field(0).data_type(),
        &DataType::Int64
    );
    assert_eq!(read_single_i64(&mut statement), COUNTRY_CODE_ROWS);
    assert_eq!(read_single_i64(&mut early), COUNTRY_CODE_ROWS);

    // Clearing the catalog makes unqualified names resolve in the billing project, which is then
    // what the current catalog reads back as.
    set_option(&mut connection, OptionConnection::CurrentCatalog, String::new());
    assert_eq!(option_string(&connection, OptionConnection::CurrentCatalog), project());
}

/// An unqualified ingest target lands where the statement's unqualified SQL names resolve: its
/// default dataset shadows the connection's, which here has none.
#[test]
#[ignore = "requires Google Cloud ADC and access to the integration project scratch dataset"]
fn ingest_uses_the_statement_default_dataset() {
    let mut connection = connect(project());
    let mut ingest = connection.new_statement().unwrap();
    set_option(&mut ingest, BigQueryStatementOption::DefaultDatasetId, SCRATCH_DATASET);
    set_option(
        &mut ingest,
        OptionStatement::TargetTable,
        scratch_table("statement_default_ingest"),
    );
    // A dry run inspects the target and writes nothing, so no table is left behind.
    set_option(&mut ingest, BigQueryStatementOption::DryRun, true);
    ingest.bind(int64_batch("id", vec![1])).unwrap();
    assert_eq!(ingest.execute_update().unwrap(), Some(0));
}

/// Connections share no per-query state; dbt 2.0 runs one connection per worker thread.
#[test]
#[ignore = "requires Google Cloud ADC and access to the integration project"]
fn queries_concurrently_on_independent_connections() {
    let results = std::thread::scope(|scope| {
        #[allow(
            clippy::needless_collect,
            reason = "all workers must be spawned before the first one is joined"
        )]
        let running = (1..=4)
            .map(|n| scope.spawn(move || query_i64(&mut connect(project()), &format!("SELECT {n} * 7 AS value"))))
            .collect::<Vec<_>>();
        running
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert_eq!(results, [7, 14, 21, 28]);
}
