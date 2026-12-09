//! The inherent methods that run SQL and ingest data.

use adbc_core::options::IngestMode;
use arrow_array::{RecordBatchIterator, record_batch};

use super::*;
use crate::test_support::http::{capture_statements, completed_job};

#[test]
fn a_query_result_outlives_its_connection() {
    let (endpoint, requests) = capture_requests(vec![completed_job(
        "job",
        json!({
            "statementType": "SELECT",
            "schema": {"fields": [{"name": "n", "type": "INTEGER"}]},
            "rows": [{"f": [{"v": "7"}]}],
            "totalRows": "1",
        }),
    )]);
    let connection = test_connection_at(&endpoint);
    let mut reader = connection.query("SELECT 7 AS n").unwrap();
    drop(connection);

    assert_eq!(reader.schema().metadata()[crate::metadata::QUERY_ID], "job");
    let batch = thread::spawn(move || reader.next().unwrap().unwrap()).join().unwrap();
    assert_eq!(typed::<Int64Array>(batch.column(0)).values(), &[7]);
    assert_eq!(requests.served(1)[0].sql(), "SELECT 7 AS n");
}

#[test]
fn execute_counts_dml_rows_only() {
    let (endpoint, requests) = capture_requests(vec![
        completed_job("dml", json!({"statementType": "DELETE", "numDmlAffectedRows": "3"})),
        completed_job("ddl", json!({"statementType": "CREATE_TABLE"})),
    ]);
    let connection = test_connection_at(&endpoint);
    assert_eq!(connection.execute("DELETE t WHERE TRUE").unwrap(), Some(3));
    assert_eq!(connection.execute("CREATE TABLE t (n INT64)").unwrap(), None);
    requests.served(2);
}

#[test]
fn parameters_bind_by_column_name_once_per_row() {
    let inserted = |job| completed_job(job, json!({"statementType": "INSERT", "numDmlAffectedRows": "1"}));
    let (endpoint, requests) = capture_requests(vec![
        completed_job("query", json!({"statementType": "SELECT", "schema": {"fields": []}})),
        inserted("first"),
        inserted("second"),
    ]);
    let connection = test_connection_at(&endpoint);
    let parameters = record_batch!(("a", Int64, [1, 2]), ("b", Utf8, ["x", "y"])).unwrap();

    let query = connection.query_with("SELECT @b, @a", parameters.slice(0, 1));
    assert!(query.is_ok());
    let inserted = connection.execute_with("INSERT t VALUES (@a, @b)", parameters);
    assert_eq!(inserted.unwrap(), Some(2));

    let sent = requests.served(3).into_iter().map(|request| {
        assert_eq!(request.body["parameterMode"], "NAMED");
        let parameters = request.body["queryParameters"].as_array().unwrap();
        let pairs = parameters
            .iter()
            .map(|parameter| [&parameter["name"], &parameter["parameterValue"]["value"]]);
        json!(pairs.collect::<Vec<_>>())
    });
    assert_eq!(
        sent.collect::<Vec<_>>(),
        [
            json!([["a", "1"], ["b", "x"]]),
            json!([["a", "1"], ["b", "x"]]),
            json!([["a", "2"], ["b", "y"]]),
        ]
    );
}

/// Ingests a batch without rows, which creates the table and writes nothing.
fn create_empty(connection: &crate::BigQueryConnection, table: &str) -> adbc_core::error::Result<i64> {
    let schema = record_batch!(("n", Int64, [1])).unwrap().schema();
    connection.ingest(table, RecordBatchIterator::new([], schema), IngestMode::Create)
}

#[test]
fn ingest_completes_the_table_name_from_the_connection() {
    for (table, dataset_path) in [
        ("events", "/projects/my-project/datasets/my_dataset/tables"),
        ("other.events", "/projects/my-project/datasets/other/tables"),
        (
            "example.com:p.other.events",
            "/projects/example.com:p/datasets/other/tables",
        ),
    ] {
        let (endpoint, requests) = capture_requests(vec![ok(json!({}))]);
        let connection = anonymous_connection_at_with_defaults(&endpoint, Some("my-project"), Some("my_dataset"));
        assert_eq!(create_empty(&connection, table).unwrap(), 0, "{table}");

        let requests = requests.served(1);
        let path = requests[0].path().replace("%3A", ":");
        assert!(path.contains(dataset_path), "{table}: {path}");
        assert_eq!(requests[0].body["tableReference"]["tableId"], "events", "{table}");
    }
}

/// A part left out between dots is a mistake, not a request for the default.
#[test]
fn ingest_refuses_an_incomplete_table_name() {
    let connection = anonymous_connection_at(crate::test_support::UNREACHABLE_ENDPOINT);
    for table in ["", "dataset.", ".events", "project..events", "events"] {
        let error = create_empty(&connection, table).unwrap_err();
        assert_failure(&error, Status::InvalidArguments, &["adbc.ingest.target_table"]);
    }
}

#[test]
fn transactions_end_with_commit_or_rollback() {
    let done = || completed_job("job", json!({"statementType": "INSERT"}));
    let begun = completed_job("begin", json!({"sessionInfo": {"sessionId": "session"}}));
    let (endpoint, requests) = capture_statements(vec![begun, done(), done(), done(), done(), done(), done()]);
    let mut connection = test_connection_at(&endpoint);

    connection.set_autocommit(false).unwrap();
    connection.execute("INSERT t VALUES (1)").unwrap();
    connection.commit().unwrap();
    connection.execute("INSERT t VALUES (2)").unwrap();
    connection.rollback().unwrap();
    connection.set_autocommit(true).unwrap();

    let requests = requests.served(7);
    assert_eq!(
        requests.iter().map(CapturedRequest::sql).collect::<Vec<_>>(),
        [
            "BEGIN TRANSACTION",
            "INSERT t VALUES (1)",
            "COMMIT TRANSACTION",
            "BEGIN TRANSACTION",
            "INSERT t VALUES (2)",
            "ROLLBACK TRANSACTION",
            "CALL BQ.ABORT_SESSION('session')",
        ]
    );
}

/// The methods that run SQL take `&self`, so threads can share a connection.
#[test]
fn connections_are_send_and_sync() {
    fn check<T: Send + Sync>() {}
    check::<crate::BigQueryConnection>();
    check::<crate::BigQueryDatabase>();
}
