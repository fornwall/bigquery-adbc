//! The affected-row count and the progress an execute reports.

use super::*;

/// The completing response carries `totalRows` for a result and `numDmlAffectedRows` for DML, so
/// `AdbcStatementExecuteQuery` reports either up front, as PEP 249's `cursor.rowcount` expects,
/// and DML reports the count `AdbcStatementExecuteUpdate` does. A script counts its final result.
/// DDL, a script ending in DML (answered with neither count, verified live) and a count too large
/// for `int64_t` report -1.
#[test]
fn execute_reports_total_rows_or_the_dml_count() {
    let result = |statement_type: &str, total_rows: Option<&str>, rows: usize| {
        let mut fields = json!({
            "statementType": statement_type,
            "schema": integer_schema("answer"),
            "rows": vec![json!({"f": [{"v": "42"}]}); rows],
        });
        if let Some(total_rows) = total_rows {
            fields["totalRows"] = json!(total_rows);
        }
        completed_job("job", fields)
    };
    let cases = [
        (result("SELECT", Some("3"), 3), 3),
        (result("SELECT", Some("0"), 0), 0),
        (result("SCRIPT", Some("2"), 2), 2),
        (result("SCRIPT", None, 0), -1),
        (result("SELECT", Some("18446744073709551615"), 1), -1),
        (dml_answer("DELETE", Some("7")), 7),
        (dml_answer("UPDATE", Some("0")), 0),
        (dml_answer("CREATE_TABLE", None), -1),
    ];
    let (endpoint, requests) = capture_requests(cases.iter().map(|(answer, _)| answer.clone()).collect());
    let mut statement = test_query_at(&endpoint, "SELECT 42 AS answer");
    for ((_, answer), expected) in cases {
        let (_, rows_affected) = statement.execute_with_rows_affected().unwrap();
        assert_eq!(rows_affected, expected, "{answer}");
    }
    requests.join().unwrap();
}

/// A DB-API `cursor.execute(sql, parameters)` binds one row, which has run in full when
/// `AdbcStatementExecuteQuery` returns, so `cursor.rowcount` sees its count. Trailing empty
/// batches of a bound stream add no row.
#[test]
fn a_one_row_binding_reports_its_row_count() {
    let (endpoint, requests) = capture_requests(vec![dml_answer("UPDATE", Some("3")), select_answer(&[])]);
    let mut statement = test_query_at(&endpoint, "UPDATE dataset.table SET value = 1 WHERE id = ?");
    statement.bind(int64_column("id", vec![7])).unwrap();
    let (_, affected) = statement.execute_with_rows_affected().unwrap();
    assert_eq!(affected, 3);

    statement.set_sql_query("SELECT ? AS answer").unwrap();
    let batch = int64_column("value", vec![7]);
    let schema = batch.schema();
    let empty = RecordBatch::new_empty(schema.clone());
    statement
        .bind_stream(Box::new(RecordBatchIterator::new(
            [Ok(empty.clone()), Ok(batch), Ok(empty)],
            schema,
        )))
        .unwrap();
    let (mut reader, affected) = statement.execute_with_rows_affected().unwrap();
    assert_eq!(affected, 0);
    assert!(reader.next().is_none());
    requests.served(2);
}

/// Later parameter rows of a lazily executed query run while the stream is drained, so their
/// total is not known when `AdbcStatementExecuteQuery` returns, even though the first row's is.
#[test]
fn lazy_rows_have_an_unknown_row_count() {
    let (endpoint, requests) = capture_requests(vec![select_answer(&["1"])]);
    let mut statement = test_query_at(&endpoint, "SELECT ? AS answer");
    statement.bind(int64_column("value", vec![1, 2])).unwrap();
    let (reader, affected) = statement.execute_with_rows_affected().unwrap();
    assert_eq!(affected, -1);
    // Only the first row has run; dropping the reader runs no other.
    drop(reader);
    requests.served(1);
}

/// One row's missing count makes the combined count unknown rather than a partial sum, through
/// either execute; `add_rows_affected` covers the other unknown counts.
#[test]
fn one_unknown_dml_count_makes_the_sum_unknown() {
    for update in [false, true] {
        let responses = vec![dml_answer("INSERT", Some("3")), dml_answer("INSERT", None)];
        let (endpoint, requests) = capture_requests(responses);
        let mut statement = test_query_at(&endpoint, "INSERT dataset.table VALUES (?)");
        statement.bind(int64_column("value", vec![1, 2])).unwrap();

        if update {
            assert_eq!(statement.execute_update().unwrap(), None);
        } else {
            let (mut reader, affected) = statement.execute_with_rows_affected().unwrap();
            assert_eq!(affected, -1);
            assert!(reader.next().is_none());
        }
        let requests = requests.served(2);
        let max_results = if update { 0 } else { 10_000 };
        assert!(requests.iter().all(|request| request.body["maxResults"] == max_results));
    }
}

/// `ExecutePartitions` runs every job before it returns, so it reports the sum of their result
/// sizes or DML counts. One unknown count makes the sum unknown.
#[test]
fn partitions_report_the_sum_of_their_rows() {
    let select = |total_rows: Option<&str>| {
        completed_job(
            "job",
            json!({"statementType": "SELECT", "schema": integer_schema("answer"), "totalRows": total_rows}),
        )
    };
    for (answers, expected) in [
        (vec![select(Some("4"))], 4),
        (vec![select(Some("4")), select(Some("5"))], 9),
        (vec![select(Some("0")), select(Some("0"))], 0),
        (vec![select(Some("4")), select(None)], -1),
        (vec![select(Some("9223372036854775808")), select(Some("4"))], -1),
        (vec![dml_answer("INSERT", Some("2"))], 2),
    ] {
        let rows = answers.len();
        let (endpoint, requests) = capture_requests(answers);
        let mut statement = test_query_at(&endpoint, "SELECT ? AS answer");
        // One row runs unbound, as a statement without parameters does.
        if rows > 1 {
            statement.bind(int64_column("value", vec![1; rows])).unwrap();
        }

        let result = statement.execute_partitions().unwrap();
        assert_eq!(result.rows_affected, expected);
        assert_eq!(result.partitions.len(), rows);
        for request in requests.served(rows) {
            assert_eq!(request.body["jobCreationMode"], "JOB_CREATION_REQUIRED");
            assert_eq!(request.body["timeoutMs"], 10_000);
        }
    }
}

/// adbc.h's `adbc.statement.exec.progress` and `adbc.statement.exec.max_progress`: after a query
/// finishes, progress is its maximum and both are the bytes the job processed.
#[test]
fn progress_is_the_bytes_processed() {
    let (endpoint, requests) = capture_requests(vec![completed_job(
        "options-job-1",
        json!({
            "schema": integer_schema("answer"),
            "statementType": "SELECT",
            "totalBytesProcessed": "4096",
            "totalRows": "0"
        }),
    )]);
    let mut statement = test_statement_at(&endpoint);
    // A statement that has executed nothing knows no progress.
    assert_progress(&statement, 0.0);

    statement.set_sql_query("SELECT 21 + 21 AS answer").unwrap();
    let reader = statement.execute().unwrap();
    assert_progress(&statement, 4096.0);
    // Progress is of execution, not of consumption: draining the reader does not change it.
    drop(reader);
    assert_progress(&statement, 4096.0);
    requests.served(1);
}

/// A dry run reports an *estimate* of the bytes a query would process. It executed nothing, so it
/// publishes no progress: adbc.h's "the maximum is not known".
#[test]
fn a_dry_run_reports_no_progress() {
    let (endpoint, requests) = capture_requests(vec![ok(json!({
        "statistics": {
            "query": {
                "statementType": "SELECT",
                "totalBytesProcessed": "4096",
                "schema": integer_schema("answer")
            }
        },
        "status": {"state": "DONE"}
    }))]);
    let mut statement = test_statement_at(&endpoint);
    set_option(&mut statement, BqOption::DryRun, "true");
    statement.set_sql_query("SELECT 21 + 21 AS answer").unwrap();
    drop(statement.execute().unwrap());

    assert_progress(&statement, 0.0);
    requests.served(1);
}

/// `ExecuteUpdate` and `ExecutePartitions` run the job of every bound parameter row before they
/// return, so their progress is the bytes all of those jobs processed, as their row counts are
/// sums.
#[test]
fn progress_sums_the_bytes_of_every_row() {
    let completed = |job_id: &str, statement_type: &str, bytes: &str| {
        completed_job(
            job_id,
            json!({
                "schema": integer_schema("answer"),
                "statementType": statement_type,
                "numDmlAffectedRows": "1",
                "totalBytesProcessed": bytes
            }),
        )
    };
    let (endpoint, requests) = capture_requests(vec![
        completed("update-1", "UPDATE", "1024"),
        completed("update-2", "UPDATE", "2048"),
        completed("select-1", "SELECT", "4096"),
        completed("select-2", "SELECT", "8192"),
    ]);
    let mut statement = test_statement_at(&endpoint);

    statement
        .set_sql_query("UPDATE dataset.table SET x = ? WHERE true")
        .unwrap();
    statement.bind(int64_column("x", vec![1, 2])).unwrap();
    assert_eq!(statement.execute_update().unwrap(), Some(2));
    assert_progress(&statement, 3072.0);

    statement.set_sql_query("SELECT ? AS answer").unwrap();
    statement.bind(int64_column("answer", vec![1, 2])).unwrap();
    assert_eq!(statement.execute_partitions().unwrap().partitions.len(), 2);
    assert_progress(&statement, 12288.0);
    requests.served(4);
}
