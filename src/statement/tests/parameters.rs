//! Bound parameters: what each row sends, when the rows run, and what an error says about them.

use super::*;
use crate::test_support::http::{capture_requests, error_body};
use crate::types::MAX_SCHEMA_NESTING_DEPTH;

/// Parameters are positional by default; named ones carry the bound column's name.
#[test]
fn bound_values_are_sent_with_type_and_mode() {
    let (endpoint, requests) = capture_requests(vec![completed_job("job", json!({})); 2]);
    let mut statement = test_query_at(&endpoint, "SELECT ? AS answer");
    statement.bind(int64_column("answer", vec![7])).unwrap();
    statement.execute_update().unwrap();
    statement.set_sql_query("SELECT @answer AS answer").unwrap();
    set_option(&mut statement, BqOption::ParameterMode, "named");
    statement.bind(int64_column("answer", vec![7])).unwrap();
    statement.execute_update().unwrap();

    let requests = requests.served(2);
    let mut parameter = json!({"parameterType": {"type": "INT64"}, "parameterValue": {"value": "7"}});
    assert_eq!(requests[0].body["parameterMode"], "POSITIONAL");
    assert_eq!(requests[0].body["queryParameters"], json!([parameter]));
    parameter["name"] = json!("answer");
    assert_eq!(requests[1].body["parameterMode"], "NAMED");
    assert_eq!(requests[1].body["queryParameters"], json!([parameter]));
}

/// `bind` and `bind_stream` draw the C ABI import's line: the deepest schema
/// `validate_schema_nesting` accepts binds, and one level more is refused at bind rather than at
/// the first execute, keeping the previous binding.
#[test]
fn a_refused_bind_keeps_the_previous_binding() {
    let nested = |depth: usize| {
        let mut data_type = DataType::Int64;
        for _ in 1..depth {
            data_type = DataType::Struct(vec![Field::new("child", data_type, true)].into());
        }
        Arc::new(Schema::new(vec![Field::new("parameter", data_type, true)]))
    };
    let mut statement = test_statement();
    statement.bind(int64_column("value", vec![1])).unwrap();
    let previous = statement.parameters.schema();

    let failure = statement
        .bind_stream(no_rows(nested(MAX_SCHEMA_NESTING_DEPTH + 1)))
        .unwrap_err();
    assert_failure(
        &failure,
        Status::InvalidArguments,
        &[&format!(
            "is nested {} levels deep; the maximum is {MAX_SCHEMA_NESTING_DEPTH}",
            MAX_SCHEMA_NESTING_DEPTH + 1
        )],
    );
    assert_eq!(statement.parameters.schema(), previous);

    let at_limit = nested(MAX_SCHEMA_NESTING_DEPTH);
    statement.bind_stream(no_rows(at_limit.clone())).unwrap();
    assert_eq!(statement.parameters.schema(), Some(at_limit));
}

/// A bound parameter set is consumed by the execute that runs it, as in the sqlite reference
/// driver; the next execute must refuse rather than send the placeholders undeclared. Binding
/// again or setting new SQL makes the statement executable, and an unparameterized one may run as
/// often as asked.
#[test]
fn a_consumed_binding_cannot_run_again() {
    let (endpoint, requests) = capture_requests(vec![select_answer(&[]); 12]);
    let mut connection = test_connection_at(&endpoint);
    let parameters = || int64_column("value", vec![7]);

    for execute in EXECUTE_ENTRIES {
        let mut statement = connection.new_statement().unwrap();
        statement.set_sql_query("SELECT ? AS answer").unwrap();
        statement.bind(parameters()).unwrap();
        execute(&mut statement).unwrap();
        let failure = execute(&mut statement).unwrap_err();
        assert_failure(&failure, Status::InvalidState, &["consumed by the previous execute"]);

        statement.bind(parameters()).unwrap();
        execute(&mut statement).unwrap();

        statement.set_sql_query("SELECT 1").unwrap();
        execute(&mut statement).unwrap();
        execute(&mut statement).unwrap();
    }
    // Twelve requests for the twelve executes allowed to run; the three refusals sent nothing.
    let requests = requests.served(12);
    for attempts in requests.chunks(4) {
        let sql = attempts.iter().map(CapturedRequest::sql);
        assert!(sql.eq(["SELECT ? AS answer", "SELECT ? AS answer", "SELECT 1", "SELECT 1"]));
    }
}

/// A refused ingest and a description leave their rows bound. New SQL would run once for each of them.
#[test]
fn new_sql_drops_rows_bound_for_an_earlier_execution() {
    const INSERT: &str = "INSERT INTO dataset.log (a) VALUES (1)";
    let description = dry_run_answer(json!({"schema": integer_schema("answer")}));
    let inserted = dml_answer("INSERT", Some("1"));
    let (endpoint, requests) = capture_requests(vec![inserted.clone(), description, inserted]);
    let mut connection = test_connection_at(&endpoint);
    let mut statement = connection.new_statement().unwrap();
    let rows = || int64_column("a", vec![1, 2]);

    set_option(&mut connection, OptionConnection::AutoCommit, "false");
    set_option(&mut statement, OptionStatement::TargetTable, "events");
    statement.bind(rows()).unwrap();
    assert_eq!(statement.execute_update().unwrap_err().status, Status::InvalidState);
    set_option(&mut connection, OptionConnection::AutoCommit, "true");
    statement.set_sql_query(INSERT).unwrap();
    assert_eq!(statement.execute_update().unwrap(), Some(1));

    // Rows that no execution has seen are for the SQL set next.
    statement.bind(rows()).unwrap();
    statement.set_sql_query("SELECT ? AS answer").unwrap();
    statement.execute_schema().unwrap();
    statement.set_sql_query("SELECT ? AS answer").unwrap();
    assert!(statement.parameters.schema().is_some());
    statement.set_sql_query(INSERT).unwrap();
    assert_eq!(statement.execute_update().unwrap(), Some(1));

    let requests = requests.served(3);
    let parameters = requests.iter().map(|request| match request.body.get("configuration") {
        Some(configuration) => configuration["query"].get("queryParameters").is_some(),
        None => request.body.get("queryParameters").is_some(),
    });
    assert!(parameters.eq([false, true, false]));
}

#[test]
fn an_empty_binding_is_described_by_a_dry_run() {
    let (endpoint, requests) = capture_requests(vec![dry_run_answer(json!({
        "schema": integer_schema("answer")
    }))]);
    let sql = "SELECT ? AS answer";
    let mut statement = test_query_at(&endpoint, sql);
    bind_no_rows(&mut statement);

    let (mut reader, affected) = statement.execute_with_rows_affected().unwrap();
    assert_eq!(reader.schema().field(0).name(), "answer");
    assert!(reader.next().is_none());
    // Nothing executed, so the count is known, as execute_update and execute_partitions say.
    assert_eq!(affected, 0);

    let requests = requests.served(1);
    let configuration = &requests[0].body["configuration"];
    assert_eq!(configuration["query"]["query"], sql);
    assert_eq!(configuration["dryRun"], true);
    assert_eq!(
        configuration["query"]["queryParameters"][0]["parameterType"]["type"],
        "INT64"
    );
}

/// Every bound row is a separate request. The lazy rows after the first keep the SQL and the
/// statement-scoped defaults they began with rather than falling back to the connection's, and
/// the reader holds that SQL only until it ends.
#[test]
fn lazy_rows_keep_their_sql_and_defaults() {
    let (endpoint, requests) = capture_requests(vec![select_answer(&[]); 2]);
    let mut statement = test_statement_at(&endpoint);
    set_option(&mut statement, BqOption::DefaultProjectId, "statement-project");
    set_option(&mut statement, BqOption::DefaultDatasetId, "statement_dataset");
    let sql = "SELECT ? AS answer";
    statement.set_sql_query(sql).unwrap();
    let retained_sql = Arc::downgrade(statement.sql.as_ref().unwrap());
    statement.bind(int64_column("value", vec![1, 2])).unwrap();

    let mut reader = statement.execute().unwrap();
    assert_eq!(retained_sql.strong_count(), 2);
    statement.set_sql_query("SELECT 99 AS replacement").unwrap();
    assert_eq!(retained_sql.strong_count(), 1);
    assert!(reader.next().is_none());
    assert_eq!(retained_sql.strong_count(), 0);

    let requests = requests.served(2);
    for request in requests {
        assert_eq!(request.body["query"], sql);
        assert_eq!(
            request.body["defaultDataset"],
            json!({"projectId": "statement-project", "datasetId": "statement_dataset"})
        );
    }
}

#[test]
fn bound_calls_return_results_in_row_order() {
    let call = |value: &str| {
        ok(json!({
            "jobComplete": true,
            "statementType": "CALL",
            "schema": integer_schema("answer"),
            "rows": [{"f": [{"v": value}]}],
            "totalRows": "1"
        }))
    };
    let (endpoint, requests) = capture_requests(vec![call("1"), call("2")]);
    let mut statement = test_query_at(&endpoint, "CALL dataset.echo(?)");
    statement.bind(int64_column("value", vec![1, 2])).unwrap();

    let (reader, affected) = statement.execute_with_rows_affected().unwrap();
    assert_eq!(affected, -1);
    let values: Vec<_> = reader
        .map(|batch| typed::<Int64Array>(batch.unwrap().column(0)).value(0))
        .collect();
    assert_eq!(values, [1, 2]);
    requests.served(2);
}

/// A statement that returns no rows leaves a caller nothing to read, so DB-API code that executes
/// a multi-row `INSERT` and closes the cursor never drains the stream. Every row runs before
/// `AdbcStatementExecuteQuery` returns, and the counts sum; one unknown count makes the sum
/// unknown.
#[test]
fn bound_dml_runs_every_row_before_returning() {
    let (endpoint, requests) = capture_requests(vec![
        dml_answer("INSERT", Some("1")),
        dml_answer("INSERT", Some("2")),
        dml_answer("INSERT", Some("0")),
        dml_answer("CREATE_TABLE", None),
        dml_answer("CREATE_TABLE", None),
    ]);
    let mut statement = test_query_at(&endpoint, "INSERT INTO dataset.table (a) VALUES (?)");
    statement.bind(int64_column("a", vec![1, 2, 3])).unwrap();
    let (reader, affected) = statement.execute_with_rows_affected().unwrap();
    assert_eq!(affected, 3);
    drop(reader);

    statement
        .set_sql_query("CREATE TABLE IF NOT EXISTS dataset.t AS SELECT ? AS a")
        .unwrap();
    statement.bind(int64_column("a", vec![1, 2])).unwrap();
    let (mut reader, affected) = statement.execute_with_rows_affected().unwrap();
    assert_eq!(affected, -1);
    assert!(reader.next().is_none());

    let requests = requests.join().unwrap();
    let values = requests
        .iter()
        .map(|request| request.body["queryParameters"][0]["parameterValue"]["value"].clone())
        .collect::<Vec<_>>();
    assert_eq!(values, [json!("1"), json!("2"), json!("3"), json!("1"), json!("2")]);
}

/// A DML job that outlasts the `jobs.query` wait finishes through `jobs.getQueryResults`, which
/// never names a statement type, and the follow-up `jobs.get` may fail. The DML count still marks the
/// statement as one that returns no rows, so every bound row runs before execute returns.
#[test]
fn dml_without_a_statement_type_still_runs_every_row() {
    let dml = completed_job(
        "dml-job",
        json!({"schema": integer_schema("a"), "numDmlAffectedRows": "1"}),
    );
    let denied = (403, error_body("accessDenied", "Access Denied"));
    let (endpoint, server) = capture_requests([dml, denied].iter().cycle().take(6).cloned().collect());
    let mut statement = test_query_at(&endpoint, "INSERT INTO dataset.table (a) VALUES (?)");
    statement.bind(int64_column("a", vec![1, 2, 3])).unwrap();
    let (_, affected) = statement.execute_with_rows_affected().unwrap();
    assert_eq!(affected, 3);
    let queries = server
        .stop()
        .iter()
        .filter(|request| request.body.get("query").is_some())
        .count();
    assert_eq!(queries, 3);
}

/// A `None` parameter arrives as an Arrow `Null` field and binds as a STRING NULL. BigQuery's type
/// refusal names the STRING; every path that sends the binding, its rows or its typed nulls, adds
/// the field it came from.
#[test]
fn a_type_refusal_names_an_untyped_null() {
    let refusal = "Value has type STRING which cannot be inserted into column a, which has type \
                   INT64 at [1:30]";
    let rejection = google_rejection(400, "INVALID_ARGUMENT", "invalidQuery", refusal);
    let (endpoint, requests) = capture_requests(vec![rejection; 6]);
    let mut statement = test_query_at(&endpoint, "INSERT INTO t (a) VALUES (?)");
    let nulls = |rows| {
        let schema = Schema::new(vec![Field::new("0", DataType::Null, true)]);
        let column = Arc::new(arrow_array::NullArray::new(rows)) as ArrayRef;
        RecordBatch::try_new(Arc::new(schema), vec![column]).unwrap()
    };
    let mut failures = Vec::new();
    for execute in EXECUTE_ENTRIES {
        statement.bind(nulls(1)).unwrap();
        failures.push(execute(&mut statement).unwrap_err());
    }
    // An empty binding is described by a dry run typed from its schema.
    statement.bind(nulls(0)).unwrap();
    failures.push(statement.execute().err().unwrap());
    // A description and a dry run send the binding's typed nulls and keep it.
    statement.bind(nulls(1)).unwrap();
    failures.push(statement.execute_schema().unwrap_err());
    set_option(&mut statement, BqOption::DryRun, ADBC_OPTION_VALUE_ENABLED);
    failures.push(statement.execute().err().unwrap());
    for failure in failures {
        assert_failure(
            &failure,
            Status::InvalidArguments,
            &[
                refusal,
                "; bound parameter 0 \"0\" is an Arrow Null field, which binds as a STRING NULL",
            ],
        );
        // Explained once, whichever layer saw it first.
        assert_eq!(failure.message.matches("Arrow Null field").count(), 1);
    }
    requests.served(6);
}

/// An unbound statement sends no parameter mode, which BigQuery answers for a `?` with
/// "Positional parameters are not supported", as if the driver lacked them; every execute entry
/// point says the statement is missing its parameters instead.
#[test]
fn an_unbound_placeholder_error_asks_for_a_bind() {
    let refusal = "Positional parameters are not supported at [1:8]";
    let rejection = google_rejection(400, "INVALID_ARGUMENT", "invalidQuery", refusal);
    let (endpoint, requests) = capture_requests(vec![rejection; 3]);
    let mut statement = test_query_at(&endpoint, "SELECT ?");
    for execute in EXECUTE_ENTRIES {
        assert_failure(
            &execute(&mut statement).unwrap_err(),
            Status::InvalidArguments,
            &[
                refusal,
                "no parameters are bound to the statement: bind a value for each ? placeholder \
                 with AdbcStatementBind or AdbcStatementBindStream",
            ],
        );
    }
    for request in requests.served(3) {
        assert!(request.body.get("parameterMode").is_none(), "{:?}", request.body);
    }
}
