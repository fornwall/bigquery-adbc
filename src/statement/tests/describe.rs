//! Describing a statement without running it: dry runs, `ExecuteSchema` and the parameter schema.

use super::*;

/// A dry run executes nothing, so it types bound parameters from their schema and leaves the
/// binding for the execution it validates, as an ingest dry run keeps its data.
#[test]
fn a_dry_run_keeps_the_binding() {
    for update in [false, true] {
        let (endpoint, requests) = capture_requests(vec![
            dry_run_answer(json!({"statementType": "SELECT", "schema": integer_schema("answer")})),
            select_answer(&["7"]),
        ]);
        let mut statement = test_query_at(&endpoint, "SELECT ? AS answer");
        statement.bind(int64_column("value", vec![7])).unwrap();

        set_option(&mut statement, BqOption::DryRun, "true");
        if update {
            assert_eq!(statement.execute_update().unwrap(), None);
        } else {
            let (reader, affected) = statement.execute_with_rows_affected().unwrap();
            assert_eq!(affected, -1);
            assert_eq!(reader.schema().field(0).name(), "answer");
        }

        set_option(&mut statement, BqOption::DryRun, "false");
        if update {
            statement.execute_update().unwrap();
        } else {
            assert_eq!(row_count(statement.execute().unwrap()), 1);
        }

        let requests = requests.served(2);
        let typed = &requests[0].body["configuration"]["query"]["queryParameters"][0];
        assert_eq!(requests[0].body["configuration"]["dryRun"], true);
        assert_eq!(typed["parameterType"]["type"], "INT64");
        assert_eq!(requests[1].body["queryParameters"][0]["parameterValue"]["value"], "7");
    }
}

/// A dry run creates no job, and partitions are job references, so the combination is rejected
/// instead of reporting success with zero partitions. Nothing is read, so a binding stays.
#[test]
fn a_dry_run_has_no_partitions() {
    for values in [None, Some(Vec::new()), Some(vec![42])] {
        let mut statement = test_statement();
        statement.set_sql_query("SELECT ? AS value").unwrap();
        let bound = values.is_some();
        if let Some(values) = values {
            statement.bind(int64_column("value", values)).unwrap();
        }
        set_option(&mut statement, BqOption::DryRun, "true");

        let failure = statement.execute_partitions().unwrap_err();
        assert_failure(&failure, Status::InvalidState, &["bigquery.query.dry_run"]);
        assert_eq!(statement.parameters.schema().is_some(), bound);
    }
}

#[test]
fn a_dry_run_may_have_no_result_columns() {
    for statement_type in ["DROP_TABLE", "DELETE", "SCRIPT"] {
        let (endpoint, requests) = capture_requests(vec![dry_run_answer(json!({"statementType": statement_type})); 2]);
        let mut statement = test_query_at(&endpoint, "DROP TABLE IF EXISTS dataset.table");
        assert!(statement.execute_schema().unwrap().fields().is_empty());

        set_option(&mut statement, BqOption::DryRun, "true");
        let (mut reader, affected) = statement.execute_with_rows_affected().unwrap();
        assert!(reader.schema().fields().is_empty());
        assert!(reader.next().is_none());
        assert_eq!(affected, -1);
        for request in requests.join().unwrap() {
            assert_eq!(request.body["configuration"]["dryRun"], true);
        }
    }
}

#[test]
fn describing_a_select_requires_its_schema() {
    for query in [json!({"statementType": "SELECT"}), serde_json::Value::Null] {
        let (endpoint, requests) = capture_requests(vec![dry_run_answer(query)]);
        let mut statement = test_query_at(&endpoint, "SELECT 1");
        let failure = statement.execute_schema().unwrap_err();
        assert_failure(&failure, Status::InvalidData, &["without a result schema"]);
        requests.join().unwrap();
    }
}

/// Describing a statement needs no values, so one that was never bound, or whose binding an earlier
/// execute consumed, is still describable. Its placeholders reach the dry run undeclared under the
/// statement's parameter mode, which BigQuery types; without the mode it refuses `?`.
#[test]
fn an_unbound_statement_can_be_described() {
    let described = dry_run_answer(json!({
        "statementType": "SELECT", "schema": integer_schema("answer")
    }));
    let (endpoint, requests) = capture_requests(vec![described.clone(), completed_job("job", json!({})), described]);
    let mut statement = test_query_at(&endpoint, "SELECT ? AS answer");
    assert_eq!(statement.execute_schema().unwrap().field(0).name(), "answer");
    statement.bind(int64_column("value", vec![7])).unwrap();
    statement.execute_update().unwrap();
    assert_eq!(statement.execute_schema().unwrap().field(0).name(), "answer");

    let requests = requests.served(3);
    for request in [&requests[0], &requests[2]] {
        let query = &request.body["configuration"]["query"];
        assert_eq!(request.body["configuration"]["dryRun"], true);
        assert_eq!(query["parameterMode"], json!("POSITIONAL"));
        assert!(query["queryParameters"].as_array().is_none_or(Vec::is_empty), "{query}");
    }
}

#[test]
fn parameterless_queries_have_an_empty_parameter_schema() {
    let (endpoint, requests) = capture_requests(vec![dry_run_answer(json!({"statementType": "SELECT"}))]);
    let mut statement = test_query_at(&endpoint, "SELECT 1");
    statement.prepare().unwrap();
    for _ in 0..2 {
        let schema = statement.get_parameter_schema().unwrap();
        assert!(schema.fields().is_empty());
    }
    requests.served(1);
}

#[test]
fn a_parameter_schema_requires_query_statistics() {
    let (endpoint, requests) = capture_requests(vec![ok(json!({
        "statistics": {}, "status": {"state": "DONE"}
    }))]);
    let statement = test_query_at(&endpoint, "SELECT 1");
    let failure = statement.get_parameter_schema().unwrap_err();
    assert_failure(&failure, Status::InvalidData, &["without query statistics"]);
    requests.join().unwrap();
}

/// The parameter schema costs one dry run per configuration, not one per call: a driver manager
/// that asks before every execute would otherwise double the latency of every query.
#[test]
fn the_parameter_schema_is_cached_until_a_change() {
    let (endpoint, requests) = capture_requests(vec![
        dry_run_answer(json!({"undeclaredQueryParameters": [
            {"name": "answer", "parameterType": {"type": "INT64"}}
        ]}));
        3
    ]);
    let mut statement = test_query_at(&endpoint, "SELECT @answer AS answer");

    let schema = statement.get_parameter_schema().unwrap();
    assert_eq!(schema.fields().len(), 1);
    assert_eq!(schema.field(0).name(), "answer");
    assert_eq!(statement.get_parameter_schema().unwrap(), schema);
    assert_eq!(statement.get_parameter_schema().unwrap(), schema);

    // A new query, and any option that could reach the dry run, drop the memo.
    statement.set_sql_query("SELECT @other AS answer").unwrap();
    statement.get_parameter_schema().unwrap();
    set_option(&mut statement, BqOption::ParameterMode, ParameterMode::Named.as_str());
    statement.get_parameter_schema().unwrap();

    requests.served(3);
}

#[test]
fn the_cached_parameter_schema_is_per_session() {
    let inferred = |data_type| {
        dry_run_answer(json!({"undeclaredQueryParameters": [
            {"name": "value", "parameterType": {"type": data_type}}
        ]}))
    };
    let (endpoint, requests) = capture_requests(vec![inferred("INT64"), inferred("STRING"), inferred("INT64")]);
    let statement = test_query_at(&endpoint, "SELECT value FROM temporary_table WHERE value = @value");
    let outside = statement.get_parameter_schema().unwrap();

    statement.transaction.disable_autocommit().unwrap();
    start_transaction(&statement, "parameter-session");
    let inside = statement.get_parameter_schema().unwrap();
    assert_ne!(inside, outside);
    assert_eq!(statement.get_parameter_schema().unwrap(), inside);

    let crate::transaction::FinishTransaction::Active(_, finish) = statement
        .transaction
        .begin_finish(crate::transaction::FinishAction::EnableAutocommit)
        .unwrap()
    else {
        panic!("expected an active transaction")
    };
    finish.autocommit().unwrap();
    assert_eq!(statement.get_parameter_schema().unwrap(), outside);

    statement.transaction.disable_autocommit().unwrap();
    statement.transaction.release();
    assert_eq!(
        statement.get_parameter_schema().unwrap_err().status,
        Status::InvalidState
    );

    let requests = requests.served(3);
    let expected = [json!(null), in_session("parameter-session"), json!(null)];
    for (request, expected) in requests.iter().zip(&expected) {
        assert_eq!(request.connection_properties(), expected);
    }
}

#[test]
fn a_cached_schema_keeps_the_session_refusal() {
    let (endpoint, requests) = capture_requests(vec![dry_run_answer(json!({}))]);
    let mut statement = test_query_at(&endpoint, "SELECT 1");
    set_option(&mut statement, BqOption::CreateSession, true);
    statement.get_parameter_schema().unwrap();
    statement.transaction.disable_autocommit().unwrap();
    let failure = statement.get_parameter_schema().unwrap_err();
    assert_failure(&failure, Status::InvalidState, &["create_session"]);
    requests.served(1);
}

/// adbc.h lets only ExecuteQuery, ExecuteSchema and Prepare invalidate prior result sets
/// (adbc.h:2003/2024/2045), so the parameter-schema dry run must not cancel the lazy reader of a
/// parameterized execute, which runs the remaining parameter sets as it is drained.
#[test]
fn the_parameter_schema_does_not_end_a_drain() {
    let mut result = select_answer(&["7"]);
    result.1["totalBytesProcessed"] = json!("7");
    let (endpoint, requests) = capture_requests(vec![
        result.clone(),
        ok(json!({
            "statistics": {"query": {"statementType": "SELECT"}},
            "status": {
                "state": "DONE",
                "errorResult": {"reason": "backendError", "message": "retry"}
            }
        })),
        dry_run_answer(json!({
            "undeclaredQueryParameters": [{"name": "", "parameterType": {"type": "INT64"}}],
            "totalBytesProcessed": "999"
        })),
        result,
    ]);
    let mut statement = test_query_at(&endpoint, "SELECT ? AS answer");
    statement.bind(int64_column("value", vec![1, 2])).unwrap();

    let mut reader = statement.execute().unwrap();
    assert_eq!(reader.next().unwrap().unwrap().num_rows(), 1);

    assert_eq!(statement.get_parameter_schema().unwrap().fields().len(), 1);
    assert_progress(&statement, 7.0);

    // The second parameter set still runs, and the stream still ends of its own accord.
    assert_eq!(
        reader
            .next()
            .expect("the second parameter set still runs")
            .unwrap()
            .num_rows(),
        1
    );
    assert!(reader.next().is_none());
    requests.served(4);
}
