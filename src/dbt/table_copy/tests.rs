use adbc_core::Statement as _;
use adbc_core::error::Status;
use serde_json::{Value as JsonValue, json};

use crate::BigQueryStatement;
use crate::options::BigQueryStatementOption as Key;
use crate::test_support::driver::{execute_option_only, test_statement_at};
use crate::test_support::http::{capture_requests_responding, ok};
use crate::test_support::options::{option_string, set_option, set_option_error};

fn set_tables(statement: &mut BigQueryStatement, source: &str, destination: &str) {
    set_option(statement, Key::CopyTableSource, source);
    set_option(statement, Key::CopyTableDestination, destination);
}

/// The copy has its own write disposition, since the query's belongs to the SQL path, and takes the
/// statement's create disposition and labels.
#[test]
fn a_partition_copy_submits_one_job_and_reports_its_rows() {
    let (endpoint, captured) = capture_requests_responding(1, |request| {
        Some(ok(json!({
            "jobReference": request.body["jobReference"],
            "status": {"state": "DONE"},
            "statistics": {"copy": {"copiedRows": "5"}}
        })))
    });
    let mut statement = test_statement_at(&endpoint);
    set_tables(
        &mut statement,
        "data-project.analytics.tmp_model$20240101",
        "data-project.analytics.model$20240101",
    );
    for (option, value) in [
        (Key::Labels, r#"{"dbt_invocation_id":"abc"}"#),
        (Key::CreateDisposition, "CREATE_NEVER"),
        (Key::WriteDisposition, "WRITE_APPEND"),
        (Key::CopyTableWriteDisposition, "WRITE_TRUNCATE"),
    ] {
        set_option(&mut statement, option, value);
    }
    statement.set_sql_query("").unwrap();

    let (rows, job) = execute_option_only(&mut statement);
    assert_eq!(rows, 5);
    let request = &captured.served(1)[0];
    assert_eq!(job.as_deref(), request.body["jobReference"]["jobId"].as_str());
    assert_eq!(request.body["jobReference"]["location"], "EU");
    assert!(
        request
            .line
            .starts_with("POST /bigquery/v2/projects/fixture-project/jobs"),
        "{}",
        request.line
    );
    let table = |table_id| json!({"projectId": "data-project", "datasetId": "analytics", "tableId": table_id});
    assert_eq!(
        request.body["configuration"],
        json!({
            "copy": {
                "sourceTables": [table("tmp_model$20240101")],
                "destinationTable": table("model$20240101"),
                "createDisposition": "CREATE_NEVER",
                "writeDisposition": "WRITE_TRUNCATE",
            },
            "labels": {"dbt_invocation_id": "abc"},
        })
    );
}

/// dbt joins the sources of a `copy` model with commas. They share one job, and so are copied together
/// or not at all.
#[test]
fn several_sources_are_copied_by_one_job() {
    let (endpoint, captured) = capture_requests_responding(1, |request| {
        Some(ok(
            json!({"jobReference": request.body["jobReference"], "status": {"state": "DONE"}}),
        ))
    });
    let mut statement = test_statement_at(&endpoint);
    set_tables(&mut statement, "example.com:p.raw.a,raw.b$20240101", "analytics.all");
    statement.execute_update().unwrap();

    let copy = &captured.served(1)[0].body["configuration"]["copy"];
    let table = |project: &str, table_id: &str| json!({"projectId": project, "datasetId": "raw", "tableId": table_id});
    assert_eq!(
        copy["sourceTables"],
        json!([table("example.com:p", "a"), table("fixture-project", "b$20240101")])
    );

    // A gap in the list is refused when it is set, and leaves the previous sources.
    for gap in ["raw.a,", ",raw.a", "raw.a,,raw.b", ","] {
        let error = set_option_error(&mut statement, Key::CopyTableSource, gap);
        assert_eq!(error.status, Status::InvalidArguments, "{gap}");
    }
    assert_eq!(
        option_string(&statement, Key::CopyTableSource),
        "example.com:p.raw.a,fixture-project.raw.b$20240101"
    );
}

/// `jobs.insert` may answer without the reference it accepted; the driver then fetches the job it
/// named itself, which this server only knows from that POST.
#[test]
fn an_answer_without_a_job_is_not_submitted_again() {
    let mut submitted = JsonValue::Null;
    let (endpoint, server) = capture_requests_responding(2, move |request| {
        if submitted.is_null() {
            submitted = request.body["jobReference"].clone();
            return Some(ok(json!({"status": {"state": "DONE"}})));
        }
        Some(ok(json!({
            "jobReference": submitted,
            "status": {"state": "DONE"},
            "statistics": {"copy": {"copiedRows": "5"}}
        })))
    });
    let mut statement = test_statement_at(&endpoint);
    set_tables(&mut statement, "analytics.source", "analytics.destination");

    assert_eq!(statement.execute_update().unwrap(), Some(5));
    let captured = server.served(2);
    assert!(captured[0].line.starts_with("POST "), "{}", captured[0].line);
    assert!(captured[1].line.starts_with("GET "), "{}", captured[1].line);
    let job_id = captured[0].body["jobReference"]["jobId"].as_str().unwrap();
    assert!(captured[1].path().contains(job_id), "{}", captured[1].line);
    // Without a disposition the copy replaces nothing.
    let copy = &captured[0].body["configuration"]["copy"];
    assert_eq!(copy["writeDisposition"], "WRITE_EMPTY");
}
