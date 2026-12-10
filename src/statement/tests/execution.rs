//! Running a query: what its job is asked for, where its rows are read from, and what cancels it.

use super::*;
use crate::test_support::driver::unlocated_connection_at;
use crate::test_support::http::error_body;

/// Serves `count` requests of destination-table query jobs: each `jobs.insert` is answered done,
/// and each results poll with `results`.
fn capture_destination_jobs(count: usize, results: serde_json::Value) -> (String, CapturedServer) {
    let mut job_reference = serde_json::Value::Null;
    capture_requests_responding(count, move |request| {
        if request.body.get("jobReference").is_some() {
            job_reference = request.body["jobReference"].clone();
            return Some(ok(json!({
                "jobReference": job_reference,
                "statistics": {"query": {"statementType": "SELECT"}},
                "status": {"state": "DONE"}
            })));
        }
        let mut answer = results.clone();
        answer["jobComplete"] = json!(true);
        answer["jobReference"] = job_reference.clone();
        Some(ok(answer))
    })
}

#[test]
fn both_job_routes_send_the_reservation() {
    for dry_run in [false, true] {
        let response = if dry_run {
            dry_run_answer(json!({"statementType": "DELETE"}))
        } else {
            completed_job("job", json!({}))
        };
        let (endpoint, requests) = capture_requests(vec![response; 4]);
        let mut statement = test_query_at(&endpoint, "DELETE FROM dataset.table WHERE false");
        set_option(&mut statement, BqOption::DryRun, dry_run);
        // Exercise the default as well as clearing on the same reusable statement.
        statement.execute_update().unwrap();
        let reservation = "projects/billing-project/locations/EU/reservations/analytics";
        for value in [reservation, "none", ""] {
            set_option(&mut statement, BqOption::Reservation, value);
            statement.execute_update().unwrap();
        }
        let requests = requests.served(4);
        let expected = [None, Some(reservation), Some("none"), None];
        for (request, expected) in requests.iter().zip(expected) {
            let (path, configuration) = if dry_run {
                assert!(request.body.get("reservation").is_none());
                ("/jobs", &request.body["configuration"])
            } else {
                ("/queries", &request.body)
            };
            assert!(request.path().ends_with(path));
            assert!(configuration["query"].get("reservation").is_none());
            assert_eq!(
                configuration.get("reservation").and_then(serde_json::Value::as_str),
                expected
            );
        }
    }
}

/// A destination-table query returns no rows, so it requests none and every bound row runs
/// before execute returns: callers need not drain an empty stream. `totalRows` counts the whole
/// destination table (observed, not documented), so the rows the query wrote are unknown.
#[test]
fn a_destination_query_returns_no_rows() {
    let (endpoint, requests) = capture_destination_jobs(
        8,
        json!({
            "schema": integer_schema("value"),
            "rows": [{"f": [{"v": "7"}]}],
            "pageToken": "must-not-be-fetched",
            "totalRows": "6"
        }),
    );
    let mut statement = test_statement_at(&endpoint);
    set_option(
        &mut statement,
        BqOption::DestinationTable,
        "fixture-project.data.result",
    );
    set_option(
        &mut statement,
        BqOption::WriteDisposition,
        WriteDisposition::WriteAppend,
    );
    statement.set_sql_query("SELECT 7 AS value").unwrap();
    let (mut reader, affected) = statement.execute_with_rows_affected().unwrap();
    assert!(reader.next().is_none());
    assert_eq!(affected, -1);

    statement.set_sql_query("SELECT ? AS value").unwrap();
    statement.bind(int64_column("value", vec![1, 2, 3])).unwrap();
    let (reader, affected) = statement.execute_with_rows_affected().unwrap();
    assert_eq!(affected, -1);
    // The mock has served every request while the reader is still undrained.
    let requests = requests.join().unwrap();
    drop(reader);

    assert_eq!(requests.len(), 8);
    let values = [None, Some("1"), Some("2"), Some("3")];
    for ([submitted, results], value) in requests.as_chunks::<2>().0.iter().zip(values) {
        let query = &submitted.body["configuration"]["query"];
        assert_eq!(query["destinationTable"]["tableId"], "result");
        assert_eq!(query["writeDisposition"], "WRITE_APPEND");
        let parameter = &query["queryParameters"][0]["parameterValue"]["value"];
        assert_eq!(parameter.as_str(), value);
        assert!(results.path().contains("maxResults=0"));
    }
}

/// dbt 2.0 sends a profile's `priority: batch` on every statement, and a profile need not
/// set `location`. The job runs where BigQuery infers, and its rows are read from there.
#[test]
fn an_unlocated_batch_job_is_read_where_it_ran() {
    let mut job_reference = serde_json::Value::Null;
    let (endpoint, requests) = capture_requests_responding(2, move |request| {
        if job_reference.is_null() {
            job_reference = request.body["jobReference"].clone();
            job_reference["location"] = json!("europe-west2");
            return Some(ok(json!({
                "jobReference": job_reference, "status": {"state": "PENDING"}
            })));
        }
        Some(ok(json!({
            "jobComplete": true,
            "jobReference": job_reference,
            "schema": integer_schema("value"),
            "rows": [{"f": [{"v": "7"}]}],
            "totalRows": "1"
        })))
    });
    let mut statement = unlocated_connection_at(&endpoint).new_statement().unwrap();
    set_option(&mut statement, "adbc.bigquery.sql.query.priority", QueryPriority::Batch);
    statement.set_sql_query("SELECT 7 AS value").unwrap();

    assert_eq!(row_count(statement.execute().unwrap()), 1);

    let requests = requests.served(2);
    let submitted = &requests[0].body;
    assert!(submitted["jobReference"].get("location").is_none(), "{submitted}");
    assert_eq!(submitted["configuration"]["query"]["priority"], "BATCH");
    assert!(
        requests[1].path().ends_with("&location=europe-west2"),
        "{}",
        requests[1].path()
    );
}

#[test]
fn a_failed_poll_cancels_the_running_job() {
    let (endpoint, requests) = capture_requests(vec![
        running_job("running-job"),
        (403, error_body("accessDenied", "poll denied")),
        (403, error_body("accessDenied", "lookup denied")),
        ok(json!({})),
    ]);
    let mut statement = test_query_at(&endpoint, "DELETE FROM dataset.table WHERE true");

    let failure = statement.execute_update().unwrap_err();
    assert_failure(&failure, Status::Unauthorized, &["poll denied"]);
    let requests = requests.served(4);
    assert_eq!(
        requests[3].path(),
        "/bigquery/v2/projects/fixture-project/jobs/running-job/cancel?location=EU"
    );
}

#[test]
fn a_finished_job_is_not_cancelled() {
    for complete_on_submit in [true, false] {
        let mut responses = vec![completed_job("completed-job", json!({}))];
        if !complete_on_submit {
            responses.insert(0, running_job("completed-job"));
        }
        let (endpoint, requests) = capture_requests(responses);
        let mut statement = test_query_at(&endpoint, "DELETE FROM dataset.table WHERE true");
        let reader = statement.execute().unwrap();
        let requests = requests.join().unwrap();

        // The server has closed. A cancel targeting the finished job would fail here.
        statement.get_cancel_handle().try_cancel().unwrap();
        drop(reader);
        assert_eq!(requests.len(), if complete_on_submit { 1 } else { 2 });
    }
}

/// A cancel landing while a result is still being fetched has to report itself.
///
/// The job is complete, so nothing is cancelled remotely, but draining still fetches further
/// `jobs.getQueryResults` pages. Ending the stream quietly would pass a partial result off as a
/// whole one.
#[test]
fn a_cancelled_drain_reports_the_cancellation() {
    let (release, released) = std::sync::mpsc::channel::<()>();
    // Wait until the server receives the page request before cancelling. A connection alone
    // is insufficient: reqwest can be cancelled between connecting and writing the request.
    let (reached, reached_by_the_server) = std::sync::mpsc::channel::<()>();
    let mut page = 0_usize;
    let (endpoint, requests) = capture_requests_responding(2, move |_request| {
        page += 1;
        if page == 1 {
            return Some(completed_job(
                "paged-job",
                json!({
                    "schema": integer_schema("value"),
                    "rows": [{"f": [{"v": "1"}]}],
                    "pageToken": "second-page",
                    // Complete statistics, so the driver needs no best-effort `jobs.get` and the
                    // held request below is the result page itself.
                    "statementType": "SELECT",
                    "totalBytesBilled": "0",
                    "totalSlotMs": "0"
                }),
            ));
        }
        // The next result page has reached the server and is held until the test has cancelled,
        // so the drain is provably still in flight when the cancellation lands, and is then
        // dropped unanswered.
        reached.send(()).ok();
        released.recv().ok();
        None
    });
    let mut statement = test_query_at(&endpoint, "SELECT value FROM dataset.table");
    set_option(&mut statement, BqOption::UseStorageApiDisabledClient, "true");
    let mut reader = statement.execute().unwrap();
    assert_eq!(reader.next().unwrap().unwrap().num_rows(), 1);

    // The prefetched second page is now on the wire and held, so the cancel below cannot race
    // the connect.
    reached_by_the_server
        .recv()
        .expect("the prefetched second page request reached the server");
    statement.get_cancel_handle().try_cancel().unwrap();
    release.send(()).ok();

    let failure = reader
        .next()
        .expect("a cancelled drain reports the cancellation instead of ending")
        .unwrap_err();
    assert!(failure.to_string().contains("cancelled"), "{failure}");
    drop(reader);
    requests.served(2);
}

/// adbc.h: `AdbcStatementPrepare` "invalidates any prior result sets", exactly as executing one
/// does, so it supersedes whatever is still running on the statement. A statement with no query
/// is refused first: nothing was prepared, so nothing is invalidated.
#[test]
fn prepare_cancels_the_running_operation() {
    let mut statement = test_statement();
    let earlier = statement.cancellation.begin();
    assert_eq!(statement.prepare().unwrap_err().status, Status::InvalidState);
    earlier.check().unwrap();

    statement.set_sql_query("SELECT 1").unwrap();
    statement.prepare().unwrap();
    assert_eq!(earlier.check().unwrap_err().status, Status::Cancelled);
}

#[test]
fn execute_schema_cancels_unread_parameter_rows() {
    let (endpoint, requests) = capture_requests(vec![select_answer(&["1"])]);
    let mut statement = test_query_at(&endpoint, "SELECT ? AS answer");
    statement.bind(int64_column("value", vec![1, 2])).unwrap();
    let mut reader = statement.execute().unwrap();

    set_option(
        &mut statement,
        BqOption::GetDatasetLocation,
        r#"{"project":"data-project","dataset":"analytics"}"#,
    );
    assert_eq!(statement.execute_schema().unwrap().field(0).name(), "location");

    let ArrowError::ExternalError(source) = reader.next().unwrap().unwrap_err() else {
        panic!("the invalidated reader must report cancellation");
    };
    assert_eq!(source.downcast_ref::<Error>().unwrap().status, Status::Cancelled);
    assert!(reader.next().is_none());
    requests.served(1);
}

#[test]
fn a_refused_execute_schema_cancels_nothing() {
    let mut statement = test_statement();
    set_option(&mut statement, OptionStatement::TargetTable, "events");
    let earlier = statement.cancellation.begin();
    assert_eq!(statement.execute_schema().unwrap_err().status, Status::InvalidState);
    earlier.check().unwrap();
}
