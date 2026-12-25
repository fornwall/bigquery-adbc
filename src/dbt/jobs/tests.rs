use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use adbc_core::error::{Result, Status};
use adbc_core::{CancelHandle as _, Connection as _, Statement as _};
use arrow_schema::{DataType, Field, Schema};
use serde_json::{Value as JsonValue, json};

use super::{LoadOrCopyJob, decode_message, decode_polled_job, decode_resolved_job, wait_for_submitted};
use crate::cancellation::{Operation, OperationCancelHandle};
use crate::error::{DETAIL_JOB_ERROR_REASON, DETAIL_JOB_ID};
use crate::options::BigQueryStatementOption as Key;
use crate::rest::client::RestClient;
use crate::rest::jobs::JobReference;
use crate::rest::retry::MAX_ATTEMPTS;
use crate::runtime::{SharedRuntime, new_runtime};
use crate::test_support::UNREACHABLE_ENDPOINT;
use crate::test_support::arrow::ipc_schema;
use crate::test_support::cancellation::{job_client, operation_at};
use crate::test_support::driver::{test_connection_at, unlocated_connection_at};
use crate::test_support::errors::{assert_detail, assert_failure};
use crate::test_support::http::{
    CapturedRequest, CapturedServer, capture_requests, capture_requests_gated, capture_requests_responding, error_body,
    ok,
};
use crate::test_support::options::set_option;
use crate::{BigQueryConnection, BigQueryStatement};

const WHAT: &str = "table copy";

fn requested() -> JobReference {
    JobReference::new("billing-project", Some("EU"), "job-1".to_owned())
}

/// Waits for [`requested`], whose submission was answered with `status`.
fn wait(
    runtime: &SharedRuntime,
    client: &RestClient,
    operation: &Operation,
    status: &JsonValue,
) -> Result<LoadOrCopyJob> {
    let body = json!({"jobReference": requested(), "status": status}).to_string();
    runtime.block_on(wait_for_submitted(
        client,
        operation,
        &requested(),
        body.as_bytes(),
        WHAT,
    ))
}

#[test]
fn a_job_response_must_name_the_requested_job() {
    let decode = |reference: JsonValue, requested: &JobReference| {
        let body = json!({"jobReference": reference}).to_string();
        decode_resolved_job(body.as_bytes(), requested, WHAT)
    };
    for (reference, expected) in [
        (json!(null), "no job reference"),
        (json!({"projectId": "billing-project"}), "incomplete job reference"),
        (
            json!({"projectId": "billing-project", "jobId": "other"}),
            "names job billing-project:other",
        ),
        (
            json!({"projectId": "billing-project", "jobId": "job-1", "location": ""}),
            "empty location",
        ),
        (
            json!({"projectId": "billing-project", "jobId": "job-1", "location": "US"}),
            "names location US",
        ),
    ] {
        let failure = decode(reference, &requested()).unwrap_err();
        assert_failure(&failure, Status::InvalidData, &[WHAT, expected]);
    }

    let unlocated = JobReference::new("billing-project", None, "job-1".to_owned());
    let inferred = json!({"projectId": "billing-project", "jobId": "job-1"});
    let recased = json!({"projectId": "billing-project", "jobId": "job-1", "location": "eu"});
    for (reference, requested, location) in [
        (inferred.clone(), unlocated, None),
        (inferred, requested(), Some("EU")),
        (recased, requested(), Some("eu")),
    ] {
        let (_, resolved) = decode(reference, &requested).unwrap();
        assert_eq!(resolved.location.as_deref(), location);
    }
}

#[test]
fn a_polled_job_must_report_a_known_state() {
    let polled = |status: JsonValue| {
        let body = json!({"jobReference": requested(), "status": status}).to_string();
        decode_polled_job(body.as_bytes(), &requested(), WHAT)
    };
    for state in ["PENDING", "RUNNING", "DONE"] {
        polled(json!({"state": state})).unwrap();
    }
    for (status, expected) in [(json!({"state": "MYSTERY"}), "MYSTERY"), (json!(null), "no state")] {
        let failure = polled(status).unwrap_err();
        assert_failure(&failure, Status::InvalidData, &["EU.job-1", expected]);
    }
}

#[test]
fn a_wait_outlasts_failed_polls_and_leaves_the_job_alone() {
    let unavailable = (503, error_body("backendError", "unavailable"));
    let mut responses = vec![unavailable; 2 * MAX_ATTEMPTS as usize + 1];
    responses.push(ok(json!({"jobReference": requested(), "status": {"state": "DONE"}})));
    let staged = responses.len();
    let (endpoint, server) = capture_requests(responses);
    let (runtime, mut client) = job_client(&endpoint);
    client.timing.outage = Duration::from_secs(600);
    let (cancellation, operation) = operation_at(&runtime, &endpoint);
    let running = json!({
        "state": "RUNNING",
        "errorResult": {"reason": "invalid", "message": "not terminal"},
    });

    let finished = wait(&runtime, &client, &operation, &running).unwrap();

    assert!(finished.status.is_done());
    // Delivers synchronously any cancellation still claimable, so none can be missed below.
    OperationCancelHandle(cancellation).try_cancel().unwrap();
    operation.finish();
    assert_eq!(server.stop().len(), staged, "the finished job was cancelled");
}

/// BigQuery accepted the job, and may have written its rows.
#[test]
fn a_failed_wait_says_to_check_its_job() {
    let unavailable = (503, error_body("backendError", "unavailable"));
    for (polls, status, reported) in [
        (
            vec![(403, error_body("accessDenied", "denied"))],
            Status::Unauthorized,
            "accessDenied: denied (HTTP 403); check the job before running it again (Query: ",
        ),
        // Not a cancel by the caller.
        (
            vec![(499, error_body("stopped", "gone"))],
            Status::Cancelled,
            "stopped: gone (HTTP 499); check the job before running it again (Query: ",
        ),
        (
            vec![ok(json!([]))],
            Status::InvalidData,
            "unexpected JSON structure; check the job before running it again (Query: ",
        ),
        (
            vec![unavailable; MAX_ATTEMPTS as usize],
            Status::IO,
            "the driver stopped waiting for BigQuery job billing-project:EU.job-1",
        ),
    ] {
        let mut responses = polls;
        let polled = responses.len();
        responses.push(ok(json!({})));
        let (endpoint, server) = capture_requests(responses);
        let (runtime, client) = job_client(&endpoint);
        let (cancellation, operation) = operation_at(&runtime, &endpoint);

        let running = json!({"state": "RUNNING"});
        let failure = wait(&runtime, &client, &operation, &running).unwrap_err();

        assert_failure(&failure, status, &[reported, "project=billing-project&j=bq:EU:job-1"]);
        assert_detail(&failure, DETAIL_JOB_ID, b"billing-project:EU.job-1");
        OperationCancelHandle(cancellation).try_cancel().unwrap();
        operation.finish();
        let requests = server.stop();
        assert_eq!(requests.len(), polled + 1, "the job was not cancelled");
        assert!(requests[polled].path().ends_with("/jobs/job-1/cancel?location=EU"));
    }
}

/// A cancel during a poll stops the job, so there is nothing to check.
#[test]
fn a_cancelled_wait_only_says_that() {
    let (cancel_endpoint, cancels) = capture_requests(vec![ok(json!({}))]);
    let runtime = new_runtime().unwrap();
    let (cancellation, operation) = operation_at(&runtime, &cancel_endpoint);
    let (endpoint, polls) = capture_requests_gated(vec![ok(json!({}))], move || {
        OperationCancelHandle(cancellation).try_cancel().unwrap();
        true
    });

    let running = json!({"state": "RUNNING"});
    let failure = wait(&runtime, &RestClient::for_test(&endpoint), &operation, &running).unwrap_err();

    assert_failure(&failure, Status::Cancelled, &["operation was cancelled (Query: "]);
    polls.served(1);
    cancels.served(1);
}

#[test]
fn a_completed_job_reports_its_authoritative_error_first() {
    let (runtime, client) = job_client(UNREACHABLE_ENDPOINT);
    let failure_for = |status| {
        let (_cancellation, operation) = operation_at(&runtime, UNREACHABLE_ENDPOINT);
        wait(&runtime, &client, &operation, &status).unwrap_err()
    };
    let failure = failure_for(json!({
        "state": "DONE",
        "errorResult": {"reason": "stopped", "message": "primary failure"},
        "errors": [
            {"reason": "invalidQuery", "message": "secondary failure"},
            {"reason": "stopped", "message": "primary failure", "debugInfo": "x"}
        ]
    }));
    assert_failure(
        &failure,
        Status::Cancelled,
        &[
            "stopped: primary failure; invalidQuery: secondary failure (Query: ",
            "j=bq:EU:job-1",
        ],
    );
    assert_detail(&failure, DETAIL_JOB_ERROR_REASON, b"stopped");
    assert_detail(&failure, DETAIL_JOB_ID, b"billing-project:EU.job-1");

    let missing = failure_for(json!({
        "state": "DONE", "errorResult": {"reason":"notFound", "message":"Not found: Table p:d.missing"}
    }));
    assert_failure(&missing, Status::NotFound, &["notFound:"]);
}

#[test]
fn a_completed_job_reports_the_row_count_if_known() {
    for (statistics, rows) in [
        (json!({"load": {"outputRows": "9"}}), Some(9)),
        (json!({"copy": {"copiedRows": "7"}}), Some(7)),
        (json!({"copy": {"copiedRows": "0"}}), Some(0)),
        (json!({"copy": {}}), None),
        (json!({"load": {"outputRows": "-5"}}), None),
    ] {
        let job: LoadOrCopyJob =
            decode_message(json!({"statistics": statistics}).to_string().as_bytes(), WHAT).unwrap();
        assert_eq!(job.rows(), rows);
    }
}

/// Where the mock datasets are: a single region, which a job reaches only with an explicit
/// location.
const DATASET_LOCATION: &str = "asia-northeast1";

/// The `jobReference` the driver submitted, from a JSON `jobs.insert` body or from the metadata
/// part of a multipart upload.
fn submitted_reference(request: &CapturedRequest) -> JsonValue {
    if !request.body.is_null() {
        return request.body["jobReference"].clone();
    }
    let metadata = String::from_utf8_lossy(&request.raw_body);
    let start = metadata.find(r#""jobReference":"#).unwrap() + r#""jobReference":"#.len();
    let end = start + metadata[start..].find('}').unwrap() + 1;
    serde_json::from_str(&metadata[start..end]).unwrap()
}

/// Serves `count` requests the way BigQuery answers seeds and copies: each `datasets.get` with
/// the next of `datasets`, each job submission with that job still running, and each poll with
/// it finished in the next of `outcomes`.
fn bigquery(count: usize, datasets: Vec<(u16, JsonValue)>, outcomes: Vec<JsonValue>) -> (String, CapturedServer) {
    let mut datasets = datasets.into_iter();
    let mut outcomes = outcomes.into_iter();
    let mut submitted = JsonValue::Null;
    capture_requests_responding(count, move |request| {
        if request.path().contains("/datasets/") {
            return datasets.next();
        }
        if request.line.starts_with("POST ") {
            submitted = submitted_reference(request);
            return Some(ok(json!({"jobReference": submitted, "status": {"state": "RUNNING"}})));
        }
        Some(ok(json!({
            "jobReference": submitted,
            "status": outcomes.next()?,
            "statistics": {"load": {"outputRows": "1"}, "copy": {"copiedRows": "1"}}
        })))
    })
}

fn done() -> JsonValue {
    json!({"state": "DONE"})
}

fn located(location: &str) -> (u16, JsonValue) {
    ok(json!({"location": location}))
}

/// The rows affected and the `BIGQUERY:query_id` of an option-only statement, which dbt 2.0
/// finalizes with an empty query.
fn run(mut statement: BigQueryStatement) -> Result<(i64, Option<String>)> {
    statement.set_sql_query("").unwrap();
    let result = statement.execute_partitions()?;
    let query_id = result.schema.metadata().get(crate::metadata::QUERY_ID).cloned();
    Ok((result.rows_affected, query_id))
}

/// Seeds `destination` with one row, as dbt does, on a fresh statement.
fn seed(connection: &mut BigQueryConnection, destination: &str) -> Result<(i64, Option<String>)> {
    static SEEDS: AtomicUsize = AtomicUsize::new(0);
    let name = format!(
        "bigquery-adbc-seed-{}-{}.csv",
        std::process::id(),
        SEEDS.fetch_add(1, Ordering::Relaxed)
    );
    let csv = std::env::temp_dir().join(name);
    std::fs::write(&csv, b"id\n1\n").unwrap();
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, true)]);
    let mut statement = connection.new_statement().unwrap();
    set_option(&mut statement, Key::CsvFilepath, csv.to_str().unwrap());
    set_option(&mut statement, Key::CsvSchema, ipc_schema(&schema));
    set_option(&mut statement, Key::DestinationTable, destination);
    let seeded = run(statement);
    std::fs::remove_file(csv).unwrap();
    seeded
}

/// Copies a table into `data-project.{dataset}`, as dbt does, on a fresh statement.
fn copy(connection: &mut BigQueryConnection, dataset: &str) -> Result<(i64, Option<String>)> {
    let mut statement = connection.new_statement().unwrap();
    let destination = format!("data-project.{dataset}.destination");
    set_option(&mut statement, Key::CopyTableSource, "data-project.staging.source");
    set_option(&mut statement, Key::CopyTableDestination, destination);
    run(statement)
}

/// Asserts that `submission` and `poll` address one job in `location`.
#[track_caller]
fn assert_job_in(submission: &CapturedRequest, poll: &CapturedRequest, location: &str) {
    let reference = submitted_reference(submission);
    assert_eq!(reference["location"], location, "{}", submission.line);
    assert!(poll.line.starts_with("GET "), "{}", poll.line);
    assert_eq!(
        poll.path(),
        format!(
            "/bigquery/v2/projects/{}/jobs/{}?location={location}",
            reference["projectId"].as_str().unwrap(),
            reference["jobId"].as_str().unwrap()
        )
    );
}

/// Without a configured location a job runs where its destination dataset is, found with one
/// `datasets.get` per dataset. A copy's source elsewhere fails with BigQuery's own error.
#[test]
fn an_unlocated_job_runs_where_its_destination_is() {
    let datasets = vec![located(DATASET_LOCATION), located("europe-west1")];
    let (endpoint, server) = bigquery(8, datasets, vec![done(); 3]);
    let mut connection = unlocated_connection_at(&endpoint);

    assert_eq!(seed(&mut connection, "data_set.first").unwrap().0, 1);
    assert_eq!(seed(&mut connection, "data_set.second").unwrap().0, 1);
    assert_eq!(copy(&mut connection, "reporting").unwrap().0, 1);

    let captured = server.served(8);
    let lookup = |dataset| format!("GET /bigquery/v2/projects/{dataset}?fields=location HTTP/1.1");
    assert_eq!(captured[0].line, lookup("fixture-project/datasets/data_set"));
    assert_job_in(&captured[1], &captured[2], DATASET_LOCATION);
    assert_job_in(&captured[3], &captured[4], DATASET_LOCATION);
    assert_eq!(captured[5].line, lookup("data-project/datasets/reporting"));
    assert_job_in(&captured[6], &captured[7], "europe-west1");
}

/// An upload that was refused, or whose fate is unknown, is resent whole from a fresh read of the
/// file. The job ID stays, so that BigQuery cannot load the seed twice, and is reported as a query
/// result reports its job's, for dbt to record. A configured location needs no lookup.
#[test]
fn a_failed_seed_upload_is_resent_from_its_start() {
    for first in [
        Some((429, error_body("rateLimitExceeded", "slow down"))),
        Some((503, error_body("backendError", "unavailable"))),
        // The connection is closed without an answer.
        None,
    ] {
        let mut first = Some(first);
        let mut submitted = JsonValue::Null;
        let (endpoint, server) = capture_requests_responding(3, move |request| {
            if request.line.starts_with("GET ") {
                return Some(ok(json!({"jobReference": submitted, "status": done()})));
            }
            if let Some(answer) = first.take() {
                return answer;
            }
            submitted = submitted_reference(request);
            Some(ok(json!({"jobReference": submitted, "status": {"state": "RUNNING"}})))
        });
        let mut connection = test_connection_at(&endpoint);
        let (_, reported) = seed(&mut connection, "data_set.seed").unwrap();

        let captured = server.served(3);
        for upload in &captured[..2] {
            assert!(upload.path().starts_with("/upload/bigquery/"), "{}", upload.line);
            let body = String::from_utf8_lossy(&upload.raw_body);
            assert!(body.contains("\r\n\r\nid\n1\n\r\n--"), "{body}");
        }
        let job = submitted_reference(&captured[0]);
        assert_eq!(job, submitted_reference(&captured[1]));
        assert_eq!(reported.as_deref(), job["jobId"].as_str());
        assert_job_in(&captured[1], &captured[2], "EU");
    }
}

/// A failed lookup is reported as the dataset's failure, with its status, and submits nothing.
#[test]
fn a_failed_location_lookup_submits_no_job() {
    let (endpoint, server) = bigquery(
        1,
        vec![(404, error_body("notFound", "Not found: Dataset data-project:missing"))],
        Vec::new(),
    );
    let mut connection = unlocated_connection_at(&endpoint);

    let failure = copy(&mut connection, "missing").unwrap_err();
    assert_failure(
        &failure,
        Status::NotFound,
        &["data-project.missing", "notFound:", "bigquery.location"],
    );
    server.served(1);
}

/// A dataset dropped and recreated in another location makes a cached location wrong. The job
/// that fails in it is not resubmitted, but the next job looks the location up again.
#[test]
fn a_failed_job_forgets_the_location_it_ran_in() {
    let (endpoint, server) = bigquery(
        6,
        vec![located("US"), located("EU")],
        vec![
            json!({"state": "DONE", "errorResult": {"reason": "notFound", "message": "not in US"}}),
            done(),
        ],
    );
    let mut connection = unlocated_connection_at(&endpoint);
    assert_eq!(copy(&mut connection, "reporting").unwrap_err().status, Status::NotFound);
    assert_eq!(copy(&mut connection, "reporting").unwrap().0, 1);

    let captured = server.join().unwrap();
    for (first, location) in [(0, "US"), (3, "EU")] {
        assert_eq!(
            captured[first].path(),
            "/bigquery/v2/projects/data-project/datasets/reporting?fields=location"
        );
        assert_job_in(&captured[first + 1], &captured[first + 2], location);
    }
}
