use std::sync::{Arc, Barrier};
use std::thread;

use adbc_core::error::Status;
use adbc_core::{Connection as _, Statement as _};
use serde_json::{Value as JsonValue, json};

use super::{BATCH, CLUSTER_JOB, batch_resource, cancel_url, finished};
use crate::BigQueryStatement;
use crate::options::{BigQueryDatabaseOption, BigQueryStatementOption as Key};
use crate::statement::OptionOnlyOperation::{self, DataprocBatch, DataprocJob};
use crate::test_support::driver::{execute_option_only, test_connection_with};
use crate::test_support::errors::{assert_failure, assert_message_omits};
use crate::test_support::http::{capture_requests, capture_requests_gated, error_body, ok};
use crate::test_support::options::set_option;

/// A batch document as dbt writes one. Its quotes decide string or number, and Dataproc takes
/// either spelling of a field name.
const BATCH_YML: &str = r#"
runtime_config:
  version: "1.1"
  properties:
    spark.executor.instances: "2"
pysparkBatch:
  mainPythonFileUri: "gs://dbt-python/analytics/model.py"
  jarFileUris: []
labels:
  attempts: 3
"#;

const PARENT: &str = "projects/exec-project/locations/us-central1";
const OPERATION: &str = "projects/exec-project/locations/us-central1/operations/op-1";
const JOB_OPERATION: &str = "projects/exec-project/regions/us-central1/operations/op-2";

/// A statement submitting a python model as dbt does, the `SELECT 1` placeholder included, to a
/// Dataproc host at `endpoint`. The wait is unbounded unless `pooling_timeout` is set.
fn submit(endpoint: &str, submission: OptionOnlyOperation, pooling_timeout: &str) -> BigQueryStatement {
    let host = (BigQueryDatabaseOption::DataprocEndpoint.into(), endpoint.into());
    let mut statement = test_connection_with(endpoint, [host]).new_statement().unwrap();
    let options: &[(Key, &str)] = match submission {
        DataprocBatch => &[(Key::CreateBatchParent, PARENT), (Key::CreateBatchBatchYml, BATCH_YML)],
        _ => &[
            (Key::DataprocProject, "exec-project"),
            (Key::DataprocSubmitJobClusterName, "dbt-cluster"),
            (Key::DataprocSubmitJobGcsPath, "gs://dbt-python/analytics/model.py"),
        ],
    };
    set_option(&mut statement, Key::DataprocComputeRegion, "us-central1");
    set_option(&mut statement, Key::DataprocPoolingTimeout, pooling_timeout);
    for &(option, value) in options {
        set_option(&mut statement, option, value);
    }
    statement.set_sql_query("SELECT 1").unwrap();
    statement
}

fn running(name: &str) -> (u16, JsonValue) {
    ok(json!({"name": name, "metadata": {"jobId": "job-7"}, "done": false}))
}

/// A batch operation's metadata names no job.
fn running_batch() -> (u16, JsonValue) {
    ok(json!({"name": OPERATION, "metadata": {}, "done": false}))
}

fn succeeded_batch() -> (u16, JsonValue) {
    let batch = json!({"name": format!("{PARENT}/batches/batch-42"), "state": "SUCCEEDED"});
    ok(json!({"name": OPERATION, "done": true, "response": batch}))
}

#[test]
fn a_serverless_model_creates_one_batch_and_waits_for_it() {
    let (endpoint, captured) = capture_requests(vec![running_batch(), succeeded_batch()]);
    let mut statement = submit(&endpoint, DataprocBatch, "86400");
    // Escaped, so that it cannot set the request ID.
    set_option(&mut statement, Key::CreateBatchBatchId, "batch-42&requestId=x");

    assert_eq!(
        execute_option_only(&mut statement),
        (-1, Some(format!("{PARENT}/batches/batch-42")))
    );

    let requests = captured.served(2);
    let create = format!("POST /v1/{PARENT}/batches?batchId=batch-42%26requestId%3Dx&requestId=adbc_");
    assert!(requests[0].line.starts_with(&create), "{}", requests[0].line);
    assert_eq!(
        requests[0].body,
        json!({
            "runtime_config": {"version": "1.1", "properties": {"spark.executor.instances": "2"}},
            "pysparkBatch": {"mainPythonFileUri": "gs://dbt-python/analytics/model.py", "jarFileUris": []},
            "labels": {"attempts": 3},
        })
    );
    assert_eq!(requests[1].line, format!("GET /v1/{OPERATION} HTTP/1.1"));
}

/// The project and region stay in the path they are bound to.
#[test]
fn a_cluster_model_runs_one_pyspark_job() {
    let done = json!({"name": JOB_OPERATION, "done": true, "response": {"status": {"state": "DONE"}}});
    let (endpoint, captured) = capture_requests(vec![running(JOB_OPERATION), ok(done)]);

    let mut statement = submit(&endpoint, DataprocJob, "86400");
    let result = statement.execute_partitions().unwrap();
    assert!(result.partitions.is_empty());
    assert_eq!(result.rows_affected, -1);
    assert_eq!(result.schema.metadata()[crate::metadata::QUERY_ID], "job-7");

    let requests = captured.served(2);
    assert_eq!(
        requests[0].line,
        "POST /v1/projects/exec-project/regions/us-central1/jobs:submitAsOperation HTTP/1.1"
    );
    let request_id = requests[0].body["requestId"].as_str().unwrap();
    assert!(request_id.starts_with("adbc_"), "{request_id}");
    assert_eq!(
        requests[0].body,
        json!({
            "job": {
                "placement": {"clusterName": "dbt-cluster"},
                "pysparkJob": {"mainPythonFileUri": "gs://dbt-python/analytics/model.py"},
            },
            "requestId": request_id,
        })
    );
    assert_eq!(requests[1].line, format!("GET /v1/{JOB_OPERATION} HTTP/1.1"));
}

#[test]
fn a_malformed_batch_document_is_not_echoed() {
    const SECRET: &str = "create-batch-secret-sentinel";
    for document in [
        format!("{{{SECRET}"),
        format!("a:\n\t- {SECRET}\n"),
        format!("a: {SECRET}\n---\nb: 1\n"),
        SECRET.to_owned(),
        format!("- {SECRET}\n"),
    ] {
        let failure = batch_resource(&document).unwrap_err();
        assert_failure(&failure, Status::InvalidArguments, &[Key::CreateBatchBatchYml.as_str()]);
        assert_message_omits(&failure, &[SECRET]);
    }
}

/// The operation completing does not say how the batch or job ended, and only one state is a
/// success. An operation's own error keeps the status the service gave it.
#[test]
fn only_the_success_state_succeeds() {
    let batch = |state| json!({"response": {"state": state, "stateMessage": "driver exited"}});
    let job = |state| json!({"response": {"status": {"state": state, "details": "driver exited"}}});
    finished("batch", &BATCH, &batch("SUCCEEDED"), OPERATION).unwrap();
    finished("job", &CLUSTER_JOB, &job("DONE"), OPERATION).unwrap();
    for (verdict, completed, status, expected) in [
        (&BATCH, batch("FAILED"), Status::InvalidData, "FAILED: driver exited"),
        (&BATCH, batch("CANCELLED"), Status::Cancelled, "CANCELLED"),
        (&BATCH, batch("PENDING"), Status::InvalidData, "PENDING"),
        (&BATCH, batch(""), Status::InvalidData, "terminal state"),
        (&BATCH, json!({"response": {}}), Status::InvalidData, "terminal state"),
        (&BATCH, json!({}), Status::InvalidData, "terminal state"),
        (&CLUSTER_JOB, job("ERROR"), Status::InvalidData, "ERROR: driver exited"),
        (&CLUSTER_JOB, job("CANCELLED"), Status::Cancelled, "CANCELLED"),
        (
            &CLUSTER_JOB,
            job("ATTEMPT_FAILURE"),
            Status::InvalidData,
            "ATTEMPT_FAILURE",
        ),
        (
            &BATCH,
            json!({"error": {"code": 7, "message": "denied"}}),
            Status::Unauthorized,
            "denied",
        ),
    ] {
        let failure = finished("work", verdict, &completed, OPERATION).unwrap_err();
        assert_failure(&failure, status, &[OPERATION, expected]);
    }
}

/// The one-second budget ends during the first backoff, so no poll is sent.
#[test]
fn an_expired_pooling_timeout_cancels_the_batch() {
    let (endpoint, captured) = capture_requests(vec![running_batch(), ok(json!({}))]);

    let failure = submit(&endpoint, DataprocBatch, "1").execute_update().unwrap_err();

    let expected = [Key::DataprocPoolingTimeout.as_str(), OPERATION, "was asked to stop"];
    assert_failure(&failure, Status::Timeout, &expected);
    assert_eq!(
        captured.served(2)[1].line,
        format!("POST /v1/{OPERATION}:cancel HTTP/1.1")
    );
}

/// A refused or unreadable poll ends the wait but says nothing about the submission, so nothing is
/// cancelled and the error names what may still be running.
#[test]
fn a_fatal_poll_says_the_job_may_still_run() {
    for (submission, operation, poll, status) in [
        (
            DataprocBatch,
            OPERATION,
            (403, error_body("accessDenied", "denied")),
            Status::Unauthorized,
        ),
        (DataprocJob, JOB_OPERATION, ok(json!([])), Status::InvalidData),
    ] {
        // The last response answers a repeated poll or a cancel, which must never be sent.
        let (endpoint, server) = capture_requests(vec![running(operation), poll, ok(json!({}))]);
        let failure = submit(&endpoint, submission, "0").execute_update().unwrap_err();
        assert_failure(&failure, status, &[&format!("{operation} may still be running")]);
        assert_eq!(server.stop().len(), 2);
    }
}

#[test]
fn a_failed_submission_is_not_sent_again() {
    let denied = (403, error_body("accessDenied", "the API is disabled"));
    let cluster = "cluster dbt-cluster in projects/exec-project/regions/us-central1";
    let unnamed = ok(json!({"done": true}));
    for (submission, answer, status, expected) in [
        (
            DataprocJob,
            denied.clone(),
            Status::Unauthorized,
            [cluster, "the API is disabled"],
        ),
        (
            DataprocBatch,
            denied,
            Status::Unauthorized,
            [PARENT, "the API is disabled"],
        ),
        (
            DataprocBatch,
            unnamed,
            Status::InvalidData,
            ["no resource name", "may have started"],
        ),
    ] {
        let (endpoint, captured) = capture_requests(vec![answer]);
        let failure = submit(&endpoint, submission, "0").execute_update().unwrap_err();
        assert_failure(&failure, status, &expected);
        captured.served(1);
    }
}

/// Dataproc answers a repeated request ID with the operation the first request started, so a
/// submission whose answer was lost or cannot be read is resent unchanged.
#[test]
fn an_unanswered_submission_keeps_its_request_id() {
    // Valid to the mock, which serializes it, but past the decoder's recursion limit.
    let unreadable = (0..200).fold(json!(0), |value, _| json!([value]));
    let done = json!({"name": JOB_OPERATION, "done": true, "response": {"status": {"state": "DONE"}}});
    let (endpoint, captured) = capture_requests(vec![
        (503, error_body("backendError", "unavailable")),
        ok(done),
        ok(unreadable),
        succeeded_batch(),
    ]);

    submit(&endpoint, DataprocJob, "0").execute_update().unwrap();
    submit(&endpoint, DataprocBatch, "0").execute_update().unwrap();

    let requests = captured.served(4);
    assert_eq!(requests[0].line, requests[1].line);
    assert_eq!(requests[0].body, requests[1].body);
    assert_eq!(requests[2].line, requests[3].line, "a batch's request ID is in its URL");
    let job_request_id = requests[0].body["requestId"].as_str().unwrap();
    assert!(!requests[2].line.contains(job_request_id));
}

/// A cancel during the submission waits for its answer, which names the job to cancel.
#[test]
fn cancelling_the_statement_cancels_the_job() {
    // Reached when the server has the request, and again once the cancel is made, before the answer.
    let step = Arc::new(Barrier::new(2));
    let server_step = step.clone();
    let (endpoint, captured) = capture_requests_gated(vec![running(JOB_OPERATION), ok(json!({}))], move || {
        server_step.wait();
        server_step.wait();
        true
    });
    let mut statement = submit(&endpoint, DataprocJob, "0");
    let handle = statement.get_cancel_handle();
    let canceller = thread::spawn(move || {
        step.wait();
        handle.try_cancel().unwrap();
        step.wait();
    });

    let failure = statement.execute_update().unwrap_err();
    canceller.join().unwrap();
    assert_failure(&failure, Status::Cancelled, &[JOB_OPERATION, "was asked to stop"]);
    assert_eq!(
        captured.served(2)[1].line,
        "POST /v1/projects/exec-project/regions/us-central1/jobs/job-7:cancel HTTP/1.1"
    );
}

/// The job ID and the operation name come from the service, so neither may redirect the cancel.
#[test]
fn the_remote_cancel_escapes_the_segments_it_addresses() {
    let cancel = |job_id| {
        cancel_url(
            "https://dataproc.example",
            "projects/p/regions/r?x/operations/op",
            job_id,
        )
    };
    assert_eq!(
        cancel(Some("job#f?x=1/../../other")),
        "https://dataproc.example/v1/projects/p/regions/r%3Fx/jobs/job%23f%3Fx%3D1%2F..%2F..%2Fother:cancel"
    );
    assert_eq!(
        cancel(None),
        "https://dataproc.example/v1/projects/p/regions/r%3Fx/operations/op:cancel"
    );
}
