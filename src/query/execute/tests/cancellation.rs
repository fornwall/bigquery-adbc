//! Cancelling a direct query once its submission has started.

use super::*;
use crate::test_support::cancellation::cancellation_at;
use crate::test_support::http::{CapturedRequest, capture_requests, job_reference, ok};

/// A cancel that finds the submission connecting returns at once, leaving the request to a
/// detached continuation, so a connection that then fails, having sent nothing, cannot replace
/// the caller's `CANCELLED` with its transport error.
#[test]
fn a_cancel_outranks_a_failed_connection() {
    let (endpoint, connecting, release) = crate::test_support::http::stalled_tls_handshake();
    let context = ExecutionContext::for_test(&endpoint);
    let cancellation = cancellation_at(&context.runtime, &endpoint);
    let operation = cancellation.begin();
    let canceller = thread::spawn(move || {
        connecting.recv().unwrap();
        OperationCancelHandle(cancellation).try_cancel().unwrap();
        release.send(()).unwrap();
    });

    let options = StatementQueryOptions::default();
    let failure = complete_reporting(&context, plan(&options), &operation, &ExecutionProgress::default()).unwrap_err();
    canceller.join().unwrap();
    operation.finish();

    assert_eq!(failure.status, Status::Cancelled, "{}", failure.message);
}

#[test]
fn a_cancelled_query_cancels_the_job_it_created() {
    let (request_seen, wait_for_request) = mpsc::sync_channel(0);
    let (release_response, response_released) = mpsc::sync_channel(0);
    let (endpoint, captured) = capture_requests_gated(
        vec![
            ok(json!({
                "jobComplete":false,
                "jobReference": job_reference("project", "late-job")
            })),
            ok(json!({})),
        ],
        move || {
            request_seen.send(()).unwrap();
            response_released.recv().unwrap();
            true
        },
    );
    let context = execution_with_one_result_worker(&endpoint);
    // Cancellation wins after the POST while its response's row-capable decode is still unable to
    // start. The detached continuation must retain both the body and job-registration duty until
    // this permit is released, otherwise the remote job escapes cancellation.
    let decode_permit = context
        .runtime
        .result_conversion_permits
        .clone()
        .try_acquire_owned()
        .unwrap();
    let cancellation = cancellation_at(&context.runtime, &endpoint);
    let operation = cancellation.begin();
    let handle = OperationCancelHandle(cancellation);
    let cancel = thread::spawn(move || {
        wait_for_request.recv().unwrap();
        handle.try_cancel().unwrap();
        release_response.send(()).unwrap();
    });

    let options = StatementQueryOptions::default();
    let failure = complete_reporting(&context, plan(&options), &operation, &ExecutionProgress::default()).unwrap_err();
    drop(decode_permit);
    operation.finish();
    cancel.join().unwrap();

    assert_eq!(failure.status, Status::Cancelled);
    let captured = captured.served(2);
    assert_eq!(captured[0].path(), "/bigquery/v2/projects/project/queries");
    assert_eq!(captured[0].body["jobCreationMode"], "JOB_CREATION_OPTIONAL");
    assert_eq!(captured[0].body["timeoutMs"], 10_000);
    assert_eq!(
        captured[1].path(),
        "/bigquery/v2/projects/project/jobs/late-job/cancel?location=EU"
    );
    assert!(captured[1].raw_body.is_empty());
}

/// A partition descriptor names a job that `ExecutePartitions` already ran to completion, perhaps
/// for another principal. Its reader stops locally, but asks BigQuery to cancel nothing, even when
/// it fails or is cancelled before a results read reports the job done: there is nothing left to
/// stop, and a refused cancel would make `AdbcConnectionCancel` report `UNKNOWN`.
#[test]
fn a_partition_reader_never_cancels_the_job_it_reads() {
    let (endpoint, server) = capture_requests(vec![
        (403, error_body("accessDenied", "no access to the job's results")),
        ok(json!({
            "jobReference": {"projectId": "project", "jobId": "partition-job", "location": "EU"},
            "status": {"state": "DONE"}
        })),
        ok(json!({})),
    ]);
    let execution = ExecutionContext::for_test(&endpoint);
    let cancellation = cancellation_at(&execution.runtime, &endpoint);
    let operation = cancellation.begin_concurrent();

    let reference = JobReference::new("project", Some("EU"), "partition-job".to_owned());
    let progress = ExecutionProgress::default();
    let failure = Execution::new(&execution, &operation, &progress, "test")
        .and_then(|execution| execution.attach(reference))
        .unwrap_err();
    assert_eq!(failure.status, Status::Unauthorized, "{failure}");
    OperationCancelHandle(cancellation).try_cancel().unwrap();
    operation.finish();

    let requests = server.stop();
    let paths = requests.iter().map(CapturedRequest::path).collect::<Vec<_>>();
    assert_eq!(paths.len(), 2, "only the results read and the job lookup: {paths:?}");
    assert!(paths[0].contains("/queries/partition-job?"), "{paths:?}");
    assert!(paths[1].contains("/jobs/partition-job?"), "{paths:?}");
}
