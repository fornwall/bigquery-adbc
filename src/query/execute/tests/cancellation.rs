//! Cancelling a direct query: what each cancellation point leaves unsent, and what a
//! cancellation after the POST still has to clean up.

use super::*;
use crate::test_support::cancellation::cancellation_at;
use crate::test_support::http::{
    CapturedRequest, capture_requests_until_stopped, job_reference, mock_listener, ok, retire,
};

fn assert_no_request(listener: TcpListener) {
    thread::sleep(Duration::from_millis(100));
    match listener.accept() {
        Err(source) if source.kind() == std::io::ErrorKind::WouldBlock => {}
        Ok(_) => panic!("a jobs.query request started after local cancellation"),
        Err(source) => panic!("checking for an unexpected jobs.query request failed: {source}"),
    }
    retire(listener);
}

/// Submits a `jobs.query` through `client` under `operation`, which must end cancelled.
fn submit_query(runtime: &SharedRuntime, client: &JobClient, operation: &Operation) -> Error {
    let execution = Execution {
        runtime,
        client,
        operation: Some(operation),
        progress: &ExecutionProgress::default(),
        what: "test",
    };
    let plan = plan(StatementQueryOptions::default());
    let submission = execution.submit_query(&plan, "request");
    runtime.block_on(submission).unwrap_err().into_error("test")
}

#[derive(Debug)]
struct CancelDuringCredentials(Arc<Cancellation>);

impl CredentialsProvider for CancelDuringCredentials {
    async fn headers(
        &self,
        _extensions: http::Extensions,
    ) -> std::result::Result<CacheableResource<HeaderMap>, google_cloud_gax::error::CredentialsError> {
        OperationCancelHandle(self.0.clone())
            .try_cancel()
            .expect("the test operation is active");
        // Make cancellation win the orchestration select before credentials become ready.
        // An incorrectly detached request would resume here and issue its first POST.
        tokio::task::yield_now().await;
        Ok(CacheableResource::New {
            entity_tag: EntityTag::new(),
            data: HeaderMap::new(),
        })
    }

    async fn universe_domain(&self) -> Option<String> {
        Some("googleapis.com".to_owned())
    }
}

/// The race against cancellation is biased, so a cancelled operation never polls the request.
#[test]
fn cancellation_before_the_query_future_is_polled_sends_no_request() {
    let (listener, endpoint) = mock_listener();
    let (runtime, client) = job_client(&endpoint);
    let cancellation = cancellation_at(&runtime, &endpoint);
    let operation = cancellation.begin();
    OperationCancelHandle(cancellation).try_cancel().unwrap();

    let failure = submit_query(&runtime, &client, &operation);
    operation.finish();

    assert_eq!(failure.status, Status::Cancelled);
    assert_no_request(listener);
}

/// A cancel that finds the submission connecting returns at once, leaving the request to a
/// detached continuation, so a connection that then fails, having sent nothing, cannot replace
/// the caller's `CANCELLED` with its transport error.
#[test]
fn cancellation_during_a_connection_that_then_fails_reports_the_cancellation() {
    let (endpoint, connecting, release) = crate::test_support::http::stalled_tls_handshake();
    let (runtime, client) = job_client(&endpoint);
    let cancellation = cancellation_at(&runtime, &endpoint);
    let operation = cancellation.begin();
    let canceller = thread::spawn(move || {
        connecting.recv().unwrap();
        OperationCancelHandle(cancellation).try_cancel().unwrap();
        release.send(()).unwrap();
    });

    let failure = submit_query(&runtime, &client, &operation);
    canceller.join().unwrap();
    operation.finish();

    assert_eq!(failure.status, Status::Cancelled, "{}", failure.message);
}

#[test]
fn cancellation_during_credentials_sends_no_request() {
    let (listener, endpoint) = mock_listener();
    let runtime = new_runtime().unwrap();
    let cancellation = cancellation_at(&runtime, &endpoint);
    let operation = cancellation.begin();
    let client = JobClient::new(
        Credentials::from(CancelDuringCredentials(cancellation)),
        Some(&endpoint),
        rest_client("direct query test").unwrap(),
        crate::test_support::short_timing(),
    );

    let failure = submit_query(&runtime, &client, &operation);
    operation.finish();

    assert_eq!(failure.status, Status::Cancelled);
    assert_no_request(listener);
}

#[test]
fn cancellation_after_the_post_keeps_the_late_response_and_cancels_its_job() {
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
    let (runtime, client) = client_with_one_result_worker(&endpoint);
    // Cancellation wins after the POST while its response's row-capable decode is still unable to
    // start. The detached continuation must retain both the body and job-registration duty until
    // this permit is released, otherwise the remote job escapes cancellation.
    let decode_permit = runtime.result_conversion_permits.clone().try_acquire_owned().unwrap();
    let cancellation = cancellation_at(&runtime, &endpoint);
    let operation = cancellation.begin();
    let handle = OperationCancelHandle(cancellation);
    let cancel = thread::spawn(move || {
        wait_for_request.recv().unwrap();
        handle.try_cancel().unwrap();
        release_response.send(()).unwrap();
    });

    let plan = plan(StatementQueryOptions::default());
    let failure =
        complete_reporting(&runtime, &client, plan, Some(&operation), &ExecutionProgress::default()).unwrap_err();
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
    let (endpoint, server) = capture_requests_until_stopped(vec![
        (403, error_body("accessDenied", "no access to the job's results")),
        ok(json!({
            "jobReference": {"projectId": "project", "jobId": "partition-job", "location": "EU"},
            "status": {"state": "DONE"}
        })),
        ok(json!({})),
    ]);
    let runtime = new_runtime().unwrap();
    let execution = ExecutionContext {
        runtime: runtime.clone(),
        state: ClientState::for_test_at(ServiceEndpointKind::BigQuery, &endpoint),
        billing_project_id: None,
        current_catalog: None,
        current_schema: None,
        location: None,
        result_options: crate::pipeline::QueryResultOptions::default(),
    };
    let cancellation = cancellation_at(&runtime, &endpoint);
    let operation = cancellation.begin_concurrent();

    let reference = JobReference::new("project", Some("EU"), "partition-job".to_owned());
    let failure = attach(&execution, &reference, &operation).unwrap_err();
    assert_eq!(failure.status, Status::Unauthorized, "{failure}");
    OperationCancelHandle(cancellation).try_cancel().unwrap();
    operation.finish();

    let requests = server.stop();
    let paths = requests.iter().map(CapturedRequest::path).collect::<Vec<_>>();
    assert_eq!(paths.len(), 2, "only the results read and the job lookup: {paths:?}");
    assert!(paths[0].contains("/queries/partition-job?"), "{paths:?}");
    assert!(paths[1].contains("/jobs/partition-job?"), "{paths:?}");
}
