use std::sync::Arc;
use std::sync::mpsc;
use std::time::Duration;

use adbc_core::CancelHandle;
use adbc_core::error::Status;
use arrow_array::{RecordBatchIterator, RecordBatchReader};
use arrow_schema::Schema;
use serde_json::json;

use crate::clients::ClientState;
use crate::rest::jobs::JobReference;
use crate::runtime::new_runtime;
use crate::test_support::http::{
    CapturedServer, capture_requests, capture_requests_gated, capture_requests_until_stopped, error_body,
    mock_listener, ok, retire,
};

use super::{
    CANCEL_TIMEOUT, Cancellation, OperationCancelHandle, buffered_operation_reader, operation_reader, register_job,
};
use crate::test_support::errors::assert_failure;

/// How long a test waits for an event that must happen: a deadlock guard, not a timing assertion,
/// so it is far longer than any delay a loaded parallel `cargo test` adds.
const EVENT_TIMEOUT: Duration = Duration::from_secs(30);

fn cancellation() -> Arc<Cancellation> {
    Cancellation::new(new_runtime().unwrap(), ClientState::for_test(), "statement")
}

fn cancellation_at(endpoint: &str) -> Arc<Cancellation> {
    crate::test_support::cancellation::cancellation_at(&new_runtime().unwrap(), endpoint)
}

fn job(id: &str) -> JobReference {
    JobReference::new("billing-project", None, id.to_owned())
}

/// Asserts the mock received exactly one request: the cancel of `job_id`.
#[track_caller]
fn assert_one_cancel(requests: CapturedServer, job_id: &str) {
    let requests = requests.served(1);
    assert!(
        requests[0].path().ends_with(&format!("/jobs/{job_id}/cancel")),
        "{}",
        requests[0].line
    );
}

/// Cancels from a task on the driver's own runtime, as an rlib Tokio host would.
fn cancel_from_a_runtime_thread(cancellation: &Arc<Cancellation>) {
    let handle = OperationCancelHandle(cancellation.clone());
    cancellation
        .runtime
        .block_on(async move { tokio::task::spawn(async move { handle.try_cancel() }).await.unwrap() })
        .unwrap();
}

#[track_caller]
fn assert_status<T: std::fmt::Debug>(result: adbc_core::error::Result<T>, status: Status) {
    assert_eq!(result.unwrap_err().status, status);
}

#[track_caller]
fn assert_reports_cancellation(item: Option<Result<arrow_array::RecordBatch, arrow_schema::ArrowError>>) {
    let arrow_schema::ArrowError::ExternalError(source) = item.unwrap().unwrap_err() else {
        panic!("expected the reader to report ADBC cancellation");
    };
    let source = source.downcast_ref::<adbc_core::error::Error>().unwrap();
    assert_eq!(source.status, Status::Cancelled);
}

#[test]
fn cancellation_tracks_active_operation_lifecycle() {
    let cancellation = cancellation();
    let handle = OperationCancelHandle(cancellation.clone());
    assert_status(handle.try_cancel(), Status::InvalidState);

    let first = cancellation.begin();
    let second = cancellation.begin();
    assert_status(first.check(), Status::Cancelled);
    assert!(second.check().is_ok());

    handle.try_cancel().unwrap();
    assert_status(second.check(), Status::Cancelled);
    second.finish();
    assert_status(handle.try_cancel(), Status::InvalidState);

    let abandoned = cancellation.begin();
    drop(abandoned);
    assert_status(handle.try_cancel(), Status::InvalidState);
}

#[test]
fn completed_work_cancels_its_unfinished_job() {
    for succeeds in [true, false] {
        let (endpoint, requests) = capture_requests(vec![ok(json!({}))]);
        let cancellation = cancellation_at(&endpoint);
        let previous = cancellation.begin();
        let mut retained = None;
        let result = cancellation.run(|operation| {
            assert!(previous.is_cancelled());
            register_job(Some(operation), &job("unfinished"), false)?;
            retained = Some(operation.clone());
            if succeeds {
                Ok(42)
            } else {
                Err(crate::error::invalid_state("work failed"))
            }
        });

        if succeeds {
            assert_eq!(result.unwrap(), 42);
        } else {
            let failure = result.unwrap_err();
            assert_eq!(failure.status, Status::InvalidState);
            assert_eq!(failure.message, "work failed");
        }
        assert!(retained.unwrap().is_cancelled());
        assert_status(OperationCancelHandle(cancellation).try_cancel(), Status::InvalidState);
        assert_one_cancel(requests, "unfinished");
    }
}

/// A detached jobs.query continuation can outlive the statement that owned it. Its operation
/// retains enough state to cancel a job whose reference only arrives after that release.
#[test]
fn a_job_can_be_cancelled_after_its_statement_is_gone() {
    let (endpoint, requests) = capture_requests(vec![ok(json!({}))]);
    let cancellation = cancellation_at(&endpoint);
    let operation = cancellation.begin();
    OperationCancelHandle(cancellation.clone()).try_cancel().unwrap();
    drop(cancellation);

    let error = register_job(Some(&operation), &job("query-job"), false).unwrap_err();
    assert_eq!(error.status, Status::Cancelled);
    let requests = requests.served(1);
    assert_eq!(
        requests[0].path(),
        "/bigquery/v2/projects/billing-project/jobs/query-job/cancel"
    );
}

#[test]
fn dropping_an_incomplete_reader_cancels_it() {
    let cancellation = cancellation();
    let operation = cancellation.begin();
    let retained = operation.clone();
    let schema = Arc::new(Schema::empty());
    let inner: Box<dyn RecordBatchReader + Send> = Box::new(RecordBatchIterator::new(std::iter::empty(), schema));

    drop(operation_reader(inner, operation));

    assert!(retained.is_cancelled());
    assert_status(OperationCancelHandle(cancellation).try_cancel(), Status::InvalidState);
}

#[test]
fn a_buffered_reader_outlasts_cancellation() {
    let cancellation = cancellation();
    let operation = cancellation.begin();
    let schema = Arc::new(Schema::empty());
    let batch = arrow_array::RecordBatch::new_empty(schema.clone());
    let inner: Box<dyn RecordBatchReader + Send> =
        Box::new(RecordBatchIterator::new(std::iter::once(Ok(batch.clone())), schema));
    let mut reader = buffered_operation_reader(inner, operation);

    OperationCancelHandle(cancellation).try_cancel().unwrap();

    assert_eq!(reader.next().unwrap().unwrap(), batch);
    assert!(reader.next().is_none());
}

fn retained_result_batch() -> (arrow_array::RecordBatch, arrow_buffer::Buffer) {
    let values = arrow_array::Int64Array::from(vec![7; 1024 * 1024]).slice(0, 1);
    let batch =
        arrow_array::RecordBatch::try_from_iter([("value", Arc::new(values) as arrow_array::ArrayRef)]).unwrap();
    let observer = batch.column(0).to_data().buffers()[0].clone();
    assert_eq!(observer.capacity(), 8 * 1024 * 1024);
    (batch, observer)
}

#[test]
fn an_ended_reader_releases_its_buffers() {
    for buffered in [false, true] {
        for fails in [false, true] {
            let (batch, observer) = retained_result_batch();
            let schema = batch.schema();
            let inner = Box::new(RecordBatchIterator::new(
                std::iter::from_fn(move || {
                    assert_eq!(batch.num_rows(), 1);
                    fails.then(|| Err(arrow_schema::ArrowError::ComputeError("failed".into())))
                }),
                schema.clone(),
            ));
            let operation = cancellation().begin();
            let mut reader = if buffered {
                buffered_operation_reader(inner, operation)
            } else {
                operation_reader(inner, operation)
            };
            assert!(observer.strong_count() > 1);
            let next = reader.next();
            if fails {
                assert_eq!(next.unwrap().unwrap_err().to_string(), "Compute error: failed");
            } else {
                assert!(next.is_none());
            }
            assert_eq!(observer.strong_count(), 1, "buffered={buffered}, fails={fails}");
            assert_eq!(reader.schema(), schema);
            assert!(reader.next().is_none());
        }
    }
}

#[test]
fn a_cancelled_reader_releases_its_buffers() {
    for during_read in [false, true] {
        let (batch, observer) = retained_result_batch();
        let schema = batch.schema();
        let cancellation = cancellation();
        let operation = cancellation.begin();
        let reading_operation = operation.clone();
        let inner = Box::new(RecordBatchIterator::new(
            std::iter::from_fn(move || {
                assert!(during_read, "a cancelled reader must not be polled");
                reading_operation.inner.cancelled.set();
                Some(Ok(batch.clone()))
            }),
            schema.clone(),
        ));
        let mut reader = operation_reader(inner, operation);
        if !during_read {
            OperationCancelHandle(cancellation).try_cancel().unwrap();
        }
        assert!(observer.strong_count() > 1);
        assert_reports_cancellation(reader.next());
        assert_eq!(observer.strong_count(), 1, "during_read={during_read}");
        assert_eq!(reader.schema(), schema);
        assert!(reader.next().is_none());
    }
}

/// An rlib host may issue Cancel from one of its own Tokio worker threads, where a
/// `block_on` would panic and silently drop the remote cancel. The cancel must still reach
/// the service, delivered through the driver's runtime instead.
#[test]
fn a_cancel_from_a_tokio_thread_is_delivered() {
    let (endpoint, requests) = capture_requests(vec![ok(json!({}))]);
    let cancellation = cancellation_at(&endpoint);
    let operation = cancellation.begin();
    let reference = job("query-job");
    register_job(Some(&operation), &reference, false).unwrap();

    cancel_from_a_runtime_thread(&cancellation);
    assert_one_cancel(requests, "query-job");
}

#[test]
fn a_delivered_cancel_is_sent_once() {
    let (endpoint, requests) = capture_requests(vec![ok(json!({}))]);
    let cancellation = cancellation_at(&endpoint);
    let operation = cancellation.begin();
    let reference = JobReference::new("billing-project", Some("europe-north1"), "query-job".to_owned());
    register_job(Some(&operation), &reference, false).unwrap();

    let handle = OperationCancelHandle(cancellation);
    handle.try_cancel().unwrap();
    handle.try_cancel().unwrap();

    let requests = requests.served(1);
    assert_eq!(
        requests[0].path(),
        "/bigquery/v2/projects/billing-project/jobs/query-job/cancel?location=europe-north1"
    );
    assert!(requests[0].raw_body.is_empty());
}

#[test]
fn registering_a_cancelled_job_does_not_wait() {
    let (release, released) = mpsc::channel();
    let (endpoint, requests) = capture_requests_gated(vec![ok(json!({}))], move || {
        released.recv().unwrap();
        true
    });
    let cancellation = cancellation_at(&endpoint);
    let operation = cancellation.begin();
    OperationCancelHandle(cancellation).try_cancel().unwrap();

    let (result, completed) = mpsc::channel();
    let late = operation;
    std::thread::spawn(move || {
        result
            .send(register_job(Some(&late), &job("late-query-job"), false))
            .unwrap();
    });
    let failure = completed
        .recv_timeout(EVENT_TIMEOUT)
        .expect("local cancellation must not wait for the remote cancel")
        .unwrap_err();
    assert_eq!(failure.status, Status::Cancelled);

    release.send(()).unwrap();
    assert_eq!(
        requests.served(1)[0].path(),
        "/bigquery/v2/projects/billing-project/jobs/late-query-job/cancel"
    );
}

/// A concurrent operation is not superseded by anything that follows it, and it does not
/// supersede what came before: adbc.h's partition streams run side by side.
#[test]
fn only_superseding_operations_are_superseded() {
    let cancellation = cancellation();
    let superseded = cancellation.begin();
    let first = cancellation.begin_concurrent();
    let second = cancellation.begin_concurrent();
    assert!(superseded.check().is_ok(), "a concurrent begin supersedes nothing");

    let later = cancellation.begin();
    assert_status(superseded.check(), Status::Cancelled);
    assert!(first.check().is_ok());
    assert!(second.check().is_ok());

    // Cancel ends every live operation, not just the most recent one, even after another finished.
    cancellation.begin_concurrent().finish();
    OperationCancelHandle(cancellation.clone()).try_cancel().unwrap();
    for operation in [&first, &second, &later] {
        assert_status(operation.check(), Status::Cancelled);
    }

    first.finish();
    second.finish();
    later.finish();
    assert_status(OperationCancelHandle(cancellation).try_cancel(), Status::InvalidState);
}

#[test]
fn every_operation_stops_before_the_first_request() {
    let (first_seen, seen) = mpsc::channel();
    let (release, released) = mpsc::channel();
    let (endpoint, requests) = capture_requests_gated(vec![ok(json!({})), ok(json!({}))], move || {
        first_seen.send(()).unwrap();
        released.recv().unwrap();
        true
    });
    let cancellation = cancellation_at(&endpoint);
    let first = cancellation.begin_concurrent();
    let second = cancellation.begin_concurrent();
    register_job(Some(&first), &job("first"), false).unwrap();
    register_job(Some(&second), &job("second"), false).unwrap();

    let handle = OperationCancelHandle(cancellation);
    let cancel = std::thread::spawn(move || handle.try_cancel());
    seen.recv_timeout(EVENT_TIMEOUT)
        .expect("the first remote cancellation did not arrive");
    assert_status(first.check(), Status::Cancelled);
    assert_status(second.check(), Status::Cancelled);

    release.send(()).unwrap();
    cancel.join().unwrap().unwrap();
    requests.served(2);
}

/// An operation a later one supersedes, or one dropped unfinished, cancels its job.
#[test]
fn a_superseded_or_dropped_operation_cancels_its_job() {
    for supersede in [true, false] {
        let (endpoint, requests) = capture_requests(vec![ok(json!({}))]);
        let cancellation = cancellation_at(&endpoint);
        let operation = cancellation.begin();
        register_job(Some(&operation), &job("query-job"), false).unwrap();
        if supersede {
            cancellation.begin().finish();
            assert_status(operation.check(), Status::Cancelled);
        } else {
            drop(operation);
        }
        assert_one_cancel(requests, "query-job");
    }
}

/// Only the job registered last can need a cancel, unless it finished. A reader of its result is
/// cancelled either way.
#[test]
fn a_cancel_stops_the_last_unfinished_job() {
    for (registrations, expected) in [
        (vec![("first", false)], Some("first")),
        (vec![("first", false), ("first", true)], None),
        (vec![("first", false), ("second", false)], Some("second")),
        (vec![("first", true), ("second", false)], Some("second")),
        (vec![("first", false), ("second", true)], None),
    ] {
        let (endpoint, requests) = capture_requests_until_stopped(vec![ok(json!({})); 2]);
        let cancellation = cancellation_at(&endpoint);
        let operation = cancellation.begin();
        for (id, finished) in registrations {
            register_job(Some(&operation), &job(id), finished).unwrap();
        }
        let inner = Box::new(RecordBatchIterator::new(std::iter::empty(), Arc::new(Schema::empty())));
        let mut reader = operation_reader(inner, operation);
        let handle = OperationCancelHandle(cancellation);

        handle.try_cancel().unwrap();
        assert_reports_cancellation(reader.next());
        assert!(reader.next().is_none());
        assert_status(handle.try_cancel(), Status::InvalidState);
        let requests = requests.stop();
        let paths = requests
            .iter()
            .map(|request| request.path().to_owned())
            .collect::<Vec<_>>();
        let expected = expected.map(|id| format!("/bigquery/v2/projects/billing-project/jobs/{id}/cancel"));
        assert_eq!(paths, Vec::from_iter(expected));
    }
}

/// adbc.h: UNKNOWN is a cancel that could not be delivered. The job is still registered, so another
/// cancel, or the operation's end, sends it again.
#[test]
fn an_undelivered_cancel_is_unknown_and_sent_again() {
    let denied = || (403, error_body("accessDenied", "cancel denied"));
    let (endpoint, requests) = capture_requests(vec![denied(), denied(), ok(json!({}))]);
    let cancellation = cancellation_at(&endpoint);
    let operation = cancellation.begin();
    register_job(Some(&operation), &job("query-job"), false).unwrap();

    let handle = OperationCancelHandle(cancellation);
    for _ in 0..2 {
        let failure = handle.try_cancel().unwrap_err();
        assert_failure(&failure, Status::Unknown, &["cancel denied"]);
        assert_status(operation.check(), Status::Cancelled);
    }
    operation.finish();
    requests.served(3);
}

#[test]
fn a_stalled_cancel_ends_at_its_deadline() {
    // Connections are accepted by the kernel and never answered.
    let (listener, endpoint) = mock_listener();
    let cancellation = cancellation_at(&endpoint);
    crate::test_support::block_on_paused_clock(async {
        let reference = job("query-job");
        let (result, ()) = tokio::join!(
            cancellation.cancel_job(&reference),
            tokio::time::advance(CANCEL_TIMEOUT)
        );
        let failure = result.unwrap_err();
        assert_failure(
            &failure,
            Status::Timeout,
            &["cancellation deadline exceeded after 30 s"],
        );
    });
    retire(listener);
}

/// A cancellation landing while an operation is parked in `wait` has to wake it.
#[test]
fn a_cancel_wakes_a_waiting_operation() {
    let cancellation = cancellation();
    let operation = cancellation.begin();
    let runtime = new_runtime().unwrap();
    runtime.block_on(async {
        let handle = OperationCancelHandle(cancellation.clone());
        let cancel = async {
            // `join!` polls in order, so the wait above has already parked on `cancelled()` by
            // the time this resumes.
            tokio::task::yield_now().await;
            handle.try_cancel().unwrap();
        };
        let (waited, ()) = tokio::join!(operation.wait(std::future::pending::<()>()), cancel);
        assert_status(waited, Status::Cancelled);
    });
}

/// No worker survives a `fork` to feed or close a buffered reader's channel, so a reader inherited
/// with a running producer must refuse rather than wait forever.
#[test]
fn a_reader_inherited_across_fork_fails() {
    let runtime = crate::runtime::orphaned_runtime();
    let (_cancellation, operation) = crate::test_support::cancellation::operation(&runtime, ClientState::for_test());
    let schema = Arc::new(Schema::empty());
    let reader = crate::pipeline::spawn_result_reader(runtime, schema, operation.clone(), |sink| async move {
        let _sink = sink;
        std::future::pending::<Result<(), arrow_schema::ArrowError>>().await
    });
    let mut reader = operation_reader(reader, operation);
    let arrow_schema::ArrowError::ExternalError(failure) = reader.next().unwrap().unwrap_err() else {
        panic!("the refusal must carry its ADBC status");
    };
    let failure = failure.downcast_ref::<adbc_core::error::Error>().unwrap();
    assert_eq!(failure.status, Status::InvalidState);
    assert_eq!(failure.message, crate::runtime::INHERITED_ACROSS_FORK);
}
