use std::cell::Cell;
use std::sync::Arc;
use std::time::Duration;

use adbc_core::CancelHandle as _;
use adbc_core::error::Status;
use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use tokio::time::{Instant, advance};

use super::*;
use crate::cancellation::{Cancellation, OperationCancelHandle};
use crate::clients::ClientState;
use crate::config::ServiceEndpointKind;
use crate::runtime::SharedRuntime;
use crate::storage_api::{APPEND_TIMEOUT, RETRY_TIME, Status as RpcStatus};
use crate::test_support::grpc::{Gate, MockPlan, NOT_FOUND, StorageMock, UNAVAILABLE, ipc_messages};

const TABLE: &str = "projects/p/datasets/d/tables/t";

/// A serialized schema and a one-row batch that follows it.
fn one_row() -> (Bytes, Bytes) {
    let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![1]))]).unwrap();
    let (schema, mut batches) = ipc_messages(&schema, &[batch]);
    (schema.into(), batches.remove(0).into())
}

/// A client of `mock`, and an operation to run it under.
fn client(runtime: &SharedRuntime, mock: &StorageMock) -> (StorageClient, Arc<Cancellation>) {
    let clients = ClientState::for_test_at(ServiceEndpointKind::Storage, mock.endpoint());
    let client = runtime.block_on(clients.write_client(runtime)).unwrap();
    (client, Cancellation::new(runtime.clone(), clients, "statement"))
}

/// BigQuery table names may contain spaces and Unicode letters, which a header value may not, so
/// every call percent-encodes the name that routes it.
#[test]
fn calls_for_a_table_with_a_non_ascii_name_are_routed() {
    let runtime = crate::runtime::new_runtime().unwrap();
    let mock = StorageMock::start(&runtime, MockPlan::default());
    let (client, cancellation) = client(&runtime, &mock);
    let operation = cancellation.begin();
    let (schema, batch) = one_row();
    let table = "projects/p/datasets/d/tables/naïve table";
    let stream = runtime
        .block_on(PendingStream::open(client, &operation, table, schema, batch))
        .ok()
        .unwrap();
    assert_eq!(stream.name(), format!("{table}/streams/mock"));
    let encoded = "projects%2Fp%2Fdatasets%2Fd%2Ftables%2Fna%C3%AFve%20table";
    assert_eq!(
        mock.routing(),
        [
            format!("parent={encoded}"),
            format!("write_stream={encoded}%2Fstreams%2Fmock")
        ]
    );
}

/// A new table can stay invisible to appends after its stream was created. The append is sent to
/// the same stream again, and a cancel while it waits for an answer finalizes that stream.
#[test]
fn a_cancelled_first_append_finalizes_its_stream() {
    let runtime = crate::runtime::new_runtime().unwrap();
    let gate = Gate::default();
    let mock = StorageMock::start(
        &runtime,
        MockPlan {
            create_refusals: vec![NOT_FOUND],
            reject_at: Some((0, NOT_FOUND)),
            append_gate: Some((0, gate.clone())),
            ..MockPlan::default()
        },
    );
    let (client, cancellation) = client(&runtime, &mock);
    let operation = cancellation.begin();
    let (schema, batch) = one_row();
    let outcome = runtime.block_on(async {
        let cancelling = async {
            gate.0.notified().await;
            gate.1.notify_one();
            // The second append arrived, and is never answered.
            gate.0.notified().await;
            OperationCancelHandle(cancellation).try_cancel().unwrap();
        };
        let opening = PendingStream::open(client, &operation, TABLE, schema, batch);
        tokio::time::timeout(Duration::from_secs(15), async { tokio::join!(opening, cancelling).0 })
            .await
            .expect("the cancelled open did not finish")
    });
    assert_eq!(outcome.err().unwrap().status, Status::Cancelled);
    assert_eq!(mock.write_calls(), (2, 2));
    assert_eq!(mock.finalize_calls(), 1);
    assert!(!mock.finalized().1);
}

/// An outage may last a minute, and another one may follow once rows were acknowledged.
#[test]
fn an_append_is_retried_for_a_minute() {
    let runtime = crate::runtime::new_runtime().unwrap();
    let outages = [vec![(0, UNAVAILABLE), (1, UNAVAILABLE)], vec![(2, UNAVAILABLE); 500]];
    let plan = MockPlan {
        append_refusals: outages.concat(),
        ..MockPlan::default()
    };
    let mock = StorageMock::start(&runtime, plan);
    let (client, cancellation) = client(&runtime, &mock);
    crate::test_support::block_on_paused_clock(async {
        // Slow enough for the mock, which keeps real time, to answer long before a limit.
        let pace = Cell::new(Duration::from_millis(10));
        let operation = cancellation.begin();
        let (schema, batch) = one_row();
        let appending = async {
            let opening = PendingStream::open(client, &operation, TABLE, schema, batch.clone());
            let mut stream = opening.await.ok().unwrap();
            advance(RETRY_TIME).await;
            stream.append(batch.clone(), 1).await.unwrap();
            stream.flush().await.unwrap();

            pace.set(Duration::from_millis(200));
            let started = Instant::now();
            stream.append(batch, 2).await.unwrap();
            assert_eq!(stream.flush().await.unwrap_err().status, Status::IO);
            // The wait that would have ended too late lasts up to 4 s.
            assert!(started.elapsed() >= RETRY_TIME - Duration::from_secs(4));
        };
        tokio::select! {
            () = appending => {}
            () = passing_time(&pace) => {}
        }
    });
    assert_eq!(mock.written_rows(), 2);
}

/// The clock stands still, so that only the cancel can end the wait for another attempt.
#[test]
fn a_cancel_ends_the_wait_to_repeat_an_append() {
    let runtime = crate::runtime::new_runtime().unwrap();
    let plan = MockPlan {
        append_refusals: vec![(0, UNAVAILABLE)],
        ..MockPlan::default()
    };
    let mock = StorageMock::start(&runtime, plan);
    let (client, cancellation) = client(&runtime, &mock);
    let outcome = crate::test_support::block_on_paused_clock(async {
        let operation = cancellation.begin();
        let (schema, batch) = one_row();
        let passing = async |milliseconds| {
            for _ in 0..milliseconds {
                std::thread::sleep(Duration::from_millis(1));
                tokio::task::yield_now().await;
            }
        };
        let cancelling = async {
            while mock.write_calls().1 == 0 {
                passing(1).await;
            }
            // The refusal arrives, and the wait begins.
            passing(200).await;
            OperationCancelHandle(cancellation.clone()).try_cancel().unwrap();
            passing(5_000).await;
        };
        tokio::select! {
            outcome = PendingStream::open(client, &operation, TABLE, schema, batch) => outcome.map(drop),
            () = cancelling => panic!("the append is still waiting"),
        }
    });
    assert_eq!(outcome.unwrap_err().status, Status::Cancelled);
    assert_eq!((mock.write_calls(), mock.finalize_calls()), ((1, 1), 1));
}

/// Moves the paused clock by `pace` in each real millisecond.
async fn passing_time(pace: &Cell<Duration>) {
    loop {
        std::thread::sleep(Duration::from_millis(1));
        advance(pace.get()).await;
    }
}

/// The time for another attempt starts with the failure: a call that stayed silent until its limit
/// has used none of it.
#[test]
fn a_silent_append_is_sent_again() {
    let runtime = crate::runtime::new_runtime().unwrap();
    let gate = Gate::default();
    let plan = MockPlan {
        append_gate: Some((0, gate.clone())),
        ..MockPlan::default()
    };
    let mock = StorageMock::start(&runtime, plan);
    let (client, cancellation) = client(&runtime, &mock);
    crate::test_support::block_on_paused_clock(async {
        let slow = Duration::from_millis(10);
        let pace = Cell::new(slow);
        let operation = cancellation.begin();
        let (schema, batch) = one_row();
        let opening = async {
            let opening = PendingStream::open(client, &operation, TABLE, schema, batch);
            assert!(opening.await.is_ok(), "the append was not sent again");
        };
        let answering = async {
            gate.0.notified().await;
            pace.set(Duration::from_secs(1));
            tokio::time::sleep(APPEND_TIMEOUT).await;
            pace.set(slow);
            gate.0.notified().await;
            // One for the abandoned call, and one for the second.
            gate.1.notify_one();
            gate.1.notify_one();
            std::future::pending::<()>().await;
        };
        tokio::select! {
            () = opening => {}
            () = answering => {}
            () = passing_time(&pace) => {}
        }
    });
    assert_eq!((mock.write_calls(), mock.written_rows()), ((1, 2), 1));
}

/// The pipeline is bounded by the bytes its queued payloads pin, not by a handful of requests:
/// a few requests' worth of small appends would leave the stream waiting on round trips. Its first
/// append is always admitted.
#[test]
fn the_pipeline_is_bounded_by_bytes_and_appends() {
    const LARGE: usize = 9_000_000;
    const SMALL: usize = 6_000;

    for (appends, bytes, size, has_room) in [
        (0, 0, PIPELINE_BYTES + 1, true),
        (3, 3 * LARGE, 3_000_000, true),
        (3, 3 * LARGE, LARGE, false),
        (PIPELINE_APPENDS - 1, (PIPELINE_APPENDS - 1) * SMALL, SMALL, true),
        (PIPELINE_APPENDS, PIPELINE_APPENDS * SMALL, SMALL, false),
    ] {
        assert_eq!(
            pipeline_has_room(appends, bytes, size),
            has_room,
            "{appends} of {bytes}"
        );
    }
}

#[test]
fn a_failed_append_names_the_table_and_the_cause() {
    let refusal = RpcStatus::new(Code::NotFound, "Requested entity was not found.");
    for (source, status, cause) in [
        (
            AppendError::Rpc(RpcError::Status(refusal)),
            Status::NotFound,
            "NOT_FOUND: Requested entity was not found.",
        ),
        (
            AppendError::Rpc(RpcError::Truncated),
            Status::IO,
            "BigQuery ended the call without a status",
        ),
    ] {
        let failure = append_failure(TABLE, &source, 0);
        assert_eq!(failure.status, status);
        assert_eq!(
            failure.message,
            format!("failed to append rows to BigQuery ingest target {TABLE}: {cause}")
        );
    }
}

/// A rejected row is reported by both the caller's row number and the service's index in the
/// append, and by the latter alone when the sum overflows. The list is capped.
#[test]
fn rejected_rows_have_the_callers_row_numbers() {
    let row = |index| RowError {
        index,
        message: "bad value".to_owned(),
    };
    for (rows, offset, expected) in [
        (
            vec![row(7)],
            40_960,
            "rejected 1 row and appended none; correct or remove them and retry: \
             input row 40967 (row 7 of the append at stream offset 40960): bad value"
                .to_owned(),
        ),
        (
            vec![row(i64::MAX)],
            1,
            format!("retry: row {} of the append at stream offset 1: bad value", i64::MAX),
        ),
        ((0..25).map(row).collect(), 0, "; ... and 5 more".to_owned()),
    ] {
        let failure = append_failure(TABLE, &AppendError::Rows(rows), offset);
        assert_eq!(failure.status, Status::InvalidData);
        assert!(failure.message.ends_with(&expected), "{}", failure.message);
    }
}
