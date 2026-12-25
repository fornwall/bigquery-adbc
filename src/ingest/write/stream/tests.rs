use std::sync::Arc;
use std::time::Duration;

use adbc_core::CancelHandle as _;
use adbc_core::error::Status;
use arrow_array::{Int64Array, RecordBatch, RecordBatchIterator};
use tokio::time::{Instant, advance};

use super::*;
use crate::cancellation::{Cancellation, OperationCancelHandle};
use crate::clients::ClientState;
use crate::ingest::write::{ChunkEncoder, upload};
use crate::runtime::new_runtime;
use crate::storage_api::{APPEND_TIMEOUT, RETRY_TIME};
use crate::test_support::block_on_paused_clock;
use crate::test_support::grpc::{Gate, MockPlan, NOT_FOUND, StorageMock, UNAVAILABLE};

const TABLE: &str = "projects/p/datasets/d/tables/t";

/// A mock that follows `plan` on the runtime of the caller, a client of it, and what cancels the
/// operations of a statement.
async fn mock(plan: MockPlan) -> (StorageMock, StorageClient, Arc<Cancellation>) {
    let mock = StorageMock::serving(plan);
    let clients = ClientState::for_test_storage_at(mock.endpoint());
    let runtime = new_runtime().unwrap();
    let client = clients.storage_client(&runtime).await.unwrap();
    (mock, client, Cancellation::new(runtime, clients, "statement"))
}

fn one_row() -> (ChunkEncoder, RecordBatch) {
    let batch = RecordBatch::try_from_iter([("n", Arc::new(Int64Array::from(vec![1])) as _)]).unwrap();
    (ChunkEncoder::new(batch.schema()).unwrap(), batch)
}

/// Appends one row to a new stream in `table` and finalizes it.
async fn upload_one_row<'a>(
    client: StorageClient,
    operation: &'a Operation,
    table: &'a str,
) -> Result<PendingStream<'a>> {
    let (encoder, batch) = one_row();
    let rest = Box::new(RecordBatchIterator::new([], batch.schema()));
    upload(client, operation, table, encoder, batch, rest).await
}

// The driver and the mock share one thread below, so a busy machine cannot delay only one of them.
// A round trip between them takes a few steps.

/// Lets them take `steps` while their clock stands still.
async fn passing(steps: u32) {
    for _ in 0..steps {
        std::thread::sleep(Duration::from_millis(1));
        tokio::task::yield_now().await;
    }
}

/// Moves their clock by `pace` at each step.
async fn passing_time(pace: Duration) {
    loop {
        std::thread::sleep(Duration::from_millis(1));
        advance(pace).await;
    }
}

/// BigQuery table names may contain spaces and Unicode letters, which a header value may not, so
/// every call percent-encodes the name that routes it.
#[test]
fn calls_for_a_table_with_a_non_ascii_name_are_routed() {
    let routed = block_on_paused_clock(async {
        let (mock, client, cancellation) = mock(MockPlan::default()).await;
        let operation = cancellation.begin();
        let table = "projects/p/datasets/d/tables/naïve table";
        let mut stream = upload_one_row(client, &operation, table).await.ok().unwrap();
        assert_eq!(stream.commit(&operation).await.ok(), Some(1));
        mock.headers("x-goog-request-params")
    });
    let table = "projects%2Fp%2Fdatasets%2Fd%2Ftables%2Fna%C3%AFve%20table";
    let stream = format!("{table}%2Fstreams%2Fmock");
    let expected = [
        format!("parent={table}"),
        format!("write_stream={stream}"),
        format!("name={stream}"),
        format!("parent={table}"),
    ];
    assert_eq!(routed, expected);
}

/// A new table can stay invisible to appends after its stream was created. The append is sent to
/// the same stream again, and a cancel while it waits for an answer finalizes that stream.
#[test]
fn a_cancelled_first_append_finalizes_its_stream() {
    let gate = Gate::default();
    let plan = MockPlan {
        create_refusals: vec![NOT_FOUND],
        reject_at: Some((0, NOT_FOUND)),
        append_gate: Some((0, gate.clone())),
        ..MockPlan::default()
    };
    block_on_paused_clock(async {
        let (mock, client, cancellation) = mock(plan).await;
        let operation = cancellation.begin();
        let cancelling = async {
            gate.0.notified().await;
            gate.1.notify_one();
            // The second append arrived, and is never answered.
            gate.0.notified().await;
            OperationCancelHandle(cancellation.clone()).try_cancel().unwrap();
            passing(5_000).await;
        };
        let outcome = tokio::select! {
            outcome = upload_one_row(client, &operation, TABLE) => outcome,
            () = cancelling => panic!("the append is still waiting"),
            () = passing_time(Duration::from_millis(10)) => unreachable!(),
        };
        assert_eq!(outcome.err().unwrap().status, Status::Cancelled);
        assert_eq!((mock.write_calls(), mock.calls("FinalizeWriteStream")), ((2, 2), 1));
        assert!(!mock.finalized().1);
    });
}

/// Appends are not awaited while the pipeline has room, so the upload itself has to notice a cancel, or
/// it would read an endless source for ever.
#[test]
fn a_cancel_stops_reading_the_source() {
    block_on_paused_clock(async {
        let (mock, client, cancellation) = mock(MockPlan::default()).await;
        let operation = cancellation.begin();
        let (encoder, batch) = one_row();
        let (schema, first) = (batch.schema(), batch.clone());
        let source = (1..100).map(move |read| {
            assert_eq!(read, 1, "the source was read after the cancel");
            OperationCancelHandle(cancellation.clone()).try_cancel().unwrap();
            Ok(batch.clone())
        });
        let rest = Box::new(RecordBatchIterator::new(source, schema));
        let outcome = upload(client, &operation, TABLE, encoder, first, rest).await;
        assert_eq!(outcome.err().unwrap().status, Status::Cancelled);
        assert_eq!(mock.finalized(), (Some(1), false));
    });
}

/// An outage may last a minute, and another one may follow once rows were acknowledged.
#[test]
fn an_append_is_retried_for_a_minute() {
    let outages = [vec![(0, UNAVAILABLE), (1, UNAVAILABLE)], vec![(2, UNAVAILABLE); 500]];
    let plan = MockPlan {
        append_refusals: outages.concat(),
        ..MockPlan::default()
    };
    block_on_paused_clock(async {
        let (mock, client, cancellation) = mock(plan).await;
        let operation = cancellation.begin();
        let (mut encoder, batch) = one_row();
        let (chunk, rows) = encoder.encode(&batch, 0, 0, 1).unwrap();
        let appending = async {
            let creating = PendingStream::create(client, &operation, TABLE, encoder.schema_message);
            let mut stream = creating.await.ok().unwrap();
            stream.append(chunk.clone(), rows).await.unwrap();
            advance(RETRY_TIME).await;
            stream.append(chunk.clone(), rows).await.unwrap();
            stream.flush().await.unwrap();

            let started = Instant::now();
            stream.append(chunk, rows).await.unwrap();
            assert_eq!(stream.flush().await.unwrap_err().status, Status::IO);
            // The wait that would have ended too late lasts up to 4 s.
            assert!(started.elapsed() >= RETRY_TIME - Duration::from_secs(4));
        };
        tokio::select! {
            () = appending => {}
            () = passing_time(Duration::from_millis(200)) => {}
        }
        assert_eq!(mock.written_rows(), 2);
    });
}

/// The clock stands still, so that only the cancel can end the wait for another attempt.
#[test]
fn a_cancel_ends_the_wait_for_another_attempt() {
    let refused = MockPlan {
        append_refusals: vec![(0, UNAVAILABLE)],
        ..MockPlan::default()
    };
    block_on_paused_clock(async {
        let (mock, client, cancellation) = mock(refused).await;
        let operation = cancellation.begin();
        let cancelling = async {
            while mock.write_calls().1 == 0 {
                passing(1).await;
            }
            // The refusal arrives, and the wait begins.
            passing(50).await;
            OperationCancelHandle(cancellation.clone()).try_cancel().unwrap();
            passing(5_000).await;
        };
        let outcome = tokio::select! {
            outcome = upload_one_row(client, &operation, TABLE) => outcome,
            () = cancelling => panic!("the append is still waiting"),
        };
        assert_eq!(outcome.err().unwrap().status, Status::Cancelled);
        assert_eq!((mock.write_calls(), mock.calls("FinalizeWriteStream")), ((1, 1), 1));
    });

    // The rows may be committed by the attempt that failed.
    let unanswered = MockPlan {
        commit_failures: vec![UNAVAILABLE],
        ..MockPlan::default()
    };
    block_on_paused_clock(async {
        let (mock, client, cancellation) = mock(unanswered).await;
        let operation = cancellation.begin();
        let mut stream = upload_one_row(client, &operation, TABLE).await.ok().unwrap();
        let cancelling = async {
            while mock.calls("BatchCommitWriteStreams") == 0 {
                passing(1).await;
            }
            OperationCancelHandle(cancellation.clone()).try_cancel().unwrap();
            passing(5_000).await;
        };
        let failure = tokio::select! {
            outcome = stream.commit(&operation) => outcome.err().unwrap(),
            () = cancelling => panic!("the commit is still waiting"),
        };
        assert!(failure.outcome_unknown, "{}", failure.error);
        assert_eq!(mock.calls("BatchCommitWriteStreams"), 1);
    });
}

/// The time for another attempt starts with the failure: a call that stayed silent until its limit
/// has used none of it.
#[test]
fn a_silent_append_is_sent_again() {
    let gate = Gate::default();
    let plan = MockPlan {
        append_gate: Some((0, gate.clone())),
        ..MockPlan::default()
    };
    block_on_paused_clock(async {
        let (mock, client, cancellation) = mock(plan).await;
        let operation = cancellation.begin();
        let answering = async {
            gate.0.notified().await;
            let started = Instant::now();
            gate.0.notified().await;
            assert!(started.elapsed() >= APPEND_TIMEOUT);
            // One for the abandoned call, and one for the second.
            gate.1.notify_one();
            gate.1.notify_one();
            std::future::pending::<()>().await;
        };
        tokio::select! {
            outcome = upload_one_row(client, &operation, TABLE) => {
                assert!(outcome.is_ok(), "the append was not sent again");
            }
            () = answering => {}
            () = passing_time(Duration::from_secs(1)) => {}
        }
        assert_eq!((mock.write_calls(), mock.written_rows()), ((1, 2), 1));
    });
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

/// A rejected row is reported by both the caller's row number and the service's index in the append.
/// The list is capped, and an index that makes no sense does not end in a panic.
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
             input row 40967 (row 7 of the append at stream offset 40960): bad value",
        ),
        (vec![row(i64::MAX)], 1, "of the append at stream offset 1): bad value"),
        ((0..25).map(row).collect(), 0, "; ... and 5 more"),
    ] {
        let failure = append_failure(TABLE, &AppendError::Rows(rows), offset);
        assert_eq!(failure.status, Status::InvalidData);
        assert!(failure.message.ends_with(expected), "{}", failure.message);
    }
}
