use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::time::Duration;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use tokio::time::Instant;

use super::*;
use crate::storage_api::{READ_TIMEOUT, RETRY_TIME, Status as RpcStatus};
use crate::test_support::errors::assert_failure;
use crate::test_support::grpc::{BodyStep, ScriptedBody, frame, ipc_messages, pb};
use crate::test_support::paused_runtime;

/// What one `ReadRows` call does, or all calls during an outage.
#[derive(Clone, Copy, Debug)]
enum ReadCall {
    /// Calls are refused for this long, from the first of them.
    Outage(Duration),
    /// This many one-row responses, then a transient failure.
    Break(usize),
    /// This many one-row responses, then silence.
    Stall(usize),
    /// A response without rows, then silence.
    StallWithoutRows,
    /// This many one-row responses, then the end of the stream.
    Finish(usize),
    /// One row whose bytes arrive one at a time, this far apart, then the end of the stream.
    Trickle(Duration),
}

fn batch_of(rows: usize) -> RecordBatch {
    let schema = Schema::new(vec![Field::new("value", DataType::Int64, false)]);
    RecordBatch::try_new(schema.into(), vec![Arc::new(Int64Array::from(vec![0; rows]))]).unwrap()
}

/// Serves `ReadRows` calls from a script.
struct ScriptedReads {
    calls: RefCell<VecDeque<ReadCall>>,
    outage: Cell<Option<Instant>>,
    /// The offset of each call that was not refused.
    offsets: RefCell<Vec<i64>>,
    /// How many one-row responses the calls sent.
    sent: Arc<std::sync::atomic::AtomicUsize>,
    /// A response with one row.
    response: Bytes,
}

impl ScriptedReads {
    fn new(script: &[ReadCall]) -> Self {
        let batch = batch_of(1);
        let (_, messages) = ipc_messages(batch.schema_ref(), std::slice::from_ref(&batch));
        let mut response = pb::message(4, &pb::message(1, &messages[0]));
        pb::int64_field(&mut response, 6, 1);
        Self {
            calls: RefCell::new(script.iter().copied().collect()),
            outage: Cell::default(),
            offsets: RefCell::default(),
            sent: Arc::default(),
            response: frame(&response),
        }
    }

    fn open(&self, offset: i64) -> std::future::Ready<Result<Responses, RpcError>> {
        let mut calls = self.calls.borrow_mut();
        if let Some(&ReadCall::Outage(duration)) = calls.front() {
            let began = self.outage.get().unwrap_or_else(Instant::now);
            self.outage.set(Some(began));
            if began.elapsed() < duration {
                return std::future::ready(Err(service_failure(Code::Unavailable)));
            }
            self.outage.set(None);
            calls.pop_front();
        }
        self.offsets.borrow_mut().push(offset);
        let body = self.body(calls.pop_front().expect("the script covers every call"));
        std::future::ready(Ok(Responses::new(reqwest::Body::wrap(body), READ_TIMEOUT)))
    }

    fn body(&self, call: ReadCall) -> ScriptedBody {
        let responses = |count| {
            let (response, sent) = (self.response.clone(), self.sent.clone());
            (0..count).map(move |_| {
                sent.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                BodyStep::Data(response.clone())
            })
        };
        let silence = BodyStep::Wait(Duration::MAX);
        match call {
            ReadCall::Outage(_) => unreachable!("a refused call has no body"),
            ReadCall::Break(count) => ScriptedBody::new(responses(count).chain([BodyStep::Status(14)])),
            ReadCall::Stall(count) => ScriptedBody::new(responses(count).chain([silence])),
            ReadCall::StallWithoutRows => {
                let response = BodyStep::Data(frame(&pb::int64_message(6, 0)));
                ScriptedBody::new([response, silence].into_iter())
            }
            ReadCall::Finish(count) => ScriptedBody::new(responses(count).chain([BodyStep::Status(0)])),
            ReadCall::Trickle(gap) => {
                let bytes = self.response.clone().into_iter();
                let steps = bytes.flat_map(move |byte| [BodyStep::Wait(gap), BodyStep::Data(vec![byte].into())]);
                ScriptedBody::new(steps.chain([BodyStep::Status(0)]))
            }
        }
    }

    async fn read(&self, sink: ResultSink) -> Result<(), ArrowError> {
        let schema = sink.schema.clone();
        read_stream(|offset| self.open(offset), &schema, &sink).await
    }
}

/// The ADBC error a failed read carries.
fn adbc_failure(failure: &ArrowError) -> &Error {
    let ArrowError::ExternalError(source) = failure else {
        panic!("expected an ADBC error: {failure}");
    };
    source.downcast_ref().expect("expected an ADBC error")
}

/// Reads `script` to its end on the paused clock: the outcome, how many rows were delivered, the
/// offset of each call that was not refused and how long it all took.
fn read_scripted(script: &[ReadCall]) -> (Result<(), ArrowError>, usize, Vec<i64>, Duration) {
    let reads = ScriptedReads::new(script);
    paused_runtime().block_on(async {
        let (sink, mut delivered) = ResultSink::for_test_reading(batch_of(0).schema());
        let draining = async {
            let mut rows = 0;
            while let Some(batch) = delivered.next().await {
                rows += batch.num_rows();
            }
            rows
        };
        let started = Instant::now();
        let (result, rows) = tokio::join!(reads.read(sink), draining);
        (result, rows, reads.offsets.take(), started.elapsed())
    })
}

/// A stream that breaks, is refused or stays silent resumes at the next unread row, for a minute from
/// the first failure. Only new rows restart that minute, which a silent call exceeds, so
/// `docs/QUERIES.md` can state when a read without rows ends. A response that arrives slowly is not
/// silent, however long it takes.
#[test]
fn a_stream_resumes_for_a_minute_without_rows() {
    use ReadCall::{Break, Finish, Outage, Stall, StallWithoutRows, Trickle};

    const LONGEST_WAIT: Duration = Duration::from_secs(4);
    let outage = Outage(RETRY_TIME - 2 * LONGEST_WAIT);
    let completed: [(&[ReadCall], &[i64], usize); 4] = [
        (&[Stall(2), Finish(1)], &[0, 2], 3),
        (&[Stall(1), Stall(1), Stall(1), Finish(1)], &[0, 1, 2, 3], 4),
        (&[outage, Break(1), outage, Break(1), outage, Finish(1)], &[0, 1, 2], 3),
        (&[Trickle(READ_TIMEOUT / 2)], &[0], 1),
    ];
    for (script, expected_offsets, expected_rows) in completed {
        let (result, rows, offsets, _) = read_scripted(script);
        result.unwrap();
        assert_eq!(
            (offsets.as_slice(), rows),
            (expected_offsets, expected_rows),
            "{script:?}"
        );
    }

    let silence = (Status::Timeout, "BigQuery did not answer within 120 seconds");
    let refusal = (Status::IO, "UNAVAILABLE");
    let twice_silent = 2 * READ_TIMEOUT;
    let failed: [(&[ReadCall], &[i64], _, Duration); 3] = [
        (&[StallWithoutRows; 2], &[0, 0], silence, twice_silent + LONGEST_WAIT),
        (
            &[Stall(0), outage, Stall(0)],
            &[0, 0],
            silence,
            twice_silent + RETRY_TIME,
        ),
        (&[Break(1), Outage(Duration::MAX)], &[0], refusal, RETRY_TIME),
    ];
    for (script, expected_offsets, (status, reason), latest) in failed {
        let (result, _, offsets, elapsed) = read_scripted(script);
        assert_failure(adbc_failure(&result.unwrap_err()), status, &[reason]);
        assert_eq!(offsets, expected_offsets, "{script:?}");
        let expected = latest - 2 * LONGEST_WAIT..=latest;
        assert!(expected.contains(&elapsed), "{script:?}: {elapsed:?}");
    }
}

/// A reader that stopped reading is not a stalled service. Streams of one result share a
/// connection's flow-control window, so a stream can go silent because its siblings' rows sit
/// unread. Only once the reader makes room does silence count, or the time it took. Nor do
/// responses pile up behind a reader that stopped.
#[test]
fn a_slow_reader_does_not_stall_its_stream() {
    use ReadCall::{Break, Finish, Stall};

    let full_pipelines = [
        vec![batch_of(0); crate::pipeline::QUERY_RESULT_BUFFER_SIZE],
        vec![batch_of(8 * 1024 * 1024)],
    ];
    for batches in full_pipelines {
        for (script, paused_offsets, paused_sent, offsets) in [
            (&[Break(0), Stall(0), Finish(1)][..], &[0, 0][..], 0, &[0, 0, 0][..]),
            (&[Finish(9)], &[0], 2, &[0]),
        ] {
            let reads = ScriptedReads::new(script);
            paused_runtime().block_on(async {
                let (sink, mut delivered) = ResultSink::for_test_reading(batch_of(0).schema());
                for batch in batches.clone() {
                    sink.deliver(batch).await.unwrap();
                }
                let mut reading = std::pin::pin!(reads.read(sink));
                tokio::select! {
                    result = &mut reading => panic!("the read ended early: {result:?}"),
                    () = tokio::time::sleep(READ_TIMEOUT * 5) => {}
                }
                assert_eq!(*reads.offsets.borrow(), paused_offsets);
                assert_eq!(reads.sent.load(std::sync::atomic::Ordering::Relaxed), paused_sent);

                let draining = async { while delivered.next().await.is_some() {} };
                tokio::join!(async { reading.await.unwrap() }, draining);
                assert_eq!(*reads.offsets.borrow(), offsets);
            });
        }
    }
}

fn service_failure(code: Code) -> RpcError {
    RpcError::Status(RpcStatus::new(code, ""))
}

/// BigQuery fails a row stream with `OUT_OF_RANGE` for a value it cannot convert to Arrow, such as
/// an INTERVAL whose time part overflows nanoseconds. That is a value that could not be cast, as
/// the REST path reports the same value, not a caller's invalid argument; other codes keep theirs.
#[test]
fn a_value_out_of_arrow_range_is_invalid_data() {
    let status = |code| adbc_failure(&read_rows_failure(&service_failure(code))).status;
    assert_eq!(status(Code::OutOfRange), Status::InvalidData);
    assert_eq!(status(Code::InvalidArgument), Status::InvalidArguments);
    assert_eq!(status(Code::NotFound), Status::NotFound);
}

/// Only refusals that leave the result readable over REST may become a REST read. A transport
/// failure the client already retried has to reach the caller rather than hide behind a slower
/// path that happens to work.
#[test]
fn only_refusals_rest_can_read_past_fall_back_to_rest() {
    for (code, lasting) in [
        (Code::PermissionDenied, Some(true)),
        (Code::Unimplemented, Some(true)),
        (Code::ResourceExhausted, Some(false)),
        (Code::InvalidArgument, Some(false)),
        (Code::Unavailable, None),
        (Code::DeadlineExceeded, None),
        (Code::NotFound, None),
        (Code::Internal, None),
        (Code::Unauthenticated, None),
    ] {
        assert_eq!(lasting_refusal(&service_failure(code)), lasting, "{code:?}");
    }
}

mod mock_reads {
    use adbc_core::CancelHandle;
    use arrow_array::StringArray;

    use super::*;
    use crate::cancellation::{Cancellation, OperationCancelHandle, operation_reader};
    use crate::test_support::cancellation::operation;
    use crate::test_support::grpc::{
        GOAWAY, INVALID_ARGUMENT, MockPlan, RESET, RESOURCE_EXHAUSTED, SILENCE, StorageMock, UNAVAILABLE,
    };

    /// Four batches of uneven width, so a resume offset that counted responses or batches
    /// instead of rows lands somewhere the mock refuses rather than somewhere plausible.
    const BATCH_ROWS: [i64; 4] = [2, 3, 4, 1];

    /// The client state addressing one scripted server.
    fn clients(mock: &StorageMock) -> Arc<ClientState> {
        ClientState::for_test_storage_at(mock.endpoint())
    }

    /// The table a scripted session reads, as it is now.
    fn destination() -> ResultTable {
        ResultTable {
            table: TableReference {
                project_id: "project".to_owned(),
                dataset_id: "dataset".to_owned(),
                table_id: "results".to_owned(),
            },
            job_end: None,
        }
    }

    /// Opens the reader one scripted session of at most `max_streams` hands out, as a statement
    /// returns it, with the scope that cancels it.
    fn cancellable_reader(
        runtime: &SharedRuntime,
        clients: &Arc<ClientState>,
        max_streams: i32,
        schema: SchemaRef,
    ) -> (Arc<Cancellation>, Box<dyn RecordBatchReader + Send + 'static>) {
        let (cancellation, operation) = operation(runtime, clients.clone());
        let job = JobReference::new("project", None, "job".to_owned());
        match reader(runtime, clients, &operation, max_streams, &job, &destination(), schema) {
            Ok(reader) => (cancellation, operation_reader(reader, operation)),
            Err(Failed(reason) | Refused(reason)) => panic!("the scripted session was not read: {reason:?}"),
        }
    }

    fn storage_reader(
        runtime: &SharedRuntime,
        clients: &Arc<ClientState>,
        max_streams: i32,
        schema: SchemaRef,
    ) -> Box<dyn RecordBatchReader + Send + 'static> {
        cancellable_reader(runtime, clients, max_streams, schema).1
    }

    /// A runtime, and the batches that every scripted session here serves with their schema.
    struct Fixture {
        runtime: SharedRuntime,
        schema: SchemaRef,
        batches: Vec<RecordBatch>,
    }

    impl Fixture {
        fn new() -> Self {
            let schema: SchemaRef = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("name", DataType::Utf8, true),
            ]));
            let mut next_id = 0;
            let batches = BATCH_ROWS.map(|rows| {
                let ids = next_id..next_id + rows;
                next_id += rows;
                let names: StringArray = ids
                    .clone()
                    .map(|id| (id % 3 != 0).then(|| format!("row-{id}")))
                    .collect();
                let ids = Int64Array::from_iter_values(ids);
                RecordBatch::try_new(schema.clone(), vec![Arc::new(ids), Arc::new(names)]).unwrap()
            });
            Self {
                runtime: crate::runtime::new_runtime().unwrap(),
                schema,
                batches: batches.into(),
            }
        }

        /// Opens a session on `table` that has to be refused, and returns why.
        fn refusal(&self, clients: &Arc<ClientState>, max_streams: i32, table: &ResultTable) -> Error {
            let (_cancellation, operation) = operation(&self.runtime, clients.clone());
            let job = JobReference::new("project", None, "job".to_owned());
            let schema = self.schema.clone();
            match reader(&self.runtime, clients, &operation, max_streams, &job, table, schema) {
                Err(Refused(reason)) => reason,
                Err(Failed(failure)) => panic!("REST could still read the result: {failure}"),
                Ok(_) => panic!("expected a fallback to REST"),
            }
        }

        /// A server that sends the batches, after `edit` has adjusted its plan. A response without rows
        /// follows the first, as BigQuery sends them too.
        fn mock(&self, edit: impl FnOnce(&mut MockPlan)) -> StorageMock {
            let (read_schema, messages) = ipc_messages(&self.schema, &self.batches);
            let mut read_responses: Vec<_> = BATCH_ROWS.into_iter().zip(messages).collect();
            read_responses.insert(1, (0, Vec::new()));
            let mut plan = MockPlan {
                read_schema,
                read_responses,
                ..MockPlan::default()
            };
            edit(&mut plan);
            StorageMock::start(&self.runtime, plan)
        }

        /// Reads one scripted session to completion, returning the batches it delivered.
        fn read(&self, mock: &StorageMock) -> Result<Vec<RecordBatch>, ArrowError> {
            self.read_streams(mock, 1)
        }

        /// The same for a session of up to `max_streams`.
        fn read_streams(&self, mock: &StorageMock, max_streams: i32) -> Result<Vec<RecordBatch>, ArrowError> {
            storage_reader(&self.runtime, &clients(mock), max_streams, self.schema.clone()).collect()
        }
    }

    /// The unread rows of a paused result fill the receive window of its connection, so no other
    /// result may share it. One that was read to its end leaves its connection to the next.
    #[test]
    fn a_connection_serves_one_result_at_a_time() {
        let fixture = Fixture::new();
        let mock = fixture.mock(|plan| plan.read_breaks = vec![(1, SILENCE)]);
        let clients = clients(&mock);
        let open = || storage_reader(&fixture.runtime, &clients, 1, fixture.schema.clone());
        let mut paused = open();
        paused.next().unwrap().unwrap();
        for _ in 0..2 {
            assert_eq!(open().collect::<Result<Vec<_>, _>>().unwrap(), fixture.batches);
        }
        assert_eq!(mock.connections(), 2);
        // One that was released early does not leave its connection.
        drop(paused);
        let _two = (open(), open());
        assert_eq!(mock.connections(), 3);
    }

    /// The decision precedes reading rows, so the completed query is still there for REST.
    #[test]
    fn an_unusable_session_schema_falls_back() {
        let fixture = Fixture::new();
        let name_type = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
        let dictionary = Schema::new(vec![Field::new("name", name_type, true)]);
        let mut undecodable = Vec::new();
        arrow_ipc::writer::StreamWriter::try_new(&mut undecodable, &dictionary)
            .unwrap()
            .finish()
            .unwrap();
        let (other, _) = ipc_messages(&Schema::empty(), &[]);
        for (read_schema, status) in [
            (undecodable, Status::InvalidData),
            (vec![0xff; 3], Status::InvalidData),
            (Vec::new(), Status::InvalidData),
            (other, Status::NotImplemented),
        ] {
            let mock = fixture.mock(|plan| plan.read_schema = read_schema);
            assert_eq!(fixture.refusal(&clients(&mock), 1, &destination()).status, status);
            assert!(mock.read_offsets().is_empty());
        }
    }

    /// More streams than requested would lose the order of the rows or exhaust memory.
    #[test]
    fn an_unusable_number_of_streams_falls_back() {
        let fixture = Fixture::new();
        for (max_streams, granted) in [(1, 0), (1, 2), (3, 4)] {
            let mock = fixture.mock(|plan| plan.read_stream_count = Some(granted));
            let refusal = fixture.refusal(&clients(&mock), max_streams, &destination());
            assert_failure(&refusal, Status::InvalidData, &[&format!("{granted} streams")]);
            assert_eq!(mock.session_stream_limits(), [i64::from(max_streams)]);
            assert!(mock.read_offsets().is_empty());
        }
    }

    /// The default endpoint is in `googleapis.com`, and must not see another universe's token.
    #[test]
    fn another_universe_needs_a_storage_endpoint() {
        let fixture = Fixture::new();
        let mut config = crate::clients::other_universe_config();
        let clients = ClientState::for_test_with(&config);
        assert_failure(
            &fixture.refusal(&clients, 1, &destination()),
            Status::InvalidArguments,
            &["universe", "bigquery.storage_endpoint"],
        );

        config.endpoints.storage = Some(crate::test_support::UNREACHABLE_ENDPOINT.into());
        let clients = ClientState::for_test_with(&config);
        let client = clients.storage_client(&fixture.runtime);
        fixture.runtime.block_on(client).unwrap();
    }

    /// The query has already finished, so one lost `CreateReadSession` must not fail it. Every attempt
    /// at either call identifies the driver and its caller.
    #[test]
    fn every_attempt_carries_the_user_agent() {
        let fixture = Fixture::new();
        let mock = fixture.mock(|plan| {
            plan.session_refusals = vec![UNAVAILABLE];
            plan.read_open_refusals = vec![UNAVAILABLE];
        });
        let mut config = crate::clients::test_config();
        config.user_agent = Some("my-app/1.0".into());
        config.endpoints.storage = Some(mock.endpoint().into());
        let clients = ClientState::for_test_with(&config);
        let reader = storage_reader(&fixture.runtime, &clients, 1, fixture.schema.clone());
        assert_eq!(reader.collect::<Result<Vec<_>, _>>().unwrap(), fixture.batches);
        let agent = format!("bigquery-adbc/{} my-app/1.0", env!("CARGO_PKG_VERSION"));
        assert_eq!(mock.headers("user-agent"), vec![agent; 4]);
    }

    /// A destination naming one partition carries a table decorator, which `CreateReadSession`
    /// refuses with `INVALID_ARGUMENT` (verified live), so its rows are read over REST instead.
    #[test]
    fn a_single_partition_is_read_over_rest() {
        let fixture = Fixture::new();
        let mock = fixture.mock(|_| {});
        let mut table = destination();
        table.table.table_id = "results$20240101".to_owned();
        let refusal = fixture.refusal(&clients(&mock), 1, &table);
        assert_eq!(refusal.status, Status::NotImplemented);
        assert!(mock.read_offsets().is_empty());
    }

    /// `CreateReadSession` answers `INVALID_ARGUMENT` for some tables REST reads fine, such as a
    /// destination with `require_partition_filter` (verified live), so the result is read over
    /// REST. The refusal concerns that table, not the credentials, so it is not cached. Neither is a
    /// spent quota for sessions, which REST does not wait for.
    #[test]
    fn a_refused_session_does_not_disable_storage_read() {
        let fixture = Fixture::new();
        for (code, status) in [
            (INVALID_ARGUMENT, Status::InvalidArguments),
            (RESOURCE_EXHAUSTED, Status::IO),
        ] {
            let mock = fixture.mock(|plan| plan.session_refusals = vec![code]);
            let clients = clients(&mock);
            assert_eq!(fixture.refusal(&clients, 1, &destination()).status, status);
            assert!(!clients.storage_read_disabled("project"));
            assert_eq!(mock.calls("CreateReadSession"), 1);
            assert!(mock.read_offsets().is_empty());
        }
    }

    /// A stream that breaks after its first two batches, or does not open, is resumed at the next row.
    /// A transport that breaks can lose responses that had not been read yet.
    #[test]
    fn an_interrupted_stream_delivers_every_row_once() {
        let fixture = Fixture::new();
        let [first, second, ..] = BATCH_ROWS;
        let every = [first + second];
        let any = [0, first, first + second];
        for (code, resumed) in [
            (UNAVAILABLE, &every[..]),
            (RESOURCE_EXHAUSTED, &every),
            (RESET, &any),
            (GOAWAY, &any),
        ] {
            let broken = fixture.mock(|plan| plan.read_breaks = vec![(3, code)]);
            assert_eq!(fixture.read(&broken).unwrap(), fixture.batches);
            let offsets = broken.read_offsets();
            assert!(
                matches!(offsets[..], [0, offset] if resumed.contains(&offset)),
                "{code}: {offsets:?}"
            );
        }
        let refused = fixture.mock(|plan| plan.read_open_refusals = vec![RESOURCE_EXHAUSTED]);
        assert_eq!(fixture.read(&refused).unwrap(), fixture.batches);
        assert_eq!(refused.read_offsets(), [0, 0]);
    }

    /// A status unrelated to a transient failure is reported, not replayed, whether it ends an
    /// established stream or refuses the first open: no second `ReadRows` is opened.
    #[test]
    fn a_final_status_does_not_reopen_the_stream() {
        let fixture = Fixture::new();
        let plans: [fn(&mut MockPlan); 2] = [
            |plan| plan.read_breaks = vec![(2, INVALID_ARGUMENT)],
            |plan| plan.read_open_refusals = vec![INVALID_ARGUMENT],
        ];
        for edit in plans {
            let mock = fixture.mock(edit);
            let failure = fixture.read(&mock).unwrap_err().to_string();
            assert!(failure.contains("Storage Read rows"), "{failure}");
            assert_eq!(mock.read_offsets(), vec![0]);
        }
    }

    /// The streams serve the same responses, in parallel.
    #[test]
    fn a_session_reads_every_stream_it_is_granted() {
        let fixture = Fixture::new();
        let mock = fixture.mock(|plan| plan.read_stream_count = Some(3));
        let delivered = fixture.read_streams(&mock, 3).unwrap();
        assert_eq!(delivered.len(), 3 * BATCH_ROWS.len());
        for batch in &fixture.batches {
            assert_eq!(delivered.iter().filter(|other| *other == batch).count(), 3);
        }
        let mut streams = mock.read_stream_calls();
        streams.sort();
        streams.dedup();
        assert_eq!((streams.len(), mock.read_offsets()), (3, vec![0; 3]));
    }

    /// One stream of a parallel read failing for good fails the whole read and drops the calls of
    /// the others, which would otherwise stay open while their streams are silent.
    #[test]
    fn one_failed_stream_ends_a_parallel_read() {
        let fixture = Fixture::new();
        let (closed, mut calls) = tokio::sync::mpsc::unbounded_channel();
        let mock = fixture.mock(|plan| {
            plan.read_stream_count = Some(3);
            plan.read_breaks = vec![(0, SILENCE), (0, SILENCE), (0, INVALID_ARGUMENT)];
            plan.read_closed = Some(closed);
        });
        let failure = fixture.read_streams(&mock, 3).unwrap_err().to_string();
        // The stream's own error, not a `JoinError` from the abort and not a cancellation.
        assert!(failure.contains("Storage Read rows: INVALID_ARGUMENT"), "{failure}");
        fixture.runtime.block_on(async {
            for _ in 0..3 {
                let call = tokio::time::timeout(Duration::from_secs(10), calls.recv());
                call.await.expect("a silent stream was left open").unwrap();
            }
        });
        assert_eq!(mock.read_offsets(), [0; 3]);
    }

    /// A row count decides where a broken stream resumes, so one that is not that of the rows sent
    /// would lose or repeat some. A response may lack a batch only if it reports no rows.
    #[test]
    fn a_wrong_row_count_fails_before_its_batch() {
        let fixture = Fixture::new();
        for (response, rows) in [(0, -1), (0, 0), (0, 1), (0, 3), (0, i64::MAX), (1, 3), (1, -1)] {
            let mock = fixture.mock(|plan| plan.read_responses[response].0 = rows);
            let reader = storage_reader(&fixture.runtime, &clients(&mock), 1, fixture.schema.clone());
            let mut items: Vec<_> = reader.collect();
            let failure = items.pop().unwrap().unwrap_err();
            assert_failure(
                adbc_failure(&failure),
                Status::InvalidData,
                &[&format!("reported {rows} rows, but")],
            );
            assert_eq!(items.len(), response, "{rows} rows");
            assert_eq!(mock.read_offsets(), [0], "invalid data must not be retried");
        }
    }

    /// A cancel ends the wait for a silent service, or for one that refuses calls, and is reported
    /// rather than taken for the end of the rows.
    #[test]
    fn a_cancel_ends_a_waiting_read() {
        let fixture = Fixture::new();
        let plans: [fn(&mut MockPlan); 2] = [
            |plan| plan.read_breaks = vec![(0, SILENCE)],
            |plan| plan.read_open_refusals = vec![UNAVAILABLE; 100],
        ];
        for edit in plans {
            let mock = fixture.mock(edit);
            let (cancellation, mut reader) =
                cancellable_reader(&fixture.runtime, &clients(&mock), 1, fixture.schema.clone());
            let started = std::time::Instant::now();
            let failure = std::thread::scope(|scope| {
                scope.spawn(|| {
                    std::thread::sleep(Duration::from_millis(50));
                    OperationCancelHandle(cancellation).try_cancel().unwrap();
                });
                reader.next().expect("a cancelled read must not just end").unwrap_err()
            });
            assert_failure(adbc_failure(&failure), Status::Cancelled, &[]);
            assert!(started.elapsed() < RETRY_TIME / 2);
        }
    }
}
