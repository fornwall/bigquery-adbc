use bytes::Bytes;

use super::*;
use crate::storage_api::{READ_TIMEOUT, Status as RpcStatus};
use crate::test_support::errors::assert_failure;
use crate::test_support::grpc::{BodyStep, ScriptedBody, frame, pb};

/// What one `ReadRows` call does.
#[derive(Clone, Copy, Debug)]
enum ReadCall {
    /// This many one-row responses, then silence.
    Stall(usize),
    /// A response without rows, then silence.
    StallWithoutRows,
    /// This many one-row responses, then the end of the stream.
    Finish(usize),
    /// One row whose bytes arrive one at a time, this far apart, then the end of the stream.
    Trickle(Duration),
}

impl ReadCall {
    fn body(self) -> ScriptedBody {
        fn response() -> Bytes {
            let mut response = pb::message(4, &pb::message(1, &[0]));
            pb::int64_field(&mut response, 6, 1);
            frame(&response)
        }
        let responses = |count| (0..count).map(|_| BodyStep::Data(response()));
        match self {
            Self::Stall(count) => ScriptedBody::new(responses(count).chain([BodyStep::Wait(Duration::MAX)])),
            Self::StallWithoutRows => {
                let response = BodyStep::Data(frame(&pb::int64_message(6, 0)));
                ScriptedBody::new([response, BodyStep::Wait(Duration::MAX)].into_iter())
            }
            Self::Finish(count) => ScriptedBody::new(responses(count).chain([BodyStep::Status(0)])),
            Self::Trickle(gap) => {
                let bytes = response().into_iter();
                let steps = bytes.flat_map(move |byte| [BodyStep::Wait(gap), BodyStep::Data(vec![byte].into())]);
                ScriptedBody::new(steps.chain([BodyStep::Status(0)]))
            }
        }
    }
}

/// Serves `ReadRows` calls from a script, and records each call's offset and how often a response
/// was asked for.
#[derive(Debug)]
struct ScriptedReads {
    calls: std::sync::Mutex<std::collections::VecDeque<ReadCall>>,
    offsets: std::sync::Mutex<Vec<i64>>,
    polls: Arc<std::sync::atomic::AtomicUsize>,
}

impl ScriptedReads {
    fn new(script: &[ReadCall]) -> Self {
        Self {
            calls: std::sync::Mutex::new(script.iter().copied().collect()),
            offsets: std::sync::Mutex::default(),
            polls: Arc::default(),
        }
    }

    fn open(&self, offset: i64) -> std::future::Ready<std::result::Result<RowStream, RpcError>> {
        crate::lock(&self.offsets).push(offset);
        let call = crate::lock(&self.calls)
            .pop_front()
            .expect("the script covers every call");
        let body = call.body().counting_polls(self.polls.clone());
        std::future::ready(Ok(RowStream::scripted(reqwest::Body::wrap(body))))
    }

    /// Receives the stream as the read pipeline does.
    async fn receive(
        &self,
        sender: tokio::sync::mpsc::Sender<(Buffer, i64)>,
        sink: &ResultSink,
    ) -> std::result::Result<(), ArrowError> {
        receive_rows(|offset| self.open(offset), "stream", sender, sink).await
    }

    fn offsets(&self) -> Vec<i64> {
        crate::lock(&self.offsets).clone()
    }

    fn polls(&self) -> usize {
        self.polls.load(std::sync::atomic::Ordering::Relaxed)
    }
}

/// The ADBC error a failed read carries.
fn adbc_failure(failure: &ArrowError) -> &adbc_core::error::Error {
    let ArrowError::ExternalError(source) = failure else {
        panic!("expected an ADBC error: {failure}");
    };
    source.downcast_ref().expect("expected an ADBC error")
}

/// A runtime whose clock jumps to the next timer whenever every task is idle.
fn paused_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
}

/// Reserving a queue slot before polling means a full wire queue materializes no further response.
/// Either way of stopping the stage then releases a pending poll without making another.
#[test]
fn a_stopped_stage_polls_no_further_responses() {
    use std::future::Future;
    use std::task::{Context, Poll, Waker};

    // A stream that always has another response, then one that never does.
    for (call, queued) in [(ReadCall::Finish(usize::MAX), 1), (ReadCall::Stall(0), 0)] {
        for cancel in [false, true] {
            let reads = ScriptedReads::new(&[call]);
            crate::runtime::new_runtime().unwrap().block_on(async {
                let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
                let sink = ResultSink::for_test();
                let mut receiving = std::pin::pin!(reads.receive(sender, &sink));
                let mut context = Context::from_waker(Waker::noop());

                assert!(receiving.as_mut().poll(&mut context).is_pending());
                assert_eq!((receiver.len(), reads.polls()), (queued, 1));
                if queued == 1 {
                    assert_eq!(receiver.try_recv().unwrap().1, 1);
                    assert!(receiving.as_mut().poll(&mut context).is_pending());
                    assert_eq!((receiver.len(), reads.polls()), (1, 2));
                }

                let polls = reads.polls();
                if cancel {
                    sink.cancellation.cancel_local();
                } else {
                    receiver.close();
                }
                assert!(matches!(receiving.as_mut().poll(&mut context), Poll::Ready(Ok(()))));
                assert_eq!(reads.polls(), polls);
            });
        }
    }
}

/// Reads `script` to its end on the paused clock: the outcome, the rows received, the offset of
/// each call and how long it all took.
fn receive_scripted(script: &[ReadCall]) -> (std::result::Result<(), ArrowError>, i64, Vec<i64>, Duration) {
    let reads = ScriptedReads::new(script);
    paused_runtime().block_on(async {
        let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
        let sink = ResultSink::for_test();
        let draining = async {
            let mut rows = 0;
            while let Some((_, count)) = receiver.recv().await {
                rows += count;
            }
            rows
        };
        let started = tokio::time::Instant::now();
        let (result, rows) = tokio::join!(reads.receive(sender, &sink), draining);
        (result, rows, reads.offsets(), started.elapsed())
    })
}

/// A silent stream is a failed attempt like any other: it resumes at the next unread row, and
/// spends the same allowance, which `docs/QUERIES.md` totals and only new rows restore. A response
/// that arrives slowly is not silent, however long it takes.
#[test]
fn a_silent_read_stream_resumes_and_then_exhausts_its_allowance() {
    use ReadCall::{Finish, Stall, StallWithoutRows, Trickle};

    let attempts = usize::try_from(READ_ROWS_RESUME_ATTEMPTS).unwrap() + 1;
    let silent = vec![Stall(0); attempts];
    let without_rows = vec![StallWithoutRows; attempts];
    let restarts = vec![0; attempts];
    let restored = [Stall(1), Stall(0), Stall(0), Stall(1), Stall(0), Stall(0), Finish(1)];
    let cases: [(&[ReadCall], &[i64], i64, bool); 5] = [
        (&[Stall(2), Finish(1)], &[0, 2], 3, true),
        (&restored, &[0, 1, 1, 1, 2, 2, 2], 3, true),
        (&[Trickle(READ_TIMEOUT / 2)], &[0], 1, true),
        (&silent, &restarts, 0, false),
        (&without_rows, &restarts, 0, false),
    ];
    for (script, expected_offsets, expected_rows, completes) in cases {
        let (result, rows, offsets, elapsed) = receive_scripted(script);
        assert_eq!(offsets, expected_offsets, "{script:?}");
        assert_eq!(rows, expected_rows, "{script:?}");
        if completes {
            result.unwrap();
            continue;
        }
        let fragments = ["BigQuery did not answer within 120 seconds"];
        assert_failure(adbc_failure(&result.unwrap_err()), Status::Timeout, &fragments);
        // The four backoffs add at most 3.75 s.
        let silence = READ_TIMEOUT * (READ_ROWS_RESUME_ATTEMPTS + 1);
        assert!(
            (silence..silence + Duration::from_secs(4)).contains(&elapsed),
            "{elapsed:?}"
        );
    }
}

/// A reader that stopped reading is not a stalled service. Streams of one result share a
/// connection's flow-control window, so a stream can go silent because its siblings' rows sit
/// unread, and a queue the decoder has not emptied stops this stream being polled at all. Only
/// once the reader makes room does silence count.
#[test]
fn a_read_stream_is_not_stalled_while_the_reader_holds_it_back() {
    let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
        "value",
        arrow_schema::DataType::Int64,
        false,
    )]));
    let tiny = arrow_array::RecordBatch::new_empty(schema.clone());
    let huge = arrow_array::RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(arrow_array::Int64Array::from(vec![0_i64; 8 * 1024 * 1024]))],
    )
    .unwrap();
    let silence = READ_TIMEOUT * (READ_ROWS_RESUME_ATTEMPTS + 2);
    let full_pipelines = [vec![tiny; crate::pipeline::QUERY_RESULT_BUFFER_SIZE], vec![huge]];
    for batches in full_pipelines {
        let reads = ScriptedReads::new(&[ReadCall::Stall(0), ReadCall::Finish(1)]);
        paused_runtime().block_on(async {
            let (sink, mut delivered) = ResultSink::for_test_reading(schema.clone());
            for batch in batches {
                assert!(sink.deliver(batch).await);
            }
            // Room for the payload and for the reservation that then finds the stream's end.
            let (sender, _receiver) = tokio::sync::mpsc::channel(2);
            let mut receiving = std::pin::pin!(reads.receive(sender, &sink));
            tokio::select! {
                result = &mut receiving => panic!("the read ended early: {result:?}"),
                () = tokio::time::sleep(silence) => {}
            }
            assert_eq!(reads.offsets(), [0]);

            delivered.next().await.unwrap();
            receiving.await.unwrap();
            assert_eq!(reads.offsets(), [0, 0]);
        });
    }

    // One response fills the wire queue, so the next one is not even being waited for.
    let reads = ScriptedReads::new(&[ReadCall::Finish(2)]);
    paused_runtime().block_on(async {
        let (sender, _receiver) = tokio::sync::mpsc::channel(1);
        let sink = ResultSink::for_test();
        tokio::select! {
            result = reads.receive(sender, &sink) => panic!("the read ended early: {result:?}"),
            () = tokio::time::sleep(silence) => {}
        }
    });
    assert_eq!(reads.offsets(), [0]);
}

fn service_failure(code: Code) -> RpcError {
    RpcError::Status(RpcStatus::new(code, ""))
}

fn refusal(code: Code) -> Option<SessionRefusal> {
    session_refusal(&service_failure(code))
}

/// BigQuery fails a row stream with `OUT_OF_RANGE` for a value it cannot convert to Arrow, such as
/// an INTERVAL whose time part overflows nanoseconds. That is a value that could not be cast, as
/// the REST path reports the same value, not a caller's invalid argument; other codes keep theirs.
#[test]
fn a_row_stream_value_out_of_arrow_range_is_invalid_data() {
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
    for code in [Code::PermissionDenied, Code::Unimplemented] {
        assert!(matches!(refusal(code), Some(SessionRefusal::Permanent)));
    }
    for code in [Code::ResourceExhausted, Code::InvalidArgument] {
        assert!(matches!(refusal(code), Some(SessionRefusal::Transient)));
    }

    for code in [
        Code::Unavailable,
        Code::DeadlineExceeded,
        Code::NotFound,
        Code::Internal,
        Code::Unauthenticated,
    ] {
        assert!(
            refusal(code).is_none(),
            "{code:?} must be reported, not silently read over REST"
        );
    }
}

/// The resume waits are bounded in aggregate, not only within one burst of failures.
///
/// A peer that breaks the stream after every response earns a fresh backoff each time, because
/// rows arrived in between. The bound is on waiting, not on resumes, so it cannot fail a slow read:
/// once it is spent, resumes continue without waiting.
#[test]
fn the_aggregate_resume_wait_is_bounded_however_often_progress_resets_the_backoff() {
    let mut budget = ResumeBudget::new();
    let mut total = Duration::ZERO;
    for _ in 0..10_000 {
        // Each break follows a row-carrying response, which is what restarts the backoff.
        budget.failures = 0;
        total += budget.spend_attempt();
    }
    assert_eq!(total, READ_ROWS_RESUME_DELAY_BUDGET);
    assert_eq!(budget.delay_budget, Duration::ZERO);
    // Progress also restores the consecutive-failure allowance.
    assert!(budget.failures < READ_ROWS_RESUME_ATTEMPTS);
    // Spent is not failed: the next resume still happens, it just no longer waits.
    budget.failures = 0;
    assert_eq!(budget.spend_attempt(), Duration::ZERO);
}

/// Each wait is jittered below its step's cap, so streams broken together do not reopen together,
/// and the cap doubles per consecutive failure from 250 ms to at most 2 s.
#[test]
fn resume_waits_are_jittered_below_a_doubling_cap() {
    let mut budget = ResumeBudget::new();
    let waits: Vec<Duration> = (0..READ_ROWS_RESUME_ATTEMPTS).map(|_| budget.spend_attempt()).collect();
    for (wait, cap_ms) in waits.iter().zip([250, 500, 1_000, 2_000]) {
        assert!(*wait <= Duration::from_millis(cap_ms), "{waits:?}");
    }
    let firsts: std::collections::HashSet<Duration> = (0..32).map(|_| ResumeBudget::new().spend_attempt()).collect();
    assert!(firsts.len() > 1, "32 first waits were all {firsts:?}");
}

/// Everything one scripted Storage Read needs: a mock server, a client state pointed at it, and
/// the canonical schema its session declares.
mod mock_reads {
    use std::result::Result;

    use adbc_core::CancelHandle;
    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};

    use super::*;
    use crate::cancellation::{Cancellation, OperationCancelHandle, operation_reader};
    use crate::config::ServiceEndpointKind;
    use crate::test_support::grpc::{
        GOAWAY, INVALID_ARGUMENT, MockPlan, RESET, RESOURCE_EXHAUSTED, ReadEvent, SILENCE, StorageMock, UNAVAILABLE,
        ipc_messages,
    };

    /// Four batches of uneven width, so a resume offset that counted responses or batches
    /// instead of rows lands somewhere the mock refuses rather than somewhere plausible.
    const BATCH_ROWS: [i64; 4] = [2, 3, 4, 1];

    fn fixture_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]))
    }

    fn fixture_batches(schema: &SchemaRef) -> Vec<RecordBatch> {
        let mut next_id = 0;
        BATCH_ROWS
            .iter()
            .map(|rows| {
                let ids = (next_id..next_id + rows).collect::<Vec<_>>();
                next_id += rows;
                let names = ids
                    .iter()
                    .map(|id| (id % 3 != 0).then(|| format!("row-{id}")))
                    .collect::<Vec<_>>();
                RecordBatch::try_new(
                    schema.clone(),
                    vec![Arc::new(Int64Array::from(ids)), Arc::new(StringArray::from(names))],
                )
                .unwrap()
            })
            .collect()
    }

    /// The plan a whole read runs from: the four row-carrying responses, with a stats-only
    /// response spliced in after the first. A response reporting no rows must not move the
    /// resume offset, and BigQuery sends them.
    fn read_plan(schema: &SchemaRef, batches: &[RecordBatch]) -> MockPlan {
        let (read_schema, messages) = ipc_messages(schema, batches);
        let mut read_responses = messages
            .into_iter()
            .zip(BATCH_ROWS)
            .map(|(message, rows)| (rows, message))
            .collect::<Vec<_>>();
        read_responses.insert(1, (0, Vec::new()));
        MockPlan {
            read_schema,
            read_responses,
            ..MockPlan::default()
        }
    }

    /// The client state addressing one scripted server.
    fn clients(mock: &StorageMock) -> Arc<ClientState> {
        ClientState::for_test_at(ServiceEndpointKind::Storage, mock.endpoint())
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

    /// Opens the reader one scripted session of at most `max_streams` hands out, under `operation`
    /// when the test is about what cancelling it does.
    fn storage_reader(
        runtime: &SharedRuntime,
        clients: &Arc<ClientState>,
        operation: Option<&Operation>,
        max_streams: i32,
        schema: SchemaRef,
    ) -> Box<dyn RecordBatchReader + Send + 'static> {
        match reader(
            runtime,
            clients,
            operation,
            max_streams,
            &JobReference::new("project", None, "job".to_owned()),
            destination(),
            schema,
        )
        .unwrap()
        {
            Opened::Reader(reader) => reader,
            Opened::Fallback(reason) => panic!("the scripted session fell back: {reason:?}"),
        }
    }

    /// The status a read that fell back to REST would report if REST could not read it either.
    fn fallback_status(opened: adbc_core::error::Result<Opened>) -> Status {
        match opened.unwrap() {
            Opened::Fallback(reason) => reason.status,
            Opened::Reader(_) => panic!("expected a fallback to REST"),
        }
    }

    /// A runtime, the fixture schema, and the batches every scripted session here serves.
    struct Fixture {
        runtime: SharedRuntime,
        schema: SchemaRef,
        batches: Vec<RecordBatch>,
    }

    impl Fixture {
        fn new() -> Self {
            let schema = fixture_schema();
            let batches = fixture_batches(&schema);
            Self {
                runtime: crate::runtime::new_runtime().unwrap(),
                schema,
                batches,
            }
        }

        /// Opens a session on `table` at `clients`, keeping the fallback decision for the test.
        fn open(
            &self,
            clients: &Arc<ClientState>,
            max_streams: i32,
            table: ResultTable,
        ) -> adbc_core::error::Result<Opened> {
            reader(
                &self.runtime,
                clients,
                None,
                max_streams,
                &JobReference::new("project", None, "job".to_owned()),
                table,
                self.schema.clone(),
            )
        }

        /// A server scripted with the whole-read plan, after `edit` has adjusted it.
        fn mock(&self, edit: impl FnOnce(&mut MockPlan)) -> StorageMock {
            let mut plan = read_plan(&self.schema, &self.batches);
            edit(&mut plan);
            StorageMock::start(&self.runtime, plan)
        }

        /// Reads one scripted session to completion, returning the batches it delivered.
        fn read(&self, mock: &StorageMock) -> Result<Vec<RecordBatch>, ArrowError> {
            self.read_streams(mock, 1)
        }

        /// The same for a session of up to `max_streams`.
        fn read_streams(&self, mock: &StorageMock, max_streams: i32) -> Result<Vec<RecordBatch>, ArrowError> {
            storage_reader(&self.runtime, &clients(mock), None, max_streams, self.schema.clone()).collect()
        }
    }

    /// Unread responses use up the flow-control window of their connection, which four would fill.
    /// Wait until each actually runs out of send capacity, then require another result to open
    /// its session and finish without draining those responses. Releasing them must reset their
    /// RPCs, leaving no background download held up by the abandoned results.
    #[test]
    fn paused_results_do_not_block_other_results_or_new_sessions() {
        let runtime = crate::runtime::new_runtime().unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("value", DataType::Utf8, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringArray::from(vec!["x".repeat(12 << 20)]))],
        )
        .unwrap();
        let (read_schema, messages) = ipc_messages(&schema, std::slice::from_ref(&batch));
        let (events, mut observed) = tokio::sync::mpsc::unbounded_channel();
        let mock = StorageMock::start(
            &runtime,
            MockPlan {
                read_schema,
                read_responses: vec![(1, messages.into_iter().next().unwrap())],
                read_events: Some(events),
                ..MockPlan::default()
            },
        );
        let clients = clients(&mock);
        runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(10), async {
                let mut paused = Vec::new();
                for call in 0..4 {
                    let client = clients.read_client(&runtime).await.unwrap();
                    let stream = "projects/p/locations/l/sessions/mock/streams/0";
                    let responses = client.read_rows(stream, 0).await.unwrap();
                    paused.push((client, responses));
                    assert_eq!(observed.recv().await, Some(ReadEvent::Blocked(call)));
                }

                let (runtime, clients) = (runtime.clone(), clients.clone());
                let batches = tokio::task::spawn_blocking(move || {
                    storage_reader(&runtime, &clients, None, 1, schema).collect::<Result<Vec<_>, ArrowError>>()
                })
                .await
                .unwrap()
                .unwrap();
                assert_eq!(batches, [batch]);

                drop(paused);
                let mut closed = std::collections::HashSet::new();
                while closed.len() < 5 {
                    match observed.recv().await {
                        Some(ReadEvent::Closed(call)) => assert!(closed.insert(call)),
                        Some(ReadEvent::Blocked(4)) => {}
                        event => panic!("expected each RPC to close, received {event:?}"),
                    }
                }
            })
            .await
            .expect("paused results must not block an independent read or its session");
        });
        assert_eq!(mock.read_offsets(), [0; 5]);
        assert_eq!(mock.session_user_agents().len(), 1);
    }

    #[test]
    fn unsupported_session_schemas_fall_back_but_malformed_schemas_fail() {
        let fixture = Fixture::new();
        let dictionary_schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "name",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                true,
            ),
        ]);
        let mut dictionary_ipc = Vec::new();
        arrow_ipc::writer::StreamWriter::try_new(&mut dictionary_ipc, &dictionary_schema)
            .unwrap()
            .finish()
            .unwrap();

        for (encoded, fallback) in [(dictionary_ipc, true), (vec![0xff; 3], false)] {
            let mock = fixture.mock(|plan| plan.read_schema = encoded);
            let result = fixture.open(&clients(&mock), 1, destination());
            if fallback {
                assert_eq!(fallback_status(result), Status::NotImplemented);
            } else {
                let Err(failure) = result else {
                    panic!("malformed IPC must remain an error");
                };
                assert_eq!(failure.status, Status::InvalidData);
                assert!(failure.message.contains("truncated Arrow IPC message prefix"));
            }
            // Both decisions precede reading rows; the completed query remains available to REST.
            assert!(mock.read_offsets().is_empty());
        }
    }

    /// More streams than requested would lose the order of the rows or exhaust memory.
    #[test]
    fn an_unusable_number_of_streams_falls_back() {
        let fixture = Fixture::new();
        for (max_streams, granted) in [(1, 0), (1, 2), (3, 4)] {
            let mock = fixture.mock(|plan| plan.read_stream_count = Some(granted));
            let opened = fixture.open(&clients(&mock), max_streams, destination());
            assert_eq!(
                fallback_status(opened),
                Status::InvalidData,
                "{granted} of {max_streams}"
            );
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
        let Opened::Fallback(refusal) = fixture.open(&clients, 1, destination()).unwrap() else {
            panic!("expected a fallback to REST");
        };
        assert_failure(
            &refusal,
            Status::InvalidArguments,
            &["universe", "bigquery.storage_endpoint"],
        );

        config.endpoints.set(
            ServiceEndpointKind::Storage,
            Some(crate::test_support::UNREACHABLE_ENDPOINT),
        );
        let clients = ClientState::for_test_with(&config);
        let client = clients.read_client(&fixture.runtime);
        fixture.runtime.block_on(client).unwrap();
    }

    /// Both RPCs identify the driver and caller, including parallel streams, refused opens and
    /// mid-stream resumes.
    #[test]
    fn every_storage_read_request_carries_the_driver_and_caller_user_agent() {
        let fixture = Fixture::new();
        for caller in [None, Some("my-app/1.0")] {
            for (streams, interrupted) in [(1, false), (1, true), (3, false)] {
                let mock = fixture.mock(|plan| {
                    plan.read_stream_count = Some(streams);
                    if interrupted {
                        plan.read_open_refusals = vec![UNAVAILABLE];
                        plan.read_breaks = vec![(0, UNAVAILABLE), (3, UNAVAILABLE)];
                    }
                });
                let mut config = crate::clients::test_config();
                config.user_agent = caller.map(Arc::from);
                config
                    .endpoints
                    .set(ServiceEndpointKind::Storage, Some(mock.endpoint()));
                let clients = ClientState::for_test_with(&config);
                let batches = storage_reader(&fixture.runtime, &clients, None, 3, fixture.schema.clone())
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap();

                assert_eq!(batches.len(), BATCH_ROWS.len() * streams);
                let sessions = mock.session_user_agents();
                let reads = mock.read_user_agents();
                assert_eq!(sessions.len(), 1);
                assert_eq!(reads.len(), if interrupted { 3 } else { streams });
                if interrupted {
                    assert_eq!(mock.read_offsets(), vec![0, 0, BATCH_ROWS[0] + BATCH_ROWS[1]]);
                }
                let expected = match caller {
                    Some(caller) => format!("bigquery-adbc/{} {caller}", env!("CARGO_PKG_VERSION")),
                    None => format!("bigquery-adbc/{}", env!("CARGO_PKG_VERSION")),
                };
                for agent in sessions.iter().chain(&reads) {
                    assert!(
                        agent.starts_with(&expected),
                        "{agent:?} did not start with {expected:?}"
                    );
                }
            }
        }
    }

    /// A destination naming one partition carries a table decorator, which `CreateReadSession`
    /// refuses with `INVALID_ARGUMENT` (verified live), so its rows are read over REST instead.
    #[test]
    fn a_destination_naming_one_partition_is_read_over_rest() {
        let fixture = Fixture::new();
        let mock = fixture.mock(|_| {});
        let mut table = destination();
        table.table.table_id = "results$20240101".to_owned();
        let result = fixture.open(&clients(&mock), 1, table);
        assert_eq!(fallback_status(result), Status::NotImplemented);
        assert!(mock.read_offsets().is_empty());
    }

    /// `CreateReadSession` answers `INVALID_ARGUMENT` for some tables REST reads fine, such as a
    /// destination with `require_partition_filter` (verified live), so the result is read over
    /// REST. The refusal concerns that table, not the credentials, so it is not cached. Neither is a
    /// spent quota for sessions, which REST does not wait for.
    #[test]
    fn an_invalid_argument_session_refusal_reads_over_rest_without_disabling_storage_read() {
        let fixture = Fixture::new();
        for (code, status) in [
            (INVALID_ARGUMENT, Status::InvalidArguments),
            (RESOURCE_EXHAUSTED, Status::IO),
        ] {
            let mock = fixture.mock(|plan| plan.session_refusals = vec![code]);
            let clients = clients(&mock);
            let result = fixture.open(&clients, 1, destination());
            assert_eq!(fallback_status(result), status);
            assert!(!clients.storage_read_disabled("project"));
            assert_eq!(mock.session_user_agents().len(), 1);
            assert!(mock.read_offsets().is_empty());
        }
    }

    /// An endpoint that takes the connection and never answers the TLS handshake, as a wedged
    /// proxy can. A listener that never accepts is enough: the kernel completes the TCP half.
    #[test]
    fn a_session_create_stalled_in_the_tls_handshake_times_out() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("https://{}", listener.local_addr().unwrap());
        let clients = ClientState::for_test_at(ServiceEndpointKind::Storage, &endpoint);
        let runtime = crate::runtime::new_runtime().unwrap();
        let paused = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap();
        let job = JobReference::new("project", None, "job".to_owned());
        let table = destination();
        let failure = paused.block_on(async {
            let client = clients.read_client(&runtime).await.unwrap();
            let creating = create_read_session(&client, &clients, None, &job, &table, 1);
            tokio::time::timeout(Duration::from_secs(3600), creating)
                .await
                .expect("the stalled call was never bounded")
                .unwrap_err()
        });
        assert_eq!(failure.status, Status::Timeout, "{failure}");
    }

    /// The query has already finished, so one lost `CreateReadSession` must not fail it.
    #[test]
    fn an_unavailable_session_create_is_retried() {
        let fixture = Fixture::new();
        let mock = fixture.mock(|plan| plan.session_refusals = vec![UNAVAILABLE]);
        assert_eq!(fixture.read(&mock).unwrap(), fixture.batches);
        assert_eq!(mock.session_user_agents().len(), 2);
    }

    /// A resumed stream preserves every row, including across statistics-only responses.
    ///
    /// A transient refusal of the first open is retried too: by the time the open runs,
    /// `spawn_result_reader` has handed the reader to the caller and REST fallback is gone. The mock refuses that call
    /// before any response headers, as a failed open looks on the wire.
    #[test]
    fn a_broken_or_refused_read_stream_delivers_the_unbroken_row_sequence() {
        let fixture = Fixture::new();

        let whole = fixture.mock(|_| ());
        assert_eq!(fixture.read(&whole).unwrap(), fixture.batches);
        assert_eq!(whole.read_offsets(), vec![0]);

        for code in [UNAVAILABLE, RESOURCE_EXHAUSTED] {
            // Break after the first three responses: two rows, a stats-only response carrying
            // none, and three more. The resume therefore has to ask for row five.
            let broken = fixture.mock(|plan| plan.read_breaks = vec![(3, code)]);
            assert_eq!(fixture.read(&broken).unwrap(), fixture.batches);
            assert_eq!(broken.read_offsets(), vec![0, BATCH_ROWS[0] + BATCH_ROWS[1]]);

            let refused = fixture.mock(|plan| plan.read_open_refusals = vec![code]);
            assert_eq!(fixture.read(&refused).unwrap(), fixture.batches);
            assert_eq!(refused.read_offsets(), vec![0, 0]);
        }
    }

    /// A stream reset or a connection closed at the transport, as by a proxy, carries no gRPC
    /// status at all, and is resumed like an `UNAVAILABLE` one. Either may discard responses the
    /// client had not read yet, so the resume starts at whichever row it had reached.
    #[test]
    fn a_read_stream_broken_at_the_transport_is_resumed() {
        let fixture = Fixture::new();
        for code in [RESET, GOAWAY] {
            let broken = fixture.mock(|plan| plan.read_breaks = vec![(3, code)]);
            assert_eq!(fixture.read(&broken).unwrap(), fixture.batches);
            let offsets = broken.read_offsets();
            // It may break after only the first data batch; the stats-only response does not
            // advance that two-row offset.
            let resume_offsets = [0, BATCH_ROWS[0], BATCH_ROWS[0] + BATCH_ROWS[1]];
            assert!(
                matches!(offsets.as_slice(), [0, resumed] if resume_offsets.contains(resumed)),
                "{code}: {offsets:?}"
            );
        }
    }

    /// A status unrelated to a transient failure is reported, not replayed, whether it ends an
    /// established stream or refuses the first open: no second `ReadRows` is opened.
    #[test]
    fn an_unresumable_status_is_reported_without_reopening() {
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

    /// A session granting several streams reads them all in parallel, through the `JoinSet`
    /// branch of `read_streams` (other offline reads take the single-stream path). Each stream
    /// serves the same responses, and rows are compared as a multiset because streams interleave
    /// in any order.
    #[test]
    fn a_session_granting_several_streams_reads_every_one_of_them() {
        const STREAMS: usize = 3;

        let fixture = Fixture::new();
        let mock = fixture.mock(|plan| plan.read_stream_count = Some(STREAMS));

        let delivered = fixture.read_streams(&mock, 3).unwrap();
        let mut delivered_rows = delivered.iter().map(|batch| batch.num_rows()).collect::<Vec<_>>();
        delivered_rows.sort_unstable();
        let mut expected_rows = fixture
            .batches
            .iter()
            .flat_map(|batch| std::iter::repeat_n(batch.num_rows(), STREAMS))
            .collect::<Vec<_>>();
        expected_rows.sort_unstable();
        assert_eq!(delivered_rows, expected_rows);
        for batch in &delivered {
            assert!(fixture.batches.contains(batch), "unexpected batch {batch:?}");
        }

        // One call per granted stream, each naming a different one: nothing was reopened, and
        // nothing was read twice.
        let mut calls = mock.read_stream_calls();
        calls.sort();
        calls.dedup();
        assert_eq!(calls.len(), STREAMS);
        assert_eq!(mock.read_offsets(), vec![0; STREAMS]);
    }

    /// One stream of a parallel read failing for good fails the whole read and drops the calls of
    /// the others, which would otherwise stay open while their streams are silent.
    #[test]
    fn one_failed_stream_ends_a_parallel_read() {
        let fixture = Fixture::new();
        let (events, mut observed) = tokio::sync::mpsc::unbounded_channel();
        let mock = fixture.mock(|plan| {
            plan.read_stream_count = Some(3);
            plan.read_breaks = vec![(0, SILENCE), (0, SILENCE), (0, INVALID_ARGUMENT)];
            plan.read_events = Some(events);
        });
        let failure = fixture.read_streams(&mock, 3).unwrap_err().to_string();
        // The stream's own error, not a `JoinError` from the abort and not a cancellation.
        assert!(failure.contains("Storage Read rows: INVALID_ARGUMENT"), "{failure}");
        let closed = fixture.runtime.block_on(async {
            let mut closed = Vec::new();
            while closed.len() < 3 {
                let event = tokio::time::timeout(Duration::from_secs(10), observed.recv());
                closed.push(event.await.expect("a silent stream was left open").unwrap());
            }
            closed
        });
        assert!(
            (0..3).all(|call| closed.contains(&ReadEvent::Closed(call))),
            "{closed:?}"
        );
        assert_eq!(mock.read_offsets(), [0; 3]);
    }

    /// A stream delivers nothing without the pipeline's delivery slot.
    ///
    /// The byte budget cannot charge a decoded batch until it exists, so the slot keeps every
    /// stream of a parallel read from holding one at once. This checks that the slot is on the
    /// path; that it is taken before decoding is documented on `ResultSink::delivery_slot`.
    ///
    /// The wire channel holds one buffer, so the second send completes only after the decode has
    /// taken the first. From then on the decode holds a batch it cannot deliver without the slot,
    /// regardless of scheduling.
    #[test]
    fn a_stream_decodes_only_while_it_holds_the_delivery_slot() {
        let runtime = crate::runtime::new_runtime().unwrap();
        let schema = fixture_schema();
        let batches = fixture_batches(&schema);
        let (_, messages) = ipc_messages(&schema, &batches[..2]);
        let (sink, mut delivered) = ResultSink::for_test_reading(schema.clone());
        let plan: Arc<ReshapePlan> = Arc::new(reshape_plans(&schema, &schema).unwrap());

        runtime.block_on(async move {
            let (sender, receiver) = tokio::sync::mpsc::channel(1);
            sender
                .send((Buffer::from(messages[0].clone()), BATCH_ROWS[0]))
                .await
                .unwrap();

            let slot = sink.delivery_slot().await.unwrap().unwrap();
            let decoding = tokio::spawn(async move { decode_batches(receiver, schema, &plan, &sink).await });

            // The rendezvous: this returns only once the decode has dequeued the first buffer.
            sender
                .send((Buffer::from(messages[1].clone()), BATCH_ROWS[1]))
                .await
                .unwrap();
            drop(sender);

            // The decode is inside the loop holding a batch's worth of wire bytes and no slot, so
            // nothing can reach the reader until the slot is released. A decode loop that never
            // took the slot would deliver both batches and end here.
            assert!(
                tokio::time::timeout(Duration::from_millis(250), delivered.next())
                    .await
                    .is_err(),
                "a batch was decoded without the pipeline's delivery slot"
            );

            drop(slot);
            tokio::time::timeout(Duration::from_secs(5), decoding)
                .await
                .expect("the decode did not resume once the slot was free")
                .unwrap()
                .unwrap();
            assert_eq!(delivered.next().await.unwrap(), batches[0]);
            assert_eq!(delivered.next().await.unwrap(), batches[1]);
        });
    }

    /// The resume budget is finite. A stream that fails again every time it is reopened, with no
    /// row in between to earn a fresh budget, ends the read after a bounded number of attempts
    /// instead of reconnecting forever.
    #[test]
    fn consecutive_read_failures_exhaust_a_finite_resume_budget() {
        let fixture = Fixture::new();
        let attempts = usize::try_from(READ_ROWS_RESUME_ATTEMPTS).unwrap();
        for code in [UNAVAILABLE, RESOURCE_EXHAUSTED] {
            let mock = fixture.mock(|plan| {
                // More breaks than the budget allows, each before any rows arrive.
                plan.read_breaks = vec![(0, code); attempts + 3];
            });
            let failure = fixture.read(&mock).unwrap_err();
            assert!(failure.to_string().contains("Storage Read rows"), "{failure}");
            assert_eq!(
                mock.read_offsets(),
                vec![0; attempts + 1],
                "the read did not spend exactly its resume budget"
            );
        }
    }

    /// A response that reports rows and carries no Arrow batch is a short read, not a stats-only
    /// response.
    ///
    /// The resume offset already counts the reported rows, so skipping the response would drop
    /// them and report the rest as complete. Only a response reporting no rows may be skipped;
    /// BigQuery sends those for schema and statistics.
    #[test]
    fn a_response_reporting_rows_without_a_batch_fails_the_read() {
        let fixture = Fixture::new();
        // The spliced-in stats-only response, now claiming rows it carries nothing for. A negative
        // count would resume before rows that were already delivered.
        for (rows, reason) in [(3, "carried no Arrow record batch"), (-1, "has an invalid row count")] {
            let mock = fixture.mock(|plan| plan.read_responses[1] = (rows, Vec::new()));
            assert_failure(
                adbc_failure(&fixture.read(&mock).unwrap_err()),
                Status::InvalidData,
                &[reason, &format!("{rows} rows at offset 2")],
            );
            assert_eq!(
                mock.read_offsets(),
                vec![0],
                "a self-contradicting response is not something to resume from"
            );
        }
    }

    #[test]
    fn invalid_response_row_counts_fail_before_delivering_the_batch() {
        let fixture = Fixture::new();
        for row_count in [-1, 0, 1, 3, i64::MAX] {
            let mock = fixture.mock(|plan| {
                plan.read_responses.truncate(1);
                plan.read_responses[0].0 = row_count;
            });
            let mut reader = storage_reader(&fixture.runtime, &clients(&mock), None, 1, fixture.schema.clone());
            let failure = reader.next().expect("invalid count must fail").unwrap_err();
            assert_failure(
                adbc_failure(&failure),
                Status::InvalidData,
                &[&format!("{row_count} rows")],
            );
            assert_eq!(mock.read_offsets(), vec![0], "invalid data must not be retried");
            assert!(reader.next().is_none());
        }
    }

    #[test]
    fn overflowing_resume_offset_fails_instead_of_saturating() {
        let fixture = Fixture::new();
        let mock = fixture.mock(|plan| {
            plan.read_responses.remove(1);
            plan.read_responses.truncate(2);
            plan.read_responses[0].0 = i64::MAX;
        });
        fixture.runtime.block_on(async {
            let client = clients(&mock).read_client(&fixture.runtime).await.unwrap();
            let (sender, _receiver) = tokio::sync::mpsc::channel(2);
            let stream = "projects/p/locations/l/sessions/mock/streams/0";
            let open = |offset| client.read_rows(stream, offset);
            let failure = receive_rows(open, stream, sender, &ResultSink::for_test())
                .await
                .unwrap_err();
            assert!(failure.to_string().contains("invalid row count"), "{failure}");
        });
        assert_eq!(mock.read_offsets(), vec![0]);
    }

    /// A read cut short by cancellation reports the cancellation, never a clean end of stream.
    ///
    /// adbc.h requires `ECANCELED`; its exemption for a result "buffered in memory already" covers
    /// a complete result, not a truncated one. Stages in this module stop on cancellation by
    /// returning `Ok(())` so buffered batches stay readable, and the statement's
    /// `operation_reader` turns the truncated tail into an error. The test runs that whole path
    /// over a scripted session.
    #[test]
    fn a_cancelled_read_reports_the_cancellation_rather_than_a_short_result() {
        let fixture = Fixture::new();
        let mock = fixture.mock(|_| ());
        let clients = clients(&mock);
        let cancellation = Cancellation::new(fixture.runtime.clone(), clients.clone(), "statement");
        let operation = cancellation.begin();
        let inner = storage_reader(&fixture.runtime, &clients, Some(&operation), 1, fixture.schema.clone());
        let mut reader = operation_reader(inner, operation);

        let first = reader
            .next()
            .expect("the scripted session delivers four batches")
            .unwrap();
        assert_eq!(first, fixture.batches[0]);
        OperationCancelHandle(cancellation).try_cancel().unwrap();

        let failure = reader
            .next()
            .expect("a cancelled read must report the cancellation, not end")
            .unwrap_err();
        assert_failure(adbc_failure(&failure), Status::Cancelled, &[]);
    }
}
