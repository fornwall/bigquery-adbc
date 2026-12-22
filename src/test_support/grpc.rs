//! A scripted `google.cloud.bigquery.storage.v1` server on a loopback socket, over cleartext HTTP/2.
//!
//! [`pb`] shares no code with the driver's codec, so an error in one does not hide in the other.
//!
//! The write side keeps a cursor, accepts appends only at that cursor, and returns
//! `ALREADY_EXISTS` for earlier offsets. The finalized row count then shows whether recovery wrote
//! each row exactly once.
//!
//! Requests must name a stream that this server issued, so recovery has to resume the original one.

use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_buffer::Buffer;
use arrow_schema::Schema;
use bytes::Bytes;
use h2::RecvStream;
use h2::server::SendResponse;
use http::{HeaderMap, Request, Response, request};
use http_body::Frame;

use crate::arrow_ipc_bigquery::reader::{decode_record_batch_message, decode_schema};
use crate::arrow_ipc_bigquery::writer::{PlannedBatch, encode_schema};
use crate::lock;
use crate::runtime::SharedRuntime;

/// gRPC status codes this mock hands out. `OK` ends a stream that ran to completion.
const OK: u32 = 0;
pub(crate) const UNKNOWN: u32 = 2;
pub(crate) const INVALID_ARGUMENT: u32 = 3;
pub(crate) const RESOURCE_EXHAUSTED: u32 = 8;
pub(crate) const ABORTED: u32 = 10;
/// A resource name this server never issued. Kept distinct from every other code the mock can
/// answer with, so a test asserting on a scripted refusal cannot pass on a rejected name instead.
pub(crate) const NOT_FOUND: u32 = 5;
const ALREADY_EXISTS: u32 = 6;
const OUT_OF_RANGE: u32 = 11;
const UNIMPLEMENTED: u32 = 12;
pub(crate) const UNAVAILABLE: u32 = 14;
/// Not a gRPC status: end the call with an HTTP/2 `RST_STREAM` instead of trailers, as a dropped
/// proxy or load-balancer connection does. The client sees a transport error with no status.
pub(crate) const RESET: u32 = u32::MAX;
/// Not a gRPC status: send nothing more, and keep the call open until the client drops it.
pub(crate) const SILENCE: u32 = u32::MAX - 1;
/// Not a gRPC status: close the connection with an HTTP/2 `GOAWAY` that disowns its calls.
pub(crate) const GOAWAY: u32 = u32::MAX - 2;

/// Transport events for tests that leave Storage Read responses unread.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReadEvent {
    /// This call exhausted its HTTP/2 send capacity and stayed blocked.
    Blocked(usize),
    /// The call completed or its response stream was released by the client.
    Closed(usize),
}

/// What one mock server does with the calls it receives.
#[derive(Clone, Debug, Default)]
pub(crate) struct MockPlan {
    /// The serialized Arrow IPC schema message the read session declares.
    pub(crate) read_schema: Vec<u8>,
    /// Status of each `CreateReadSession` call; later calls grant the session.
    pub(crate) session_refusals: Vec<u32>,
    /// One `ReadRowsResponse` per entry: the row count it reports, and the serialized Arrow IPC
    /// record batch message it carries. An empty payload is a response carrying no batch at all,
    /// which the driver must still count rows for.
    pub(crate) read_responses: Vec<(i64, Vec<u8>)>,
    /// One entry per `ReadRows` call, in call order: send this many responses, then end the call
    /// with this gRPC status, [`RESET`], [`GOAWAY`] or [`SILENCE`]. Calls past the end of the list
    /// run to the end of the stream.
    pub(crate) read_breaks: Vec<(usize, u32)>,
    /// How many read streams `CreateReadSession` grants, if not one.
    pub(crate) read_stream_count: Option<usize>,
    /// Status of each `ReadRows` call; later calls open. [`read_breaks`](Self::read_breaks) instead
    /// ends an established stream, failing its first `next()`.
    pub(crate) read_open_refusals: Vec<u32>,
    /// Observe actual HTTP/2 backpressure instead of queueing every response in the server.
    pub(crate) read_events: Option<tokio::sync::mpsc::UnboundedSender<ReadEvent>>,
    /// Status of each `CreateWriteStream` call; later calls create the stream.
    pub(crate) create_refusals: Vec<u32>,
    /// Write these appends, counted from zero, without answering them, and end their `AppendRows`
    /// call after the last: the appends landed, their acknowledgements did not.
    pub(crate) torn_appends: Option<std::ops::Range<usize>>,
    /// Write the first append, but end its `AppendRows` call before any response headers.
    pub(crate) lose_first_call: bool,
    /// Reject the first append sent at this offset with this gRPC status and do not write it:
    /// `INVALID_ARGUMENT` is how BigQuery refuses rows it cannot accept, and a transient status
    /// is one the driver must replay. Everything queued behind it is then past the stream's
    /// cursor, which is what the service answers `OUT_OF_RANGE` for.
    ///
    /// A later refusal is held until the next append on the call has been answered too (or
    /// [`HELD_REFUSAL_TIMEOUT`] passes): otherwise the driver can return before this server has read
    /// the successors it pipelined, and whether a competing rejection existed would depend on
    /// scheduling. Offset zero has none: the first append is sent alone and awaited.
    pub(crate) reject_at: Option<(i64, u32)>,
    /// End the `AppendRows` call with this gRPC status at an append at this offset, once for each
    /// entry.
    pub(crate) append_refusals: Vec<(i64, u32)>,
    /// Acknowledge the append at the first offset with the second, or without one.
    pub(crate) acknowledge_as: Option<(i64, Option<i64>)>,
    /// The rows the rejected append's status blames, by index in the append and message.
    pub(crate) rejected_rows: Vec<(i64, &'static str)>,
    /// Status of each `FinalizeWriteStream` call; later calls succeed.
    pub(crate) finalize_refusals: Vec<u32>,
    /// The row count `FinalizeWriteStream` reports, if not that of the rows written.
    pub(crate) finalized_row_count: Option<i64>,
    /// The `StorageError` codes and messages the commit answers with; an empty list also omits the
    /// commit time.
    pub(crate) commit_errors: Option<Vec<(i64, &'static str)>>,
    /// Status of each `BatchCommitWriteStreams` call, which is applied all the same; later calls
    /// answer with `commit_errors`.
    pub(crate) commit_failures: Vec<u32>,
    /// Answer the append sent at this offset with `ALREADY_EXISTS`, as if its rows had reached
    /// the stream by some other route: the rows are written, and the sender is told they were
    /// already there. Only the driver knows whether it sent the append before.
    pub(crate) already_exists_at: Option<i64>,
    /// Signal arrival of the append at this offset, then wait for release before answering.
    pub(crate) append_gate: Option<(i64, Gate)>,
    /// Signal arrival of a call of this method, then wait for release before serving it.
    pub(crate) call_gate: Option<(&'static str, Gate)>,
}

/// Signals that something arrived, and then its release.
pub(crate) type Gate = Arc<(tokio::sync::Notify, tokio::sync::Notify)>;

/// What the server saw, and the pending write stream it is keeping.
#[derive(Debug, Default)]
struct MockState {
    /// Every call, in arrival order.
    calls: Vec<request::Parts>,
    /// The method and message of every request, in arrival order.
    requests: Vec<(String, Vec<u8>)>,
    /// The offsets answered `ALREADY_EXISTS`, which the driver has to absorb rather than report.
    already_exists: Vec<i64>,
    /// The offsets answered `OUT_OF_RANGE`: appends that arrived past the stream's cursor because
    /// an earlier one was refused. The driver must report the refusal instead of these.
    out_of_range: Vec<i64>,
    /// Rows written to the pending stream, which is also its next free offset.
    written_rows: i64,
    /// The row count the last `FinalizeWriteStream` reported.
    finalized_rows: Option<i64>,
    committed: bool,
    /// Appends written so far, which is what [`MockPlan::torn_appends`] counts.
    applied_appends: usize,
    /// The only write stream this server answers for.
    write_stream: Option<String>,
}

impl MockState {
    fn calls_to(&self, method: &str) -> usize {
        self.calls.iter().filter(|call| method_of(call) == method).count()
    }

    fn record(&mut self, method: &str, request: &[u8]) {
        self.requests.push((method.to_owned(), request.to_vec()));
    }

    /// How many appends arrived at `offset`.
    fn sends(&self, offset: i64) -> usize {
        let appends = self.requests.iter().filter(|(method, _)| method == "AppendRows");
        appends.filter(|(_, request)| append_offset(request) == offset).count()
    }

    /// Refuses any name but that of the stream this server issued.
    fn check_write_stream(&self, named: Option<&str>) -> Result<(), u32> {
        if named.is_some() && named == self.write_stream.as_deref() {
            Ok(())
        } else {
            Err(NOT_FOUND)
        }
    }
}

/// A running mock server. Dropping it leaves the serving task to end with the runtime.
#[derive(Debug)]
pub(crate) struct StorageMock {
    endpoint: String,
    state: Arc<Mutex<MockState>>,
}

impl StorageMock {
    /// Binds a loopback port and starts serving `plan` on `runtime`.
    pub(crate) fn start(runtime: &SharedRuntime, plan: MockPlan) -> Self {
        let state = Arc::new(Mutex::new(MockState::default()));
        let (listener, endpoint) = super::http::mock_listener();
        runtime.spawn(serve(listener, Arc::new(plan), state.clone()));
        Self { endpoint, state }
    }

    /// The `bigquery.storage_endpoint` value that addresses this server.
    pub(crate) fn endpoint(&self) -> &str {
        &self.endpoint
    }

    fn calls(&self, method: &str) -> usize {
        lock(&self.state).calls_to(method)
    }

    /// The header `name` of every call to `method`, or of every call.
    fn headers(&self, method: Option<&str>, name: &str) -> Vec<String> {
        let state = lock(&self.state);
        let calls = state.calls.iter();
        calls
            .filter(|call| method.is_none_or(|method| method_of(call) == method))
            .map(|call| call.headers[name].to_str().unwrap().to_owned())
            .collect()
    }

    /// What `read` finds in every request to `method`.
    fn requests<T>(&self, method: &str, read: impl Fn(&[u8]) -> T) -> Vec<T> {
        let state = lock(&self.state);
        let requests = state.requests.iter().filter(|(called, _)| called == method);
        requests.map(|(_, request)| read(request)).collect()
    }

    /// The `offset` every `ReadRows` call asked to start at.
    pub(crate) fn read_offsets(&self) -> Vec<i64> {
        self.requests("ReadRows", read_offset)
    }

    /// The stream every `ReadRows` call named.
    pub(crate) fn read_stream_calls(&self) -> Vec<String> {
        self.requests("ReadRows", |request| pb::field_string(request, 1).unwrap().to_owned())
    }

    /// The `user-agent` every `CreateReadSession` call sent.
    pub(crate) fn session_user_agents(&self) -> Vec<String> {
        self.headers(Some("CreateReadSession"), "user-agent")
    }

    /// The `table_modifiers.snapshot_time` every `CreateReadSession` call asked for, as seconds
    /// and nanos; `None` reads the table as it is now.
    pub(crate) fn session_snapshot_times(&self) -> Vec<Option<(u64, u64)>> {
        self.requests("CreateReadSession", |request| {
            let modifiers = pb::field_bytes(pb::field_bytes(request, 2)?, 7)?;
            let time = pb::field_bytes(modifiers, 1)?;
            let part = |number| pb::field_varint(time, number).unwrap_or_default();
            Some((part(1), part(2)))
        })
    }

    /// The `max_stream_count` of every `CreateReadSession` call.
    pub(crate) fn session_stream_limits(&self) -> Vec<i64> {
        self.requests("CreateReadSession", |request| pb::field_int64(request, 3))
    }

    /// The `user-agent` every `ReadRows` call sent, including refused opens and resumes.
    pub(crate) fn read_user_agents(&self) -> Vec<String> {
        self.headers(Some("ReadRows"), "user-agent")
    }

    /// The `offset` every `AppendRows` request carried.
    pub(crate) fn append_offsets(&self) -> Vec<i64> {
        self.requests("AppendRows", append_offset)
    }

    /// The offsets the server answered `ALREADY_EXISTS` for.
    pub(crate) fn already_exists_offsets(&self) -> Vec<i64> {
        lock(&self.state).already_exists.clone()
    }

    /// The offsets the server answered `OUT_OF_RANGE` for.
    pub(crate) fn out_of_range_offsets(&self) -> Vec<i64> {
        lock(&self.state).out_of_range.clone()
    }

    /// Rows the pending write stream actually holds, counted from the Arrow payloads themselves.
    pub(crate) fn written_rows(&self) -> i64 {
        lock(&self.state).written_rows
    }

    /// The row count `FinalizeWriteStream` reported, and whether the stream was committed.
    pub(crate) fn finalized(&self) -> (Option<i64>, bool) {
        let state = lock(&self.state);
        (state.finalized_rows, state.committed)
    }

    pub(crate) fn finalize_calls(&self) -> usize {
        self.calls("FinalizeWriteStream")
    }

    pub(crate) fn commit_calls(&self) -> usize {
        self.calls("BatchCommitWriteStreams")
    }

    /// How many write streams were asked for, and how many `AppendRows` calls were opened: recovery
    /// must resume the stream in a new call, not create another stream.
    pub(crate) fn write_calls(&self) -> (usize, usize) {
        (self.calls("CreateWriteStream"), self.calls("AppendRows"))
    }

    /// The host and port every call named.
    pub(crate) fn authorities(&self) -> Vec<String> {
        let state = lock(&self.state);
        let authority = |call: &request::Parts| call.uri.authority().unwrap().to_string();
        state.calls.iter().map(authority).collect()
    }

    /// The routing header every call sent.
    pub(crate) fn routing(&self) -> Vec<String> {
        self.headers(None, "x-goog-request-params")
    }
}

/// The last segment of a gRPC path, `/package.Service/Method`.
fn method_of(call: &request::Parts) -> &str {
    call.uri.path().rsplit('/').next().unwrap()
}

async fn serve(listener: std::net::TcpListener, plan: Arc<MockPlan>, state: Arc<Mutex<MockState>>) {
    let listener = tokio::net::TcpListener::from_std(listener).unwrap();
    while let Ok((socket, _)) = listener.accept().await {
        let (plan, state) = (plan.clone(), state.clone());
        tokio::spawn(async move {
            let Ok(mut connection) = h2::server::handshake(socket).await else {
                return;
            };
            let (close, mut closing) = tokio::sync::mpsc::unbounded_channel();
            let mut accept = async || {
                std::future::poll_fn(|context| {
                    if closing.poll_recv(context) == Poll::Ready(Some(())) {
                        connection.abrupt_shutdown(h2::Reason::INTERNAL_ERROR);
                    }
                    connection.poll_accept(context)
                })
                .await
            };
            while let Some(Ok((request, responder))) = accept().await {
                let (plan, state) = (plan.clone(), state.clone());
                tokio::spawn(serve_call(request, responder, close.clone(), plan, state));
            }
        });
    }
}

/// Serves one gRPC call: response headers, then whatever the method produces, then the trailers
/// that carry its status.
async fn serve_call(
    request: Request<RecvStream>,
    mut responder: SendResponse<Bytes>,
    close: tokio::sync::mpsc::UnboundedSender<()>,
    plan: Arc<MockPlan>,
    state: Arc<Mutex<MockState>>,
) {
    let (parts, mut body) = request.into_parts();
    let method = method_of(&parts).to_owned();
    // The index of this call among those to its method.
    let call = {
        let mut state = lock(&state);
        state.calls.push(parts);
        state.calls_to(&method) - 1
    };
    if let Some((_, gate)) = plan.call_gate.as_ref().filter(|(gated, _)| *gated == method) {
        gate.0.notify_one();
        gate.1.notified().await;
    }
    let mut buffer = Vec::new();
    let Some(request) = next_message(&mut body, &mut buffer).await else {
        return;
    };
    lock(&state).record(&method, &request);
    let refusals = match method.as_str() {
        "CreateReadSession" => &plan.session_refusals,
        "ReadRows" => &plan.read_open_refusals,
        "CreateWriteStream" => &plan.create_refusals,
        "FinalizeWriteStream" => &plan.finalize_refusals,
        "AppendRows" if plan.lose_first_call && call == 0 => {
            lock(&state).written_rows += appended_row_count(&request, &mut None).unwrap();
            &vec![UNAVAILABLE]
        }
        _ => &vec![],
    };
    if let Some(&status) = refusals.get(call) {
        // Headers that end the call carry its status.
        let mut refusal = Response::new(());
        *refusal.headers_mut() = trailers(status);
        refusal.headers_mut().insert("content-type", GRPC);
        let _ = responder.send_response(refusal, true);
        return;
    }
    let report_closed = || {
        if let Some(events) = plan.read_events.as_ref().filter(|_| method == "ReadRows") {
            let _ = events.send(ReadEvent::Closed(call));
        }
    };
    let mut response = Response::new(());
    response.headers_mut().insert("content-type", GRPC);
    let Ok(mut sender) = responder.send_response(response, false) else {
        // The driver dropped the call before its response began.
        report_closed();
        return;
    };

    let status = match method.as_str() {
        "ReadRows" => {
            let status = read_rows(&request, &mut sender, &plan, call).await;
            report_closed();
            status
        }
        "AppendRows" => append_rows(request, buffer, &mut body, &mut sender, &plan, &state).await,
        _ => {
            let answer = answer_unary(&method, &request, &plan, &mut lock(&state), call);
            answer.map_or_else(|status| status, |message| send(&mut sender, &message))
        }
    };
    match status {
        RESET => sender.send_reset(h2::Reason::INTERNAL_ERROR),
        GOAWAY => {
            let _ = close.send(());
            let _ = std::future::poll_fn(|context| sender.poll_reset(context)).await;
        }
        status => {
            let _ = sender.send_trailers(trailers(status));
        }
    }
}

/// Sends one message, and answers the status to end the call with.
fn send(sender: &mut h2::SendStream<Bytes>, message: &[u8]) -> u32 {
    sender.send_data(frame(message), false).map_or(UNAVAILABLE, |()| OK)
}

/// The response message of a call with one request, or the status that refuses it.
fn answer_unary(
    method: &str,
    request: &[u8],
    plan: &MockPlan,
    state: &mut MockState,
    call: usize,
) -> Result<Vec<u8>, u32> {
    match method {
        "CreateReadSession" => Ok(create_read_session(plan, request)),
        "CreateWriteStream" => {
            let name = format!("{}/streams/mock", pb::field_string(request, 1).unwrap());
            let mut stream = pb::message(1, name.as_bytes());
            pb::int64_field(&mut stream, 2, 2); // WriteStream::Type::PENDING
            state.write_stream = Some(name);
            Ok(stream)
        }
        "FinalizeWriteStream" => {
            state.check_write_stream(pb::field_string(request, 1))?;
            let rows = plan.finalized_row_count.unwrap_or(state.written_rows);
            state.finalized_rows = Some(rows);
            Ok(pb::int64_message(1, rows))
        }
        "BatchCommitWriteStreams" => {
            // `write_streams` is repeated; an ingest commits the one stream it opened.
            state.check_write_stream(pb::field_string(request, 2))?;
            let failure = plan.commit_failures.get(call);
            state.committed |= failure.is_some() || plan.commit_errors.is_none();
            if let Some(&status) = failure {
                return Err(status);
            }
            let Some(errors) = &plan.commit_errors else {
                // `commit_time`, whose absence the driver reads as an uncommitted stream.
                return Ok(pb::message(1, &pb::int64_message(1, 1)));
            };
            let mut response = Vec::new();
            for (code, message) in errors {
                let mut entry = pb::int64_message(1, *code);
                pb::string_field(&mut entry, 2, state.write_stream.as_deref().unwrap());
                pb::string_field(&mut entry, 3, message);
                response.extend(pb::message(2, &entry));
            }
            Ok(response)
        }
        _ => Err(UNIMPLEMENTED),
    }
}

fn create_read_session(plan: &MockPlan, request: &[u8]) -> Vec<u8> {
    let table = pb::field_string(pb::field_bytes(request, 2).unwrap(), 6).unwrap();
    let mut session = pb::message(1, b"projects/p/locations/l/sessions/mock");
    pb::int64_field(&mut session, 3, 2); // DataFormat::ARROW
    // The oneof's `ArrowSchema` arm, whose sole field is the serialized schema.
    pb::bytes_field(&mut session, 5, &pb::message(1, &plan.read_schema));
    pb::string_field(&mut session, 6, table);
    for name in read_streams(plan) {
        pb::bytes_field(&mut session, 10, &pb::message(1, name.as_bytes()));
    }
    session
}

/// The names of the read streams that this plan's session hands out.
fn read_streams(plan: &MockPlan) -> impl Iterator<Item = String> {
    (0..plan.read_stream_count.unwrap_or(1))
        .map(|index| format!("projects/p/locations/l/sessions/mock/streams/{index}"))
}

/// Serves one `ReadRows` call from the offset it asked for, breaking where the plan says to.
///
/// The offset is resolved against the plan's own row counts, so a driver that resumed at the
/// wrong row gets `OUT_OF_RANGE` rather than a plausible-looking stream.
async fn read_rows(request: &[u8], sender: &mut h2::SendStream<Bytes>, plan: &MockPlan, call: usize) -> u32 {
    let name = pb::field_string(request, 1).unwrap_or_default();
    if !read_streams(plan).any(|granted| granted == name) {
        return NOT_FOUND;
    }
    let Some(start) = response_index(plan, read_offset(request)) else {
        return OUT_OF_RANGE;
    };

    let (limit, status) = plan.read_breaks.get(call).copied().unwrap_or((usize::MAX, OK));
    for (rows, batch) in plan.read_responses.iter().skip(start).take(limit) {
        let mut response = Vec::new();
        pb::int64_field(&mut response, 6, *rows);
        if !batch.is_empty() {
            pb::bytes_field(&mut response, 4, &pb::message(1, batch));
        }
        let sent = match &plan.read_events {
            Some(events) => send_read_frame(sender, frame(&response), events, call).await,
            None => sender.send_data(frame(&response), false),
        };
        if sent.is_err() {
            return UNAVAILABLE;
        }
    }
    if status == SILENCE {
        let _ = std::future::poll_fn(|cx| sender.poll_reset(cx)).await;
    }
    status
}

/// Waits for real send capacity, so a blocked event proves that queued bytes cannot reach the
/// client. A brief wait distinguishes sustained backpressure from ordinary frame scheduling.
async fn send_read_frame(
    sender: &mut h2::SendStream<Bytes>,
    mut frame: Bytes,
    events: &tokio::sync::mpsc::UnboundedSender<ReadEvent>,
    call: usize,
) -> Result<(), h2::Error> {
    while !frame.is_empty() {
        sender.reserve_capacity(frame.len());
        let mut pending = std::pin::pin!(std::future::poll_fn(|cx| sender.poll_capacity(cx)));
        let capacity = match tokio::time::timeout(Duration::from_millis(100), &mut pending).await {
            Ok(capacity) => capacity,
            Err(_) => {
                let _ = events.send(ReadEvent::Blocked(call));
                pending.await
            }
        };
        let count = capacity.ok_or(h2::Reason::CANCEL)??.min(frame.len());
        sender.send_data(frame.split_to(count), false)?;
    }
    Ok(())
}

/// The row a `ReadRowsRequest` asks to start at. An absent `offset` is the start of the stream.
fn read_offset(request: &[u8]) -> i64 {
    pb::field_int64(request, 2)
}

/// The response index whose first row sits at `offset`, or `None` when no response starts there.
fn response_index(plan: &MockPlan, offset: i64) -> Option<usize> {
    let mut cursor = 0;
    for (index, (rows, _)) in plan.read_responses.iter().enumerate() {
        if cursor == offset {
            return Some(index);
        }
        cursor += rows;
    }
    (cursor == offset).then_some(plan.read_responses.len())
}

/// The row an `AppendRowsRequest` starts at. Its `offset` is a `google.protobuf.Int64Value`, so zero
/// arrives as a present but empty wrapper; reading the missing inner field as an absent offset would
/// misplace every stream's first append.
fn append_offset(request: &[u8]) -> i64 {
    pb::field_bytes(request, 2).map_or(-1, |wrapper| pb::field_int64(wrapper, 1))
}

/// How long [`MockPlan::reject_at`] waits for a successor, in case the driver sends none.
const HELD_REFUSAL_TIMEOUT: Duration = Duration::from_secs(5);

/// Serves one `AppendRows` call, whose first message is `request`, as a pending stream with a write
/// cursor.
async fn append_rows(
    mut request: Vec<u8>,
    mut buffer: Vec<u8>,
    body: &mut RecvStream,
    sender: &mut h2::SendStream<Bytes>,
    plan: &MockPlan,
    state: &Mutex<MockState>,
) -> u32 {
    // Like the writer schema, the stream is named in a call's first request, and later ones may omit
    // it.
    let named = pb::field_string(&request, 1);
    if let Err(status) = lock(state).check_write_stream(named) {
        return status;
    }
    let mut call_schema = None;
    let mut held_refusal = None;
    loop {
        let offset = append_offset(&request);
        let Some(rows) = appended_row_count(&request, &mut call_schema) else {
            return INVALID_ARGUMENT;
        };
        if let Some((_, gate)) = plan.append_gate.as_ref().filter(|(at, _)| *at == offset) {
            gate.0.notify_one();
            gate.1.notified().await;
        }
        let rejected = plan
            .reject_at
            .filter(|&(at, _)| at == offset && lock(state).sends(offset) == 1);
        let answer = answer_append(offset, rows, rejected, plan, &mut lock(state));
        match answer {
            Err(status) => return status,
            Ok(None) => {}
            Ok(Some(response)) if rejected.is_some() && offset != 0 => held_refusal = Some(response),
            Ok(Some(response)) => {
                for response in held_refusal.take().into_iter().chain([response]) {
                    if send(sender, &response) != OK {
                        return UNAVAILABLE;
                    }
                }
            }
        }
        let next = next_message(body, &mut buffer);
        let next = if held_refusal.is_none() {
            next.await
        } else {
            tokio::time::timeout(HELD_REFUSAL_TIMEOUT, next).await.unwrap_or(None)
        };
        match next {
            Some(next) => request = next,
            None => return held_refusal.map_or(OK, |response| send(sender, &response)),
        }
        lock(state).record("AppendRows", &request);
    }
}

/// The answer to an append of `rows` at `offset`, if it gets one, or the status that ends its call.
fn answer_append(
    offset: i64,
    rows: i64,
    rejected: Option<(i64, u32)>,
    plan: &MockPlan,
    state: &mut MockState,
) -> Result<Option<Vec<u8>>, u32> {
    let mut refusals = plan.append_refusals.iter().filter(|(at, _)| *at == offset);
    if let Some((_, code)) = refusals.nth(state.sends(offset) - 1) {
        return Err(*code);
    }
    if let Some((_, code)) = rejected {
        let mut response = append_status(code);
        for (index, message) in &plan.rejected_rows {
            let mut entry = pb::int64_message(1, *index);
            pb::int64_field(&mut entry, 2, 1); // RowErrorCode::FIELDS_ERROR
            pb::string_field(&mut entry, 3, message);
            response.extend(pb::message(4, &entry));
        }
        return Ok(Some(response));
    }
    if offset > state.written_rows {
        state.out_of_range.push(offset);
        return Ok(Some(append_status(OUT_OF_RANGE)));
    }
    // Behind the cursor, these rows are already on the stream, which is what a replay of an append
    // whose acknowledgement was lost must be told.
    let replay = offset < state.written_rows;
    if !replay {
        state.written_rows += rows;
        state.applied_appends += 1;
        if let Some(torn) = &plan.torn_appends {
            if state.applied_appends == torn.end {
                return Err(UNAVAILABLE);
            }
            if torn.contains(&(state.applied_appends - 1)) {
                return Ok(None);
            }
        }
    }
    if replay || plan.already_exists_at == Some(offset) {
        state.already_exists.push(offset);
        return Ok(Some(append_status(ALREADY_EXISTS)));
    }
    let acknowledged = plan.acknowledge_as.filter(|(at, _)| *at == offset);
    let acknowledged = acknowledged.map_or(Some(offset), |(_, acknowledged)| acknowledged);
    // The acknowledged offset is a `google.protobuf.Int64Value`, so it nests one message deeper than
    // the field it sits in.
    let result = acknowledged.map_or_default(|offset| pb::message(1, &pb::int64_message(1, offset)));
    Ok(Some(pb::message(1, &result)))
}

/// The rows one `AppendRowsRequest` carries, counted by decoding its own Arrow payload against
/// the schema it declares, or else the one its call declared earlier; `None` if neither exists.
fn appended_row_count(request: &[u8], call_schema: &mut Option<Vec<u8>>) -> Option<i64> {
    let Some(arrow) = pb::field_bytes(request, 5) else {
        return Some(0);
    };
    if let Some(schema) = pb::field_bytes(arrow, 1).and_then(|schema| pb::field_bytes(schema, 1)) {
        *call_schema = Some(schema.to_vec());
    }
    let batch = pb::field_bytes(arrow, 2)
        .and_then(|rows| pb::field_bytes(rows, 1))
        .unwrap_or_default();
    Some(ipc_row_count(call_schema.as_deref()?, batch))
}

/// An `AppendRowsResponse` whose `error` arm carries `code`, which is how BigQuery reports a
/// per-append failure without ending the call. Its message quotes a row, as BigQuery's can, and its
/// `StorageError` has no code, so that only `code` says what happened.
fn append_status(code: u32) -> Vec<u8> {
    let mut status = pb::int64_message(1, i64::from(code));
    pb::string_field(&mut status, 2, "the mock refused the row (1, 'secret')");
    let storage_error = "type.googleapis.com/google.cloud.bigquery.storage.v1.StorageError";
    pb::bytes_field(&mut status, 3, &pb::message(1, storage_error.as_bytes()));
    pb::message(2, &status)
}

const GRPC: http::HeaderValue = http::HeaderValue::from_static("application/grpc");

/// One gRPC message on the wire: an uncompressed flag, a length, and the encoded message.
pub(crate) fn frame(message: &[u8]) -> Bytes {
    let mut framed = Vec::with_capacity(message.len() + 5);
    framed.push(0);
    framed.extend_from_slice(&u32::try_from(message.len()).unwrap().to_be_bytes());
    framed.extend_from_slice(message);
    Bytes::from(framed)
}

fn trailers(status: u32) -> HeaderMap {
    let mut trailers = HeaderMap::new();
    trailers.insert("grpc-status", status.to_string().parse().unwrap());
    trailers
}

/// Answers every call with `response` and a body that follows `steps`. The last step ends the
/// response; without any, the headers do. Returns the endpoint, and the headers of the calls so far.
pub(crate) fn answer_calls(
    runtime: &SharedRuntime,
    response: Response<()>,
    steps: Vec<BodyStep>,
) -> (String, Arc<Mutex<Vec<HeaderMap>>>) {
    let (listener, endpoint) = super::http::mock_listener();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let received = calls.clone();
    runtime.spawn(async move {
        let listener = tokio::net::TcpListener::from_std(listener).unwrap();
        while let Ok((socket, _)) = listener.accept().await {
            let mut connection = h2::server::handshake(socket).await.unwrap();
            while let Some(Ok((request, mut responder))) = connection.accept().await {
                lock(&received).push(request.headers().clone());
                let mut steps = steps.iter().cloned().peekable();
                let mut body = responder
                    .send_response(response.clone(), steps.peek().is_none())
                    .unwrap();
                while let Some(step) = steps.next() {
                    match step {
                        BodyStep::Data(data) => body.send_data(data, steps.peek().is_none()).unwrap(),
                        BodyStep::Status(status) => body.send_trailers(trailers(status)).unwrap(),
                        step => panic!("{step:?} is only for a scripted body"),
                    }
                }
            }
        }
    });
    (endpoint, calls)
}

/// Reads the next whole gRPC message off a request body, releasing flow control as it consumes.
///
/// `buffer` carries whatever arrived past the end of that message, because one HTTP/2 data frame
/// may hold several requests; dropping the remainder would silently lose an append.
async fn next_message(body: &mut RecvStream, buffer: &mut Vec<u8>) -> Option<Vec<u8>> {
    loop {
        if buffer.len() >= 5 {
            let length = usize::try_from(u32::from_be_bytes(buffer[1..5].try_into().unwrap()))
                .expect("a gRPC message length fits a usize");
            if buffer.len() >= 5 + length {
                let message = buffer[5..5 + length].to_vec();
                buffer.drain(..5 + length);
                return Some(message);
            }
        }
        let chunk = body.data().await?.ok()?;
        let _ = body.flow_control().release_capacity(chunk.len());
        buffer.extend_from_slice(&chunk);
    }
}

/// One thing a [`ScriptedBody`] does.
#[derive(Clone, Debug)]
pub(crate) enum BodyStep {
    Wait(Duration),
    Data(Bytes),
    /// The trailers of a call that ended with this gRPC status.
    Status(u32),
    /// Trailers without a status.
    NoStatus,
}

/// A response body that follows a script instead of a server, for tests on a paused clock.
pub(crate) struct ScriptedBody {
    steps: Box<dyn Iterator<Item = BodyStep> + Send + Sync>,
    waiting: Option<Pin<Box<tokio::time::Sleep>>>,
    polls: Arc<AtomicUsize>,
}

impl ScriptedBody {
    pub(crate) fn new(steps: impl Iterator<Item = BodyStep> + Send + Sync + 'static) -> Self {
        Self {
            steps: Box::new(steps),
            waiting: None,
            polls: Arc::default(),
        }
    }

    pub(crate) fn counting_polls(self, polls: Arc<AtomicUsize>) -> Self {
        Self { polls, ..self }
    }
}

impl http_body::Body for ScriptedBody {
    type Data = Bytes;
    type Error = std::convert::Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        self.polls.fetch_add(1, Ordering::Relaxed);
        loop {
            if let Some(waiting) = &mut self.waiting {
                std::task::ready!(waiting.as_mut().poll(context));
                self.waiting = None;
            }
            return Poll::Ready(match self.steps.next() {
                Some(BodyStep::Wait(time)) => {
                    self.waiting = Some(Box::pin(tokio::time::sleep(time)));
                    continue;
                }
                Some(BodyStep::Data(data)) => Some(Ok(Frame::data(data))),
                Some(BodyStep::Status(status)) => Some(Ok(Frame::trailers(trailers(status)))),
                Some(BodyStep::NoStatus) => Some(Ok(Frame::trailers(HeaderMap::new()))),
                None => None,
            });
        }
    }
}

/// The Arrow IPC messages a Storage Read session and its responses are made of: the schema
/// message the session declares, then one record batch message per response.
pub(crate) fn ipc_messages(schema: &Schema, batches: &[RecordBatch]) -> (Vec<u8>, Vec<Vec<u8>>) {
    let batches = batches.iter().map(|batch| PlannedBatch::new(batch).unwrap().write());
    (encode_schema(schema).unwrap(), batches.collect())
}

/// Counts the rows in one `schema ++ batch` Arrow IPC pair.
fn ipc_row_count(schema: &[u8], batch: &[u8]) -> i64 {
    let schema = decode_schema(schema).unwrap();
    let batch = decode_record_batch_message(&Buffer::from(batch.to_vec()), schema).unwrap();
    i64::try_from(batch.num_rows()).unwrap()
}

/// Just enough protobuf to build and read the messages these two services exchange, which hold only
/// varint and length-delimited fields. `*_field` and `*_message` build; `field_*` read.
pub(crate) mod pb {
    fn varint(out: &mut Vec<u8>, mut value: u64) {
        while value >= 0x80 {
            out.push(u8::try_from(value & 0x7f).unwrap() | 0x80);
            value >>= 7;
        }
        out.push(u8::try_from(value).unwrap());
    }

    fn tag(out: &mut Vec<u8>, number: u32, wire_type: u32) {
        varint(out, u64::from(number) << 3 | u64::from(wire_type));
    }

    pub(crate) fn int64_field(out: &mut Vec<u8>, number: u32, value: i64) {
        tag(out, number, 0);
        varint(out, value.cast_unsigned());
    }

    pub(crate) fn bytes_field(out: &mut Vec<u8>, number: u32, value: &[u8]) {
        tag(out, number, 2);
        varint(out, u64::try_from(value.len()).unwrap());
        out.extend_from_slice(value);
    }

    pub(crate) fn string_field(out: &mut Vec<u8>, number: u32, value: &str) {
        bytes_field(out, number, value.as_bytes());
    }

    /// A message holding one length-delimited field, which is most of what these responses are.
    pub(crate) fn message(number: u32, value: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        bytes_field(&mut out, number, value);
        out
    }

    /// A message holding one varint field, which is also the shape of `google.protobuf.Int64Value`.
    pub(crate) fn int64_message(number: u32, value: i64) -> Vec<u8> {
        let mut out = Vec::new();
        int64_field(&mut out, number, value);
        out
    }

    fn read_varint(message: &mut &[u8]) -> Option<u64> {
        let mut value = 0_u64;
        for shift in (0..64).step_by(7) {
            let byte = *message.split_off_first()?;
            value |= u64::from(byte & 0x7f) << shift;
            if byte < 0x80 {
                return Some(value);
            }
        }
        None
    }

    enum Value<'a> {
        Varint(u64),
        Bytes(&'a [u8]),
    }

    /// The first field numbered `number`.
    fn field(mut message: &[u8], number: u32) -> Option<Value<'_>> {
        while !message.is_empty() {
            let key = read_varint(&mut message)?;
            let value = match key & 7 {
                0 => Value::Varint(read_varint(&mut message)?),
                2 => {
                    let length = usize::try_from(read_varint(&mut message)?).ok()?;
                    Value::Bytes(message.split_off(..length)?)
                }
                wire_type => panic!("unexpected wire type {wire_type}"),
            };
            if key >> 3 == u64::from(number) {
                return Some(value);
            }
        }
        None
    }

    pub(crate) fn field_varint(message: &[u8], number: u32) -> Option<u64> {
        match field(message, number)? {
            Value::Varint(value) => Some(value),
            Value::Bytes(_) => None,
        }
    }

    /// An `int64` field, which is zero when it is absent.
    pub(crate) fn field_int64(message: &[u8], number: u32) -> i64 {
        field_varint(message, number).unwrap_or_default().cast_signed()
    }

    /// The payload of a length-delimited field: a nested message, a string, or bytes.
    pub(crate) fn field_bytes(message: &[u8], number: u32) -> Option<&[u8]> {
        match field(message, number)? {
            Value::Bytes(bytes) => Some(bytes),
            Value::Varint(_) => None,
        }
    }

    pub(crate) fn field_string(message: &[u8], number: u32) -> Option<&str> {
        field_bytes(message, number).and_then(|bytes| std::str::from_utf8(bytes).ok())
    }
}
