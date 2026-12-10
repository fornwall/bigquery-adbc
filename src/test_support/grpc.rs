//! A scripted `google.cloud.bigquery.storage.v1` server on a loopback socket.
//!
//! Exercises [`crate::storage_api`] over HTTP/2 on 127.0.0.1. Tests can interrupt a stream and
//! verify its resumption.
//!
//! Supports cleartext HTTP/2 with a five-byte message prefix and `grpc-status` trailers. [`pb`]
//! encodes and decodes the protobuf fields used by these tests. It shares no code with the driver's
//! codec, so an error in one does not hide in the other.
//!
//! The write side maintains a cursor, accepts appends only at that cursor, and returns
//! `ALREADY_EXISTS` for earlier offsets. The finalized row count independently checks that
//! recovery writes each row exactly once.
//!
//! Read and write requests must name a stream issued by this server; other names return
//! `NOT_FOUND`. This verifies that recovery resumes the original stream.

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
use http::{HeaderMap, Request, Response};
use http_body::Frame;

use crate::arrow_ipc_bigquery::reader::{decode_record_batch_message, decode_schema};
use crate::arrow_ipc_bigquery::writer::{Writer, encode_schema};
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
/// The mock could not read a request it was sent. That is a defect in the mock or in the framing,
/// never something a test scripts, so it must not share a code with anything a test asserts on.
const INTERNAL: u32 = 13;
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

/// Names a read stream issued by the scripted session. `ReadRows` rejects other names.
fn read_stream_name(index: usize) -> String {
    format!("projects/p/locations/l/sessions/mock/streams/{index}")
}

/// What one mock server does with the calls it receives.
///
/// Everything is optional: a read test leaves the append fields alone and a write test leaves the
/// read ones alone, so `..MockPlan::default()` names only what the test is about.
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
    /// How many read streams `CreateReadSession` grants, whatever the request allows. The default
    /// is one.
    pub(crate) read_stream_count: Option<usize>,
    /// One entry per `ReadRows` call, in call order: refuse the call with this gRPC status before
    /// any response headers, which is how gRPC reports a failure to open a server stream (the
    /// client's open future resolves to an error). `OK` opens the call normally, and calls past
    /// the end of the list are never refused. [`read_breaks`](Self::read_breaks) instead ends an
    /// established stream, failing its first `next()`.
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
    /// A later refusal is held until the next append on the call has arrived and been recorded
    /// (or [`HELD_REFUSAL_TIMEOUT`] passes): otherwise the driver can act on the refusal and return
    /// before this server has even read the successors it pipelined, and whether a competing
    /// rejection existed would depend on scheduling. Offset zero has none: the first append is sent
    /// alone and awaited.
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
    /// The `offset` of every `ReadRows` request, in call order.
    read_offsets: Vec<i64>,
    /// The stream name of every `ReadRows` request, in the same order. A name appearing twice is
    /// a reopened stream: a resume, or a task that outlived an abort.
    read_stream_calls: Vec<String>,
    /// The `user-agent` header of every `CreateReadSession` request.
    session_user_agents: Vec<String>,
    /// The table snapshot every `CreateReadSession` request asked for, as seconds and nanos.
    session_snapshot_times: Vec<Option<(u64, u64)>>,
    /// The most streams every `CreateReadSession` request asked for.
    session_stream_limits: Vec<i64>,
    /// The `user-agent` header of every `ReadRows` request, including refused opens and resumes.
    read_user_agents: Vec<String>,
    /// The `offset` of every `AppendRows` request, in arrival order.
    append_offsets: Vec<i64>,
    /// The offsets answered `ALREADY_EXISTS`, which the driver has to absorb rather than report.
    already_exists: Vec<i64>,
    /// The offsets answered `OUT_OF_RANGE`: appends that arrived past the stream's cursor because
    /// an earlier one was refused. The driver must report the refusal instead of these.
    out_of_range: Vec<i64>,
    /// Rows actually written to the pending stream, which is also its next free offset.
    written_rows: i64,
    /// The row count the last `FinalizeWriteStream` reported.
    finalized_rows: Option<i64>,
    finalize_calls: usize,
    committed: bool,
    commit_calls: usize,
    /// Appends written so far, which is what [`MockPlan::torn_appends`] counts.
    applied_appends: usize,
    /// Whether [`MockPlan::reject_at`] has fired.
    rejected: bool,
    /// `CreateWriteStream` and `AppendRows` calls: recovery must resume the stream in a new call,
    /// not create another stream.
    created_streams: usize,
    append_calls: usize,
    /// The `x-goog-request-params` header of every call, in arrival order.
    routing: Vec<String>,
    /// The `:authority` of every call, in arrival order.
    authorities: Vec<String>,
    /// The write stream name this server issued, and the only one it answers for. Every later
    /// call naming a stream is checked against it, so the server enforces that recovery resumes
    /// the same stream.
    write_stream: Option<String>,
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

    /// The `offset` every `ReadRows` call asked to start at, in call order.
    pub(crate) fn read_offsets(&self) -> Vec<i64> {
        lock(&self.state).read_offsets.clone()
    }

    /// The stream every `ReadRows` call named, in call order.
    pub(crate) fn read_stream_calls(&self) -> Vec<String> {
        lock(&self.state).read_stream_calls.clone()
    }

    /// The `user-agent` every `CreateReadSession` call sent.
    pub(crate) fn session_user_agents(&self) -> Vec<String> {
        lock(&self.state).session_user_agents.clone()
    }

    /// The `table_modifiers.snapshot_time` every `CreateReadSession` call asked for, as seconds
    /// and nanos; `None` reads the table as it is now.
    pub(crate) fn session_snapshot_times(&self) -> Vec<Option<(u64, u64)>> {
        lock(&self.state).session_snapshot_times.clone()
    }

    /// The `max_stream_count` of every `CreateReadSession` call.
    pub(crate) fn session_stream_limits(&self) -> Vec<i64> {
        lock(&self.state).session_stream_limits.clone()
    }

    /// The `user-agent` every `ReadRows` call sent, including refused opens and resumes.
    pub(crate) fn read_user_agents(&self) -> Vec<String> {
        lock(&self.state).read_user_agents.clone()
    }

    /// The `offset` every `AppendRows` request carried, in arrival order.
    pub(crate) fn append_offsets(&self) -> Vec<i64> {
        lock(&self.state).append_offsets.clone()
    }

    /// The offsets the server answered `ALREADY_EXISTS` for, in arrival order.
    pub(crate) fn already_exists_offsets(&self) -> Vec<i64> {
        lock(&self.state).already_exists.clone()
    }

    /// The offsets the server answered `OUT_OF_RANGE` for, in arrival order.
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
        lock(&self.state).finalize_calls
    }

    pub(crate) fn commit_calls(&self) -> usize {
        lock(&self.state).commit_calls
    }

    /// How many write streams were created, and how many `AppendRows` calls were opened.
    pub(crate) fn write_calls(&self) -> (usize, usize) {
        let state = lock(&self.state);
        (state.created_streams, state.append_calls)
    }

    /// The host and port every call named, in arrival order.
    pub(crate) fn authorities(&self) -> Vec<String> {
        lock(&self.state).authorities.clone()
    }

    /// The routing header every call sent, in arrival order.
    pub(crate) fn routing(&self) -> Vec<String> {
        lock(&self.state).routing.clone()
    }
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
/// that carry its status. Every method answers on the same shape, so a streaming break is just a
/// non-`OK` status after some data.
async fn serve_call(
    request: Request<RecvStream>,
    mut responder: SendResponse<Bytes>,
    close: tokio::sync::mpsc::UnboundedSender<()>,
    plan: Arc<MockPlan>,
    state: Arc<Mutex<MockState>>,
) {
    let method = request.uri().path().rsplit('/').next().unwrap_or_default().to_owned();
    {
        let header = |name| {
            let value = request.headers().get(name).and_then(|value| value.to_str().ok());
            value.unwrap_or_default().to_owned()
        };
        let mut state = lock(&state);
        state.routing.push(header("x-goog-request-params"));
        let authority = request.uri().authority();
        state.authorities.extend(authority.map(ToString::to_string));
        match method.as_str() {
            "CreateReadSession" => state.session_user_agents.push(header("user-agent")),
            "ReadRows" => state.read_user_agents.push(header("user-agent")),
            "AppendRows" => state.append_calls += 1,
            _ => {}
        }
    }
    if let Some((_, gate)) = plan.call_gate.as_ref().filter(|(gated, _)| *gated == method) {
        gate.0.notify_one();
        gate.1.notified().await;
    }
    let mut body = request.into_body();
    if method == "AppendRows" && plan.lose_first_call && lock(&state).append_calls == 1 {
        let request = next_message(&mut body, &mut Vec::new()).await.unwrap_or_default();
        {
            let mut state = lock(&state);
            state.append_offsets.push(append_offset(&request));
            state.written_rows += appended_row_count(&request, &mut None).unwrap_or_default();
        }
        refuse_call(responder, UNAVAILABLE);
        return;
    }
    // `ReadRows` reads its request before answering, because a plan can refuse it at the open,
    // which gRPC reports as a trailers-only response. Every other call answers headers first and
    // carries its status in the trailers.
    let read_call = if method == "ReadRows" {
        let Some(request) = next_message(&mut body, &mut Vec::new()).await else {
            return;
        };
        let call = {
            let mut state = lock(&state);
            state.read_offsets.push(read_offset(&request));
            state
                .read_stream_calls
                .push(pb::field_string(&request, 1).unwrap_or_default().to_owned());
            state.read_offsets.len() - 1
        };
        match plan.read_open_refusals.get(call) {
            Some(&status) if status != OK => {
                refuse_call(responder, status);
                return;
            }
            _ => Some((request, call)),
        }
    } else {
        None
    };
    let mut response = Response::new(());
    response
        .headers_mut()
        .insert("content-type", "application/grpc".parse().unwrap());
    let Ok(mut sender) = responder.send_response(response, false) else {
        return;
    };

    let status = match method.as_str() {
        "CreateReadSession" => {
            let call = lock(&state).session_user_agents.len() - 1;
            unary(&mut body, &mut sender, |request| {
                let snapshot_time = pb::field_bytes(&request, 2)
                    .and_then(|session| pb::field_bytes(session, 7))
                    .and_then(|modifiers| pb::field_bytes(modifiers, 1))
                    .map(|time| {
                        (
                            pb::field_varint(time, 1).unwrap_or_default(),
                            pb::field_varint(time, 2).unwrap_or_default(),
                        )
                    });
                {
                    let mut state = lock(&state);
                    state.session_snapshot_times.push(snapshot_time);
                    let limit = pb::field_varint(&request, 3).map_or(0, u64::cast_signed);
                    state.session_stream_limits.push(limit);
                }
                match plan.session_refusals.get(call) {
                    Some(&status) => Err(status),
                    None => Ok(create_read_session(&plan, &request)),
                }
            })
            .await
        }
        "ReadRows" => match read_call {
            Some((request, call)) => {
                let status = read_rows(&request, &mut sender, &plan, call).await;
                if let Some(events) = &plan.read_events {
                    let _ = events.send(ReadEvent::Closed(call));
                }
                status
            }
            // Unreachable: the block above builds this for exactly this method.
            None => INTERNAL,
        },
        "CreateWriteStream" => {
            unary(&mut body, &mut sender, |request| {
                let mut state = lock(&state);
                state.created_streams += 1;
                if let Some(&status) = plan.create_refusals.get(state.created_streams - 1) {
                    return Err(status);
                }
                let name = format!("{}/streams/mock", pb::field_string(&request, 1).unwrap_or_default());
                state.write_stream = Some(name.clone());
                Ok(write_stream(&name))
            })
            .await
        }
        "AppendRows" => append_rows(&mut body, &mut sender, &plan, &state).await,
        "FinalizeWriteStream" => {
            unary(&mut body, &mut sender, |request| {
                let mut state = lock(&state);
                issued_stream(&state, pb::field_string(&request, 1))?;
                let call = state.finalize_calls;
                state.finalize_calls += 1;
                if let Some(&status) = plan.finalize_refusals.get(call)
                    && status != OK
                {
                    return Err(status);
                }
                let rows = plan.finalized_row_count.unwrap_or(state.written_rows);
                state.finalized_rows = Some(rows);
                Ok(pb::int64_message(1, rows))
            })
            .await
        }
        "BatchCommitWriteStreams" => {
            unary(&mut body, &mut sender, |request| {
                let mut state = lock(&state);
                // `write_streams` is repeated; this ingest commits the one stream it opened.
                issued_stream(&state, pb::field_string(&request, 2))?;
                state.commit_calls += 1;
                if let Some(&status) = plan.commit_failures.get(state.commit_calls - 1) {
                    state.committed = true;
                    return Err(status);
                }
                if let Some(errors) = &plan.commit_errors {
                    let mut response = Vec::new();
                    for (code, message) in errors {
                        let mut entry = pb::int64_message(1, *code);
                        pb::string_field(&mut entry, 2, state.write_stream.as_deref().unwrap_or_default());
                        pb::string_field(&mut entry, 3, message);
                        response.extend(pb::message(2, &entry));
                    }
                    return Ok(response);
                }
                state.committed = true;
                // `commit_time`, whose absence the driver reads as an uncommitted stream.
                Ok(pb::message(1, &pb::int64_message(1, 1)))
            })
            .await
        }
        _ => UNIMPLEMENTED,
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

/// Ends a call with its response headers, which carry the status.
fn refuse_call(mut responder: SendResponse<Bytes>, status: u32) {
    let mut refusal = Response::new(());
    *refusal.headers_mut() = trailers(status);
    refusal
        .headers_mut()
        .insert("content-type", "application/grpc".parse().unwrap());
    let _ = responder.send_response(refusal, true);
}

/// Reads one request message and answers with one response message, or with the responder's
/// refusal status (as for a resource this server never issued).
async fn unary(
    body: &mut RecvStream,
    sender: &mut h2::SendStream<Bytes>,
    respond: impl FnOnce(Vec<u8>) -> Result<Vec<u8>, u32>,
) -> u32 {
    let Some(request) = next_message(body, &mut Vec::new()).await else {
        return INTERNAL;
    };
    let response = match respond(request) {
        Ok(response) => response,
        Err(status) => return status,
    };
    match sender.send_data(frame(&response), false) {
        Ok(()) => OK,
        Err(_) => UNAVAILABLE,
    }
}

fn create_read_session(plan: &MockPlan, request: &[u8]) -> Vec<u8> {
    let table = pb::field_bytes(request, 2)
        .and_then(|session| pb::field_string(session, 6))
        .unwrap_or_default();
    let mut session = Vec::new();
    pb::string_field(&mut session, 1, "projects/p/locations/l/sessions/mock");
    pb::int64_field(&mut session, 3, 2); // DataFormat::ARROW
    // The oneof's `ArrowSchema` arm, whose sole field is the serialized schema.
    pb::bytes_field(&mut session, 5, &pb::message(1, &plan.read_schema));
    pb::string_field(&mut session, 6, table);
    for index in 0..granted_read_streams(plan) {
        let mut stream = Vec::new();
        pb::string_field(&mut stream, 1, &read_stream_name(index));
        pb::bytes_field(&mut session, 10, &stream);
    }
    session
}

/// How many read streams this plan's session hands out.
fn granted_read_streams(plan: &MockPlan) -> usize {
    plan.read_stream_count.unwrap_or(1)
}

/// Serves one `ReadRows` call from the offset it asked for, breaking where the plan says to.
///
/// The offset is resolved against the plan's own row counts, so a driver that resumed at the
/// wrong row gets `OUT_OF_RANGE` rather than a plausible-looking stream.
async fn read_rows(request: &[u8], sender: &mut h2::SendStream<Bytes>, plan: &MockPlan, call: usize) -> u32 {
    // Only a stream the session handed out is served, so a resume that lost or rewrote the name
    // is refused rather than answered from the same script as the original call.
    let name = pb::field_string(request, 1).unwrap_or_default();
    if !(0..granted_read_streams(plan)).any(|index| read_stream_name(index) == name) {
        return NOT_FOUND;
    }
    let Some(start) = response_index(plan, read_offset(request)) else {
        return OUT_OF_RANGE;
    };

    let (limit, status) = plan.read_breaks.get(call).copied().unwrap_or((usize::MAX, OK));
    let mut reported_blocked = false;
    for (rows, batch) in plan.read_responses.iter().skip(start).take(limit) {
        let mut response = Vec::new();
        pb::int64_field(&mut response, 6, *rows);
        if !batch.is_empty() {
            pb::bytes_field(&mut response, 4, &pb::message(1, batch));
        }
        let sent = match &plan.read_events {
            Some(events) => send_read_frame(sender, frame(&response), events, call, &mut reported_blocked).await,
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
    reported_blocked: &mut bool,
) -> Result<(), h2::Error> {
    while !frame.is_empty() {
        sender.reserve_capacity(frame.len());
        let capacity = {
            let mut pending = std::pin::pin!(std::future::poll_fn(|cx| sender.poll_capacity(cx)));
            if *reported_blocked {
                pending.await
            } else {
                match tokio::time::timeout(Duration::from_millis(100), &mut pending).await {
                    Ok(capacity) => capacity,
                    Err(_) => {
                        *reported_blocked = true;
                        let _ = events.send(ReadEvent::Blocked(call));
                        pending.await
                    }
                }
            }
        };
        let Some(capacity) = capacity else {
            return Err(h2::Reason::CANCEL.into());
        };
        let count = capacity?.min(frame.len());
        if count != 0 {
            sender.send_data(frame.split_to(count), false)?;
        }
    }
    Ok(())
}

/// The row a `ReadRowsRequest` asks to start at. An absent `offset` is the start of the stream.
fn read_offset(request: &[u8]) -> i64 {
    pb::field_varint(request, 2).map_or(0, u64::cast_signed)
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
    pb::field_bytes(request, 2).map_or(-1, |wrapper| pb::field_varint(wrapper, 1).map_or(0, u64::cast_signed))
}

/// How long [`MockPlan::reject_at`] waits for a successor before answering the refusal anyway, so a
/// driver that pipelines nothing behind the refused append gets its answer instead of hanging.
const HELD_REFUSAL_TIMEOUT: Duration = Duration::from_secs(5);

/// Serves one `AppendRows` call as a pending stream with a write cursor.
async fn append_rows(
    body: &mut RecvStream,
    sender: &mut h2::SendStream<Bytes>,
    plan: &MockPlan,
    state: &Arc<Mutex<MockState>>,
) -> u32 {
    let mut buffer = Vec::new();
    let mut named_stream = false;
    let mut call_schema: Option<Vec<u8>> = None;
    let mut held_refusal: Option<Vec<u8>> = None;
    loop {
        let next = next_message(body, &mut buffer);
        let request = match held_refusal.take() {
            None => next.await,
            // `next_message` is cancel-safe: a partial message stays in `buffer`.
            Some(refusal) => match tokio::time::timeout(HELD_REFUSAL_TIMEOUT, next).await {
                Ok(request) => {
                    held_refusal = Some(refusal);
                    request
                }
                Err(_) => {
                    if sender.send_data(frame(&refusal), false).is_err() {
                        return UNAVAILABLE;
                    }
                    continue;
                }
            },
        };
        let Some(request) = request else { break };
        // `write_stream` identifies the stream the whole call appends to, so BigQuery requires it
        // on the first request and ignores it afterwards. A call that names a stream this server
        // never issued, such as a recreated one, is refused.
        match pb::field_string(&request, 1) {
            Some(named) => {
                if issued_stream(&lock(state), Some(named)).is_err() {
                    return NOT_FOUND;
                }
                named_stream = true;
            }
            None if !named_stream => return NOT_FOUND,
            None => {}
        }
        let offset = append_offset(&request);
        // The writer schema follows the same rule as `write_stream`: required on the call's first
        // request, then omitted by a client that has nothing new to declare.
        let Some(rows) = appended_row_count(&request, &mut call_schema) else {
            return INVALID_ARGUMENT;
        };
        if let Some((_, gate)) = plan.append_gate.as_ref().filter(|(at, _)| *at == offset) {
            gate.0.notify_one();
            gate.1.notified().await;
        }

        let mut state = lock(state);
        state.append_offsets.push(offset);
        let sends = state.append_offsets.iter().filter(|&&sent| sent == offset).count();
        let mut refusals = plan.append_refusals.iter().filter(|(at, _)| *at == offset);
        if let Some((_, code)) = refusals.nth(sends - 1) {
            return *code;
        }
        let refusal = plan.reject_at.filter(|&(at, _)| at == offset && !state.rejected);
        let response = if let Some((_, code)) = refusal {
            state.rejected = true;
            let mut response = append_status(code);
            for (index, message) in &plan.rejected_rows {
                let mut entry = pb::int64_message(1, *index);
                pb::int64_field(&mut entry, 2, 1); // RowErrorCode::FIELDS_ERROR
                pb::string_field(&mut entry, 3, message);
                response.extend(pb::message(4, &entry));
            }
            response
        } else if offset < state.written_rows {
            // Behind the cursor: these rows are already on the stream, which is what a replay of
            // an append whose acknowledgement was lost must be told.
            state.already_exists.push(offset);
            append_status(ALREADY_EXISTS)
        } else if offset > state.written_rows {
            state.out_of_range.push(offset);
            append_status(OUT_OF_RANGE)
        } else {
            state.written_rows += rows;
            state.applied_appends += 1;
            if let Some(torn) = &plan.torn_appends {
                if state.applied_appends == torn.end {
                    return UNAVAILABLE;
                }
                if torn.contains(&(state.applied_appends - 1)) {
                    continue;
                }
            }
            if plan.already_exists_at == Some(offset) {
                state.already_exists.push(offset);
                append_status(ALREADY_EXISTS)
            } else {
                let acknowledged = plan.acknowledge_as.filter(|(at, _)| *at == offset);
                append_result(acknowledged.map_or(Some(offset), |(_, acknowledged)| acknowledged))
            }
        };
        drop(state);
        if refusal.is_some() && offset != 0 {
            held_refusal = Some(response);
            continue;
        }
        for response in held_refusal.take().into_iter().chain([response]) {
            if sender.send_data(frame(&response), false).is_err() {
                return UNAVAILABLE;
            }
        }
    }
    match held_refusal {
        Some(response) if sender.send_data(frame(&response), false).is_err() => UNAVAILABLE,
        _ => OK,
    }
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

/// The write stream name this server issued, if `named` is that name.
///
/// Every call naming a stream goes through here, so a recreated, stale or invented name is
/// refused.
fn issued_stream(state: &MockState, named: Option<&str>) -> Result<String, u32> {
    match (state.write_stream.as_deref(), named) {
        (Some(issued), Some(named)) if issued == named => Ok(issued.to_owned()),
        _ => Err(NOT_FOUND),
    }
}

fn write_stream(name: &str) -> Vec<u8> {
    let mut stream = Vec::new();
    pb::string_field(&mut stream, 1, name);
    pb::int64_field(&mut stream, 2, 2); // WriteStream::Type::PENDING
    stream
}

/// An `AppendRowsResponse` acknowledging an append at `offset`. The acknowledged offset is a
/// `google.protobuf.Int64Value`, so it nests one message deeper than the field it sits in.
fn append_result(offset: Option<i64>) -> Vec<u8> {
    let offset = offset.map(|offset| pb::message(1, &pb::int64_message(1, offset)));
    pb::message(1, &offset.unwrap_or_default())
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

// -- transport ------------------------------------------------------------------------------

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

// -- Arrow IPC ------------------------------------------------------------------------------

/// The Arrow IPC messages a Storage Read session and its responses are made of: the schema
/// message the session declares, then one record batch message per response.
pub(crate) fn ipc_messages(schema: &Schema, batches: &[RecordBatch]) -> (Vec<u8>, Vec<Vec<u8>>) {
    let mut writer = Writer::new();
    let batch_messages = batches
        .iter()
        .map(|batch| writer.plan_batch(batch).unwrap().write().unwrap())
        .collect();
    (encode_schema(schema).unwrap(), batch_messages)
}

/// Counts the rows in one `schema ++ batch` Arrow IPC pair.
fn ipc_row_count(schema: &[u8], batch: &[u8]) -> i64 {
    let schema = decode_schema(schema).unwrap();
    let batch = decode_record_batch_message(&Buffer::from(batch.to_vec()), schema).unwrap();
    i64::try_from(batch.num_rows()).unwrap()
}

// -- protobuf -------------------------------------------------------------------------------

/// Just enough protobuf to build and read the messages these two services exchange.
///
/// `*_field` and `*_message` build; `field_*` read. Only length-delimited and varint fields appear
/// in these messages, so those are the only two wire types encoded; anything else met on the wire
/// is skipped as an unknown field.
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

    fn read_varint(message: &[u8], cursor: &mut usize) -> Option<u64> {
        let mut value = 0_u64;
        for shift in (0..64).step_by(7) {
            let byte = *message.get(*cursor)?;
            *cursor += 1;
            value |= u64::from(byte & 0x7f) << shift;
            if byte < 0x80 {
                return Some(value);
            }
        }
        None
    }

    /// Calls `visit` with every field's number and payload until one of them answers.
    fn find<'a, T>(message: &'a [u8], mut visit: impl FnMut(u32, WireValue<'a>) -> Option<T>) -> Option<T> {
        let mut cursor = 0;
        while cursor < message.len() {
            let key = read_varint(message, &mut cursor)?;
            let (number, wire_type) = (u32::try_from(key >> 3).ok()?, key & 7);
            let value = match wire_type {
                0 => WireValue::Varint(read_varint(message, &mut cursor)?),
                1 | 5 => {
                    let width = if wire_type == 1 { 8 } else { 4 };
                    cursor += width;
                    WireValue::Skipped
                }
                2 => {
                    let length = usize::try_from(read_varint(message, &mut cursor)?).ok()?;
                    let bytes = message.get(cursor..cursor + length)?;
                    cursor += length;
                    WireValue::Bytes(bytes)
                }
                _ => return None,
            };
            if let Some(found) = visit(number, value) {
                return Some(found);
            }
        }
        None
    }

    enum WireValue<'a> {
        Varint(u64),
        Bytes(&'a [u8]),
        Skipped,
    }

    pub(crate) fn field_varint(message: &[u8], number: u32) -> Option<u64> {
        find(message, |field, value| match value {
            WireValue::Varint(value) if field == number => Some(value),
            _ => None,
        })
    }

    /// The payload of a length-delimited field: a nested message, a string, or bytes.
    pub(crate) fn field_bytes(message: &[u8], number: u32) -> Option<&[u8]> {
        find(message, |field, value| match value {
            WireValue::Bytes(bytes) if field == number => Some(bytes),
            _ => None,
        })
    }

    pub(crate) fn field_string(message: &[u8], number: u32) -> Option<&str> {
        field_bytes(message, number).and_then(|bytes| std::str::from_utf8(bytes).ok())
    }
}
