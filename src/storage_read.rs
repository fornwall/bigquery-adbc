//! Completed query results read as Arrow through the BigQuery Storage Read API.
//!
//! Batches are reshaped into the canonical REST-derived schema before delivery. Incompatible
//! session schemas fall back to REST. Query execution supplies the destination table and reuses
//! its job metadata, avoiding a separate lookup here. See [`reshape`](mod@reshape).

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use adbc_core::error::{Result, Status};
use arrow_array::RecordBatchReader;
use arrow_buffer::Buffer;
use arrow_schema::{ArrowError, SchemaRef};
use google_cloud_gax::error::rpc::Code;

use crate::arrow_ipc_bigquery::reader::{decode_record_batch_message, decode_schema};
use crate::cancellation::{Operation, gate};
use crate::clients::ClientState;
use crate::error::{invalid_data, not_implemented, rpc_error};
use crate::pipeline::{ProducerTask, ResultSink, spawn_result_reader, task_failure};
use crate::rest::jobs::JobReference;
use crate::rest::metadata::TableId;
use crate::rest::model::TableReference;
use crate::rest::retry::Schedule;
use crate::runtime::SharedRuntime;
use crate::storage_api::{ReadRowsResponse, ReadSession, ReadStream, RowStream, RpcError, StorageClient, retrying};
use reshape::{ReshapePlan, reshape, reshape_plans};

mod reshape;

/// Consecutive resume attempts allowed; a response carrying rows resets the allowance.
const READ_ROWS_RESUME_ATTEMPTS: u32 = 4;
/// Full-jitter exponential backoff, as the REST retries use, so the streams of a parallel read
/// that one outage broke do not all reopen at once: up to 250 ms, doubling to at most 2 s.
const READ_ROWS_RESUME_BACKOFF: Schedule = Schedule::new(Duration::from_millis(250), Duration::from_secs(2), 2.0);

/// Aggregate backoff limit across all resumes. Once spent, retries proceed immediately;
/// the consecutive-failure limit still stops streams that make no progress.
const READ_ROWS_RESUME_DELAY_BUDGET: Duration = Duration::from_secs(30);

/// How many streams to request. The service may grant fewer depending on table size.
///
/// One stream preserves SQL ordering. Parallel reads require the caller's explicit opt-in, because
/// inferring ordering from SQL text is unreliable, and use the available decode parallelism, up to
/// 32.
pub(crate) fn max_stream_count(unordered_read: bool) -> i32 {
    if !unordered_read {
        return 1;
    }
    let parallelism = std::thread::available_parallelism().map_or(1, usize::from);
    i32::try_from(parallelism.clamp(1, 32)).unwrap_or(32)
}

/// The table holding a completed query job's results, and when that job finished.
pub(crate) struct ResultTable {
    pub(crate) table: TableReference,
    /// The instant the session reads the table at, or now when `None`. `jobs.getQueryResults`
    /// returns an explicit destination as its job left it, even after later jobs append to it or
    /// truncate it, and a job's write commits before the job ends, so reading at the end returns
    /// the same rows. An anonymous result table never changes after its job. Once the end leaves
    /// the table's time-travel window, `CreateReadSession` refuses the session with
    /// `INVALID_ARGUMENT` and the result is read over REST.
    pub(crate) job_end: Option<SystemTime>,
}

/// Reads a completed query's results as Arrow, or reports that REST must be used.
///
/// Every fallback happens before the first batch reaches the caller, so REST can re-read the
/// destination table from the start at the cost of one wasted unary RPC. Once [`stream_batches`]
/// has delivered a batch, REST would duplicate rows, so later failures are reported.
pub(crate) fn reader(
    runtime: &SharedRuntime,
    clients: &Arc<ClientState>,
    operation: Option<&Operation>,
    max_streams: i32,
    job_reference: &JobReference,
    destination: ResultTable,
    schema: SchemaRef,
) -> Result<Opened> {
    // `CreateReadSession` refuses table decorators, which a destination naming one partition
    // (`table$20240101`) carries; no table name may contain `$`.
    if destination.table.table_id.contains('$') {
        return Ok(Opened::Fallback(not_implemented(
            "the destination table names a partition, which Storage Read cannot read",
        )));
    }
    runtime.block_on(async move {
        let read_client = match gate(operation, clients.read_client(runtime)).await? {
            Ok(client) => client,
            Err(refusal) => return Ok(Opened::Fallback(refusal)),
        };
        let session = match create_read_session(
            &read_client,
            clients,
            operation,
            job_reference,
            &destination,
            max_streams,
        )
        .await?
        {
            Ok(session) => session,
            Err(refusal) => return Ok(Opened::Fallback(refusal)),
        };
        if session.streams.is_empty() {
            // An empty session has nothing to read; REST reports the same emptiness for less work.
            return Ok(Opened::Fallback(invalid_data(
                "the read session has no streams to read",
            )));
        }
        if i32::try_from(session.streams.len()).unwrap_or(i32::MAX) > max_streams {
            // A second stream loses the order of an ordered read, and every stream costs memory.
            return Ok(Opened::Fallback(invalid_data(
                "the read session has more streams than were requested",
            )));
        }
        let arrow_schema = session.arrow_schema.unwrap_or_default().serialized_schema;
        if arrow_schema.is_empty() {
            return Ok(Opened::Fallback(invalid_data(
                "the read session declared no Arrow schema",
            )));
        }
        // Check the session's Arrow schema (a lone IPC schema message) before any reader reaches
        // the caller, so a shape that cannot be reconciled with the canonical schema falls back
        // to REST.
        let session_schema = match decode_schema(&arrow_schema) {
            Ok(schema) => schema,
            Err(ArrowError::NotYetImplemented(reason)) => {
                let reason = format!("the Storage Read schema uses an unsupported Arrow encoding ({reason})");
                return Ok(Opened::Fallback(not_implemented(reason)));
            }
            Err(source) => {
                let message = format!("failed to decode the BigQuery Storage Read session schema: {source}");
                return Err(invalid_data(message));
            }
        };
        let plan = match reshape_plans(&session_schema, &schema) {
            Ok(plan) => Arc::new(plan),
            Err(reason) => {
                let reason = format!(
                    "the Storage Read schema cannot be reconciled with the driver's Arrow schema \
                     ({reason})"
                );
                return Ok(Opened::Fallback(not_implemented(reason)));
            }
        };
        Ok(Opened::Reader(spawn_result_reader(
            runtime.clone(),
            schema,
            operation.cloned(),
            |sink| read_streams(read_client, session.streams, session_schema, plan, sink),
        )))
    })
}

/// What [`reader`] opened: a Storage Read stream, or the reason the result must be read over
/// REST instead.
pub(crate) enum Opened {
    Reader(Box<dyn RecordBatchReader + Send + 'static>),
    /// A destination naming one partition, credentials for which no Storage endpoint is known, a
    /// refused or unusable read session, or a result whose Arrow shape cannot be reconciled with
    /// the canonical schema. The error says which, with the status it would have if REST could not
    /// read the result either.
    Fallback(adbc_core::error::Error),
}

/// Read granted streams concurrently under the shared pipeline limits.
/// Multiple streams require `unordered_read`; the first failure aborts the others.
async fn read_streams(
    client: StorageClient,
    streams: Vec<ReadStream>,
    session_schema: SchemaRef,
    plan: Arc<ReshapePlan>,
    sink: ResultSink,
) -> std::result::Result<(), ArrowError> {
    if let [stream] = streams.as_slice() {
        return stream_batches(client, stream.name.clone(), session_schema, plan, sink).await;
    }
    let mut readers = tokio::task::JoinSet::new();
    for stream in streams {
        let reader: ProducerTask = Box::pin(stream_batches(
            client.clone(),
            stream.name,
            session_schema.clone(),
            plan.clone(),
            sink.clone(),
        ));
        readers.spawn(reader);
    }
    while let Some(joined) = readers.join_next().await {
        // Dropping the JoinSet aborts the remaining streams on either kind of failure.
        joined.map_err(|source| task_failure("Storage Read stream", &source))??;
    }
    Ok(())
}

/// What a refused `CreateReadSession` means for this query and for the ones after it.
enum SessionRefusal {
    /// Refused for a reason that will stand: stop attempting read sessions for this project.
    Permanent,
    /// Refused for this read: read this result over REST, but let later queries try again.
    Transient,
}

/// Only refusals that leave the result readable over REST permit fallback. Exhausted transport
/// retries surface as errors instead of hiding behind a slower read.
fn session_refusal(source: &RpcError) -> Option<SessionRefusal> {
    match source.code()? {
        // The service also refuses tables REST reads fine, such as a destination with
        // `require_partition_filter`. That is a property of the table, not of the credentials.
        Code::InvalidArgument => Some(SessionRefusal::Transient),
        // `bigquery.readsessions.create` is a permission beyond the one that ran the query, and it
        // is granted per project, so the next query would be refused identically.
        Code::PermissionDenied => Some(SessionRefusal::Permanent),
        // An emulator, or any endpoint serving only part of the API. It will not grow the Storage
        // Read service between one query and the next.
        Code::Unimplemented => Some(SessionRefusal::Permanent),
        // `CreateReadSession` has a per-project rate limit. REST is a good degradation, and the
        // quota refills, so this must not turn the path off for the rest of the session.
        Code::ResourceExhausted => Some(SessionRefusal::Transient),
        _ => None,
    }
}

/// Creates the read session. The inner error is a refusal the caller falls back to REST on; the
/// outer one fails the read.
async fn create_read_session(
    client: &StorageClient,
    clients: &Arc<ClientState>,
    operation: Option<&Operation>,
    job_reference: &JobReference,
    destination: &ResultTable,
    max_streams: i32,
) -> Result<std::result::Result<ReadSession, adbc_core::error::Error>> {
    let table = TableId {
        project_id: &destination.table.project_id,
        dataset_id: &destination.table.dataset_id,
        table_id: &destination.table.table_id,
    }
    .storage_path();
    // A repeated create at worst abandons a session, which expires unbilled, and a lost one would
    // fail a query that already finished.
    let creating = retrying(
        || client.create_read_session(&job_reference.project_id, &table, destination.job_end, max_streams),
        async |retries, source| session_refusal(source).is_none() && retries.again(source).await,
    );
    match gate(operation, creating).await? {
        Ok(session) => Ok(Ok(session)),
        Err(source) => match session_refusal(&source) {
            Some(refusal) => {
                if matches!(refusal, SessionRefusal::Permanent) {
                    // Cache the refusal across connections so later queries skip this RPC.
                    // Setting the opt-out to `false` on a connection clears the cache.
                    clients.disable_storage_read(&job_reference.project_id);
                }
                Ok(Err(rpc_error("BigQuery refused a Storage Read session", &source)))
            }
            None => Err(rpc_error("failed to create a BigQuery Storage Read session", &source)),
        },
    }
}

async fn stream_batches(
    client: StorageClient,
    stream: String,
    session_schema: SchemaRef,
    plan: Arc<ReshapePlan>,
    sink: ResultSink,
) -> std::result::Result<(), ArrowError> {
    // Overlap receiving with decoding, retaining at most one queued wire payload outside the
    // pipeline's byte budget. A full result buffer stalls both stages through this channel.
    let (sender, receiver) = tokio::sync::mpsc::channel::<(Buffer, i64)>(1);
    // Each stage owns its endpoint, so completing either stage closes its side of the channel.
    tokio::try_join!(
        receive_rows(|offset| client.read_rows(&stream, offset), &stream, sender, &sink),
        decode_batches(receiver, session_schema, &plan, &sink),
    )?;
    Ok(())
}

/// Receive payloads and resume transient failures at the next row offset, from which `open` reads
/// the stream.
async fn receive_rows<Opening>(
    open: impl Fn(i64) -> Opening,
    stream: &str,
    sender: tokio::sync::mpsc::Sender<(Buffer, i64)>,
    sink: &ResultSink,
) -> std::result::Result<(), ArrowError>
where
    Opening: Future<Output = std::result::Result<RowStream, RpcError>>,
{
    let mut offset = 0_i64;
    let mut budget = ResumeBudget::new();
    let Some(mut responses) = open_with_resumes(|| open(offset), sink, &mut budget, None).await? else {
        return Ok(());
    };
    loop {
        // Reserve before receiving, which would otherwise hold another wire payload while the
        // single queued payload still waits for decoding.
        let slot = tokio::select! {
            biased;
            () = sink.cancellation.cancelled() => return Ok(()),
            slot = sender.reserve() => match slot {
                Ok(slot) => slot,
                Err(_) => return Ok(()),
            },
        };
        let response = tokio::select! {
            biased;
            () = sink.cancellation.cancelled() => Ok(None),
            () = sender.closed() => Ok(None),
            response = next_response(&mut responses, sink) => response,
        };
        // Cancellation and the end of the stream stop this stage the same way: by returning,
        // which ends the channel and lets the decode stage finish what it already has.
        let response = match response {
            Ok(Some(response)) => response,
            Ok(None) => return Ok(()),
            Err(source) => {
                match open_with_resumes(|| open(offset), sink, &mut budget, Some(source)).await? {
                    Some(reopened) => responses = reopened,
                    None => return Ok(()),
                }
                continue;
            }
        };
        let first_row = offset;
        offset = offset
            .checked_add(response.row_count)
            .filter(|_| response.row_count >= 0)
            .ok_or_else(|| dropped_rows_failure(stream, first_row, response.row_count, "has an invalid row count"))?;
        if response.row_count > 0 {
            budget.failures = 0;
        }
        // Schema/statistics responses may carry no rows. A positive count without a payload
        // would advance the resume offset past missing rows, so it must fail.
        let batch = response.arrow_record_batch.unwrap_or_default().serialized_record_batch;
        if batch.is_empty() {
            if response.row_count > 0 {
                return Err(dropped_rows_failure(
                    stream,
                    first_row,
                    response.row_count,
                    "carried no Arrow record batch",
                ));
            }
            continue;
        }
        slot.send((Buffer::from(batch), response.row_count));
    }
}

/// The stream's next response, `None` at its end, or a failure once it stalls.
///
/// A full pipeline is not a stall, because this reader has stopped reading. Parallel streams
/// within this result share its transport, so one paused stream can hold back its siblings.
async fn next_response(
    responses: &mut RowStream,
    sink: &ResultSink,
) -> std::result::Result<Option<ReadRowsResponse>, RpcError> {
    loop {
        match responses.next().await {
            Err(RpcError::Timeout(_)) if sink.is_full() => {}
            response => return response,
        }
    }
}

/// Consecutive-failure allowance and aggregate backoff budget for one stream.
#[derive(Debug)]
struct ResumeBudget {
    /// Consecutive failed opens, which also step the backoff. Reset by any response that carried
    /// rows.
    failures: u32,
    /// Unlike `failures`, this is never reset: it is the read's aggregate bound on time spent
    /// waiting, however many fresh budgets progress earns.
    delay_budget: Duration,
}

impl ResumeBudget {
    fn new() -> Self {
        Self {
            failures: 0,
            delay_budget: READ_ROWS_RESUME_DELAY_BUDGET,
        }
    }

    /// Charge one attempt and clamp its wait to the remaining aggregate budget.
    fn spend_attempt(&mut self) -> Duration {
        self.failures += 1;
        let waited = READ_ROWS_RESUME_BACKOFF.delay(self.failures).min(self.delay_budget);
        self.delay_budget -= waited;
        waited
    }
}

/// Open or resume a stream, retrying transient failures under the shared budget.
/// `failure` is the error that interrupted an existing stream; the first open has none.
/// `None` means cancellation ended the stage.
async fn open_with_resumes<Opening>(
    open: impl Fn() -> Opening,
    sink: &ResultSink,
    budget: &mut ResumeBudget,
    mut failure: Option<RpcError>,
) -> std::result::Result<Option<RowStream>, ArrowError>
where
    Opening: Future<Output = std::result::Result<RowStream, RpcError>>,
{
    loop {
        if let Some(failure) = failure {
            // Quota closures and transport resets are transient too, so they resume at the exact
            // offset; cancellation is not, and must stop the read.
            if budget.failures >= READ_ROWS_RESUME_ATTEMPTS || !failure.is_transient() {
                return Err(read_rows_failure(&failure));
            }
            let waited = budget.spend_attempt();
            tokio::select! {
                biased;
                () = sink.cancellation.cancelled() => return Ok(None),
                () = tokio::time::sleep(waited) => {}
            }
        }
        let opened = tokio::select! {
            biased;
            () = sink.cancellation.cancelled() => return Ok(None),
            opened = open() => opened,
        };
        match opened {
            Ok(opened) => return Ok(Some(opened)),
            Err(source) => failure = Some(source),
        }
    }
}

/// An inconsistent response cannot be resumed safely: its row count determines the next offset.
fn dropped_rows_failure(stream: &str, first_row: i64, rows: i64, what: &str) -> ArrowError {
    ArrowError::ExternalError(Box::new(invalid_data(format!(
        "BigQuery Storage Read stream {stream} reported {rows} rows at offset {first_row} in \
         a response that {what}"
    ))))
}

fn read_rows_failure(source: &RpcError) -> ArrowError {
    // BigQuery fails a stream with OUT_OF_RANGE for a value it cannot convert to its Arrow type,
    // such as an INTERVAL whose time part overflows nanoseconds: a value that could not be cast,
    // which the REST path reports for the same value, rather than a caller's invalid argument.
    let unconvertible = source.code() == Some(Code::OutOfRange);
    let mut failure = rpc_error("failed to read BigQuery Storage Read rows", source);
    if unconvertible {
        failure.status = Status::InvalidData;
    }
    ArrowError::ExternalError(Box::new(failure))
}

/// Decode and reshape one stream's batches in order, reusing its session schema.
async fn decode_batches(
    mut batches: tokio::sync::mpsc::Receiver<(Buffer, i64)>,
    session_schema: SchemaRef,
    plan: &Arc<ReshapePlan>,
    sink: &ResultSink,
) -> std::result::Result<(), ArrowError> {
    loop {
        let serialized = tokio::select! {
            biased;
            () = sink.cancellation.cancelled() => return Ok(()),
            serialized = batches.recv() => serialized,
        };
        let Some((serialized, row_count)) = serialized else {
            return Ok(());
        };

        // Hold a delivery slot until the decoded batch is charged to the byte budget. Take it
        // before the conversion permit to avoid deadlock; see `ResultSink::delivery_slot`.
        let Some(_slot) = sink.delivery_slot().await? else {
            return Ok(());
        };

        // Decompression and array construction are CPU work, bounded by the same driver-wide
        // limit the REST path uses so concurrent readers cannot oversubscribe the machine.
        let Some(permit) = sink.conversion_permit().await? else {
            return Ok(());
        };

        let target = sink.schema.clone();
        let source = Arc::clone(&session_schema);
        let plan = plan.clone();
        let decoded = crate::runtime::run_bounded_result_work(permit, move || {
            let batch = decode_record_batch_message(&serialized, source)?;
            if i64::try_from(batch.num_rows()) != Ok(row_count) {
                return Err(ArrowError::ExternalError(Box::new(invalid_data(format!(
                    "BigQuery Storage Read reported {row_count} rows but its Arrow batch contains {}",
                    batch.num_rows()
                )))));
            }
            reshape(batch, &target, &plan)
        })
        .await
        .map_err(|source| task_failure("Storage Read decoding", &source))?;
        let batch = decoded?;

        if !sink.deliver(batch).await {
            return Ok(());
        }
    }
}

#[cfg(test)]
mod tests;
