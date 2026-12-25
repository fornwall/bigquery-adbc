//! Completed query results read as Arrow through the BigQuery Storage Read API.
//!
//! Batches are converted to the schema the REST path would have produced. A session whose own
//! schema rules that out is read over REST. Query execution supplies the destination table and
//! reuses its job metadata, avoiding a separate lookup here. See [`reshape`](mod@reshape).

use std::sync::Arc;
use std::time::SystemTime;

use adbc_core::error::{Error, Status};
use arrow_array::RecordBatchReader;
use arrow_schema::{ArrowError, SchemaRef};
use bytes::Bytes;

use crate::arrow_ipc_bigquery::reader::{decode_record_batch_message, decode_schema};
use crate::cancellation::Operation;
use crate::clients::ClientState;
use crate::error::{invalid_data, not_implemented, rpc_error, stream_error};
use crate::pipeline::{ProducerTask, ResultSink, spawn_result_reader, task_failure};
use crate::rest::jobs::JobReference;
use crate::rest::metadata::TableId;
use crate::rest::model::TableReference;
use crate::runtime::{SharedRuntime, run_bounded_result_work};
use crate::storage_api::{Code, ReadRowsResponse, ReadSession, Responses, Retries, RpcError, StorageClient, retrying};
use reshape::{check_schema, reshape};

mod reshape;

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

/// Why Storage Read did not open a result.
pub(crate) enum Unopened {
    /// It cannot read this result, but REST may. The error is the one to report if REST cannot.
    Refused(Error),
    Failed(Error),
}

use Unopened::{Failed, Refused};

impl From<Error> for Unopened {
    fn from(source: Error) -> Self {
        Failed(source)
    }
}

/// Opens a read session for a completed query's results, and returns the reader of its rows.
///
/// Every refusal comes before the first batch reaches the caller, so REST can still read the result
/// from its start. After that REST would duplicate rows, so later failures are reported.
pub(crate) fn reader(
    runtime: &SharedRuntime,
    clients: &Arc<ClientState>,
    operation: &Operation,
    max_streams: i32,
    job_reference: &JobReference,
    destination: &ResultTable,
    schema: SchemaRef,
) -> Result<Box<dyn RecordBatchReader + Send + 'static>, Unopened> {
    // `CreateReadSession` refuses table decorators, which a destination naming one partition
    // (`table$20240101`) carries; no table name may contain `$`.
    if destination.table.table_id.contains('$') {
        return Err(Refused(not_implemented(
            "the destination table names a partition, which Storage Read cannot read",
        )));
    }
    let project = &job_reference.project_id;
    let (client, session) = runtime.block_on(async {
        let mut client = operation
            .wait(clients.storage_client(runtime))
            .await?
            .map_err(Refused)?;
        let session = create_read_session(&mut client, clients, operation, project, destination, max_streams).await?;
        Ok::<_, Unopened>((client, session))
    })?;
    // Without a stream there is nothing to read, which REST reports for less work. One too many
    // loses the order of an ordered read, and every stream costs memory.
    let streams = session.streams.len();
    if !i32::try_from(streams).is_ok_and(|streams| (1..=max_streams).contains(&streams)) {
        let reason = format!("the read session has {streams} streams instead of 1 to {max_streams}");
        return Err(Refused(invalid_data(reason)));
    }
    let session_schema = decode_schema(&session.arrow_schema.unwrap_or_default()).map_err(|source| {
        let reason = format!("failed to decode the BigQuery Storage Read session schema: {source}");
        Refused(invalid_data(reason))
    })?;
    check_schema(&session_schema, &schema).map_err(|reason| {
        let reason = format!("the Storage Read schema cannot be converted to the driver's ({reason})");
        Refused(not_implemented(reason))
    })?;
    let clients = clients.clone();
    Ok(spawn_result_reader(
        runtime.clone(),
        schema,
        operation.clone(),
        |sink| read_streams(clients, client, session.streams, session_schema, sink),
    ))
}

async fn create_read_session(
    client: &mut StorageClient,
    clients: &ClientState,
    operation: &Operation,
    project: &str,
    destination: &ResultTable,
    max_streams: i32,
) -> Result<ReadSession, Unopened> {
    let table = TableId {
        project_id: &destination.table.project_id,
        dataset_id: &destination.table.dataset_id,
        table_id: &destination.table.table_id,
    }
    .storage_path();
    // A repeated create at worst abandons a session, which expires unbilled, and a lost one would
    // fail a query that already finished.
    let creating = retrying(
        async || {
            client
                .create_read_session(project, &table, destination.job_end, max_streams)
                .await
        },
        async |retries, source| lasting_refusal(source).is_none() && retries.again(source).await,
    );
    operation.wait(creating).await?.map_err(|source| {
        let Some(lasting) = lasting_refusal(&source) else {
            return Failed(rpc_error("failed to create a BigQuery Storage Read session", &source));
        };
        if lasting {
            // Later queries skip this call, on every connection. Setting the opt-out to `false` on
            // a connection makes them try again.
            clients.disable_storage_read(project);
        }
        Refused(rpc_error("BigQuery refused a Storage Read session", &source))
    })
}

/// Whether a refused session means that the project's next ones will be refused too, or `None` if
/// the failure is not a refusal that REST can read past. Exhausted retries are not, and surface as
/// errors instead of hiding behind a slower read.
fn lasting_refusal(source: &RpcError) -> Option<bool> {
    match source.code()? {
        // `bigquery.readsessions.create` is a permission beyond the one that ran the query, and is
        // granted per project. An emulator may not serve the Storage Read API at all.
        Code::PermissionDenied | Code::Unimplemented => Some(true),
        // Some tables that REST reads fine are refused, such as a destination with
        // `require_partition_filter`. The quota for sessions refills, and REST does not use it.
        Code::InvalidArgument | Code::ResourceExhausted => Some(false),
        _ => None,
    }
}

/// Reads the streams of a session in parallel. The first failure ends them all, as does a cancel.
async fn read_streams(
    clients: Arc<ClientState>,
    client: StorageClient,
    streams: Vec<String>,
    session_schema: SchemaRef,
    sink: ResultSink,
) -> Result<(), ArrowError> {
    // Dropping the set aborts the streams still in it.
    let mut readers = tokio::task::JoinSet::new();
    for stream in streams {
        let (client, session_schema, sink) = (client.clone(), session_schema.clone(), sink.clone());
        let reader: ProducerTask =
            Box::pin(
                async move { read_stream(|offset| client.read_rows(&stream, offset), &session_schema, &sink).await },
            );
        readers.spawn(reader);
    }
    while let Some(joined) = sink.operation.wait(readers.join_next()).await.map_err(stream_error)? {
        joined.map_err(|source| task_failure("Storage Read stream", &source))??;
    }
    clients.keep_storage_client(client);
    Ok(())
}

/// Delivers the rows of one stream, in order. `open` reads it from a row on.
///
/// While a response is decoded and delivered, the next one is received. No further one is before
/// both are done, so that a slow reader does not let responses pile up outside the pipeline's
/// byte budget.
async fn read_stream<Opening>(
    open: impl Fn(i64) -> Opening,
    session_schema: &SchemaRef,
    sink: &ResultSink,
) -> Result<(), ArrowError>
where
    Opening: Future<Output = Result<Responses, RpcError>>,
{
    let mut stream = Stream {
        open,
        call: None,
        offset: 0,
        retries: None,
    };
    let mut received = stream.next(sink).await?;
    while let Some((batch, rows)) = received {
        (received, ()) = tokio::try_join!(stream.next(sink), deliver(batch, rows, session_schema, sink))?;
    }
    Ok(())
}

/// The responses of a stream, across the calls that it takes to read them.
struct Stream<Open> {
    open: Open,
    /// The call in progress. There is none at the start and after a failure.
    call: Option<Responses>,
    /// The row that the next response starts at.
    offset: i64,
    /// Under way since the first failure after the last row.
    retries: Option<Retries>,
}

impl<Open, Opening> Stream<Open>
where
    Open: Fn(i64) -> Opening,
    Opening: Future<Output = Result<Responses, RpcError>>,
{
    /// The next record batch message and how many rows it should have, or `None` at the end of the
    /// stream. Resumes at the first row not received when a call fails.
    async fn next(&mut self, sink: &ResultSink) -> Result<Option<(Bytes, i64)>, ArrowError> {
        loop {
            let received = match &mut self.call {
                Some(call) => call.next::<ReadRowsResponse>().await,
                None => match (self.open)(self.offset).await {
                    Ok(call) => {
                        self.call = Some(call);
                        continue;
                    }
                    Err(source) => Err(source),
                },
            };
            let response = match received {
                Ok(Some(response)) => response,
                Ok(None) => return Ok(None),
                // The streams of a result share a connection, so when its reader pauses, the unread
                // rows of one can hold back the others. That is not the service's silence.
                Err(RpcError::Timeout(_)) if sink.is_full() => {
                    self.retries = None;
                    continue;
                }
                // Quota closures and transport resets are transient too.
                Err(source) => {
                    self.call = None;
                    if self.retries.get_or_insert_with(Retries::start).again(&source).await {
                        continue;
                    }
                    return Err(read_rows_failure(&source));
                }
            };
            // Only rows are progress, or a stream that breaks without any would be resumed for ever.
            if response.row_count > 0 {
                self.retries = None;
            }
            // `deliver` fails the read if this count is wrong, so nothing resumes past a lost row.
            self.offset = self.offset.saturating_add(response.row_count);
            let batch = response.arrow_record_batch.unwrap_or_default();
            // BigQuery also sends responses with a schema or statistics alone.
            if response.row_count != 0 || !batch.is_empty() {
                return Ok(Some((batch, response.row_count)));
            }
        }
    }
}

fn read_rows_failure(source: &RpcError) -> ArrowError {
    let mut failure = rpc_error("failed to read BigQuery Storage Read rows", source);
    // BigQuery fails a stream with OUT_OF_RANGE for a value it cannot convert to its Arrow type,
    // such as an INTERVAL whose time part overflows nanoseconds: a value that could not be cast,
    // which the REST path reports for the same value, rather than a caller's invalid argument.
    if source.code() == Some(Code::OutOfRange) {
        failure.status = Status::InvalidData;
    }
    stream_error(failure)
}

/// Decodes a record batch message of `rows` rows, and hands the batch to the reader.
async fn deliver(message: Bytes, rows: i64, session_schema: &SchemaRef, sink: &ResultSink) -> Result<(), ArrowError> {
    // Decompression and array construction are CPU work, under the same driver-wide limit as the
    // REST path's, so that concurrent readers cannot oversubscribe the machine.
    let permit = sink.conversion_permit().await?;
    let (session_schema, schema) = (session_schema.clone(), sink.schema.clone());
    let decoded = run_bounded_result_work(permit, move || {
        let invalid = |reason| {
            let context = format!("BigQuery Storage Read reported {rows} rows, but {reason}");
            stream_error(invalid_data(context))
        };
        let batch = decode_record_batch_message(&message.into(), session_schema)
            .map_err(|source| invalid(format!("their Arrow batch does not decode: {source}")))?;
        if i64::try_from(batch.num_rows()) != Ok(rows) {
            return Err(invalid(format!("their Arrow batch has {}", batch.num_rows())));
        }
        reshape(batch, &schema)
    });
    let batch = decoded
        .await
        .map_err(|source| task_failure("Storage Read decoding", &source))??;
    sink.deliver(batch).await
}

#[cfg(test)]
mod tests;
