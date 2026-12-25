//! A client for the BigQuery Storage Read and Write APIs, which are gRPC only.
//!
//! It makes the six calls the driver needs. [`transport`] carries gRPC over the HTTP/2 client that
//! REST uses, [`messages`] encodes requests and decodes responses, and [`status`] holds the
//! service's errors. What to do about a failure is up to the callers, `crate::storage_read` and
//! `crate::ingest::write`. They share [`retrying`] and [`Retries`].

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use prost::Message as _;
use tokio::sync::mpsc;
use tokio::time::Instant;

use crate::rest::retry::Schedule;

mod messages;
mod status;
mod transport;

pub(crate) use messages::{
    AppendRowsResponse, BatchCommitWriteStreamsResponse, ReadRowsResponse, ReadSession, RowError, StorageError,
};
pub(crate) use status::{Code, Status};
pub(crate) use transport::{Responses, RpcError, StorageClient};

use messages::Fields;
use transport::{Requests, framed};

type Result<T> = std::result::Result<T, RpcError>;

/// How long a `ReadRows` or `AppendRows` call may wait for the service without receiving a byte. A
/// dead connection is noticed sooner, by its pings. Both calls can be repeated without losing or
/// duplicating rows, so a service that was only slow costs no more than time.
pub(crate) const READ_TIMEOUT: Duration = Duration::from_secs(120);
pub(crate) const APPEND_TIMEOUT: Duration = Duration::from_secs(300);

impl StorageClient {
    /// Opens a session that reads `table`, as it was at `snapshot` or as it is now, in at most
    /// `max_stream_count` streams. `project` is billed.
    pub(crate) async fn create_read_session(
        &mut self,
        project: &str,
        table: &str,
        snapshot: Option<SystemTime>,
        max_stream_count: i32,
    ) -> Result<ReadSession> {
        const ARROW: i64 = 2;
        // Unlike ZSTD, LZ4 needs no C code.
        const LZ4_FRAME: i64 = 1;

        let serialization = Fields::default().int(2, LZ4_FRAME);
        let read_options = Fields::default().bytes(3, serialization);
        let mut session = Fields::default().int(3, ARROW).bytes(6, table).bytes(8, read_options);
        if let Some(time) = snapshot.and_then(|snapshot| snapshot.duration_since(UNIX_EPOCH).ok()) {
            let time = Fields::default()
                .int(1, time.as_secs().cast_signed())
                .int(2, time.subsec_nanos().into());
            let modifiers = Fields::default().bytes(1, time);
            session = session.bytes(7, modifiers);
        }
        let request = Fields::default()
            .bytes(1, format!("projects/{project}"))
            .bytes(2, session)
            .int(3, max_stream_count.into());
        let routing = ("read_session.table", table);
        let session = self.unary("BigQueryRead/CreateReadSession", routing, &request);
        Ok(ReadSession::decode(session.await?)?)
    }

    /// Reads a stream of a session from row `offset`, as [`ReadRowsResponse`]s.
    pub(crate) async fn read_rows(&self, stream: &str, offset: i64) -> Result<Responses> {
        let request = Fields::default().bytes(1, stream).int(2, offset);
        let routing = ("read_stream", stream);
        self.call(
            "BigQueryRead/ReadRows",
            routing,
            framed(&request, 0).into(),
            READ_TIMEOUT,
        )
        .await
    }

    /// Creates a stream whose rows stay invisible until it is committed, and returns its name.
    pub(crate) async fn create_pending_stream(&mut self, table: &str) -> Result<String> {
        const PENDING: i64 = 2;
        let request = Fields::default()
            .bytes(1, table)
            .bytes(2, Fields::default().int(2, PENDING));
        let name = self.unary("BigQueryWrite/CreateWriteStream", ("parent", table), &request);
        Ok(String::decode(name.await?)?)
    }

    /// Starts a call that appends to `stream`, with its first append. Later ones inherit its stream
    /// and its schema.
    pub(crate) async fn append_rows(&self, stream: &str, schema: &Bytes, offset: i64, batch: Bytes) -> Result<Appends> {
        let (requests, body) = Requests::channel();
        let schema = Fields::default().bytes(1, schema);
        append(
            &requests,
            Fields::default().bytes(1, stream),
            Fields::default().bytes(1, schema),
            offset,
            batch,
        );
        let routing = ("write_stream", stream);
        let responses = self.call("BigQueryWrite/AppendRows", routing, body, APPEND_TIMEOUT);
        Ok(Appends {
            responses: responses.await?,
            requests,
        })
    }

    /// Ends a stream, and returns how many rows it holds.
    pub(crate) async fn finalize_write_stream(&mut self, stream: &str) -> Result<i64> {
        let request = Fields::default().bytes(1, stream);
        let rows = self.unary("BigQueryWrite/FinalizeWriteStream", ("name", stream), &request);
        Ok(i64::decode(rows.await?)?)
    }

    /// Makes the rows of a finalized pending stream visible in `table`.
    pub(crate) async fn commit_write_stream(
        &mut self,
        table: &str,
        stream: &str,
    ) -> Result<BatchCommitWriteStreamsResponse> {
        let request = Fields::default().bytes(1, table).bytes(2, stream);
        let outcome = self.unary("BigQueryWrite/BatchCommitWriteStreams", ("parent", table), &request);
        Ok(BatchCommitWriteStreamsResponse::decode(outcome.await?)?)
    }
}

/// An open `AppendRows` call. BigQuery answers its appends in the order they were sent.
#[derive(Debug)]
pub(crate) struct Appends {
    requests: mpsc::UnboundedSender<Bytes>,
    responses: Responses,
}

impl Appends {
    /// Queues another append. If the call has ended, [`Self::next`] says why.
    pub(crate) fn send(&self, offset: i64, batch: Bytes) {
        append(&self.requests, Fields::default(), Fields::default(), offset, batch);
    }

    /// The answer to the oldest unanswered append.
    pub(crate) async fn next(&mut self) -> Result<AppendRowsResponse> {
        self.responses.next().await?.ok_or(RpcError::Truncated)
    }
}

/// Completes the `request` and its `rows` with an offset and an IPC record batch message, and sends
/// it. The batch goes out as its own frame, so it is never copied. A send fails only once the call
/// has ended, which its responses report.
fn append(requests: &mpsc::UnboundedSender<Bytes>, request: Fields, rows: Fields, offset: i64, batch: Bytes) {
    let rows = rows.start(2, Fields::default().start(1, "", batch.len()), batch.len());
    let request = request
        .bytes(2, Fields::default().int(1, offset))
        .start(5, rows, batch.len());
    let _ = requests.send(framed(&request, batch.len()));
    let _ = requests.send(batch);
}

/// How long a call is repeated while it fails without a verdict, and the waits between attempts.
/// On a slow link one attempt can take longer than that, so there are at least [`LEAST_ATTEMPTS`].
pub(crate) const RETRY_TIME: Duration = Duration::from_secs(60);
const LEAST_ATTEMPTS: u32 = 4;
const RETRY_BACKOFF: Schedule = Schedule::new(Duration::from_millis(250), Duration::from_secs(4), 2);

/// The repetitions of a call, for [`RETRY_TIME`] from their start.
#[derive(Debug)]
pub(crate) struct Retries {
    end: Instant,
    failures: u32,
}

impl Retries {
    pub(crate) fn start() -> Self {
        Self {
            end: Instant::now() + RETRY_TIME,
            failures: 0,
        }
    }

    /// Whether to make another attempt after `failure`, once it is time for it. A call that stayed
    /// silent until its limit gets only the time, or such calls would add up to a long wait.
    pub(crate) async fn again(&mut self, failure: &RpcError) -> bool {
        self.failures += 1;
        let delay = RETRY_BACKOFF.delay(self.failures);
        let silent = matches!(failure, RpcError::Timeout(_));
        let in_time = Instant::now() + delay < self.end || (self.failures < LEAST_ATTEMPTS && !silent);
        let again = failure.is_transient() && in_time;
        if again {
            tokio::time::sleep(delay).await;
        }
        again
    }
}

/// Makes a call with a single response until it succeeds or fails for good, for at most
/// [`RETRY_TIME`]. `again` is [`Retries::again`], or adds a condition to it.
pub(crate) async fn retrying<T>(
    mut call: impl AsyncFnMut() -> Result<T>,
    mut again: impl AsyncFnMut(&mut Retries, &RpcError) -> bool,
) -> Result<T> {
    let mut last = None;
    let attempts = async {
        let mut retries = Retries::start();
        loop {
            match call().await {
                Err(source) if again(&mut retries, &source).await => last = Some(source),
                outcome => return outcome,
            }
        }
    };
    let outcome = tokio::time::timeout(RETRY_TIME, attempts).await;
    // Why an attempt failed says more than that the time ran out during the next one.
    outcome.unwrap_or_else(|_| Err(last.unwrap_or(RpcError::Timeout(RETRY_TIME))))
}

/// Reads a call's response body, and decodes its messages as every response that has more than one
/// field. Returns the size of the largest Arrow payload.
#[cfg(feature = "internals")]
pub(crate) async fn read_every_response(body: Vec<u8>) -> usize {
    let mut responses = Responses::new(body.into(), READ_TIMEOUT);
    let mut largest = 0;
    while let Ok(Some(message)) = responses.message().await {
        let _ = BatchCommitWriteStreamsResponse::decode(message.clone());
        if let Ok(AppendRowsResponse {
            error: Some(status), ..
        }) = AppendRowsResponse::decode(message.clone())
        {
            let _ = status.json_details().count();
        }
        let schema = ReadSession::decode(message.clone()).unwrap_or_default().arrow_schema;
        let batch = ReadRowsResponse::decode(message).unwrap_or_default().arrow_record_batch;
        largest = largest
            .max(schema.unwrap_or_default().len())
            .max(batch.unwrap_or_default().len());
    }
    largest
}

#[cfg(test)]
mod tests;
