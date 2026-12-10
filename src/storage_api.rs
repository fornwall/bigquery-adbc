//! A client for the BigQuery Storage Read and Write APIs, which are gRPC only.
//!
//! It makes the six calls the driver needs. [`transport`] carries gRPC over the HTTP/2 client that
//! REST uses, [`messages`] lists the requests and responses, and [`status`] the service's errors.
//! What to do about a failure is up to the callers, `crate::storage_read` and
//! `crate::ingest::write`. They share [`retrying`] and [`Retries`].

use std::future::Future;
use std::time::{Duration, SystemTime};

use adbc_core::error::Result as AdbcResult;
use bytes::Bytes;
use google_cloud_auth::credentials::Credentials;
use prost::Message as _;
use tokio::sync::mpsc;
use tokio::time::Instant;

use crate::config::{ServiceEndpointKind, ServiceEndpoints};
use crate::rest::retry::Schedule;

mod messages;
mod status;
mod transport;

pub(crate) use messages::{
    AppendRowsResponse, BatchCommitWriteStreamsResponse, ReadRowsResponse, ReadSession, ReadStream, RowError,
    StorageError,
};
pub(crate) use status::Status;
pub(crate) use transport::RpcError;

use messages::{
    BatchCommitWriteStreamsRequest, CreateReadSessionRequest, CreateWriteStreamRequest, FinalizeWriteStreamRequest,
    FinalizeWriteStreamResponse, ReadRowsRequest, WriteStream, append_rows_request,
};
use transport::{Channel, Limits, Requests, Responses, framed};

type Result<T> = std::result::Result<T, RpcError>;

const DEFAULT_ENDPOINT: &str = "https://bigquerystorage.googleapis.com";

/// How long a `ReadRows` or `AppendRows` call may wait for the service without receiving a byte. A
/// dead connection is noticed sooner, by its pings. Both calls can be repeated without losing or
/// duplicating rows, so a service that was only slow costs no more than time.
pub(crate) const READ_TIMEOUT: Duration = Duration::from_secs(120);
pub(crate) const APPEND_TIMEOUT: Duration = Duration::from_secs(300);

/// `ReadRows` sends up to 128 MB of rows in one response.
const READ_LIMITS: Limits = Limits {
    silence: READ_TIMEOUT,
    message: 256 << 20,
};
const APPEND_LIMITS: Limits = Limits {
    silence: APPEND_TIMEOUT,
    message: ANSWER_LIMIT,
};
/// The largest response of the calls other than `ReadRows`, which answer with a schema or errors.
const ANSWER_LIMIT: usize = 16 << 20;

/// Clones share one HTTP/2 connection.
#[derive(Clone, Debug)]
pub(crate) struct StorageClient(Channel);

impl StorageClient {
    /// Takes its endpoint from the configuration, which has checked that it may receive the
    /// credentials.
    pub(crate) fn new(endpoints: &ServiceEndpoints, credentials: Credentials, user_agent: &str) -> AdbcResult<Self> {
        let endpoint = endpoints.get(ServiceEndpointKind::Storage).unwrap_or(DEFAULT_ENDPOINT);
        Channel::new(endpoint, credentials, user_agent).map(Self)
    }

    /// Opens a session that reads `table`, as it was at `snapshot` or as it is now, in at most
    /// `max_stream_count` streams. `project` is billed.
    pub(crate) async fn create_read_session(
        &self,
        project: &str,
        table: &str,
        snapshot: Option<SystemTime>,
        max_stream_count: i32,
    ) -> Result<ReadSession> {
        let request = CreateReadSessionRequest::new(project, table, snapshot, max_stream_count);
        let routing = ("read_session.table", table);
        self.0.unary("BigQueryRead/CreateReadSession", routing, &request).await
    }

    /// Reads a stream of a session from row `offset`.
    pub(crate) async fn read_rows(&self, stream: &str, offset: i64) -> Result<RowStream> {
        let request = ReadRowsRequest {
            read_stream: stream.to_owned(),
            offset,
        };
        let request = framed(&request.encode_to_vec(), 0).into();
        let routing = ("read_stream", stream);
        let responses = self.0.call("BigQueryRead/ReadRows", routing, request, READ_LIMITS);
        Ok(RowStream(responses.await?))
    }

    /// Creates a stream whose rows stay invisible until it is committed, and returns its name.
    pub(crate) async fn create_pending_stream(&self, table: &str) -> Result<String> {
        let request = CreateWriteStreamRequest::pending(table);
        let stream: WriteStream = self
            .0
            .unary("BigQueryWrite/CreateWriteStream", ("parent", table), &request)
            .await?;
        Ok(stream.name)
    }

    /// Starts a call that appends to `stream`, with its first append.
    pub(crate) async fn append_rows(&self, stream: &str, schema: &Bytes, offset: i64, batch: Bytes) -> Result<Appends> {
        let (requests, body) = Requests::channel();
        let first = append_rows_request(Some((stream, schema)), offset, batch.len());
        send(&requests, framed(&first, batch.len()), batch);
        let routing = ("write_stream", stream);
        let responses = self.0.call("BigQueryWrite/AppendRows", routing, body, APPEND_LIMITS);
        Ok(Appends {
            responses: responses.await?,
            requests,
        })
    }

    /// Ends a stream, and returns how many rows it holds.
    pub(crate) async fn finalize_write_stream(&self, stream: &str) -> Result<i64> {
        let request = FinalizeWriteStreamRequest {
            name: stream.to_owned(),
        };
        let response: FinalizeWriteStreamResponse = self
            .0
            .unary("BigQueryWrite/FinalizeWriteStream", ("name", stream), &request)
            .await?;
        Ok(response.row_count)
    }

    /// Makes the rows of a finalized pending stream visible in `table`.
    pub(crate) async fn commit_write_stream(
        &self,
        table: &str,
        stream: &str,
    ) -> Result<BatchCommitWriteStreamsResponse> {
        let request = BatchCommitWriteStreamsRequest {
            parent: table.to_owned(),
            write_streams: vec![stream.to_owned()],
        };
        self.0
            .unary("BigQueryWrite/BatchCommitWriteStreams", ("parent", table), &request)
            .await
    }
}

/// The responses of a `ReadRows` call.
#[derive(Debug)]
pub(crate) struct RowStream(Responses);

impl RowStream {
    /// The next response, or `None` at the end of the stream. It may be called again after a
    /// timeout.
    pub(crate) async fn next(&mut self) -> Result<Option<ReadRowsResponse>> {
        match self.0.next().await? {
            Some(response) => Ok(Some(ReadRowsResponse::decode(response)?)),
            None => Ok(None),
        }
    }

    /// The rows in a scripted gRPC response body.
    #[cfg(test)]
    pub(crate) fn scripted(body: reqwest::Body) -> Self {
        Self(Responses::new(body, READ_LIMITS))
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
        let request = append_rows_request(None, offset, batch.len());
        send(&self.requests, framed(&request, batch.len()), batch);
    }

    /// The answer to the oldest unanswered append.
    pub(crate) async fn next(&mut self) -> Result<AppendRowsResponse> {
        let response = self.responses.next().await?.ok_or(RpcError::Truncated)?;
        Ok(AppendRowsResponse::decode(response)?)
    }
}

/// The batch goes out as its own frame, so it is never copied. A send fails only once the call has
/// ended, which its responses report.
fn send(requests: &mpsc::UnboundedSender<Bytes>, start: Bytes, batch: Bytes) {
    let _ = requests.send(start);
    let _ = requests.send(batch);
}

/// How long a call is repeated while it fails without a verdict, and the waits between attempts.
/// On a slow link one attempt can take longer than that, so there are at least [`LEAST_ATTEMPTS`].
pub(crate) const RETRY_TIME: Duration = Duration::from_secs(60);
const LEAST_ATTEMPTS: u32 = 4;
const RETRY_BACKOFF: Schedule = Schedule::new(Duration::from_millis(250), Duration::from_secs(4), 2.0);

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
pub(crate) async fn retrying<T, Fut>(
    mut call: impl FnMut() -> Fut,
    mut again: impl AsyncFnMut(&mut Retries, &RpcError) -> bool,
) -> Result<T>
where
    Fut: Future<Output = Result<T>>,
{
    let attempts = async {
        let mut retries = Retries::start();
        loop {
            match call().await {
                Err(source) if again(&mut retries, &source).await => {}
                outcome => return outcome,
            }
        }
    };
    tokio::time::timeout(RETRY_TIME, attempts)
        .await
        .unwrap_or(Err(RpcError::Timeout(RETRY_TIME)))
}

/// Reads a call's response body, and decodes its messages as every response the driver knows.
/// Returns the size of the largest Arrow payload.
#[cfg(feature = "internals")]
pub(crate) async fn read_every_response(body: Vec<u8>) -> usize {
    let mut responses = Responses::new(body.into(), READ_LIMITS);
    let mut largest = 0;
    while let Ok(Some(message)) = responses.next().await {
        let _ = WriteStream::decode(message.clone());
        let _ = FinalizeWriteStreamResponse::decode(message.clone());
        let _ = BatchCommitWriteStreamsResponse::decode(message.clone());
        if let Ok(AppendRowsResponse {
            error: Some(status), ..
        }) = AppendRowsResponse::decode(message.clone())
        {
            let _ = status.has_reason("");
            let _ = status.storage_error();
            let _ = status.json_details().count();
        }
        let schema = ReadSession::decode(message.clone()).unwrap_or_default().arrow_schema;
        let batch = ReadRowsResponse::decode(message).unwrap_or_default().arrow_record_batch;
        largest = largest
            .max(schema.unwrap_or_default().serialized_schema.len())
            .max(batch.unwrap_or_default().serialized_record_batch.len());
    }
    largest
}

#[cfg(test)]
mod tests;
