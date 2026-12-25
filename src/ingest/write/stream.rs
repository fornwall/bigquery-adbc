//! One pending write stream, from its creation to its commit.
//!
//! Every append carries its offset in the stream, so one whose outcome is unknown is sent again:
//! BigQuery refuses the copy if the first landed. An `AppendRows` call ends with its first failure,
//! and the next one resumes the same stream at the oldest append without an answer.

use std::collections::VecDeque;
use std::time::Duration;

use adbc_core::error::{Error, Result, Status};
use bytes::Bytes;

use crate::cancellation::Operation;
use crate::diag::diag;
use crate::error::{
    driver_defect, error, invalid_data, rpc_error, storage_error_status, summarize_errors, with_remedy,
};
use crate::rest::retry::Schedule;
use crate::storage_api::{
    AppendRowsResponse, Appends, Code, Retries, RowError, RpcError, StorageClient, StorageError, retrying,
};

/// How much may be unacknowledged at once. Every append keeps its batch until it is acknowledged,
/// so the bytes bound memory (three full requests); the count lets small appends overlap their
/// round trips.
const PIPELINE_BYTES: usize = 30_000_000;
const PIPELINE_APPENDS: usize = 1_000;

/// A new or replaced table can stay invisible to Storage Write for over a minute, especially after
/// its dataset is deleted and recreated under the same name. Creating the stream and its first
/// append wait for the same table, so they share these attempts: just over three minutes of waits
/// in the worst case.
const VISIBILITY_ATTEMPTS: u32 = 20;
const VISIBILITY_BACKOFF: Schedule = Schedule::new(Duration::from_millis(100), Duration::from_secs(15), 2);

/// Bounds finalizing the stream of a failed ingest, so cleanup cannot hold back its error.
const ABANDON_TIMEOUT: Duration = Duration::from_secs(10);

/// An append BigQuery has not acknowledged, with its rows for a replay.
struct Append {
    offset: i64,
    batch: Bytes,
    /// Whether an earlier call sent it too, so that its rows may already be on the stream.
    replayed: bool,
}

/// Why an append failed.
enum AppendError {
    Rpc(RpcError),
    Rows(Vec<RowError>),
}

/// Why an ingest did not commit its rows.
pub(in crate::ingest) struct CommitFailure {
    pub(in crate::ingest) error: Error,
    /// The commit ended without BigQuery's verdict, so every row may be committed. A caller must
    /// then not suggest writing the rows again.
    pub(in crate::ingest) outcome_unknown: bool,
}

/// A failure before the commit.
impl From<Error> for CommitFailure {
    fn from(error: Error) -> Self {
        Self {
            error,
            outcome_unknown: false,
        }
    }
}

pub(in crate::ingest) struct PendingStream<'a> {
    pub(in crate::ingest) client: StorageClient,
    operation: &'a Operation,
    table_path: &'a str,
    /// The IPC schema message its batches follow.
    schema: Bytes,
    name: String,
    /// The rows appended, which is also the offset of the next one.
    rows: usize,
    /// The open call. Failures close it, and the next answer awaited opens another.
    call: Option<Appends>,
    /// In stream order, which is also the order BigQuery answers in.
    unacknowledged: VecDeque<Append>,
    unacknowledged_bytes: usize,
    /// How many of `unacknowledged`, from the oldest, `call` has sent.
    sent: usize,
    /// How often the stream waited for its table to become visible.
    visibility_waits: u32,
}

impl<'a> PendingStream<'a> {
    /// Creates a pending stream, waiting for a new table to become visible.
    pub(super) async fn create(
        mut client: StorageClient,
        operation: &'a Operation,
        table_path: &'a str,
        schema: Bytes,
    ) -> Result<Self> {
        let mut visibility_waits = 0;
        let name = loop {
            // A create whose answer is lost leaves an extra stream, which is empty, unbilled and
            // expires: only the stream named here is committed.
            let creating = retrying(async || client.create_pending_stream(table_path).await, Retries::again);
            match operation.wait(creating).await? {
                Ok(name) => break name,
                Err(source)
                    if source.code() == Some(Code::NotFound)
                        && await_visibility(operation, table_path, &mut visibility_waits).await? => {}
                Err(source) => {
                    let context = format!("failed to create BigQuery pending ingest stream for {table_path}");
                    return Err(rpc_error(&context, &source));
                }
            }
        };
        Ok(Self {
            client,
            operation,
            table_path,
            schema,
            name,
            rows: 0,
            call: None,
            unacknowledged: VecDeque::new(),
            unacknowledged_bytes: 0,
            sent: 0,
            visibility_waits,
        })
    }

    pub(super) fn rows(&self) -> usize {
        self.rows
    }

    /// The rows as BigQuery counts them. No ingest lives to send `i64::MAX` of them.
    fn offset(&self) -> i64 {
        i64::try_from(self.rows).expect("an ingest's rows fit a stream offset")
    }

    /// Queues a chunk of `rows` rows, after waiting for room among the unacknowledged appends. The
    /// first one is awaited, since a new table can still be invisible to appends.
    pub(super) async fn append(&mut self, batch: Bytes, rows: usize) -> Result<()> {
        while !pipeline_has_room(self.unacknowledged.len(), self.unacknowledged_bytes, batch.len()) {
            self.acknowledge_oldest().await?;
        }
        let offset = self.offset();
        self.unacknowledged_bytes += batch.len();
        self.unacknowledged.push_back(Append {
            offset,
            batch,
            replayed: false,
        });
        self.rows += rows;
        self.send_queued();
        if offset == 0 {
            self.flush().await?;
        }
        Ok(())
    }

    /// Waits until every append is acknowledged.
    async fn flush(&mut self) -> Result<()> {
        while !self.unacknowledged.is_empty() {
            self.acknowledge_oldest().await?;
        }
        Ok(())
    }

    /// Finalizes the stream once every append is acknowledged, and checks that it holds the rows
    /// appended to it. It needs no cleanup from here on if it is not committed: BigQuery expires it.
    pub(super) async fn finalize(&mut self) -> Result<()> {
        self.flush().await?;
        self.call = None;
        let (stream, table_path, total_rows) = (&self.name, self.table_path, self.offset());
        let finalizing = retrying(async || self.client.finalize_write_stream(stream).await, Retries::again);
        let finalized = self.operation.wait(finalizing).await?.map_err(|source| {
            let context = format!("failed to finalize BigQuery ingest stream {stream} for {table_path}");
            rpc_error(&context, &source)
        })?;
        // The last chance to stop a `replace`, which empties its table next.
        self.operation.check()?;
        if finalized != total_rows {
            return Err(invalid_data(format!(
                "BigQuery finalized ingest stream {stream} for {table_path} with {finalized} rows, but \
                 {total_rows} were appended; no rows were committed, so the ingest can be retried"
            )));
        }
        Ok(())
    }

    /// Finalizes the stream of a failed ingest, as far as possible: BigQuery bills its rows until it
    /// expires. Unanswered appends are dropped rather than awaited. Finalizing twice does no harm.
    pub(super) async fn abandon(mut self) {
        self.call = None;
        let _ = tokio::time::timeout(ABANDON_TIMEOUT, self.client.finalize_write_stream(&self.name)).await;
    }

    /// Commits all rows of the finalized stream atomically and returns their count.
    ///
    /// Callers check cancellation before entering. A call under way is not raced against it:
    /// reporting a commit that landed as cancelled could make a caller retry and duplicate rows. A
    /// cancel of `operation` only keeps a call without a verdict from being repeated.
    pub(in crate::ingest) async fn commit(&mut self, operation: &Operation) -> std::result::Result<i64, CommitFailure> {
        let (stream, table_path, total_rows) = (&self.name, self.table_path, self.offset());
        let mut repeated = false;
        let response = retrying(
            async || self.client.commit_write_stream(table_path, stream).await,
            async |retries, source| {
                let again = operation.wait(retries.again(source)).await.unwrap_or(false);
                repeated |= again;
                again
            },
        )
        .await;
        let failed = |failure, refused: bool| {
            let check_first =
                format!("whether its {total_rows} rows were committed is unknown; check {table_path} before retrying");
            let outcome = match (refused, repeated) {
                (false, _) => check_first,
                // An earlier attempt without a verdict can land even after this one was refused.
                (true, true) => format!("an earlier attempt ended without a verdict, so {check_first}"),
                (true, false) => format!("none of its {total_rows} rows were written, so the ingest can be retried"),
            };
            CommitFailure {
                error: with_remedy(failure, &outcome),
                outcome_unknown: repeated || !refused,
            }
        };
        let response = response.map_err(|source| {
            let context = format!("failed to commit BigQuery ingest stream {stream} for {table_path}");
            let failure = rpc_error(&context, &source);
            let refused = is_refusal(failure.status);
            failed(failure, refused)
        })?;
        let Some(first) = response.stream_errors.first() else {
            if response.commit_time.is_some() {
                return Ok(total_rows);
            }
            let message = format!("BigQuery reported no commit time for ingest stream {stream} on {table_path}");
            return Err(failed(error(message, Status::IO), false));
        };
        // Only this ingest knows the stream, so an earlier attempt whose answer was lost landed.
        let landed = |source: &StorageError| source.code() == "STREAM_ALREADY_COMMITTED";
        if response.stream_errors.iter().all(landed) {
            return Ok(total_rows);
        }
        // Cap the service-supplied list before crossing the FFI boundary.
        let messages = summarize_errors(&mut response.stream_errors.iter().map(format_storage_error));
        let failure = error(
            format!("BigQuery refused to commit ingest stream {stream} for {table_path}: {messages}"),
            storage_error_status(&first.code()).unwrap_or(Status::Unknown),
        );
        Err(failed(failure, true))
    }

    /// Sends the appends `call` has not, if it is open.
    fn send_queued(&mut self) {
        if let Some(call) = &self.call {
            for append in self.unacknowledged.range(self.sent..) {
                call.send(append.offset, append.batch.clone());
            }
            self.sent = self.unacknowledged.len();
        }
    }

    /// Waits until the oldest append is acknowledged, replaying it after a transient failure. The
    /// time of its [`Retries`] starts with the first failure, so a silent call uses none of it.
    async fn acknowledge_oldest(&mut self) -> Result<()> {
        let mut retries = None;
        loop {
            let Some(oldest) = self.unacknowledged.front() else {
                return Ok(());
            };
            let (offset, replayed) = (oldest.offset, oldest.replayed);
            let answer = self.operation.wait(self.oldest_answer()).await?;
            let failure = match answer {
                // The offset of the append's first row, not the position after its last.
                Ok(Some(acknowledged)) if acknowledged != offset => {
                    return Err(driver_defect(format_args!(
                        "BigQuery acknowledged an ingest append to {} at stream offset {acknowledged}, but it was \
                         sent at offset {offset}",
                        self.table_path
                    )));
                }
                Ok(_) => break,
                // Offsets are never reused, so only this append's earlier copy can be there. On a
                // first send it would mean the driver miscounted.
                Err(AppendError::Rpc(source)) if replayed && source.code() == Some(Code::AlreadyExists) => break,
                Err(failure) => failure,
            };
            // The appends behind it fail too, having lost their place in the stream. Only this
            // failure is reported.
            self.call = None;
            for append in self.unacknowledged.iter_mut().take(self.sent) {
                append.replayed = true;
            }
            self.sent = 0;
            let again = match &failure {
                // The table can still be invisible to `AppendRows` once its stream exists.
                AppendError::Rpc(source) if offset == 0 && source.code() == Some(Code::NotFound) => {
                    retries = None;
                    await_visibility(self.operation, self.table_path, &mut self.visibility_waits).await?
                }
                AppendError::Rpc(source) => {
                    let retries = retries.get_or_insert_with(Retries::start);
                    let again = self.operation.wait(retries.again(source)).await?;
                    if again {
                        diag!(
                            Debug,
                            "replaying BigQuery ingest appends to {} from stream offset {offset}, after {}",
                            self.table_path,
                            // Never the service's message, which can quote row values.
                            source.code().map_or("a transport failure", |code| code.name())
                        );
                    }
                    again
                }
                _ => false,
            };
            if !again {
                return Err(append_failure(self.table_path, &failure, offset));
            }
        }
        if let Some(acknowledged) = self.unacknowledged.pop_front() {
            self.unacknowledged_bytes -= acknowledged.batch.len();
            self.sent -= 1;
        }
        self.send_queued();
        Ok(())
    }

    /// The answer to the oldest append. A new call sends only that one: its successors follow once
    /// it is acknowledged, since they would be refused with it.
    async fn oldest_answer(&mut self) -> std::result::Result<Option<i64>, AppendError> {
        if self.call.is_none()
            && let Some(oldest) = self.unacknowledged.front()
        {
            // Counted before the call opens: a failed or cancelled open may have sent it.
            self.sent = 1;
            let batch = oldest.batch.clone();
            let call = self.client.append_rows(&self.name, &self.schema, oldest.offset, batch);
            self.call = Some(call.await.map_err(AppendError::Rpc)?);
        }
        let Some(call) = &mut self.call else {
            return Err(AppendError::Rpc(RpcError::Truncated));
        };
        let AppendRowsResponse {
            append_result,
            error,
            row_errors,
        } = call.next().await.map_err(AppendError::Rpc)?;
        if !row_errors.is_empty() {
            return Err(AppendError::Rows(row_errors));
        }
        match error {
            Some(status) => Err(AppendError::Rpc(RpcError::Status(status))),
            None => Ok(append_result.and_then(|result| result.offset)),
        }
    }
}

/// Waits before another attempt to reach a table Storage Write does not see yet, or returns `false`
/// after the last one.
async fn await_visibility(operation: &Operation, table_path: &str, waits: &mut u32) -> Result<bool> {
    if *waits + 1 == VISIBILITY_ATTEMPTS {
        return Ok(false);
    }
    *waits += 1;
    let delay = VISIBILITY_BACKOFF.delay(*waits);
    diag!(
        Debug,
        "waiting {delay:?} for BigQuery ingest target {table_path} to become visible to Storage Write \
         (wait {waits} of {})",
        VISIBILITY_ATTEMPTS - 1
    );
    operation.sleep(delay).await?;
    Ok(true)
}

/// Whether a call that failed with `status` certainly did nothing. The other statuses leave that open,
/// such as those of an internal error, a lost connection and a call that took too long.
fn is_refusal(status: Status) -> bool {
    matches!(
        status,
        Status::InvalidArguments
            | Status::InvalidState
            | Status::NotFound
            | Status::NotImplemented
            | Status::Unauthenticated
            | Status::Unauthorized
    )
}

/// A single append always fits.
fn pipeline_has_room(appends: usize, bytes: usize, size: usize) -> bool {
    appends == 0 || (appends < PIPELINE_APPENDS && bytes + size <= PIPELINE_BYTES)
}

/// dbt matches on how this message starts.
fn append_failure(table_path: &str, source: &AppendError, offset: i64) -> Error {
    let context = format!("failed to append rows to BigQuery ingest target {table_path}");
    match source {
        AppendError::Rpc(source) => rpc_error(&context, source),
        AppendError::Rows(rows) => invalid_data(format!(
            "{context}: BigQuery rejected {} {} and appended none; correct or remove them and retry: {}",
            rows.len(),
            if rows.len() == 1 { "row" } else { "rows" },
            summarize_errors(&mut rows.iter().map(|row| format_row_error(row, offset))),
        )),
    }
}

fn format_storage_error(source: &StorageError) -> String {
    if source.entity.is_empty() {
        format!("{}: {}", source.code(), source.error_message)
    } else {
        format!("{} on {}: {}", source.code(), source.entity, source.error_message)
    }
}

/// Names the row by its position in the whole input, which the service does not know.
fn format_row_error(source: &RowError, offset: i64) -> String {
    let message = if source.message.is_empty() {
        "the row was rejected"
    } else {
        &source.message
    };
    let (index, row) = (source.index, offset.saturating_add(source.index));
    format!("input row {row} (row {index} of the append at stream offset {offset}): {message}")
}

#[cfg(test)]
mod tests;
