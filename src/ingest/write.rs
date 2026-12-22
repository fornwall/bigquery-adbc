//! Storage Write orchestration: append batches to a pending stream, finalize it, then commit.
//! [`stream`] appends and replays, and [`encode`] and [`window`] size the IPC chunks it sends.

use adbc_core::error::{Result, Status};
use arrow_array::{RecordBatch, RecordBatchReader};
use arrow_schema::SchemaRef;
use bytes::Bytes;

use crate::cancellation::{Operation, gate};
use crate::error::{error, invalid_data, rpc_error, storage_error_status, summarize_errors, with_remedy};
use crate::storage_api::{Retries, StorageClient, StorageError, retrying};

mod encode;
mod stream;
mod window;

#[cfg(test)]
pub(super) use encode::NORMALIZED_ROWS;
pub(super) use encode::read_batch;

use encode::ChunkEncoder;
use stream::PendingStream;

/// An ingest's first non-empty batch, with the encoder that will send it.
pub(super) struct FirstBatch {
    batch: RecordBatch,
    encoder: ChunkEncoder,
    schema: Bytes,
}

impl FirstBatch {
    /// Sizes the schema against the request limit and, with `check_rows`, normalizes and sizes
    /// every chunk of `batch` too, so data BigQuery would refuse or no request can carry fails
    /// before the target is created or replaced. The chunks are normalized again when they are
    /// sent rather than kept, so memory stays bounded by a chunk however large the batch.
    pub(super) fn new(
        normalized_schema: SchemaRef,
        batch: RecordBatch,
        check_rows: bool,
        operation: &Operation,
    ) -> Result<Self> {
        let (mut encoder, schema) = ChunkEncoder::new(normalized_schema)?;
        let mut offset = 0;
        while check_rows && offset < batch.num_rows() {
            operation.check()?;
            let window = encoder.window(&batch, offset, offset, encoder.target_batch_bytes)?;
            offset += encoder.plan(&window, offset)?;
        }
        Ok(Self { batch, encoder, schema })
    }
}

/// Checks that `normalized_schema` leaves room for rows in an AppendRows request, as
/// [`FirstBatch::new`] does for an ingest, for a dry run that has no batch to check.
pub(super) fn check_append_schema(normalized_schema: SchemaRef) -> Result<()> {
    ChunkEncoder::new(normalized_schema).map(drop)
}

/// Encodes `batch` chunk by chunk as the appends after a stream's first carry it (window sizing,
/// normalization and IPC framing, without the network), and returns the IPC bytes framed.
#[cfg(feature = "internals")]
pub(crate) fn encode_for_benchmark(normalized_schema: SchemaRef, batch: &RecordBatch) -> Result<usize> {
    let (mut encoder, _) = ChunkEncoder::new(normalized_schema)?;
    let (mut offset, mut bytes) = (0, 0);
    while offset < batch.num_rows() {
        let window = encoder.window(batch, offset, offset, encoder.target_batch_bytes)?;
        let chunk = encoder.encode(window, offset)?;
        bytes += chunk.batch.len();
        offset += chunk.row_count;
    }
    Ok(bytes)
}

/// Appends every batch the reader yields to one pending Storage Write stream and finalizes it.
///
/// None of the rows is visible until [`FinalizedStream::commit`]: that split is what lets a
/// `replace` empty its target only once every row is safely on the stream.
pub(super) async fn write_batches(
    client: StorageClient,
    table_path: &str,
    input_schema: SchemaRef,
    first: FirstBatch,
    mut reader: Box<dyn RecordBatchReader + Send>,
    operation: &Operation,
) -> Result<FinalizedStream> {
    operation.check()?;
    let FirstBatch {
        batch: first,
        mut encoder,
        schema,
    } = first;
    // `first` was checked before table preparation, so invalid input cannot create or truncate
    // the target.
    let window = encoder.window(&first, 0, 0, FIRST_APPEND_TARGET_BYTES)?;
    let chunk = encoder.encode(window, 0)?;
    let stream = PendingStream::open(client.clone(), operation, table_path, schema, chunk.batch).await?;
    let mut ingest = Ingest {
        stream,
        encoder,
        operation,
        total_rows: chunk.row_count,
    };
    let appended = ingest
        .append_all(&input_schema, first, chunk.row_count, reader.as_mut())
        .await;
    let (stream, total_rows) = (ingest.stream, stream_rows(ingest.total_rows));
    let finalized = match appended {
        Ok(()) => finalize(&client, operation, stream.name(), table_path, total_rows).await,
        Err(failure) => Err(failure),
    };
    match finalized {
        Ok(()) => Ok(FinalizedStream {
            name: stream.name().to_owned(),
            client,
            total_rows,
        }),
        Err(failure) => {
            // Finalizing again is a no-op, so this covers a failed finalize as well.
            stream.abandon().await;
            Err(failure)
        }
    }
}

/// The size the stream's first append aims for. It is sent alone and awaited, since a new table
/// may not be visible to Storage Write yet, so a full-sized first request would hold back the rest
/// of the upload for its whole round trip.
const FIRST_APPEND_TARGET_BYTES: usize = 1_000_000;

/// A row count as the stream's offsets count them: an ingest could not send `i64::MAX` rows in a
/// lifetime, so this cannot overflow.
fn stream_rows(rows: usize) -> i64 {
    i64::try_from(rows).expect("an ingest's rows fit a stream offset")
}

/// An open stream and what has been appended to it.
struct Ingest<'a> {
    stream: PendingStream<'a>,
    encoder: ChunkEncoder,
    operation: &'a Operation,
    /// Rows appended so far, which is also the stream position of the next row.
    total_rows: usize,
}

impl Ingest<'_> {
    /// Appends the rest of `first` from row `first_unsent`, then every later batch, and waits for
    /// the last acknowledgement.
    async fn append_all(
        &mut self,
        input_schema: &SchemaRef,
        first: RecordBatch,
        first_unsent: usize,
        reader: &mut dyn RecordBatchReader,
    ) -> Result<()> {
        self.append_batch(&first, first_unsent).await?;
        // Queued appends own their IPC bytes, so the first input's buffers need not remain
        // alive while the rest of the source is read or the pending stream is finalized.
        drop(first);
        loop {
            self.operation.check()?;
            let Some(batch) = reader.next() else {
                break;
            };
            let batch = read_batch(batch, input_schema)?;
            self.append_batch(&batch, 0).await?;
        }
        self.stream.flush().await
    }

    /// Normalizes `input` from row `offset` in request-sized chunks and queues each of them. The
    /// append only awaits an acknowledgement once the pipeline is full, so a chunk's request goes
    /// out while the next chunk is being encoded.
    async fn append_batch(&mut self, input: &RecordBatch, mut offset: usize) -> Result<()> {
        while offset < input.num_rows() {
            self.operation.check()?;
            let target_size = self.encoder.target_batch_bytes;
            let window = self.encoder.window(input, offset, self.total_rows, target_size)?;
            let chunk = self.encoder.encode(window, self.total_rows)?;
            self.stream.append(chunk.batch, stream_rows(self.total_rows)).await?;
            self.total_rows += chunk.row_count;
            offset += chunk.row_count;
        }
        Ok(())
    }
}

/// Finalizes a stream and checks that it holds the rows appended to it.
async fn finalize(
    client: &StorageClient,
    operation: &Operation,
    stream: &str,
    table_path: &str,
    total_rows: i64,
) -> Result<()> {
    let finalizing = retrying(|| client.finalize_write_stream(stream), Retries::again);
    let finalized = operation.wait(finalizing).await?.map_err(|source| {
        let context = format!("failed to finalize BigQuery ingest stream {stream} for {table_path}");
        rpc_error(&context, &source)
    })?;
    // The answer can win over a cancel that came before it.
    operation.check()?;
    if finalized != total_rows {
        return Err(invalid_data(format!(
            "BigQuery finalized ingest stream {stream} for {table_path} with {finalized} rows, but \
             {total_rows} were appended; no rows were committed, so the ingest can be retried"
        )));
    }
    Ok(())
}

/// A finalized pending stream: every row is on it, and none is visible until it is committed.
///
/// An uncommitted finalized stream needs no cleanup (BigQuery expires it), so the caller may
/// still back out of the ingest at no cost up to [`Self::commit`].
pub(super) struct FinalizedStream {
    client: StorageClient,
    name: String,
    total_rows: i64,
}

/// A commit that did not succeed, and whether its rows may have been committed anyway.
pub(super) struct CommitFailure {
    pub(super) error: adbc_core::error::Error,
    /// The commit ended without BigQuery's verdict, so every row may be committed. A caller must
    /// then not suggest writing the rows again.
    pub(super) outcome_unknown: bool,
}

impl CommitFailure {
    fn refused(error: adbc_core::error::Error) -> Self {
        Self {
            error,
            outcome_unknown: false,
        }
    }

    fn unknown(error: adbc_core::error::Error) -> Self {
        Self {
            error,
            outcome_unknown: true,
        }
    }
}

impl FinalizedStream {
    /// Commits all rows atomically and returns their count.
    ///
    /// Callers check cancellation before entering. A call under way is not raced against it:
    /// reporting a commit that landed as cancelled could make a caller retry and duplicate rows. A
    /// cancel of `operation`, if any, only keeps a call without a verdict from being repeated.
    pub(super) async fn commit(
        &self,
        table_path: &str,
        operation: Option<&Operation>,
    ) -> std::result::Result<i64, CommitFailure> {
        let Self {
            client,
            name: stream,
            total_rows,
        } = self;
        // A commit that did not answer may still have been applied; say so, or a caller may
        // rerun the ingest and duplicate every row.
        let unknown = format!(
            "whether its {total_rows} rows were committed is unknown; check {table_path} before \
             retrying"
        );
        let mut repeated = false;
        let response = retrying(
            || client.commit_write_stream(table_path, stream),
            async |retries, source| {
                repeated = gate(operation, retries.again(source)).await.unwrap_or(false);
                repeated
            },
        )
        .await
        .map_err(|source| {
            let context = format!("failed to commit BigQuery ingest stream {stream} for {table_path}");
            CommitFailure::unknown(with_remedy(rpc_error(&context, &source), &unknown))
        })?;
        let Some(first) = response.stream_errors.first() else {
            if response.commit_time.is_some() {
                return Ok(*total_rows);
            }
            return Err(CommitFailure::unknown(error(
                format!(
                    "BigQuery reported no commit time for ingest stream {stream} on \
                     {table_path}, so {unknown}"
                ),
                Status::IO,
            )));
        };
        // Only this ingest knows the stream, so an earlier attempt whose answer was lost landed.
        if response
            .stream_errors
            .iter()
            .all(|source| source.code() == "STREAM_ALREADY_COMMITTED")
        {
            return Ok(*total_rows);
        }
        // Cap the service-supplied list before crossing the FFI boundary.
        let messages = summarize_errors(&mut response.stream_errors.iter().map(format_storage_error));
        let refusal = format!("BigQuery refused to commit ingest stream {stream} for {table_path}: {messages}");
        let status = storage_error_status(&first.code()).unwrap_or(Status::Unknown);
        // An earlier attempt without a verdict can land even after this one was refused.
        Err(if repeated {
            let message = format!("{refusal}; an earlier attempt ended without a verdict, so {unknown}");
            CommitFailure::unknown(error(message, status))
        } else {
            let remedy = format!("none of its {total_rows} rows were written, so the ingest can be retried");
            CommitFailure::refused(error(format!("{refusal}; {remedy}"), status))
        })
    }
}

fn format_storage_error(source: &StorageError) -> String {
    if source.entity.is_empty() {
        format!("{}: {}", source.code(), source.error_message)
    } else {
        format!("{} on {}: {}", source.code(), source.entity, source.error_message)
    }
}
