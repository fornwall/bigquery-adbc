//! Reads a completed query's rows over REST: a small complete page directly, anything else through
//! the result pipeline.

use std::collections::VecDeque;

use arrow_array::{RecordBatch, RecordBatchIterator, RecordBatchReader};
use arrow_schema::{ArrowError, SchemaRef};
use tokio::task::JoinHandle;

use crate::cancellation::Operation;
use crate::error::{failure_reason, invalid_data, stream_error, with_job_link, with_remedy};
use crate::pipeline::{BATCH_SIZE, QueryResultOptions, ResultSink, conversion_permit, task_failure};
use crate::rest::client::RestClient;
use crate::rest::jobs::{JobReference, QueryResultsRead};
use crate::rows::{RestRow, rest_rows_to_record_batch};
use crate::runtime::SharedRuntime;

use super::reader::storage_read_remedy;
use super::request::{FURTHER_PAGE_ROWS, ResultMode};
use super::response::decode_response;

/// Retained input bytes allowed in pending conversions, which the pipeline's completed-batch
/// budget does not cover. A row can be megabytes wide, so prefetch concurrency alone is insufficient.
/// One conversion always proceeds, even when it exceeds this window.
const CONVERSION_WINDOW_BYTES: usize = 64 * 1024 * 1024;

pub(crate) fn empty_reader(schema: SchemaRef) -> Box<dyn RecordBatchReader + Send + 'static> {
    Box::new(RecordBatchIterator::new(
        std::iter::empty::<Result<RecordBatch, ArrowError>>(),
        schema,
    ))
}

/// Converts a small complete page when it is first read, so malformed cells are stream errors. It
/// needs no producer task or queue.
pub(super) struct ResidentReader {
    pub(super) runtime: SharedRuntime,
    pub(super) schema: SchemaRef,
    pub(super) operation: Operation,
    pub(super) rows: Option<Vec<RestRow>>,
}

impl Iterator for ResidentReader {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        let rows = self.rows.take()?;
        let permits = &self.runtime.result_conversion_permits;
        // An available permit needs no runtime entry.
        let _permit = match permits.clone().try_acquire_owned() {
            Ok(permit) => permit,
            Err(_) => match self.runtime.block_on(conversion_permit(permits, Some(&self.operation))) {
                Ok(permit) => permit,
                Err(cancelled) => return Some(Err(stream_error(cancelled))),
            },
        };
        // Convert on the caller's thread: even a small page can inherit a large schema from an
        // earlier response, and its builders must not occupy an asynchronous runtime worker.
        Some(crate::runtime::block_in_place(|| {
            rest_rows_to_record_batch(rows, 0, self.schema.clone(), self.operation.flag())
        }))
    }
}

impl RecordBatchReader for ResidentReader {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

/// Yields a result's rows in batches: those of the first page, then those of each further page.
///
/// A page token is a sequential cursor, so pages are fetched one at a time.
pub(super) struct Pager {
    pub(super) client: RestClient,
    pub(super) reference: Option<JobReference>,
    pub(super) rows: std::vec::IntoIter<RestRow>,
    /// Empty after the last page.
    pub(super) page_token: String,
}

impl Pager {
    /// Takes at most [`BATCH_SIZE`] rows from the current page, fetching only when it is empty.
    /// Short pages must be delivered before waiting for another network response. An empty batch
    /// ends the result.
    ///
    /// `sink` supplies the operation and the driver-wide conversion permit for page decoding; the
    /// pager delivers nothing itself.
    async fn next_batch(&mut self, sink: &ResultSink) -> Result<Vec<RestRow>, ArrowError> {
        loop {
            if self.rows.len() != 0 {
                return Ok(if self.rows.len() <= BATCH_SIZE {
                    // An intact short page reuses its allocation, avoiding a second row vector
                    // and space for a full-sized batch.
                    std::mem::take(&mut self.rows).collect()
                } else {
                    self.rows.by_ref().take(BATCH_SIZE).collect()
                });
            }
            let page_token = std::mem::take(&mut self.page_token);
            if page_token.is_empty() {
                return Ok(Vec::new());
            }
            self.fetch(&page_token, sink)
                .await
                .map_err(|failure| stream_error(with_job_link(failure, self.reference.as_ref())))?;
        }
    }

    async fn fetch(&mut self, page_token: &str, sink: &ResultSink) -> adbc_core::error::Result<()> {
        let Some(reference) = &self.reference else {
            return Err(invalid_data(
                "BigQuery returned a result page token without a durable job reference",
            ));
        };
        let body = self
            .client
            .get_query_results(
                Some(&sink.operation),
                reference,
                Some(page_token),
                FURTHER_PAGE_ROWS,
                QueryResultsRead::Page,
            )
            .await
            .map_err(|failure| match failure_reason(&failure) {
                Some("responseTooLarge") => with_remedy(failure, &storage_read_remedy()),
                _ => failure,
            })?;
        let response = decode_response(
            &sink.conversion_permits,
            ResultMode::Rows,
            body,
            "the BigQuery jobs.getQueryResults page response",
            Some(&sink.operation),
        )
        .await?;
        if !response.job_complete {
            return Err(invalid_data(
                "a BigQuery result pagination response unexpectedly reports an incomplete job",
            ));
        }
        // A later page's `errors` are ignored: the job has completed, and the field also
        // carries warnings that must not fail it.
        let canonical = response.confirm_polled_job(reference)?;
        if response.page_token == page_token {
            return Err(invalid_data("BigQuery repeated a query result page token"));
        }
        self.reference = Some(canonical);
        self.rows = response.rows.0.into_iter();
        self.page_token = response.page_token;
        Ok(())
    }
}

/// Converts the pager's rows in parallel and delivers the batches to `sink` in result order.
pub(super) async fn deliver_pages(
    mut pager: Pager,
    sink: ResultSink,
    options: QueryResultOptions,
) -> Result<(), ArrowError> {
    let prefetch = usize::try_from(options.prefetch_concurrency).unwrap_or(usize::MAX);
    let mut conversions = ConversionTasks::default();
    let mut exhausted = false;
    // The result row number of the next batch's first row, which its decode failures report.
    let mut first_row = 0_usize;

    loop {
        while !exhausted && conversions.may_start(prefetch) {
            // One page future stays alive while completed conversions are delivered: dropping and
            // restarting it would lose a token already taken by the pager, or repeat a GET.
            let rows = {
                let next_batch = pager.next_batch(&sink);
                tokio::pin!(next_batch);
                loop {
                    tokio::select! {
                        // Fill from resident rows first, keeping parallel conversion available.
                        biased;
                        rows = &mut next_batch => break rows?,
                        batch = conversions.next(), if !conversions.is_empty() => {
                            // Delivery waits for the reader, so the page request is polled
                            // meanwhile: an unpolled request still runs out its timeout.
                            let delivery = deliver_conversion(batch, &sink);
                            tokio::pin!(delivery);
                            let mut fetched = None;
                            loop {
                                tokio::select! {
                                    biased;
                                    delivered = &mut delivery => break delivered?,
                                    rows = &mut next_batch, if fetched.is_none() => fetched = Some(rows),
                                }
                            }
                            if let Some(rows) = fetched {
                                break rows?;
                            }
                        }
                    }
                }
            };
            if rows.is_empty() {
                exhausted = true;
                break;
            }
            let batch_first_row = first_row;
            first_row += rows.len();

            let permit = sink.conversion_permit().await?;
            // A single ARRAY cell can contain millions of values. Account for those allocations
            // under the CPU permit without holding an asynchronous runtime worker.
            let bytes = crate::runtime::block_in_place(|| conversion_input_bytes(&rows));
            let (schema, operation) = (sink.schema.clone(), sink.operation.clone());
            let conversion = tokio::task::spawn_blocking(move || {
                let _permit = permit;
                rest_rows_to_record_batch(rows, batch_first_row, schema, operation.flag())
            });
            conversions.push(conversion, bytes);
        }

        if conversions.is_empty() {
            return Ok(());
        }
        deliver_conversion(conversions.next().await, &sink).await?;
    }
}

/// Delivers a finished conversion, if there was one.
async fn deliver_conversion(conversion: Option<Conversion>, sink: &ResultSink) -> Result<(), ArrowError> {
    match conversion {
        Some(Ok(batch)) => sink.deliver(batch?).await,
        Some(Err(source)) => Err(task_failure("result conversion", &source)),
        None => Ok(()),
    }
}

/// How a spawned conversion ended.
type Conversion = Result<Result<RecordBatch, ArrowError>, tokio::task::JoinError>;

/// The allocations a conversion owns. Page-average wire bytes undercount decoded cells and
/// batches containing disproportionately wide rows; neither describes the retained input.
fn conversion_input_bytes(rows: &Vec<RestRow>) -> usize {
    rows.iter()
        .fold(rows.capacity().saturating_mul(size_of::<RestRow>()), |bytes, row| {
            bytes.saturating_add(row.allocated_bytes())
        })
}

/// Pending conversions in delivery order, charged by retained input allocations. Dropping them
/// aborts those that have not started; the operation's end stops the others.
#[derive(Default)]
struct ConversionTasks {
    handles: VecDeque<(JoinHandle<Result<RecordBatch, ArrowError>>, usize)>,
    bytes: usize,
}

impl ConversionTasks {
    fn is_empty(&self) -> bool {
        self.handles.is_empty()
    }

    /// Whether another conversion fits the reader's prefetch width and the byte window.
    fn may_start(&self, prefetch_concurrency: usize) -> bool {
        self.is_empty() || (self.handles.len() < prefetch_concurrency && self.bytes < CONVERSION_WINDOW_BYTES)
    }

    fn push(&mut self, handle: JoinHandle<Result<RecordBatch, ArrowError>>, bytes: usize) {
        self.bytes = self.bytes.saturating_add(bytes);
        self.handles.push_back((handle, bytes));
    }

    async fn next(&mut self) -> Option<Conversion> {
        let result = (&mut self.handles.front_mut()?.0).await;
        let (_, bytes) = self.handles.pop_front()?;
        self.bytes -= bytes;
        Some(result)
    }
}

impl Drop for ConversionTasks {
    fn drop(&mut self) {
        for (handle, _) in &self.handles {
            handle.abort();
        }
    }
}

#[cfg(test)]
mod tests;
