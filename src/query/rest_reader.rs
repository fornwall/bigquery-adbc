//! Reads a completed query's rows over REST: a small complete page directly, anything else through
//! the result pipeline.

use std::collections::VecDeque;

use arrow_array::{RecordBatch, RecordBatchIterator, RecordBatchReader};
use arrow_schema::{ArrowError, SchemaRef};
use tokio::task::JoinHandle;

use crate::cancellation::Operation;
use crate::error::{failure_reason, invalid_data, with_job_link, with_remedy};
use crate::pipeline::{BATCH_SIZE, QueryResultOptions, ResultPipelineCancellation, ResultSink, task_failure};
use crate::rest::client::RestClient;
use crate::rest::jobs::{JobReference, QueryResultsRead};
use crate::rows::{RestRow, rest_rows_to_record_batch};
use crate::runtime::SharedRuntime;

use super::reader::storage_read_remedy;
use super::request::FURTHER_PAGE_ROWS;
use super::response::QueryResponse;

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

/// A complete small page needs no producer task or queue. Conversion stays lazy so malformed
/// cells are stream errors, and uses the same cancellation-aware driver-wide permit as a pipeline.
pub(super) fn resident_reader(
    runtime: SharedRuntime,
    schema: SchemaRef,
    operation: Option<Operation>,
    rows: Vec<RestRow>,
) -> Box<dyn RecordBatchReader + Send + 'static> {
    Box::new(ResidentReader {
        runtime,
        schema,
        cancellation: ResultPipelineCancellation::new(operation),
        rows: Some(rows),
    })
}

struct ResidentReader {
    runtime: SharedRuntime,
    schema: SchemaRef,
    cancellation: ResultPipelineCancellation,
    rows: Option<Vec<RestRow>>,
}

impl Iterator for ResidentReader {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        let rows = self.rows.take()?;
        if self.cancellation.is_cancelled() {
            return None;
        }
        let permits = &self.runtime.result_conversion_permits;
        // An available permit needs no runtime entry. Contention still uses the cancellable
        // wait, which also reports an unexpectedly closed conversion semaphore.
        let _permit = match permits.clone().try_acquire_owned() {
            Ok(permit) => permit,
            Err(_) => match self.runtime.block_on(self.cancellation.permit(permits)) {
                Ok(Some(permit)) => permit,
                Ok(None) => return None,
                Err(source) => return Some(Err(source)),
            },
        };
        // Convert on the caller's thread: even a small page can inherit a large schema from an
        // earlier response, and its builders must not occupy an asynchronous runtime worker.
        crate::runtime::block_in_place(|| {
            rest_rows_to_record_batch(rows, 0, self.schema.clone(), &self.cancellation).transpose()
        })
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
    pub(super) operation: Option<Operation>,
    pub(super) rows: std::vec::IntoIter<RestRow>,
    pub(super) page_token: Option<String>,
}

impl Pager {
    /// Takes at most [`BATCH_SIZE`] rows from the current page, fetching only when it is empty.
    /// Short pages must be delivered before waiting for another network response. An empty batch
    /// ends the result, and `None` means cancellation.
    ///
    /// `sink` supplies the cancellation and the driver-wide conversion permit for page decoding;
    /// the pager delivers nothing itself.
    async fn next_batch(&mut self, sink: &ResultSink) -> Result<Option<Vec<RestRow>>, ArrowError> {
        loop {
            if self.rows.len() != 0 {
                return Ok(Some(if self.rows.len() <= BATCH_SIZE {
                    // An intact short page reuses its allocation, avoiding a second row vector
                    // and space for a full-sized batch.
                    std::mem::take(&mut self.rows).collect()
                } else {
                    self.rows.by_ref().take(BATCH_SIZE).collect()
                }));
            }

            let Some(page_token) = self.page_token.take() else {
                return Ok(Some(Vec::new()));
            };
            let external = |source| ArrowError::ExternalError(Box::new(with_job_link(source, self.reference.as_ref())));
            let Some(reference) = self.reference.as_ref() else {
                return Err(external(invalid_data(
                    "BigQuery returned a result page token without a durable job reference",
                )));
            };
            let fetch = self.client.get_query_results(
                self.operation.as_ref(),
                reference,
                Some(&page_token),
                FURTHER_PAGE_ROWS,
                QueryResultsRead::Page,
            );
            let body = tokio::select! {
                biased;
                () = sink.cancellation.cancelled() => return Ok(None),
                result = fetch => result.map_err(|mut failure| {
                    if failure_reason(&failure) == Some("responseTooLarge") {
                        failure = with_remedy(failure, &storage_read_remedy());
                    }
                    external(failure)
                })?,
            };
            // Decoding a full page takes milliseconds of CPU, more than its Arrow conversion, so
            // it runs on the blocking pool under the conversion permit instead of holding a
            // runtime worker.
            let Some(decode_permit) = sink.conversion_permit().await? else {
                return Ok(None);
            };
            let mut response =
                QueryResponse::decode_bounded(body, "the BigQuery jobs.getQueryResults page response", decode_permit)
                    .await
                    .map_err(external)?;
            if !response.job_complete {
                return Err(external(invalid_data(
                    "a BigQuery result pagination response unexpectedly reports an incomplete job",
                )));
            }
            // A later page's `errors` are ignored: the job has completed, and the field also
            // carries warnings that must not fail it.
            let canonical = response.confirm_polled_job(reference).map_err(external)?;
            let page = response.page();
            if page.page_token.as_ref() == Some(&page_token) {
                return Err(external(invalid_data("BigQuery repeated a query result page token")));
            }
            self.reference = Some(canonical);
            self.rows = page.rows.into_iter();
            self.page_token = page.page_token;
        }
    }
}

/// Converts the pager's rows in parallel and delivers the batches to `sink` in result order.
pub(super) async fn deliver_pages(
    mut pager: Pager,
    sink: ResultSink,
    options: QueryResultOptions,
) -> Result<(), ArrowError> {
    let mut conversions = ConversionTasks::new(sink.cancellation.clone());
    let mut exhausted = false;
    // The result row number of the next batch's first row, which its decode failures report.
    let mut first_row = 0_usize;

    loop {
        while !exhausted && conversions.may_start(options.prefetch_concurrency()) {
            let next = {
                let next_batch = pager.next_batch(&sink);
                tokio::pin!(next_batch);
                loop {
                    tokio::select! {
                        // Fill from resident rows first, keeping parallel conversion available.
                        biased;
                        result = &mut next_batch => break result?,
                        conversion = conversions.next(), if !conversions.is_empty() => {
                            // Delivery waits for the reader, so the page request is polled
                            // meanwhile: an unpolled request still runs out its timeout.
                            let delivery = deliver_conversion(conversion, &sink);
                            tokio::pin!(delivery);
                            let mut fetched = None;
                            let delivered = loop {
                                tokio::select! {
                                    biased;
                                    delivered = &mut delivery => break delivered?,
                                    result = &mut next_batch, if fetched.is_none() => {
                                        fetched = Some(result);
                                    }
                                }
                            };
                            if !delivered {
                                return Ok(());
                            }
                            if let Some(result) = fetched {
                                break result?;
                            }
                        }
                    }
                }
            };
            // The same page future stays alive while completed conversions are delivered:
            // dropping and restarting it would lose a token already taken by the pager, or repeat
            // a GET.
            let Some(batch_rows) = next else {
                return Ok(());
            };
            if batch_rows.is_empty() {
                exhausted = true;
                break;
            }
            let batch_first_row = first_row;
            first_row += batch_rows.len();

            let Some(conversion_permit) = sink.conversion_permit().await? else {
                return Ok(());
            };
            // A single ARRAY cell can contain millions of values. Account for those allocations
            // under the CPU permit without holding an asynchronous runtime worker.
            let bytes = crate::runtime::block_in_place(|| conversion_input_bytes(&batch_rows));
            let schema = sink.schema.clone();
            let conversion_cancellation = sink.cancellation.clone();
            conversions.push(
                tokio::task::spawn_blocking(move || {
                    let _conversion_permit = conversion_permit;
                    rest_rows_to_record_batch(batch_rows, batch_first_row, schema, &conversion_cancellation)
                }),
                bytes,
            );
        }

        if !deliver_conversion(conversions.next().await, &sink).await? {
            return Ok(());
        }
    }
}

/// Delivers a conversion; `false` means the queue is empty, cancellation stopped conversion,
/// or the reader was released.
async fn deliver_conversion(
    conversion: Option<Result<ConversionResult, tokio::task::JoinError>>,
    sink: &ResultSink,
) -> Result<bool, ArrowError> {
    match conversion {
        Some(Ok(Ok(Some(batch)))) => Ok(sink.deliver(batch).await),
        Some(Ok(Err(source))) => Err(source),
        Some(Err(source)) => Err(task_failure("result conversion", &source)),
        Some(Ok(Ok(None))) | None => Ok(false),
    }
}

/// What one spawned conversion returns: a batch, or `None` for a conversion that stopped on
/// cancellation.
type ConversionResult = Result<Option<RecordBatch>, ArrowError>;

/// The allocations a conversion owns. Page-average wire bytes undercount decoded cells and
/// batches containing disproportionately wide rows; neither describes the retained input.
fn conversion_input_bytes(rows: &Vec<RestRow>) -> usize {
    rows.iter()
        .fold(rows.capacity().saturating_mul(size_of::<RestRow>()), |bytes, row| {
            bytes.saturating_add(row.allocated_bytes())
        })
}

/// Pending conversions in delivery order, charged by retained input allocations.
/// Drop cooperatively cancels running blocking work and aborts tasks that have not started.
/// Drop also runs on successful completion, so local cancellation does not imply truncation.
struct ConversionTasks {
    handles: VecDeque<(JoinHandle<ConversionResult>, usize)>,
    bytes: usize,
    cancellation: ResultPipelineCancellation,
}

impl ConversionTasks {
    fn new(cancellation: ResultPipelineCancellation) -> Self {
        Self {
            handles: VecDeque::new(),
            bytes: 0,
            cancellation,
        }
    }

    fn is_empty(&self) -> bool {
        self.handles.is_empty()
    }

    /// Whether another conversion fits the reader's prefetch width and the byte window.
    fn may_start(&self, prefetch_concurrency: usize) -> bool {
        self.is_empty() || (self.handles.len() < prefetch_concurrency && self.bytes < CONVERSION_WINDOW_BYTES)
    }

    fn push(&mut self, handle: JoinHandle<ConversionResult>, bytes: usize) {
        self.bytes = self.bytes.saturating_add(bytes);
        self.handles.push_back((handle, bytes));
    }

    async fn next(&mut self) -> Option<Result<ConversionResult, tokio::task::JoinError>> {
        let result = (&mut self.handles.front_mut()?.0).await;
        let (_, bytes) = self.handles.pop_front()?;
        self.bytes -= bytes;
        Some(result)
    }
}

impl Drop for ConversionTasks {
    fn drop(&mut self) {
        self.cancellation.cancel_local();
        for (handle, _) in &self.handles {
            handle.abort();
        }
    }
}

#[cfg(test)]
mod tests;
