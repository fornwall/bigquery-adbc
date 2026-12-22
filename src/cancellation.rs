//! Cancelling an operation and the BigQuery job it runs.
//!
//! Cancelling sets a flag that ends every wait made through the operation, then asks BigQuery to
//! stop the operation's job. The job is registered once BigQuery is known to have it and stays
//! registered until it finishes or its cancel is sent. A cancel therefore finds either a job to
//! stop or nothing: a submission still in flight runs on ([`Operation::submit`]), and registering
//! its job with a cancelled operation cancels the job.
//!
//! An operation that ends in any other way, by finishing, being superseded or being dropped, does
//! the same, so no job is left running for a result nobody will read.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use adbc_core::CancelHandle;
use adbc_core::error::{Error, Result, Status};
use arrow_array::{RecordBatch, RecordBatchReader};
use arrow_schema::{ArrowError, SchemaRef};
use tokio::sync::Notify;

use crate::clients::ClientState;
use crate::diag::diag;
use crate::error::{error, invalid_state, job_name};
use crate::lock;
use crate::rest::jobs::JobReference;
use crate::runtime::{DetachedTask, INHERITED_ACROSS_FORK, SharedRuntime};

/// Bounds one job's cancellation: credentials, requests and their retries together.
const CANCEL_TIMEOUT: Duration = Duration::from_secs(30);

/// The cancellation scope of one ADBC connection or statement.
#[derive(Debug)]
pub(crate) struct Cancellation {
    runtime: SharedRuntime,
    clients: Arc<ClientState>,
    scope: &'static str,
    /// Every operation still running on this object, in the order they began. A list because
    /// partition streams run concurrently on one connection; Cancel ends them all.
    active: Mutex<Vec<Weak<OperationInner>>>,
}

impl Cancellation {
    pub(crate) fn new(runtime: SharedRuntime, clients: Arc<ClientState>, scope: &'static str) -> Arc<Self> {
        Arc::new(Self {
            runtime,
            clients,
            scope,
            active: Mutex::new(Vec::new()),
        })
    }

    /// Begins an operation that supersedes the ones already running on this object.
    ///
    /// adbc.h: executing a statement, preparing it, or asking for its schema "invalidates any
    /// prior result sets", so a statement runs one operation at a time.
    pub(crate) fn begin(self: &Arc<Self>) -> Operation {
        self.start(true)
    }

    /// Begins an operation that runs alongside every other operation on this object.
    ///
    /// adbc.h lets partitions be "fetched in parallel" from one connection, so a later call must
    /// not cut a partition stream short. Cancel still ends them.
    pub(crate) fn begin_concurrent(self: &Arc<Self>) -> Operation {
        self.start(false)
    }

    /// Runs a superseding operation to completion, finishing it on success or a returned error.
    /// Work that returns a result stream must use [`Self::begin`] and give the stream ownership
    /// of the operation instead.
    pub(crate) fn run<T>(self: &Arc<Self>, work: impl FnOnce(&Operation) -> Result<T>) -> Result<T> {
        let operation = self.begin();
        let result = work(&operation);
        operation.finish();
        result
    }

    fn start(self: &Arc<Self>, supersedes: bool) -> Operation {
        let inner = Arc::new(OperationInner {
            owner: self.clone(),
            supersedable: supersedes,
            cancelled: CancelFlag::default(),
            finished: AtomicBool::new(false),
            job: Mutex::new(None),
        });
        // Dropped after the lock: a concurrent drop can leave an upgraded entry as the last
        // reference, and `OperationInner::drop` takes the same lock.
        let mut previous = Vec::new();
        {
            let mut active = lock(&self.active);
            active.retain(|operation| {
                let Some(operation) = operation.upgrade() else {
                    return false;
                };
                let retain = !supersedes || !operation.supersedable;
                previous.push(operation);
                retain
            });
            active.push(Arc::downgrade(&inner));
        }
        for previous in previous {
            if supersedes && previous.supersedable {
                previous.cancelled.set();
                self.cancel_in_background(previous.take_job());
            }
        }
        Operation(Some(inner))
    }

    /// Asks BigQuery to cancel `job`, if there is one, with no caller to report a failure to.
    fn cancel_in_background(self: &Arc<Self>, job: Option<JobReference>) {
        let Some(job) = job else { return };
        let cancellation = self.clone();
        let task: DetachedTask = Box::pin(async move {
            if let Err(failure) = cancellation.cancel_job(&job).await {
                // Service error messages may contain SQL or other user data, so only the status.
                diag!(
                    Warn,
                    "failed to cancel the BigQuery job {} of a {} operation (status {:?}); it may \
                     keep running and billing",
                    job_name(&job),
                    cancellation.scope,
                    failure.status
                );
            }
        });
        self.runtime.spawn(task);
    }

    async fn cancel_job(&self, job: &JobReference) -> Result<()> {
        let cancel = async {
            self.clients
                .rest_client(&self.runtime)?
                .cancel_job(job, self.scope)
                .await
        };
        tokio::time::timeout(CANCEL_TIMEOUT, cancel).await.unwrap_or_else(|_| {
            Err(error(
                format!(
                    "BigQuery job cancellation deadline exceeded after {} s for job {}; the job may \
                     still be running and billing, so stop it with `bq cancel`",
                    CANCEL_TIMEOUT.as_secs(),
                    job_name(job),
                ),
                Status::Timeout,
            ))
        })
    }

    fn try_cancel(self: &Arc<Self>) -> Result<()> {
        let mut operations = lock(&self.active).iter().filter_map(Weak::upgrade).collect::<Vec<_>>();
        // Drop rejected references outside the lock: OperationInner::drop also takes it.
        operations.retain(|operation| !operation.finished.load(Ordering::Acquire));
        if operations.is_empty() {
            return Err(invalid_state(format!(
                "no active BigQuery {} operation to cancel",
                self.scope
            )));
        }
        // Every operation stops before the first request, which can take as long as its deadline.
        for operation in &operations {
            operation.cancelled.set();
        }
        let mut result = Ok(());
        for operation in operations {
            let job = operation.take_job();
            // A thread of a Tokio host must not block on a request, so there it is sent in the
            // background and its outcome goes unreported.
            if tokio::runtime::Handle::try_current().is_ok() {
                self.cancel_in_background(job);
            } else if let Some(job) = job
                && let Err(mut failure) = self.runtime.block_on(self.cancel_job(&job))
            {
                operation.restore_job(job);
                // adbc.h requires UNKNOWN when cancellation could not be delivered.
                failure.status = Status::Unknown;
                result = result.and(Err(failure));
            }
        }
        result
    }
}

pub(crate) struct OperationCancelHandle(pub(crate) Arc<Cancellation>);

impl CancelHandle for OperationCancelHandle {
    fn try_cancel(&self) -> Result<()> {
        self.0.try_cancel()
    }
}

/// A call in progress. A cancel ends its waits and stops the job it registered.
///
/// Every await the driver makes for a call goes through its operation, so that a cancel ends it
/// whether it waits on the network, on a backoff or on a driver-wide permit.
#[derive(Clone)]
pub(crate) struct Operation(Option<Arc<OperationInner>>);

/// Work that no cancel reaches: what must run to its end once begun, and requests that a cancel
/// itself causes.
pub(crate) static UNCANCELLABLE: Operation = Operation(None);

impl Operation {
    pub(crate) fn is_cancellable(&self) -> bool {
        self.0.is_some()
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        self.flag().is_set()
    }

    /// The signal alone, for work that needs nothing else of the operation.
    pub(crate) fn flag(&self) -> &CancelFlag {
        static NEVER_SET: CancelFlag = CancelFlag {
            set: AtomicBool::new(false),
            notify: Notify::const_new(),
        };
        self.0.as_ref().map_or(&NEVER_SET, |inner| &inner.cancelled)
    }

    pub(crate) fn check(&self) -> Result<()> {
        match &self.0 {
            Some(inner) if inner.cancelled.is_set() => Err(inner.cancelled_error()),
            _ => Ok(()),
        }
    }

    /// Returns once the operation is cancelled, with the error that says so.
    pub(crate) async fn cancelled(&self) -> Error {
        let Some(inner) = &self.0 else {
            return std::future::pending().await;
        };
        inner.cancelled.wait().await;
        inner.cancelled_error()
    }

    pub(crate) async fn wait<F: Future>(&self, future: F) -> Result<F::Output> {
        self.check()?;
        tokio::select! {
            biased;
            cancelled = self.cancelled() => Err(cancelled),
            result = future => Ok(result),
        }
    }

    pub(crate) async fn sleep(&self, delay: Duration) -> Result<()> {
        self.wait(tokio::time::sleep(delay)).await
    }

    /// Awaits `submission`, which registers the job it starts. A cancel ends only this wait: the
    /// submission finishes in the background, where registering the job cancels it.
    pub(crate) async fn submit<T: 'static>(
        &self,
        mut submission: Pin<Box<dyn Future<Output = Result<T>> + Send>>,
    ) -> Result<T> {
        tokio::select! {
            biased;
            cancelled = self.cancelled() => {
                let rest: DetachedTask = Box::pin(async move {
                    let _ = submission.await;
                });
                tokio::spawn(rest);
                Err(cancelled)
            }
            answer = &mut submission => answer,
        }
    }

    /// Registers the job BigQuery runs for this operation, replacing the one before it. A
    /// `finished` job needs no cancel. A job registered once the operation was cancelled is
    /// cancelled at once, and the cancellation returned.
    pub(crate) fn register_job(&self, reference: &JobReference, finished: bool) -> Result<()> {
        let Some(inner) = &self.0 else {
            return Ok(());
        };
        *lock(&inner.job) = (!finished).then(|| reference.clone());
        // A cancel sets its flag before it takes the job, so either it finds this one or this sees
        // the flag.
        if inner.cancelled.is_set() {
            inner.owner.cancel_in_background(inner.take_job());
            return Err(inner.cancelled_error());
        }
        Ok(())
    }

    /// Ends the operation. A call that returned, even with an error or the end of its stream, does
    /// not prove that its job finished, so a job still registered is cancelled.
    pub(crate) fn finish(&self) {
        if let Some(inner) = &self.0 {
            inner.finish();
        }
    }

    /// Whether this process is a `fork` child that inherited the operation.
    fn orphaned(&self) -> bool {
        self.0.as_ref().is_some_and(|inner| inner.owner.runtime.orphaned())
    }
}

#[derive(Debug)]
struct OperationInner {
    // `Cancellation::active` holds only weak pointers, so this forms no cycle. It lets a submission
    // that outlives its statement or connection cancel the job it started.
    owner: Arc<Cancellation>,
    /// Whether a later operation on the same object supersedes this one.
    supersedable: bool,
    cancelled: CancelFlag,
    finished: AtomicBool,
    /// The job a cancel has to stop.
    job: Mutex<Option<JobReference>>,
}

impl OperationInner {
    /// Claims the job to cancel, so that only one caller sends the request.
    fn take_job(&self) -> Option<JobReference> {
        lock(&self.job).take()
    }

    /// Puts back a job whose cancel failed, so that another cancel sends it again instead of finding
    /// nothing to do and reporting success. The operation's end sends it too if it is yet to come.
    /// Often it has come already, since the cancel released the thread that was executing: then
    /// nothing is sent again, and the failure returned is all the caller learns.
    fn restore_job(&self, job: JobReference) {
        lock(&self.job).get_or_insert(job);
    }

    fn cancelled_error(&self) -> Error {
        error(
            format!("BigQuery {} operation was cancelled", self.owner.scope),
            Status::Cancelled,
        )
    }

    fn finish(&self) {
        if self.finished.swap(true, Ordering::AcqRel) {
            return;
        }
        self.cancelled.set();
        self.owner.cancel_in_background(self.take_job());
        lock(&self.owner.active).retain(|active| active.strong_count() > 0 && !std::ptr::eq(active.as_ptr(), self));
    }
}

impl Drop for OperationInner {
    fn drop(&mut self) {
        self.finish();
    }
}

/// A one-way cancellation signal that can be awaited.
#[derive(Debug, Default)]
pub(crate) struct CancelFlag {
    set: AtomicBool,
    notify: Notify,
}

impl CancelFlag {
    pub(crate) fn set(&self) {
        self.set.store(true, Ordering::Release);
        self.notify.notify_waiters();
    }

    pub(crate) fn is_set(&self) -> bool {
        self.set.load(Ordering::Acquire)
    }

    /// Returns once the flag is set.
    pub(crate) async fn wait(&self) {
        // `notify_waiters` reaches every future created before it, even before first poll.
        // Create the future before checking the flag so a concurrent `set` cannot be lost.
        let notified = self.notify.notified();
        if !self.is_set() {
            notified.await;
        }
    }
}

pub(crate) fn operation_reader(
    inner: Box<dyn RecordBatchReader + Send>,
    operation: Operation,
) -> Box<dyn RecordBatchReader + Send + 'static> {
    tracked_operation_reader(inner, operation, true)
}

pub(crate) fn buffered_operation_reader(
    inner: Box<dyn RecordBatchReader + Send>,
    operation: Operation,
) -> Box<dyn RecordBatchReader + Send + 'static> {
    // ADBC lets cancellation leave an already-produced stream readable, so this reader keeps
    // yielding but holds the operation until it is consumed or dropped. Readers that can do more
    // remote work must use `operation_reader`.
    tracked_operation_reader(inner, operation, false)
}

fn tracked_operation_reader(
    inner: Box<dyn RecordBatchReader + Send>,
    operation: Operation,
    return_cancellation: bool,
) -> Box<dyn RecordBatchReader + Send + 'static> {
    let schema = inner.schema();
    Box::new(OperationReader {
        inner: Some(inner),
        operation,
        schema,
        return_cancellation,
    })
}

struct OperationReader {
    inner: Option<Box<dyn RecordBatchReader + Send>>,
    operation: Operation,
    schema: SchemaRef,
    return_cancellation: bool,
}

impl OperationReader {
    fn finish(&mut self) {
        self.operation.finish();
        // A terminal wrapper remains usable for schema queries, but must not retain queued
        // results or unread parameter buffers until the caller releases the stream itself.
        self.inner = None;
    }

    /// Ends a cancellation-returning reader when its operation was cancelled, yielding the item
    /// that reports the cancellation.
    fn cancellation_item(&mut self) -> Option<std::result::Result<RecordBatch, ArrowError>> {
        if !self.return_cancellation {
            return None;
        }
        let source = self.operation.check().err()?;
        self.finish();
        Some(Err(ArrowError::ExternalError(Box::new(source))))
    }
}

impl Iterator for OperationReader {
    type Item = std::result::Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.inner.as_ref()?;
        // Every reader handed out passes here. In a `fork` child, nothing can feed or close a
        // buffered reader's channel, and any other wait on the runtime would panic.
        if self.operation.orphaned() {
            let failure = invalid_state(INHERITED_ACROSS_FORK);
            return Some(Err(ArrowError::ExternalError(Box::new(failure))));
        }
        if let Some(cancelled) = self.cancellation_item() {
            return Some(cancelled);
        }

        let batch = self.inner.as_mut()?.next();
        if let Some(cancelled) = self.cancellation_item() {
            return Some(cancelled);
        }
        if !matches!(batch, Some(Ok(_))) {
            self.finish();
        }
        batch
    }
}

impl RecordBatchReader for OperationReader {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

impl Drop for OperationReader {
    fn drop(&mut self) {
        if self.inner.is_some() {
            self.operation.finish();
        }
    }
}

#[cfg(test)]
mod tests;
