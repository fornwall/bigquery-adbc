//! Where a query publishes its execution progress for the statement to report.

use std::sync::atomic::{AtomicU64, Ordering};

/// Where a statement publishes `adbc.statement.exec.progress` and `.max_progress`, in bytes
/// processed.
///
/// A separate cell because adbc.h requires option getters to be thread-safe while another call
/// holds the statement: the export layer reads its own `Arc` clone without waiting for the
/// execute. A maximum of 0 means unknown, as in adbc.h: BigQuery may report processed bytes before
/// the total.
///
/// An execute that runs one job per bound parameter row reports the sum over those jobs.
#[derive(Default)]
pub(crate) struct ExecutionProgress {
    current: AtomicU64,
    maximum: AtomicU64,
    /// What the execute's earlier jobs processed, which the running job's reports add to.
    earlier: AtomicU64,
}

impl ExecutionProgress {
    pub(crate) fn current(&self) -> f64 {
        self.current.load(Ordering::Acquire) as f64
    }

    pub(crate) fn maximum(&self) -> f64 {
        self.maximum.load(Ordering::Acquire) as f64
    }

    /// Starts a new execute.
    pub(crate) fn reset(&self) {
        for bytes in [&self.earlier, &self.maximum, &self.current] {
            bytes.store(0, Ordering::Release);
        }
    }

    /// Starts one job of the execute: what its earlier jobs processed stays counted, and the
    /// maximum is unknown until this one completes.
    pub(crate) fn begin_job(&self) {
        self.maximum.store(0, Ordering::Release);
        self.earlier
            .store(self.current.load(Ordering::Acquire), Ordering::Release);
    }

    /// Discards what the running job reported, before its query is reissued.
    pub(crate) fn restart_job(&self) {
        self.maximum.store(0, Ordering::Release);
        self.current
            .store(self.earlier.load(Ordering::Acquire), Ordering::Release);
    }

    /// Raises current to what the running job has processed so far, if a response reported it.
    pub(crate) fn publish_current(&self, processed: Option<i64>) {
        if let Some(total) = self.total(processed) {
            self.current.fetch_max(total, Ordering::AcqRel);
        }
    }

    /// Sets current and maximum to a terminal response's total; without one, the maximum stays
    /// unknown.
    pub(crate) fn complete(&self, processed: Option<i64>) {
        if let Some(total) = self.total(processed) {
            self.current.store(total, Ordering::Release);
            self.maximum.store(total, Ordering::Release);
        }
    }

    /// The execute's total, given what its running job `processed`; `None` for a negative count.
    fn total(&self, processed: Option<i64>) -> Option<u64> {
        let processed = u64::try_from(processed?).ok()?;
        Some(self.earlier.load(Ordering::Acquire).saturating_add(processed))
    }
}

#[cfg(test)]
mod tests {
    use super::ExecutionProgress;

    /// A reissued job's discarded attempt is not counted, but the jobs before it still are.
    #[test]
    fn a_reissue_discards_only_the_running_job() {
        let progress = ExecutionProgress::default();
        progress.begin_job();
        progress.complete(Some(100));
        progress.begin_job();
        assert_eq!((progress.current(), progress.maximum()), (100.0, 0.0));
        progress.publish_current(Some(30));
        assert_eq!(progress.current(), 130.0);
        progress.restart_job();
        assert_eq!((progress.current(), progress.maximum()), (100.0, 0.0));
        progress.complete(Some(20));
        assert_eq!((progress.current(), progress.maximum()), (120.0, 120.0));
        progress.reset();
        assert_eq!((progress.current(), progress.maximum()), (0.0, 0.0));
    }
}
