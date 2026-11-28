//! The connection's transaction calls: `adbc.connection.autocommit`, commit, rollback, and the
//! session a released connection still owns. [`crate::transaction`] holds the state they move.

use adbc_core::error::{Result, Status};

use super::BigQueryConnection;
use crate::query::ExecutionContext;
use crate::transaction::{
    FinishAction, FinishTransaction, SessionEnd, SessionRelease, TransactionContext,
    no_active_transaction, outcome_unknown, session_expired,
};

impl BigQueryConnection {
    pub(super) fn set_autocommit(&self, enabled: bool) -> Result<()> {
        if enabled {
            self.finish_transaction(FinishAction::EnableAutocommit)
        } else {
            self.transaction.disable_autocommit()
        }
    }

    pub(super) fn finish_transaction(&self, action: FinishAction) -> Result<()> {
        let context = self.transaction_context();
        let (session_id, finish) = match self.transaction.begin_finish(action)? {
            FinishTransaction::Active(session_id, finish) => (session_id, finish),
            FinishTransaction::Idle(session_id) => {
                if let Some(id) = session_id {
                    context.abort(&id);
                }
                return Ok(());
            }
        };
        let committing = action != FinishAction::Rollback;
        let sql = if committing {
            "COMMIT TRANSACTION"
        } else {
            "ROLLBACK TRANSACTION"
        };
        let outcome = context.run_to_verdict(&session_id, sql);
        // A definitive commit refusal leaves the transaction open for retry or rollback.
        if let Err(source) = &outcome
            && committing
            && commit_refused(source)
        {
            finish.failed()?;
            return outcome;
        }
        let next = if action == FinishAction::EnableAutocommit {
            finish.autocommit()?;
            "autocommit is now enabled"
        } else if outcome.is_ok() {
            return finish.succeeded(session_id);
        } else {
            finish.abandoned()?;
            "the next statement starts a new transaction"
        };
        let ended = context.abort(&session_id);
        outcome.map_err(|source| ended_session_error(source, committing, ended, next))
    }

    fn transaction_context(&self) -> TransactionContext<'_> {
        TransactionContext::new(&self.context, self.context.defaults())
    }

    /// Ends the BigQuery session a released connection still owns, best effort.
    ///
    /// An abandoned session keeps its open transaction's locks until BigQuery times it out,
    /// which can block DML on the tables it touched.
    fn release_session(context: &ExecutionContext, release: &SessionRelease) {
        let transaction = TransactionContext::new(context, context.defaults());
        if release.open_transaction {
            // Aborting the session leaves its transaction for the service to roll back on its
            // own schedule.
            let _ = transaction.run_to_verdict(&release.session_id, "ROLLBACK TRANSACTION");
        }
        transaction.abort(&release.session_id);
    }
}

impl Drop for BigQueryConnection {
    /// Releasing a connection ends the BigQuery session it opened.
    ///
    /// The cleanup runs queries, and `block_on` panics on a Tokio worker thread (Tokio hosts link
    /// the driver as an rlib). As in `Cancellation::try_cancel`, it runs inline on a host thread
    /// and on the driver's blocking pool otherwise, so drop never panics or blocks a worker.
    fn drop(&mut self) {
        // A `fork` child inherits the session but does not own it: the parent may still use it.
        if self.context.runtime.orphaned() {
            return;
        }
        let Some(release) = self.transaction.release() else {
            return;
        };
        if tokio::runtime::Handle::try_current().is_ok() {
            let context = self.context.clone();
            self.context
                .runtime
                .spawn_detached_blocking(Box::new(move || {
                    Self::release_session(&context, &release);
                }));
        } else {
            Self::release_session(&self.context, &release);
        }
    }
}

/// Whether BigQuery answered a `COMMIT` or `ROLLBACK` with the transaction already gone, or with
/// its session ended. Neither answer has a reason of its own, so the message is the only signal.
fn transaction_lost(failure: &adbc_core::error::Error) -> bool {
    no_active_transaction(failure) || session_expired(failure)
}

/// Whether BigQuery refused a `COMMIT`, which leaves its transaction open.
fn commit_refused(failure: &adbc_core::error::Error) -> bool {
    !transaction_lost(failure) && !outcome_unknown(failure)
}

/// Explains `failure` of a `COMMIT` (`committing`) or `ROLLBACK` after which the driver tried to
/// end the session, says what became of it (`ended`), and what the connection does `next`.
///
/// A lost transaction ended outside the driver's view: its session expired, which rolled it
/// back, or a script ended it and then failed or could not be inspected.
fn ended_session_error(
    mut failure: adbc_core::error::Error,
    committing: bool,
    ended: SessionEnd,
    next: &str,
) -> adbc_core::error::Error {
    let what = if transaction_lost(&failure) {
        failure.status = Status::InvalidState;
        "the BigQuery transaction had already ended: its session expired, which rolled it back, \
         or a script ran COMMIT or ROLLBACK; earlier work may already have committed"
    } else if committing {
        "BigQuery did not say whether the transaction was committed, so check the data before \
         retrying; ending the session discards its changes unless the commit took effect"
    } else {
        "ending the session discards the transaction's changes"
    };
    failure.message = format!(
        "{}; {what}. {} and {next}",
        failure.message,
        ended.describe()
    );
    failure
}
