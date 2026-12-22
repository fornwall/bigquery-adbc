//! ADBC manual-commit transactions over BigQuery sessions: the state a connection shares with its
//! statements, and the `BEGIN`, `COMMIT` and `ROLLBACK` statements that move it.

use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use adbc_core::constants::ADBC_CONNECTION_OPTION_AUTOCOMMIT;
use adbc_core::error::{Result, Status};
use tokio::sync::oneshot;

use crate::cancellation::{Operation, UNCANCELLABLE};
use crate::clients::DatasetKey;
use crate::diag::diag;
use crate::error::{driver_defect, error, invalid_state, job_verdict, with_remedy};
use crate::query::{
    self, ExecutionContext, QueryDefaults, QueryScope, StatementQueryContext, execute_driver_statement,
};
use crate::rest::retry::retryable_failure;

#[derive(Debug, Default)]
pub(crate) struct TransactionState {
    state: Mutex<State>,
}

#[derive(Debug, Default)]
pub(crate) enum State {
    #[default]
    Autocommit,
    /// Manual mode with no transaction, and the session to begin the next one in, if any.
    Idle(Option<Arc<str>>),
    Active {
        session_id: Arc<str>,
        /// A query may have ended the transaction, but its outcome could not be checked.
        uncertain: bool,
    },
    /// A [`Transition`] is under way, and every other transaction call is refused.
    Changing,
    /// The connection was released in manual mode, which ended its transaction; the statements
    /// that outlive it may not run anything.
    Released,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FinishAction {
    Commit,
    Rollback,
    EnableAutocommit,
}

/// The session a transaction call concerns, if any, and the change of state it is to complete.
pub(crate) type Step<'a> = (Option<Arc<str>>, Option<Transition<'a>>);

/// A change of state in progress, while the caller runs the fallible remote work and then names
/// the state to [enter](Self::enter).
///
/// Dropping the transition instead restores the state it replaced: after a refused commit, or
/// when a contained panic unwinds through the caller.
#[derive(Debug)]
pub(crate) struct Transition<'a> {
    owner: &'a TransactionState,
    on_drop: Option<State>,
}

impl<'a> Transition<'a> {
    fn new(owner: &'a TransactionState, state: &mut State) -> Self {
        Self {
            owner,
            on_drop: Some(std::mem::replace(state, State::Changing)),
        }
    }

    /// Fails if the connection was released while the transaction was starting, the only change
    /// possible meanwhile.
    pub(crate) fn enter(mut self, next: State) -> Result<()> {
        self.on_drop = None;
        let mut state = self.owner.state();
        if matches!(*state, State::Released) {
            return Err(connection_released());
        }
        *state = next;
        Ok(())
    }
}

impl Drop for Transition<'_> {
    fn drop(&mut self) {
        if let Some(restore) = self.on_drop.take() {
            let mut state = self.owner.state();
            if matches!(*state, State::Changing) {
                *state = restore;
            }
        }
    }
}

impl TransactionState {
    fn state(&self) -> MutexGuard<'_, State> {
        // The enum remains valid if a holder panics, so a poisoned guard can be recovered.
        crate::lock(&self.state)
    }

    /// The state, unless it is changing or the connection is released.
    fn settled(&self) -> Result<MutexGuard<'_, State>> {
        let state = self.state();
        match *state {
            State::Changing => Err(invalid_state(
                "the BigQuery transaction state is being changed by another operation on this \
                 connection; retry once it has finished",
            )),
            State::Released => Err(connection_released()),
            _ => Ok(state),
        }
    }

    /// Whether autocommit is enabled; an error once the connection is released.
    pub(crate) fn is_autocommit(&self) -> Result<bool> {
        match *self.state() {
            State::Autocommit => Ok(true),
            State::Released => Err(connection_released()),
            _ => Ok(false),
        }
    }

    /// Rejects `subject` in manual-transaction mode: every caller runs outside the transaction's
    /// BigQuery session, so a later commit or rollback would appear to cover work that was
    /// already committed.
    pub(crate) fn require_autocommit(&self, subject: &str) -> Result<()> {
        if self.is_autocommit()? {
            return Ok(());
        }
        Err(invalid_state(format!(
            "the BigQuery {subject} cannot participate in manual transactions while {ADBC_CONNECTION_OPTION_AUTOCOMMIT} is disabled; re-enable autocommit or use a separate connection",
        )))
    }

    pub(crate) fn session_id(&self) -> Result<Option<Arc<str>>> {
        match &*self.settled()? {
            State::Active { uncertain: true, .. } => Err(uncertain_transaction()),
            State::Active { session_id, .. } => Ok(Some(session_id.clone())),
            State::Idle(session_id) => Ok(session_id.clone()),
            _ => Ok(None),
        }
    }

    pub(crate) fn disable_autocommit(&self) -> Result<()> {
        let mut state = self.settled()?;
        if matches!(*state, State::Autocommit) {
            *state = State::Idle(None);
        }
        Ok(())
    }

    /// The session of the next query. With a transition, no transaction is open: the caller begins
    /// one, in the idle session if there is one.
    pub(crate) fn begin_query(&self) -> Result<Step<'_>> {
        let mut state = self.settled()?;
        match &mut *state {
            State::Active { uncertain: true, .. } => Err(uncertain_transaction()),
            State::Active { session_id, .. } => Ok((Some(session_id.clone()), None)),
            // Whether the session survives an interrupted start is unknown, so it is not restored.
            State::Idle(session_id) => Ok((session_id.take(), Some(Transition::new(self, &mut state)))),
            _ => Ok((None, None)),
        }
    }

    /// Blocks further SQL until an explicit transaction boundary resolves the uncertainty.
    pub(crate) fn mark_uncertain(&self, session_id: &str) {
        if let State::Active {
            session_id: active,
            uncertain,
        } = &mut *self.state()
            && **active == *session_id
        {
            *uncertain = true;
        }
    }

    /// Settles the state after a `COMMIT` or `ROLLBACK` statement in the caller's SQL ended the
    /// transaction active in `session_id`: the session stays, and the next statement begins a new
    /// transaction in it.
    pub(crate) fn ended_by_statement(&self, session_id: &str) {
        let mut state = self.state();
        if let State::Active { session_id: active, .. } = &*state
            && **active == *session_id
        {
            *state = State::Idle(Some(active.clone()));
        }
    }

    /// Forgets the idle `session_id` after BigQuery reported it ended, and says whether it did.
    ///
    /// Only an idle session is forgotten: it holds no transaction, so the next statement simply
    /// begins in a new session. A transaction active in it ended with it, and is left for the next
    /// commit or rollback to report. Once a statement has started replacing the session (see
    /// [`start`]), the state no longer names it and nothing changes.
    pub(crate) fn forget_ended_session(&self, session_id: &str) -> bool {
        let mut state = self.state();
        let forgotten = matches!(&*state, State::Idle(Some(idle)) if **idle == *session_id);
        if forgotten {
            *state = State::Idle(None);
        }
        forgotten
    }

    /// The session of the transaction to finish, with a transition; or else the idle session that
    /// enabling autocommit leaves to end.
    pub(crate) fn begin_finish(&self, action: FinishAction) -> Result<Step<'_>> {
        let mut state = self.settled()?;
        match &mut *state {
            State::Active { session_id, .. } => Ok((Some(session_id.clone()), Some(Transition::new(self, &mut state)))),
            State::Idle(session_id) if action == FinishAction::EnableAutocommit => {
                let session_id = session_id.take();
                *state = State::Autocommit;
                Ok((session_id, None))
            }
            State::Autocommit if action != FinishAction::EnableAutocommit => Err(invalid_state(format!(
                "cannot {} while BigQuery autocommit is enabled; set {ADBC_CONNECTION_OPTION_AUTOCOMMIT} \
                 to false before the first statement of a transaction",
                if action == FinishAction::Commit {
                    "commit"
                } else {
                    "roll back"
                }
            ))),
            _ => Ok((None, None)),
        }
    }

    /// Commits or rolls back the open transaction, or commits it to enable autocommit.
    pub(crate) fn finish(&self, context: &ExecutionContext, action: FinishAction) -> Result<()> {
        let (session_id, finish) = self.begin_finish(action)?;
        let Some(session_id) = session_id else {
            return Ok(());
        };
        let Some(finish) = finish else {
            abort(context, &session_id);
            return Ok(());
        };
        let committing = action != FinishAction::Rollback;
        let sql = if committing {
            "COMMIT TRANSACTION"
        } else {
            "ROLLBACK TRANSACTION"
        };
        let outcome = run_to_verdict(context, &session_id, sql);
        // A definitive commit refusal leaves the transaction open for retry or rollback: dropping
        // `finish` restores it.
        if let Err(source) = &outcome
            && committing
            && !transaction_lost(source)
            && !outcome_unknown(source)
        {
            return outcome;
        }
        let next = if action == FinishAction::EnableAutocommit {
            finish.enter(State::Autocommit)?;
            "autocommit is now enabled"
        } else if outcome.is_ok() {
            return finish.enter(State::Idle(Some(session_id)));
        } else {
            finish.enter(State::Idle(None))?;
            "the next statement starts a new transaction"
        };
        let ended = abort(context, &session_id);
        outcome.map_err(|mut failure| {
            let what = if transaction_lost(&failure) {
                // It ended outside the driver's view: its session expired, or a script ended it and
                // then failed or could not be inspected.
                failure.status = Status::InvalidState;
                "the BigQuery transaction had already ended: its session expired, which rolled it \
                 back, or a script ran COMMIT or ROLLBACK; earlier work may already have committed"
            } else if committing {
                "BigQuery did not say whether the transaction was committed, so check the data \
                 before retrying; ending the session discards its changes unless the commit took \
                 effect"
            } else {
                "ending the session discards the transaction's changes"
            };
            with_remedy(failure, &format!("{what}. {ended} and {next}"))
        })
    }

    /// Takes the server-side session a released connection owns, and whether a transaction is
    /// still open in it.
    ///
    /// A connection released in manual mode leaves its state [`State::Released`], so a statement
    /// that outlives it refuses to run rather than silently autocommitting work meant for a
    /// transaction. A statement outliving an autocommit connection keeps working. One still
    /// starting a transaction owns the session it opens or reuses, so it finds the state released
    /// when it completes and ends that session itself.
    pub(crate) fn release(&self) -> Option<(Arc<str>, bool)> {
        let mut state = self.state();
        if matches!(*state, State::Autocommit) {
            return None;
        }
        match std::mem::replace(&mut *state, State::Released) {
            State::Idle(session_id) => session_id.map(|session_id| (session_id, false)),
            State::Active { session_id, .. } => Some((session_id, true)),
            _ => None,
        }
    }
}

/// Ends the BigQuery session a released connection owned, best effort.
///
/// An abandoned session keeps its open transaction's locks until BigQuery times it out, which can
/// block DML on the tables it touched.
pub(crate) fn end_released_session(context: &ExecutionContext, session_id: &Arc<str>, open_transaction: bool) {
    if open_transaction {
        // Aborting the session leaves its transaction for the service to roll back on its own
        // schedule.
        let _ = run_to_verdict(context, session_id, "ROLLBACK TRANSACTION");
    }
    abort(context, session_id);
}

/// `value` as a GoogleSQL single-quoted string literal, with backslash escapes.
///
/// Standard SQL's doubled quote would lex as two adjacent literals in GoogleSQL. The only caller
/// passes BigQuery session IDs, but the escaping does not rely on that.
fn googlesql_string_literal(value: &str) -> String {
    let mut literal = String::with_capacity(value.len() + 2);
    literal.push('\'');
    for character in value.chars() {
        match character {
            '\'' | '\\' => {
                literal.push('\\');
                literal.push(character);
            }
            '\n' => literal.push_str("\\n"),
            '\r' => literal.push_str("\\r"),
            _ => literal.push(character),
        }
    }
    literal.push('\'');
    literal
}

/// Where to create a transaction session when no `bigquery.location` is configured: the default
/// dataset's location, best effort.
///
/// Every query in a session runs in its location, and BigQuery creates a session whose creating
/// query names no table in the US, where a query on data elsewhere fails with `Access Denied`.
/// Unqualified names resolve in the default dataset, so its location is the likeliest home of the
/// transaction's data. Without one, or when it cannot be read, BigQuery's default applies.
fn dataset_location(context: &ExecutionContext, dataset: &DatasetKey) -> Option<Arc<str>> {
    context
        .runtime
        .block_on(
            context
                .state
                .find_dataset_location(&context.runtime, &UNCANCELLABLE, dataset),
        )
        .map_err(|failure| failure.into_error(""))
        .inspect_err(|failure| {
            diag!(
                Debug,
                "creating the BigQuery transaction session where BigQuery chooses: the default \
                 dataset's location is unknown (status {:?})",
                failure.status
            );
        })
        .ok()
}

/// How long a caller waits for a `BEGIN`, `COMMIT` or `ROLLBACK`, retries included. Except for a
/// `BEGIN` that creates its session, they run outside caller cancellation, so this also bounds how
/// long a cancel waits for one.
const CONTROL_TIMEOUT: Duration = Duration::from_secs(60);

/// Whether a failed `BEGIN`, `COMMIT` or `ROLLBACK` may still have taken effect.
///
/// Only proof rules that out ([`job_verdict`]), never a status: a statement recovered after a
/// lost answer can fail on a request about something else, such as a job lookup or a listing. A
/// job's own transient failure ([`retryable_failure`]) is no refusal either.
fn outcome_unknown(failure: &adbc_core::error::Error) -> bool {
    job_verdict(failure).is_none() || retryable_failure(failure.status)
}

/// The failure of a caller that stopped waiting for control statement `sql` after `timeout`.
fn control_timeout(sql: &str, timeout: Duration) -> adbc_core::error::Error {
    error(
        format!("BigQuery did not finish {sql} within {} s", timeout.as_secs()),
        Status::Timeout,
    )
}

/// Whether BigQuery answered that its session has no transaction, which proves it whatever the
/// driver believed. The message is the only signal: the reason is the generic `invalidQuery`.
pub(crate) fn no_active_transaction(failure: &adbc_core::error::Error) -> bool {
    failure.message.contains("No active transaction found")
}

/// Whether a query failed because its session has ended. The message is the only signal: BigQuery
/// refuses a query in an ended session with the generic `resourcesExceeded`, and stops a script
/// running when its session ends with `invalidQuery`.
pub(crate) fn session_expired(failure: &adbc_core::error::Error) -> bool {
    failure.message.contains("has expired and is no longer available")
}

/// Whether BigQuery answered a `COMMIT` or `ROLLBACK` with the transaction already gone, or with
/// its session ended.
fn transaction_lost(failure: &adbc_core::error::Error) -> bool {
    no_active_transaction(failure) || session_expired(failure)
}

fn connection_released() -> adbc_core::error::Error {
    invalid_state(
        "the BigQuery connection this statement belongs to was released with autocommit \
         disabled, which ended its transaction; create the statement on an open connection",
    )
}

fn uncertain_transaction() -> adbc_core::error::Error {
    invalid_state(
        "the BigQuery transaction state is unknown after a query; use the ADBC commit or rollback \
         call before executing more SQL; earlier work may already have committed",
    )
}

/// Resolves the session for one query of a statement, including a later bound parameter row; the
/// first query of a manual-commit transaction begins it. `context.session_id` is not read.
pub(crate) fn execution_session(context: StatementQueryContext<'_>) -> Result<Option<Arc<str>>> {
    // Describing a query must not open a transaction.
    if context.options.dry_run {
        return context.transaction.session_id();
    }
    let (session_id, starting) = context.transaction.begin_query()?;
    let Some(starting) = starting else {
        return Ok(session_id);
    };
    let (session_id, begun) = start(context, session_id);
    let next = match &session_id {
        Some(session_id) if begun.is_ok() => State::Active {
            session_id: session_id.clone(),
            uncertain: false,
        },
        _ => State::Idle(session_id.clone()),
    };
    if let Err(released) = starting.enter(next) {
        // Nothing else ends the session now. Its transaction has run nothing, so there is nothing
        // to roll back first.
        if let Some(session_id) = &session_id {
            abort(context.execution, session_id);
        }
        return Err(released);
    }
    begun.map(|()| session_id)
}

/// Begins a transaction in the session the previous one ended in, or in a new session (see
/// [`begin_in_new_session`]). Returns the session the driver then holds, which a failure can leave
/// for the next statement.
///
/// In a previous session, `BEGIN TRANSACTION` runs to a verdict like a commit (see
/// [`run_to_verdict`]): once sent it can land, and a session with a transaction the driver does
/// not know about would fail the next `BEGIN`. A previous session BigQuery has since ended (after
/// 24 idle hours, or through `BQ.ABORT_SESSION`) took its temporary tables and variables with it,
/// so the transaction begins in a new session. One BigQuery refused to begin in keeps them; only
/// when the outcome is unknown is it ended, and the error says so.
fn start(context: StatementQueryContext<'_>, previous: Option<Arc<str>>) -> (Option<Arc<str>>, Result<()>) {
    let execution = context.execution;
    if let Some(session_id) = previous {
        match run_to_verdict(execution, &session_id, "BEGIN TRANSACTION") {
            Err(source) if session_expired(&source) => diag!(
                Warn,
                "the BigQuery session ended with its temporary tables; beginning the transaction \
                 in a new session"
            ),
            Err(source) if outcome_unknown(&source) => {
                let ended = abort(execution, &session_id);
                let remedy = format!(
                    "whether the transaction began is unknown, so the driver gave up the session, \
                     with its temporary tables and variables. {ended} and the next statement opens \
                     a new one"
                );
                return (None, Err(with_remedy(source, &remedy)));
            }
            settled => return (Some(session_id), settled),
        }
    }
    let defaults = execution.statement_defaults(context.options);
    match begin_in_new_session(execution, defaults, context.operation, CONTROL_TIMEOUT) {
        Ok(session_id) => (Some(session_id), Ok(())),
        Err(source) => (None, Err(source)),
    }
}

/// Begins the transaction in a new session, with one job that creates the session, and returns
/// the session for the caller, or ends it if the caller stops waiting first. The session's
/// location falls back to that of the dataset `defaults` name.
///
/// Cancelling the request could drop the only response that names the session, so the job runs
/// to completion on the blocking pool, and cancellation or `timeout` ends only the caller's wait.
/// Whichever side holds the session ID once the caller stops waiting ends the session, and with
/// it the transaction. A `BEGIN` that fails, or whose outcome is unknown, returns no session to
/// keep or end: BigQuery expires the session it may have created, which holds at most an empty
/// transaction and so no locks.
///
/// A failure keeps its own status, unlike one in an existing session (see [`run_to_verdict`]): no
/// caller acts on whether this `BEGIN` took effect, and a failure before it is sent, such as a
/// missing project, names what to fix.
fn begin_in_new_session(
    execution: &ExecutionContext,
    defaults: QueryDefaults<'_>,
    operation: &Operation,
    timeout: Duration,
) -> Result<Arc<str>> {
    operation.check()?;
    let context = execution.clone();
    let default_dataset = defaults
        .catalog
        .zip(defaults.db_schema)
        .map(|(project_id, dataset_id)| (project_id.clone(), Arc::from(dataset_id)));
    let (created, mut receiver) = oneshot::channel();
    execution.runtime.spawn_detached_blocking(Box::new(move || {
        let location = context
            .location
            .clone()
            .or_else(|| dataset_location(&context, &default_dataset?));
        let session = query::begin_in_new_session(
            &context.runtime,
            &context.state,
            context.billing_project_id.as_ref(),
            location.as_deref(),
        );
        if let Err(Ok(session_id)) = created.send(session) {
            abort(&context, &session_id);
        }
    }));
    // The timer is created inside the runtime, which it needs.
    let waited = execution
        .runtime
        .block_on(async { tokio::time::timeout(timeout, operation.wait(&mut receiver)).await });
    let stopped = match waited {
        Ok(Ok(Ok(outcome))) => return outcome,
        Ok(Ok(Err(_))) => {
            return Err(driver_defect(format_args!(
                "beginning a BigQuery transaction in a new session ended without a result"
            )));
        }
        Ok(Err(cancelled)) => cancelled,
        Err(_) => control_timeout("BEGIN TRANSACTION", timeout),
    };
    // A session sent before `close` is the caller's to end; a later one fails to send and the
    // creating task ends it.
    receiver.close();
    if let Ok(Ok(session_id)) = receiver.try_recv() {
        abort(execution, &session_id);
    }
    Err(stopped)
}

/// Runs `BEGIN`, `COMMIT` or `ROLLBACK TRANSACTION` in `session_id` until BigQuery answers, for at
/// most [`CONTROL_TIMEOUT`].
///
/// Not cancellable: a request already sent can still land, and a commit reported as cancelled
/// after it landed would leave the transaction active in the driver while BigQuery autocommits
/// every later statement in the session. [`outcome_unknown`] says when a failure leaves the
/// outcome open.
fn run_to_verdict(context: &ExecutionContext, session_id: &Arc<str>, sql: &str) -> Result<()> {
    run_within(context, CONTROL_TIMEOUT, session_id, sql)
}

/// Runs `sql` in `session_id` on the blocking pool, waiting for at most `timeout`.
fn run_within(execution: &ExecutionContext, timeout: Duration, session_id: &Arc<str>, sql: &str) -> Result<()> {
    let context = execution.clone();
    let session_id = session_id.clone();
    let statement = sql.to_owned();
    let (finished, receiver) = oneshot::channel();
    execution.runtime.spawn_detached_blocking(Box::new(move || {
        let outcome = execute_driver_statement(
            &context.runtime,
            &context.state,
            QueryScope {
                billing_project_id: context.billing_project_id.as_ref(),
                defaults: context.defaults(),
                location: context.location.as_deref(),
                session_id: Some(&session_id),
            },
            &UNCANCELLABLE,
            &statement,
            0,
        );
        // The caller stopped waiting at the deadline and reports the outcome as unknown.
        let _ = finished.send(outcome);
    }));
    // The timer is created inside the runtime, which it needs.
    match execution
        .runtime
        .block_on(async { tokio::time::timeout(timeout, receiver).await })
    {
        // Callers branch on the status, and one from a job lookup says nothing of `sql`.
        Ok(Ok(outcome)) => outcome.map_err(|mut failure| {
            if outcome_unknown(&failure) && !retryable_failure(failure.status) {
                failure.status = Status::IO;
            }
            failure
        }),
        Ok(Err(_)) => Err(driver_defect(format_args!("BigQuery {sql} ended without a result"))),
        Err(_) => Err(control_timeout(sql, timeout)),
    }
}

/// Ends the session, waiting at most
/// [`Timing::session_end`](crate::rest::retry::Timing::session_end). Best-effort: a failure is only
/// written as a diagnostic. Returns the sentence that an error about the session closes on, up to
/// what the connection does next.
fn abort(context: &ExecutionContext, session_id: &Arc<str>) -> &'static str {
    let sql = format!("CALL BQ.ABORT_SESSION({})", googlesql_string_literal(session_id));
    let failure = match run_within(context, context.state.timing.session_end, session_id, &sql) {
        Err(failure) if !session_expired(&failure) => failure,
        _ => return "The session was ended",
    };
    // Service error messages may contain SQL or other user data, so only the status.
    diag!(
        Warn,
        "could not confirm that a BigQuery session ended (status {:?}); BigQuery ends it when it \
         expires",
        failure.status
    );
    if outcome_unknown(&failure) {
        // The job may yet end it, once the session finishes what it is running.
        "The driver could not confirm that the session ended; if it did not, BigQuery ends it when \
         it expires, and any open transaction keeps its locks until then,"
    } else {
        "The driver could not end the session, which BigQuery ends when it expires, so any open \
         transaction keeps its locks until then,"
    }
}

#[cfg(test)]
pub(crate) mod tests;
