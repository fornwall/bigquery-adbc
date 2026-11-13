//! ADBC manual-commit transactions over BigQuery sessions: the state a connection shares with its
//! statements, and the `BEGIN`, `COMMIT` and `ROLLBACK` statements that move it.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use adbc_core::constants::ADBC_CONNECTION_OPTION_AUTOCOMMIT;
use adbc_core::error::{Result, Status};
use tokio::sync::oneshot;

use crate::cancellation::Operation;
use crate::clients::DatasetKey;
use crate::diag::diag;
use crate::error::{driver_defect, error, has_job_verdict, invalid_state};
use crate::query::{
    ExecutionContext, QueryContext, QueryDefaults, begin_in_new_session, execute_driver_statement,
};
use crate::rest::retry::retryable_failure;

#[derive(Debug, Default)]
pub(crate) struct TransactionState {
    state: Mutex<State>,
}

#[derive(Debug, Default)]
enum State {
    #[default]
    Autocommit,
    ManualIdle {
        session_id: Option<Arc<str>>,
    },
    ManualStarting,
    ManualActive {
        session_id: Arc<str>,
        /// Whether a statement besides the one that began the transaction has been handed it.
        /// Until then, that statement's first query is the only one that can run in the
        /// transaction: every other query that is not a dry run takes it from `begin_query`.
        joined: bool,
        /// A query may have ended the transaction, but its outcome could not be checked.
        uncertain: bool,
    },
    ManualFinishing,
    /// The connection was released in manual-commit mode, which ended its transaction; the
    /// statements that outlive it may not run anything.
    Released,
}

#[derive(Debug)]
pub(crate) enum QueryTransaction<'a> {
    Autocommit,
    Active(Arc<str>),
    Start(Option<Arc<str>>, QueryStart<'a>),
}

#[derive(Debug)]
pub(crate) enum FinishTransaction<'a> {
    Idle,
    Active(Arc<str>, Finish<'a>),
}

#[derive(Debug)]
pub(crate) enum EnableAutocommit<'a> {
    /// Autocommit is enabled, leaving the caller the idle session to end, if any.
    Idle(Option<Arc<str>>),
    Active(Arc<str>, Finish<'a>),
}

/// An in-progress two-phase transition.
///
/// The `begin_*` methods leave the state on an in-progress marker while the caller runs the
/// fallible remote work. Completing consumes the transition; dropping it uncompleted (only when a
/// contained panic unwinds through the caller) restores the settled state it carries, so the
/// state never stays stuck on a marker that every later transaction call would refuse.
#[derive(Debug)]
struct Transition<'a> {
    owner: &'a TransactionState,
    on_drop: Option<State>,
}

impl<'a> Transition<'a> {
    fn new(owner: &'a TransactionState, on_drop: State) -> Self {
        Self {
            owner,
            on_drop: Some(on_drop),
        }
    }

    /// Replaces the in-progress marker with `next`, unless the connection was released meanwhile,
    /// the only change a marker allows.
    fn complete(mut self, next: State) -> Result<()> {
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
        let Some(restore) = self.on_drop.take() else {
            return;
        };
        let mut state = self.owner.state();
        if matches!(*state, State::ManualStarting | State::ManualFinishing) {
            *state = restore;
        }
    }
}

/// The starting-a-transaction half of [`TransactionState::begin_query`].
#[derive(Debug)]
pub(crate) struct QueryStart<'a>(Transition<'a>);

impl QueryStart<'_> {
    pub(crate) fn started(self, session_id: Arc<str>) -> Result<()> {
        self.0.complete(State::ManualActive {
            session_id,
            joined: false,
            uncertain: false,
        })
    }

    /// Stays in manual mode with no transaction, keeping `session_id` for the next statement.
    pub(crate) fn failed(self, session_id: Option<Arc<str>>) -> Result<()> {
        self.0.complete(State::ManualIdle { session_id })
    }
}

/// The ending half of [`TransactionState::begin_finish`] and
/// [`TransactionState::begin_enable_autocommit`].
#[derive(Debug)]
pub(crate) struct Finish<'a>(Transition<'a>);

impl Finish<'_> {
    /// Stays in manual mode, keeping `session_id` for the next transaction.
    pub(crate) fn succeeded(self, session_id: Arc<str>) -> Result<()> {
        self.0.complete(State::ManualIdle {
            session_id: Some(session_id),
        })
    }

    /// Restores the prior state after BigQuery refused to commit.
    pub(crate) fn failed(mut self) -> Result<()> {
        let previous = self
            .0
            .on_drop
            .take()
            .expect("an unfinished transition has a prior state");
        self.0.complete(previous)
    }

    /// Stays in manual mode without a session, for a caller that ends the session itself.
    pub(crate) fn abandoned(self) -> Result<()> {
        self.0.complete(State::ManualIdle { session_id: None })
    }

    /// Enters autocommit, for a caller that ends the session itself.
    pub(crate) fn autocommit(self) -> Result<()> {
        self.0.complete(State::Autocommit)
    }
}

impl TransactionState {
    fn state(&self) -> MutexGuard<'_, State> {
        // The enum remains valid if a holder panics, so a poisoned guard can be recovered.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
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
    #[inline(never)]
    pub(crate) fn require_autocommit(&self, subject: &str) -> Result<()> {
        if self.is_autocommit()? {
            return Ok(());
        }
        Err(invalid_state(format!(
            "the BigQuery {subject} cannot participate in manual transactions while {ADBC_CONNECTION_OPTION_AUTOCOMMIT} is disabled; re-enable autocommit or use a separate connection",
        )))
    }

    pub(crate) fn session_id(&self) -> Result<Option<Arc<str>>> {
        match &*self.state() {
            State::ManualActive {
                uncertain: true, ..
            } => Err(uncertain_transaction()),
            State::Autocommit | State::ManualIdle { session_id: None } => Ok(None),
            State::ManualIdle {
                session_id: Some(session_id),
            }
            | State::ManualActive { session_id, .. } => Ok(Some(session_id.clone())),
            State::ManualStarting | State::ManualFinishing => Err(transition_in_progress()),
            State::Released => Err(connection_released()),
        }
    }

    pub(crate) fn disable_autocommit(&self) -> Result<()> {
        let mut state = self.state();
        match &*state {
            State::Autocommit => {
                *state = State::ManualIdle { session_id: None };
                Ok(())
            }
            State::ManualIdle { .. } | State::ManualActive { .. } => Ok(()),
            State::ManualStarting | State::ManualFinishing => Err(transition_in_progress()),
            State::Released => Err(connection_released()),
        }
    }

    pub(crate) fn begin_query(&self) -> Result<QueryTransaction<'_>> {
        let mut state = self.state();
        match &mut *state {
            State::Autocommit => Ok(QueryTransaction::Autocommit),
            State::ManualActive {
                uncertain: true, ..
            } => Err(uncertain_transaction()),
            State::ManualActive {
                session_id, joined, ..
            } => {
                *joined = true;
                Ok(QueryTransaction::Active(session_id.clone()))
            }
            State::ManualIdle { session_id } => {
                let session_id = session_id.clone();
                *state = State::ManualStarting;
                drop(state);
                // The drop restoration matches `QueryStart::failed`: whether the session survived
                // the interrupted start is unknown, so it is not reused.
                let transition = Transition::new(self, State::ManualIdle { session_id: None });
                Ok(QueryTransaction::Start(session_id, QueryStart(transition)))
            }
            State::ManualStarting | State::ManualFinishing => Err(transition_in_progress()),
            State::Released => Err(connection_released()),
        }
    }

    /// Blocks further SQL until an explicit transaction boundary resolves the uncertainty.
    pub(crate) fn mark_uncertain(&self, session_id: &str) {
        if let State::ManualActive {
            session_id: active,
            uncertain,
            ..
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
        if let State::ManualActive {
            session_id: active, ..
        } = &*state
            && **active == *session_id
        {
            *state = State::ManualIdle {
                session_id: Some(active.clone()),
            };
        }
    }

    /// Forgets the idle `session_id` after BigQuery reported it ended, and says whether it did.
    ///
    /// Only an idle session is forgotten: it holds no transaction, so the next statement simply
    /// begins in a new session. A transaction active in it ended with it, and is left for the next
    /// commit or rollback to report. Once a statement has started replacing the session (see
    /// `TransactionContext::start`), the state no longer names it and nothing changes.
    pub(crate) fn forget_ended_session(&self, session_id: &str) -> bool {
        let mut state = self.state();
        let State::ManualIdle {
            session_id: Some(idle),
        } = &*state
        else {
            return false;
        };
        if **idle != *session_id {
            return false;
        }
        *state = State::ManualIdle { session_id: None };
        true
    }

    /// Moves the transaction active in `ended` back to starting, after BigQuery refused the first
    /// query of the statement that began it because the session had ended. `None` once another
    /// statement has been handed the transaction, which then ended with whatever it ran.
    fn begin_replacing(&self, ended: &str) -> Option<QueryStart<'_>> {
        let mut state = self.state();
        let State::ManualActive {
            session_id,
            joined: false,
            ..
        } = &*state
        else {
            return None;
        };
        if **session_id != *ended {
            return None;
        }
        *state = State::ManualStarting;
        drop(state);
        let transition = Transition::new(self, State::ManualIdle { session_id: None });
        Some(QueryStart(transition))
    }

    pub(crate) fn begin_finish(&self, operation: &str) -> Result<FinishTransaction<'_>> {
        let mut state = self.state();
        match &mut *state {
            State::Autocommit => Err(invalid_state(format!(
                "cannot {operation} while BigQuery autocommit is enabled; set \
                 {ADBC_CONNECTION_OPTION_AUTOCOMMIT} to false before the first statement of a \
                 transaction"
            ))),
            State::ManualIdle { .. } => Ok(FinishTransaction::Idle),
            State::ManualActive {
                session_id, joined, ..
            } => {
                let session_id = session_id.clone();
                *joined = true;
                let previous = std::mem::replace(&mut *state, State::ManualFinishing);
                drop(state);
                let finish = Finish(Transition::new(self, previous));
                Ok(FinishTransaction::Active(session_id, finish))
            }
            State::ManualStarting | State::ManualFinishing => Err(transition_in_progress()),
            State::Released => Err(connection_released()),
        }
    }

    /// Takes the server-side session a released connection owns.
    ///
    /// A connection released in manual-commit mode leaves its state [`State::Released`], so a
    /// statement that outlives it refuses to run rather than silently autocommitting work meant
    /// for a transaction. A statement outliving an autocommit connection keeps working.
    ///
    /// Returns `None` when there is nothing to clean up, or when a transition is in progress. A
    /// statement still starting a transaction owns the session it opens or reuses, so it finds
    /// the state released when it completes and ends that session itself. A commit, rollback or
    /// autocommit change in progress is a call on the connection being released, which ADBC
    /// forbids; BigQuery's session timeout is safer than tearing that session away.
    pub(crate) fn release(&self) -> Option<SessionRelease> {
        let mut state = self.state();
        let release = match &*state {
            State::Autocommit | State::ManualFinishing | State::Released => return None,
            State::ManualStarting => None,
            State::ManualIdle { session_id } => {
                session_id.clone().map(|session_id| SessionRelease {
                    session_id,
                    open_transaction: false,
                })
            }
            State::ManualActive { session_id, .. } => Some(SessionRelease {
                session_id: session_id.clone(),
                open_transaction: true,
            }),
        };
        *state = State::Released;
        release
    }

    pub(crate) fn begin_enable_autocommit(&self) -> Result<EnableAutocommit<'_>> {
        let mut state = self.state();
        match &mut *state {
            State::Autocommit => Ok(EnableAutocommit::Idle(None)),
            State::ManualIdle { session_id } => {
                let session_id = session_id.clone();
                *state = State::Autocommit;
                Ok(EnableAutocommit::Idle(session_id))
            }
            State::ManualActive {
                session_id, joined, ..
            } => {
                let session_id = session_id.clone();
                *joined = true;
                let previous = std::mem::replace(&mut *state, State::ManualFinishing);
                drop(state);
                let finish = Finish(Transition::new(self, previous));
                Ok(EnableAutocommit::Active(session_id, finish))
            }
            State::ManualStarting | State::ManualFinishing => Err(transition_in_progress()),
            State::Released => Err(connection_released()),
        }
    }
}

/// What became of a session the driver tried to end.
#[derive(Clone, Copy, Debug)]
pub(crate) enum SessionEnd {
    Ended,
    /// No answer said, and the job may yet end it once the session finishes what it is running.
    Unconfirmed,
    /// BigQuery refused, so the session lives on until it expires.
    Refused,
}

impl SessionEnd {
    /// The sentence a failure closes on, up to what the connection does next.
    pub(crate) fn describe(self) -> &'static str {
        match self {
            Self::Ended => "The session was ended",
            Self::Unconfirmed => {
                "The driver could not confirm that the session ended; if it did not, BigQuery ends \
                 it when it expires, and any open transaction keeps its locks until then,"
            }
            Self::Refused => {
                "The driver could not end the session, which BigQuery ends when it expires, so any \
                 open transaction keeps its locks until then,"
            }
        }
    }
}

/// What releasing a connection has left running on the service.
#[derive(Debug)]
pub(crate) struct SessionRelease {
    pub(crate) session_id: Arc<str>,
    /// Whether a transaction is still open in that session and has to be rolled back before the
    /// session is aborted.
    pub(crate) open_transaction: bool,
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
        .state
        .dataset_locations(&context.runtime)
        .and_then(|locations| {
            context
                .runtime
                .block_on(locations.get(None, dataset))
                .map_err(|failure| failure.into_error(""))
        })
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

/// How long a caller waits for its session to end. The job keeps running after that, but no caller
/// needs its answer, and it queues behind whatever the session is still running.
const ABORT_WAIT: Duration = Duration::from_secs(if cfg!(test) { 3 } else { 10 });

/// Whether a failed `BEGIN`, `COMMIT` or `ROLLBACK` may still have taken effect.
///
/// Only proof rules that out ([`has_job_verdict`]), never a status: a statement recovered after a
/// lost answer can fail on a request about something else, such as a job lookup or a listing. A
/// job's own transient failure ([`retryable_failure`]) is no refusal either.
pub(crate) fn outcome_unknown(failure: &adbc_core::error::Error) -> bool {
    !has_job_verdict(failure) || retryable_failure(failure.status)
}

/// The failure of a caller that stopped waiting for control statement `sql` after `timeout`.
fn control_timeout(sql: &str, timeout: Duration) -> adbc_core::error::Error {
    error(
        format!(
            "BigQuery did not finish {sql} within {} s",
            timeout.as_secs()
        ),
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
    failure
        .message
        .contains("has expired and is no longer available")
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

fn transition_in_progress() -> adbc_core::error::Error {
    invalid_state(
        "the BigQuery transaction state is being changed by another operation on this connection; \
         retry once it has finished",
    )
}

pub(crate) struct TransactionContext<'a> {
    context: &'a ExecutionContext,
    defaults: QueryDefaults<'a>,
}

impl<'a> TransactionContext<'a> {
    /// The transaction context an execution context describes, resolving names against
    /// `defaults` (the connection's, or the statement's shadowing copy).
    pub(crate) fn new(context: &'a ExecutionContext, defaults: QueryDefaults<'a>) -> Self {
        Self { context, defaults }
    }

    /// Resolves the session for each query, including later bound parameter rows.
    pub(crate) fn execution_session(
        &self,
        transaction: &TransactionState,
        operation: &Operation,
        dry_run: bool,
    ) -> Result<Option<Arc<str>>> {
        // Describing a query must not open a transaction.
        if dry_run {
            return transaction.session_id();
        }
        match transaction.begin_query()? {
            QueryTransaction::Autocommit => Ok(None),
            QueryTransaction::Active(session_id) => Ok(Some(session_id)),
            QueryTransaction::Start(previous_session_id, start) => {
                self.begin(start, operation, previous_session_id).map(Some)
            }
        }
    }

    /// Begins the transaction again in a new session after BigQuery refused the first query of
    /// the statement that began it, because its session `ended` in between (BigQuery ends a
    /// session asynchronously). The transaction then held only its `BEGIN`, which ended with the
    /// session, so the statement can run in the new one instead. `None` once another statement
    /// has been handed the transaction.
    pub(crate) fn begin_again(
        &self,
        transaction: &TransactionState,
        operation: &Operation,
        ended: &str,
    ) -> Result<Option<Arc<str>>> {
        let Some(start) = transaction.begin_replacing(ended) else {
            return Ok(None);
        };
        diag!(
            Warn,
            "the BigQuery session ended right after the transaction began in it; beginning the \
             transaction again in a new session"
        );
        self.begin(start, operation, None).map(Some)
    }

    /// Completes `start` with a transaction begun by [`Self::start`].
    fn begin(
        &self,
        start: QueryStart<'_>,
        operation: &Operation,
        previous: Option<Arc<str>>,
    ) -> Result<Arc<str>> {
        match self.start(operation, previous) {
            Ok(session_id) => {
                if let Err(source) = start.started(session_id.clone()) {
                    // The state did not take the session (the connection was released
                    // meanwhile), so nothing else ends it. Its transaction has run nothing, so
                    // there is nothing to roll back first.
                    self.abort(&session_id);
                    return Err(source);
                }
                Ok(session_id)
            }
            Err((source, kept)) => {
                if let Err(released) = start.failed(kept.clone()) {
                    if let Some(session_id) = kept {
                        self.abort(&session_id);
                    }
                    return Err(released);
                }
                Err(source)
            }
        }
    }

    /// Begins a transaction in the session the previous one ended in, or in a new session (see
    /// [`Self::begin_in_new_session`]). A failure returns the session to keep for the next
    /// statement, if any.
    ///
    /// In a previous session, `BEGIN TRANSACTION` runs to a verdict like a commit (see
    /// [`Self::run_to_verdict`]): once sent it can land, and a session with a transaction the
    /// driver does not know about would fail the next `BEGIN`. A previous session BigQuery has
    /// since ended (after 24 idle hours, or through `BQ.ABORT_SESSION`) took its temporary tables
    /// and variables with it, so the transaction begins in a new session. One BigQuery refused to
    /// begin in keeps them; only when the outcome is unknown is it ended, and the error says so.
    fn start(
        &self,
        operation: &Operation,
        previous: Option<Arc<str>>,
    ) -> std::result::Result<Arc<str>, (adbc_core::error::Error, Option<Arc<str>>)> {
        if let Some(session_id) = previous {
            match self.run_to_verdict(&session_id, "BEGIN TRANSACTION") {
                Ok(()) => return Ok(session_id),
                Err(source) if session_expired(&source) => diag!(
                    Warn,
                    "the BigQuery session ended with its temporary tables; beginning the \
                     transaction in a new session"
                ),
                Err(source) if !outcome_unknown(&source) => return Err((source, Some(session_id))),
                Err(mut source) => {
                    let end = self.abort(&session_id).describe();
                    source.message = format!(
                        "{}; whether the transaction began is unknown, so the driver gave up the \
                         session, with its temporary tables and variables. {end} and the next \
                         statement opens a new one",
                        source.message
                    );
                    return Err((source, None));
                }
            }
        }
        self.begin_in_new_session(operation, CONTROL_TIMEOUT)
            .map_err(|source| (source, None))
    }

    /// Begins the transaction in a new session, with one job that creates the session, and
    /// returns the session for the caller, or ends it if the caller stops waiting first.
    ///
    /// Cancelling the request could drop the only response that names the session, so the job
    /// runs to completion on the blocking pool, and cancellation or `timeout` ends only the
    /// caller's wait. Whichever side holds the session ID once the caller stops waiting ends the
    /// session, and with it the transaction. A `BEGIN` that fails, or whose outcome is unknown,
    /// returns no session to keep or end: BigQuery expires the session it may have created, which
    /// holds at most an empty transaction and so no locks.
    ///
    /// A failure keeps its own status, unlike one in an existing session (see
    /// [`Self::run_to_verdict`]): no caller acts on whether this `BEGIN` took effect, and a
    /// failure before it is sent, such as a missing project, names what to fix.
    fn begin_in_new_session(&self, operation: &Operation, timeout: Duration) -> Result<Arc<str>> {
        operation.check()?;
        let context = self.context.clone();
        let default_dataset = self
            .defaults
            .catalog
            .zip(self.defaults.db_schema)
            .map(|(project_id, dataset_id)| (project_id.clone(), Arc::from(dataset_id)));
        let (created, mut receiver) = oneshot::channel();
        self.context
            .runtime
            .spawn_detached_blocking(Box::new(move || {
                let location = context
                    .location
                    .clone()
                    .or_else(|| dataset_location(&context, &default_dataset?));
                let session = begin_in_new_session(
                    &context.runtime,
                    &context.state,
                    context.billing_project_id.as_ref(),
                    location.as_deref(),
                );
                if let Err(Ok(session_id)) = created.send(session) {
                    TransactionContext::new(&context, context.defaults()).abort(&session_id);
                }
            }));
        // The timer is created inside the runtime, which it needs.
        let waited = self
            .context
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
            self.abort(&session_id);
        }
        Err(stopped)
    }

    /// Runs `BEGIN`, `COMMIT` or `ROLLBACK TRANSACTION` in `session_id` until BigQuery answers,
    /// for at most [`CONTROL_TIMEOUT`].
    ///
    /// Not cancellable: a request already sent can still land, and a commit reported as cancelled
    /// after it landed would leave the transaction active in the driver while BigQuery autocommits
    /// every later statement in the session. [`outcome_unknown`] says when a failure leaves the
    /// outcome open.
    pub(crate) fn run_to_verdict(&self, session_id: &Arc<str>, sql: &str) -> Result<()> {
        self.run_within(CONTROL_TIMEOUT, session_id, sql)
    }

    /// Runs `sql` in `session_id` on the blocking pool, waiting for at most `timeout`.
    fn run_within(&self, timeout: Duration, session_id: &Arc<str>, sql: &str) -> Result<()> {
        let context = self.context.clone();
        let session_id = session_id.clone();
        let statement = sql.to_owned();
        let (finished, receiver) = oneshot::channel();
        self.context
            .runtime
            .spawn_detached_blocking(Box::new(move || {
                let outcome = execute_driver_statement(
                    &context.runtime,
                    &context.state,
                    context.billing_project_id.as_ref(),
                    QueryContext {
                        defaults: context.defaults(),
                        location: context.location.as_deref(),
                        session_id: Some(&session_id),
                        operation: None,
                    },
                    &statement,
                    0,
                );
                // The caller stopped waiting at the deadline and reports the outcome as unknown.
                let _ = finished.send(outcome);
            }));
        // The timer is created inside the runtime, which it needs.
        match self
            .context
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
            Ok(Err(_)) => Err(driver_defect(format_args!(
                "BigQuery {sql} ended without a result"
            ))),
            Err(_) => Err(control_timeout(sql, timeout)),
        }
    }

    /// Ends the session, waiting at most [`ABORT_WAIT`], and says what became of it. Best-effort:
    /// a failure is only written as a diagnostic, and a caller that reports on the session says so.
    pub(crate) fn abort(&self, session_id: &Arc<str>) -> SessionEnd {
        let sql = format!(
            "CALL BQ.ABORT_SESSION({})",
            googlesql_string_literal(session_id)
        );
        let failure = match self.run_within(ABORT_WAIT, session_id, &sql) {
            Err(failure) if !session_expired(&failure) => failure,
            _ => return SessionEnd::Ended,
        };
        // Service error messages may contain SQL or other user data, so only the status.
        diag!(
            Warn,
            "could not confirm that a BigQuery session ended (status {:?}); BigQuery ends it when \
             it expires",
            failure.status
        );
        if outcome_unknown(&failure) {
            SessionEnd::Unconfirmed
        } else {
            SessionEnd::Refused
        }
    }
}

#[cfg(test)]
mod tests;
