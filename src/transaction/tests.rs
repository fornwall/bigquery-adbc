use std::sync::Arc;
use std::time::Duration;

use adbc_core::CancelHandle as _;
use adbc_core::error::Status;
use serde_json::json;
use tokio::sync::oneshot;

use super::{
    FinishAction, State, TransactionState, Transition, begin_in_new_session, end_released_session, outcome_unknown,
    run_within,
};
use crate::cancellation::OperationCancelHandle;
use crate::error::{JobVerdict, error, with_job_verdict};
use crate::query::ExecutionContext;
use crate::test_support::cancellation::operation_at;
use crate::test_support::errors::assert_failure;
use crate::test_support::http::{CapturedRequest, capture_statements_responding, completed_job};

/// A status proves nothing about a control statement: a commit may have landed behind any failure
/// without a verdict, including ones from a job lookup or a listing. A verdict settles it, unless
/// the job's own failure was transient.
#[test]
fn only_a_verdict_settles_a_control_statement() {
    for status in [
        Status::IO,
        Status::Timeout,
        Status::InvalidData,
        Status::Internal,
        Status::AlreadyExists,
        Status::NotFound,
        Status::Unauthorized,
        Status::Unauthenticated,
        Status::InvalidArguments,
        Status::Unknown,
    ] {
        assert!(outcome_unknown(&error("failed", status)), "{status:?}");
        let verdict = with_job_verdict(error("failed", status), JobVerdict::Failed);
        assert_eq!(
            outcome_unknown(&verdict),
            matches!(status, Status::IO | Status::Timeout),
            "{status:?}"
        );
    }
}

#[test]
fn manual_transactions_move_between_idle_and_active() {
    let state = TransactionState::default();
    assert!(state.is_autocommit().unwrap());
    assert!(matches!(state.begin_query().unwrap(), (None, None)));

    state.disable_autocommit().unwrap();
    assert!(!state.is_autocommit().unwrap());
    let (previous, start) = starting(&state);
    assert!(previous.is_none());
    start.enter(State::Idle(None)).unwrap();
    assert!(!state.is_autocommit().unwrap());
    assert!(state.session_id().unwrap().is_none());

    open_in(&state, "session");
    assert_eq!(state.session_id().unwrap().as_deref(), Some("session"));
    // A refused commit leaves the transaction open.
    drop(finishing(&state, FinishAction::Commit));
    assert!(is_open_in(&state, "session"));

    finish_keeping_session(&state, FinishAction::Commit);
    assert!(!state.is_autocommit().unwrap());
    assert_eq!(state.session_id().unwrap().as_deref(), Some("session"));
    assert!(matches!(
        state.begin_finish(FinishAction::Rollback).unwrap(),
        (None, None)
    ));
    let (previous, start) = starting(&state);
    assert_eq!(previous.as_deref(), Some("session"));

    // Whether the session survived an interrupted start is unknown, so it is not used again.
    drop(start);
    assert!(starting(&state).0.is_none());
}

#[test]
fn uncertain_transactions_require_an_explicit_boundary() {
    let state = active_state();
    state.mark_uncertain("another-session", None);
    assert!(state.begin_query().is_ok());
    state.mark_uncertain("session", None);
    state.disable_autocommit().unwrap();
    assert!(!state.is_autocommit().unwrap());
    for action in [FinishAction::Commit, FinishAction::EnableAutocommit] {
        assert_eq!(state.begin_query().unwrap_err().status, Status::InvalidState);
        assert_eq!(state.session_id().unwrap_err().status, Status::InvalidState);
        drop(finishing(&state, action));
    }

    finish_keeping_session(&state, FinishAction::Commit);
    assert_eq!(starting(&state).0.as_deref(), Some("session"));
}

#[test]
fn enabling_autocommit_hands_back_the_idle_session() {
    let state = TransactionState::default();
    let enable = || state.begin_finish(FinishAction::EnableAutocommit).unwrap();
    assert!(matches!(enable(), (None, None)));
    state.disable_autocommit().unwrap();
    assert!(matches!(enable(), (None, None)));
    assert!(state.is_autocommit().unwrap());

    state.disable_autocommit().unwrap();
    open_in(&state, "session");
    finish_keeping_session(&state, FinishAction::Commit);
    let (session_id, finish) = enable();
    assert!(session_id.as_deref() == Some("session") && finish.is_none());
    assert!(state.is_autocommit().unwrap());

    for action in [FinishAction::Commit, FinishAction::Rollback] {
        assert_eq!(state.begin_finish(action).unwrap_err().status, Status::InvalidState);
    }
}

#[test]
fn a_change_of_state_refuses_competing_operations() {
    let assert_busy = |state: &TransactionState| {
        for error in [
            state.begin_query().unwrap_err(),
            state.session_id().unwrap_err(),
            state.disable_autocommit().unwrap_err(),
            state.begin_finish(FinishAction::Commit).unwrap_err(),
            state.begin_finish(FinishAction::EnableAutocommit).unwrap_err(),
        ] {
            assert_failure(&error, Status::InvalidState, &["is being changed by another operation"]);
        }
    };
    let state = active_state();
    let finish = finishing(&state, FinishAction::Commit);
    assert_busy(&state);
    finish.enter(State::Idle(None)).unwrap();
    let _start = starting(&state);
    assert_busy(&state);
}

/// Releasing a connection hands back the session to end, once, and leaves nothing behind that a
/// later call could reuse. A statement outliving it must not fall back to autocommit.
#[test]
fn release_hands_out_the_session_once() {
    let assert_released = |state: &TransactionState| {
        assert!(state.release().is_none(), "the session is handed out once");
        for failure in [
            state.is_autocommit().unwrap_err(),
            state.session_id().unwrap_err(),
            state.begin_query().unwrap_err(),
        ] {
            assert_failure(&failure, Status::InvalidState, &["was released"]);
        }
    };
    let state = active_state();
    assert!(is_open_in(&state, "session"));
    assert!(matches!(state.release(), Some(State::Active { session_id, changes: 1, .. }) if *session_id == *"session"));
    assert_released(&state);

    let state = active_state();
    finish_keeping_session(&state, FinishAction::Commit);
    assert!(matches!(state.release(), Some(State::Idle(Some(session_id))) if *session_id == *"session"));
    assert_released(&state);

    // The statement starting a transaction ends the session itself when it finds the state released.
    let state = TransactionState::default();
    state.disable_autocommit().unwrap();
    let (_, start) = starting(&state);
    assert!(state.release().is_none());
    assert_eq!(start.enter(State::Idle(None)).unwrap_err().status, Status::InvalidState);
    assert_released(&state);

    // Autocommit work does not depend on the connection, so it outlives the release.
    let autocommit = TransactionState::default();
    assert!(autocommit.release().is_none());
    assert!(autocommit.is_autocommit().unwrap());
}

/// Only the idle session named is forgotten. An active transaction ended with its session and is
/// left for the next commit or rollback to report, and a session already replaced stays replaced.
#[test]
fn only_the_named_idle_session_is_forgotten() {
    let state = active_state();
    assert!(!state.forget_ended_session("session"));
    assert!(is_open_in(&state, "session"));

    finish_keeping_session(&state, FinishAction::Commit);
    assert!(!state.forget_ended_session("another-session"));
    assert!(state.forget_ended_session("session"));
    assert!(state.session_id().unwrap().is_none());
    assert!(!state.is_autocommit().unwrap());
    assert!(!state.forget_ended_session("session"));
}

/// A caller that stops waiting at the deadline for the `BEGIN` creating its session reports
/// `TIMEOUT`, and the session BigQuery names afterwards is ended, since no caller holds it.
#[test]
fn a_begin_past_its_deadline_ends_its_session() {
    let (release, released) = std::sync::mpsc::channel::<()>();
    let (endpoint, requests) = capture_statements_responding(2, move |request| {
        Some(if request.body["configuration"]["query"]["createSession"] == true {
            released.recv().unwrap();
            completed_job("session-job", json!({"sessionInfo": {"sessionId": "mock-session"}}))
        } else {
            completed_job("job", json!({}))
        })
    });
    let context = ExecutionContext::for_test(&endpoint);
    let (_cancellation, operation) = operation_at(&context.runtime, &endpoint);

    let failure = begin_in_new_session(&context, &operation, Duration::from_millis(200)).unwrap_err();
    assert_failure(&failure, Status::Timeout, &["did not finish BEGIN TRANSACTION"]);
    release.send(()).unwrap();

    let requests = requests.served(2);
    assert_eq!(
        requests.iter().map(CapturedRequest::sql).collect::<Vec<_>>(),
        ["BEGIN TRANSACTION", "CALL BQ.ABORT_SESSION(\"mock-session\")"]
    );
    assert_eq!(
        *requests[1].connection_properties(),
        json!([{"key": "session_id", "value": "mock-session"}])
    );
}

/// A cancel can leave queries on their way to BigQuery, which would commit each by itself if it reached
/// the session after the transaction ended. So nothing ends the transaction before all were answered.
#[test]
fn a_transaction_outlasts_a_cancelled_submission() {
    type End = fn(&TransactionState, &ExecutionContext);
    let ends: [(&str, End); 3] = [
        ("COMMIT TRANSACTION", |state, context| {
            state.finish(context, FinishAction::Commit).unwrap();
        }),
        ("ROLLBACK TRANSACTION", |state, context| {
            state.finish(context, FinishAction::Rollback).unwrap();
        }),
        ("ROLLBACK TRANSACTION", |state, context| {
            end_released_session(context, state.release().unwrap());
        }),
    ];
    for (sql, end) in ends {
        let (arriving, arrived) = std::sync::mpsc::channel();
        let (endpoint, _requests) = capture_statements_responding(2, move |request| {
            arriving.send(request.sql().to_owned()).unwrap();
            Some(completed_job("job", json!({})))
        });
        let context = ExecutionContext::for_test(&endpoint);
        let (cancellation, operation) = operation_at(&context.runtime, &endpoint);
        OperationCancelHandle(cancellation).try_cancel().unwrap();
        let state = active_state();
        assert!(is_open_in(&state, "session"));
        let [first, second] = [(); 2].map(|()| {
            let (answer, answered) = oneshot::channel::<()>();
            let submission = operation.submit(Box::pin(async { Ok(answered.await) }));
            let cancelled = context.runtime.block_on(submission).unwrap_err();
            assert_eq!(cancelled.status, Status::Cancelled);
            state.mark_uncertain("session", operation.take_submission());
            answer
        });
        // As for a query that finished, but may have ended the transaction.
        state.mark_uncertain("session", None);

        std::thread::scope(|scope| {
            scope.spawn(|| end(&state, &context));
            for answer in [second, first] {
                let early = arrived.recv_timeout(Duration::from_millis(100));
                assert!(early.is_err(), "{early:?} overtook a query");
                answer.send(()).unwrap();
            }
            assert_eq!(arrived.recv().unwrap(), sql);
        });
    }
}

/// A caller that was told of the timeout checks the data, so no `COMMIT` may follow then.
#[test]
fn a_submission_without_an_answer_ends_the_commit() {
    let (endpoint, requests) = capture_statements_responding(1, |_| Some(completed_job("job", json!({}))));
    let context = ExecutionContext::for_test(&endpoint);
    let (_answer, answered) = oneshot::channel::<()>();
    let submission = context.runtime.spawn(async { drop(answered.await) });
    let owners = Arc::strong_count(&context.runtime);

    let (limit, session) = (Duration::from_millis(50), Arc::from("session"));
    let failure = run_within(&context, limit, &session, "COMMIT TRANSACTION", true, vec![submission]).unwrap_err();
    assert_failure(&failure, Status::Timeout, &["did not finish COMMIT TRANSACTION"]);
    // The abandoned work owns the runtime until it ends.
    let ended = (0..10_000).any(|_| {
        std::thread::sleep(Duration::from_millis(1));
        Arc::strong_count(&context.runtime) == owners
    });
    assert!(ended && requests.stop().is_empty());
}

fn starting(state: &TransactionState) -> (Option<Arc<str>>, Transition<'_>) {
    let (previous, start) = state.begin_query().unwrap();
    (previous, start.expect("no transaction is open"))
}

fn finishing(state: &TransactionState, action: FinishAction) -> Transition<'_> {
    let (_, finish) = state.begin_finish(action).unwrap();
    finish.expect("a transaction is open")
}

/// Opens the next transaction of `state`, in manual mode, in `session_id`.
pub(crate) fn open_in(state: &TransactionState, session_id: &str) {
    let next = State::Active {
        session_id: Arc::from(session_id),
        uncertain: false,
        submissions: Vec::new(),
        changes: 0,
    };
    starting(state).1.enter(next).unwrap();
}

pub(crate) fn is_open_in(state: &TransactionState, session_id: &str) -> bool {
    matches!(state.begin_query().unwrap(), (Some(open), None) if *open == *session_id)
}

/// Finishes the open transaction as a successful commit or rollback does.
pub(crate) fn finish_keeping_session(state: &TransactionState, action: FinishAction) {
    let (session_id, finish) = state.begin_finish(action).unwrap();
    finish.unwrap().enter(State::Idle(session_id)).unwrap();
}

fn active_state() -> TransactionState {
    let state = TransactionState::default();
    state.disable_autocommit().unwrap();
    open_in(&state, "session");
    state
}
