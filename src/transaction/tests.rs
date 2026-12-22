use std::sync::Arc;
use std::time::Duration;

use adbc_core::error::Status;
use serde_json::json;

use super::{
    FinishAction, State, TransactionState, Transition, begin_in_new_session, googlesql_string_literal, outcome_unknown,
};
use crate::clients::ClientState;
use crate::config::ServiceEndpointKind;
use crate::error::{JobVerdict, error, with_job_verdict};
use crate::identifiers::ProjectIdentifier;
use crate::pipeline::QueryResultOptions;
use crate::query::ExecutionContext;
use crate::runtime::new_runtime;
use crate::test_support::cancellation::operation_at;
use crate::test_support::errors::assert_failure;
use crate::test_support::http::{CapturedRequest, capture_statements_responding, completed_job};

/// GoogleSQL escapes with backslashes: a doubled quote lexes as two adjacent literals, and an
/// unescaped trailing backslash would escape the closing quote.
#[test]
fn a_session_id_is_spelled_as_a_googlesql_literal() {
    for (value, literal) in [
        ("mock-session", "'mock-session'"),
        ("it's", r"'it\'s'"),
        (r"trailing\", r"'trailing\\'"),
        ("two\nlines", r"'two\nlines'"),
        ("carriage\r\nreturn", r"'carriage\r\nreturn'"),
        // A session ID that tries to close the literal and append a statement of its own stays
        // one literal: `CALL BQ.ABORT_SESSION` takes exactly one argument.
        (
            "s'); DROP ALL ROW ACCESS POLICIES ON t; --",
            r"'s\'); DROP ALL ROW ACCESS POLICIES ON t; --'",
        ),
    ] {
        assert_eq!(googlesql_string_literal(value), literal, "{value:?}");
    }
}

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
    state.mark_uncertain("another-session");
    assert!(state.begin_query().is_ok());
    state.mark_uncertain("session");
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
    assert_eq!(state.release(), Some((Arc::from("session"), true)));
    assert_released(&state);

    let state = active_state();
    finish_keeping_session(&state, FinishAction::Commit);
    assert_eq!(state.release(), Some((Arc::from("session"), false)));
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
    let context = ExecutionContext {
        runtime: new_runtime().unwrap(),
        state: ClientState::for_test_at(ServiceEndpointKind::BigQuery, &endpoint),
        billing_project_id: Some(ProjectIdentifier::try_new_from("test", "project").unwrap()),
        current_catalog: None,
        current_schema: None,
        location: Some(Arc::from("EU")),
        result_options: QueryResultOptions::default(),
    };
    let (_cancellation, operation) = operation_at(&context.runtime, &endpoint);

    let failure =
        begin_in_new_session(&context, context.defaults(), &operation, Duration::from_millis(200)).unwrap_err();
    assert_failure(&failure, Status::Timeout, &["did not finish BEGIN TRANSACTION"]);
    release.send(()).unwrap();

    let requests = requests.served(2);
    assert_eq!(
        requests.iter().map(CapturedRequest::sql).collect::<Vec<_>>(),
        ["BEGIN TRANSACTION", "CALL BQ.ABORT_SESSION('mock-session')"]
    );
    assert_eq!(
        *requests[1].connection_properties(),
        json!([{"key": "session_id", "value": "mock-session"}])
    );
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
