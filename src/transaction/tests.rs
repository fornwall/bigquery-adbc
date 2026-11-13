use std::sync::Arc;
use std::time::Duration;

use adbc_core::error::Status;
use serde_json::json;

use super::{
    EnableAutocommit, Finish, FinishTransaction, QueryStart, QueryTransaction, TransactionContext,
    TransactionState, googlesql_string_literal, outcome_unknown,
};
use crate::clients::ClientState;
use crate::config::ServiceEndpointKind;
use crate::error::{error, with_job_verdict};
use crate::identifiers::ProjectIdentifier;
use crate::pipeline::QueryResultOptions;
use crate::query::ExecutionContext;
use crate::runtime::new_runtime;
use crate::test_support::cancellation::operation_at;
use crate::test_support::errors::{assert_failure, assert_message};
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
        let verdict = with_job_verdict(error("failed", status), "failed");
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

    state.disable_autocommit().unwrap();
    assert!(!state.is_autocommit().unwrap());
    let (previous, start) = start_query(&state);
    assert!(previous.is_none());

    start.started(Arc::from("shared-session")).unwrap();
    assert_eq!(
        state.session_id().unwrap().as_deref(),
        Some("shared-session")
    );

    let (session_id, finish) = finishing(&state);
    finish.succeeded(session_id).unwrap();
    assert!(!state.is_autocommit().unwrap());
    assert_eq!(
        state.session_id().unwrap().as_deref(),
        Some("shared-session")
    );
    assert!(matches!(
        state.begin_finish("roll back").unwrap(),
        FinishTransaction::Idle
    ));
    let (previous, _start) = start_query(&state);
    assert_eq!(previous.as_deref(), Some("shared-session"));
}

#[test]
fn failed_begin_remains_in_manual_mode_without_a_session() {
    let state = TransactionState::default();
    state.disable_autocommit().unwrap();
    let (previous, start) = start_query(&state);
    assert!(previous.is_none());
    start.failed(None).unwrap();

    assert!(!state.is_autocommit().unwrap());
    assert!(state.session_id().unwrap().is_none());
    let (previous, _start) = start_query(&state);
    assert!(previous.is_none());
}

#[test]
fn failed_finish_restores_the_active_transaction() {
    let state = active_state();
    let (_, finish) = finishing(&state);
    finish.failed().unwrap();

    assert!(!state.is_autocommit().unwrap());
    assert!(matches!(
        state.begin_query().unwrap(),
        QueryTransaction::Active(session_id) if session_id.as_ref() == "shared-session"
    ));
}

#[test]
fn uncertain_transactions_require_an_explicit_boundary() {
    let state = active_state();
    state.mark_uncertain("another-session");
    assert!(state.begin_query().is_ok());
    state.mark_uncertain("shared-session");
    state.disable_autocommit().unwrap();
    assert!(!state.is_autocommit().unwrap());
    assert_eq!(
        state.begin_query().unwrap_err().status,
        Status::InvalidState
    );
    assert_eq!(state.session_id().unwrap_err().status, Status::InvalidState);

    let (_, finish) = finishing(&state);
    finish.failed().unwrap();
    assert!(state.begin_query().is_err());
    let EnableAutocommit::Active(_, finish) = state.begin_enable_autocommit().unwrap() else {
        panic!("expected an active transaction");
    };
    drop(finish);
    assert!(state.begin_query().is_err());

    let (session, finish) = finishing(&state);
    finish.succeeded(session).unwrap();
    let (previous, _) = start_query(&state);
    assert_eq!(previous.as_deref(), Some("shared-session"));
}

#[test]
fn an_abandoned_transaction_stays_manual_without_a_session() {
    let state = active_state();
    let (_, finish) = finishing(&state);
    finish.abandoned().unwrap();

    assert!(!state.is_autocommit().unwrap());
    assert!(state.session_id().unwrap().is_none());
    let (previous, _start) = start_query(&state);
    assert!(previous.is_none());
}

#[test]
fn enabling_autocommit_distinguishes_idle_and_active_transactions() {
    let idle = TransactionState::default();
    assert!(matches!(
        idle.begin_enable_autocommit().unwrap(),
        EnableAutocommit::Idle(None)
    ));
    idle.disable_autocommit().unwrap();
    assert!(matches!(
        idle.begin_enable_autocommit().unwrap(),
        EnableAutocommit::Idle(None)
    ));
    assert!(idle.is_autocommit().unwrap());

    let retained = active_state();
    let (session_id, finish) = finishing(&retained);
    finish.succeeded(session_id).unwrap();
    assert!(matches!(
        retained.begin_enable_autocommit().unwrap(),
        EnableAutocommit::Idle(Some(session_id))
            if session_id.as_ref() == "shared-session"
    ));
    assert!(retained.is_autocommit().unwrap());

    let active = active_state();
    let EnableAutocommit::Active(_, finish) = active.begin_enable_autocommit().unwrap() else {
        panic!("active transaction was not returned")
    };
    finish.autocommit().unwrap();
    assert!(active.is_autocommit().unwrap());

    let active = active_state();
    let EnableAutocommit::Active(_, finish) = active.begin_enable_autocommit().unwrap() else {
        panic!("active transaction was not returned")
    };
    finish.failed().unwrap();
    assert!(!active.is_autocommit().unwrap());
}

#[test]
fn transaction_transitions_reject_competing_operations() {
    let state = TransactionState::default();
    state.disable_autocommit().unwrap();
    let (_, start) = start_query(&state);

    for error in [
        state.begin_query().unwrap_err(),
        state.begin_finish("commit").unwrap_err(),
        state.begin_enable_autocommit().unwrap_err(),
        state.disable_autocommit().unwrap_err(),
    ] {
        assert_eq!(error.status, Status::InvalidState);
    }
    start.failed(None).unwrap();

    let state = active_state();
    let (_, finish) = finishing(&state);
    for error in [
        state.begin_query().unwrap_err(),
        state.begin_finish("roll back").unwrap_err(),
        state.begin_enable_autocommit().unwrap_err(),
        state.disable_autocommit().unwrap_err(),
    ] {
        assert_eq!(error.status, Status::InvalidState);
    }
    finish.failed().unwrap();
}

#[test]
fn dropped_transitions_restore_a_settled_state() {
    // Dropping an uncompleted transition is what a contained panic unwinding through the
    // caller does; the state must settle instead of refusing every later transaction call.
    let state = TransactionState::default();
    state.disable_autocommit().unwrap();
    let (_, start) = start_query(&state);
    drop(start);
    assert!(state.session_id().unwrap().is_none());
    let (previous, start) = start_query(&state);
    assert!(previous.is_none());
    start.started(Arc::from("shared-session")).unwrap();

    let (_, finish) = finishing(&state);
    drop(finish);
    assert!(matches!(
        state.begin_query().unwrap(),
        QueryTransaction::Active(session_id) if session_id.as_ref() == "shared-session"
    ));
}

/// Releasing a connection hands back the session to end and leaves nothing behind that a
/// later call could reuse.
#[test]
fn releasing_reports_the_session_to_end_and_refuses_later_work() {
    let active = active_state();
    let release = active.release().expect("an active session to end");
    assert_eq!(release.session_id.as_ref(), "shared-session");
    assert!(release.open_transaction, "the transaction is still open");
    assert!(active.release().is_none(), "the session is handed out once");
    // A statement outliving its connection must not fall back to autocommit.
    for failure in [
        active.is_autocommit().unwrap_err(),
        active.session_id().unwrap_err(),
        active.begin_query().unwrap_err(),
    ] {
        assert_eq!(failure.status, Status::InvalidState);
        assert_message(&failure, &["was released"]);
    }

    let idle = active_state();
    let (session_id, finish) = finishing(&idle);
    finish.succeeded(session_id).unwrap();
    let release = idle.release().expect("an idle session to end");
    assert_eq!(release.session_id.as_ref(), "shared-session");
    assert!(!release.open_transaction, "the transaction was committed");

    let autocommit = TransactionState::default();
    assert!(
        autocommit.release().is_none(),
        "autocommit opened no session"
    );
    // Autocommit work does not depend on the connection, so it outlives the release.
    assert!(autocommit.is_autocommit().unwrap());
    let manual = TransactionState::default();
    manual.disable_autocommit().unwrap();
    assert!(
        manual.release().is_none(),
        "manual mode alone opens no session"
    );
    assert!(manual.begin_query().is_err());
}

/// A commit in progress means another thread is inside a call on the connection being released;
/// BigQuery's session timeout is safer than tearing the session away.
#[test]
fn releasing_during_a_transition_leaves_the_session_alone() {
    let state = active_state();
    let (_, finish) = finishing(&state);
    assert!(state.release().is_none());
    finish.failed().unwrap();
    assert!(state.release().is_some(), "the restored session still ends");
}

/// Only the idle session named is forgotten. An active transaction ended with its session and is
/// left for the next commit or rollback to report, and a session already replaced stays replaced.
#[test]
fn only_the_named_idle_session_is_forgotten() {
    let state = active_state();
    assert!(!state.forget_ended_session("shared-session"));
    assert_eq!(
        state.session_id().unwrap().as_deref(),
        Some("shared-session")
    );

    let (session_id, finish) = finishing(&state);
    finish.succeeded(session_id).unwrap();
    assert!(!state.forget_ended_session("another-session"));
    assert!(state.forget_ended_session("shared-session"));
    assert!(state.session_id().unwrap().is_none());
    assert!(!state.is_autocommit().unwrap());
    assert!(!state.forget_ended_session("shared-session"));
}

/// Only a transaction no statement but the one that began it was handed is begun again, and only
/// for the session it is active in. Restored transactions count as joined.
#[test]
fn only_a_transaction_no_other_statement_joined_is_begun_again() {
    let state = active_state();
    assert!(state.begin_replacing("another-session").is_none());
    let start = state.begin_replacing("shared-session").unwrap();
    assert_eq!(
        state.begin_query().unwrap_err().status,
        Status::InvalidState,
        "the replacement is in progress"
    );
    drop(start);
    assert!(state.session_id().unwrap().is_none(), "nothing reuses it");

    let joined = active_state();
    assert!(matches!(
        joined.begin_query().unwrap(),
        QueryTransaction::Active(_)
    ));
    assert!(joined.begin_replacing("shared-session").is_none());

    let restored = active_state();
    let (_, finish) = finishing(&restored);
    finish.failed().unwrap();
    assert!(restored.begin_replacing("shared-session").is_none());
}

/// A caller that stops waiting at the deadline for the `BEGIN` creating its session reports
/// `TIMEOUT`, and the session BigQuery names afterwards is ended, since no caller holds it.
#[test]
fn a_session_creating_begin_past_its_deadline_times_out_and_ends_the_session() {
    let (release, released) = std::sync::mpsc::channel::<()>();
    let (endpoint, requests) = capture_statements_responding(2, move |request| {
        Some(
            if request.body["configuration"]["query"]["createSession"] == true {
                released.recv().unwrap();
                completed_job(
                    "session-job",
                    json!({"sessionInfo": {"sessionId": "mock-session"}}),
                )
            } else {
                completed_job("job", json!({}))
            },
        )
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

    let failure = TransactionContext::new(&context, context.defaults())
        .begin_in_new_session(&operation, Duration::from_millis(200))
        .unwrap_err();
    assert_failure(
        &failure,
        Status::Timeout,
        &["did not finish BEGIN TRANSACTION"],
    );
    release.send(()).unwrap();

    let requests = requests.served(2);
    assert_eq!(
        requests
            .iter()
            .map(CapturedRequest::sql)
            .collect::<Vec<_>>(),
        ["BEGIN TRANSACTION", "CALL BQ.ABORT_SESSION('mock-session')"]
    );
    assert_eq!(
        *requests[1].connection_properties(),
        json!([{"key": "session_id", "value": "mock-session"}])
    );
}

/// Begins finishing the active transaction in `state`.
fn finishing(state: &TransactionState) -> (Arc<str>, Finish<'_>) {
    match state.begin_finish("commit").unwrap() {
        FinishTransaction::Active(session_id, finish) => (session_id, finish),
        FinishTransaction::Idle => panic!("active transaction was not returned"),
    }
}

fn start_query(state: &TransactionState) -> (Option<Arc<str>>, QueryStart<'_>) {
    match state.begin_query().unwrap() {
        QueryTransaction::Start(previous, start) => (previous, start),
        other => panic!("expected a starting transaction, got {other:?}"),
    }
}

fn active_state() -> TransactionState {
    let state = TransactionState::default();
    state.disable_autocommit().unwrap();
    let (_, start) = start_query(&state);
    start.started(Arc::from("shared-session")).unwrap();
    state
}
