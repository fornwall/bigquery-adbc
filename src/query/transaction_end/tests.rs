use adbc_core::CancelHandle as _;
use adbc_core::error::Status;
use serde_json::{Value, json};

use super::*;
use crate::cancellation::{Cancellation, OperationCancelHandle, UNCANCELLABLE};
use crate::clients::ClientState;
use crate::runtime::new_runtime;
use crate::test_support::UNREACHABLE_ENDPOINT;
use crate::test_support::http::{capture_requests, error_body, ok};

fn metadata(statement_type: &str, job: bool) -> QueryResponse {
    QueryResponse {
        statement_type: statement_type.to_owned(),
        job_reference: job.then(|| JobReference::new("project", Some("US"), "script".to_owned())),
        ..QueryResponse::default()
    }
}

/// The newest child as `jobs.list` with the full projection reports it.
fn child(statement_type: &str, in_transaction: bool) -> Value {
    let mut statistics = json!({"query": {"statementType": statement_type}});
    if in_transaction {
        statistics["transactionInfo"] = json!({"transactionId": "transaction"});
    }
    json!({"jobs": [{"statistics": statistics}]})
}

/// Decides for `metadata` against a mock answering `responses`, and returns the decision with
/// the number of requests made.
fn decide(metadata: &QueryResponse, responses: Vec<(u16, Value)>) -> (Result<Option<bool>>, usize) {
    let (endpoint, captured) = capture_requests(responses);
    let runtime = new_runtime().unwrap();
    let decision = runtime.block_on(ended_transaction(
        &RestClient::for_test(&endpoint),
        &UNCANCELLABLE,
        metadata,
    ));
    (decision, captured.join().unwrap().len())
}

#[test]
fn sql_that_may_end_a_transaction() {
    for sql in [
        "COMMIT",
        "commit transaction",
        "INSERT t VALUES (1);COMMIT",
        "/**/commit;",
        "SELECT 1;\u{a0}COMMIT\u{a0}TRANSACTION",
        "IF TRUE THEN Rollback; END IF",
        "CALL`dataset.procedure`()",
        "EXECUTE IMMEDIATE CONCAT('COM', 'MIT')",
        "SELECT 'commit' -- in a string",
        "SELECT `call` FROM t",
    ] {
        assert!(may_end_transaction(sql), "{sql}");
    }
    for sql in [
        "",
        "SELECT commit_id, called_at, executed FROM t -- refreshed automatically",
        "BEGIN INSERT t VALUES (1); EXCEPTION WHEN ERROR THEN RAISE; END",
    ] {
        assert!(!may_end_transaction(sql), "{sql}");
    }
}

#[test]
fn a_lone_statement_needs_no_request() {
    for (statement_type, ended) in [
        ("COMMIT_TRANSACTION", true),
        ("ROLLBACK_TRANSACTION", true),
        ("SELECT", false),
        ("INSERT", false),
        ("BEGIN_TRANSACTION", false),
    ] {
        let (decision, requests) = decide(&metadata(statement_type, true), Vec::new());
        assert_eq!(decision.unwrap(), Some(ended), "{statement_type}");
        assert_eq!(requests, 0, "{statement_type}");
    }
    for (statement_type, job) in [("SCRIPT", false), ("CALL", false), ("", true)] {
        let (decision, requests) = decide(&metadata(statement_type, job), Vec::new());
        assert_eq!(decision.unwrap(), None);
        assert_eq!(requests, 0);
    }
}

/// The shapes observed live: a script ends the transaction when its newest child commits, rolls
/// back, or runs outside any transaction; a child inside one, including a transaction the script
/// began itself, leaves a transaction active.
#[test]
fn a_scripts_newest_child_decides() {
    for (newest, ended) in [
        (child("COMMIT_TRANSACTION", true), true),
        (child("ROLLBACK_TRANSACTION", true), true),
        (child("SELECT", false), true),
        (child("SELECT", true), false),
        (child("BEGIN_TRANSACTION", true), false),
        (child("CREATE_TABLE_AS_SELECT", true), false),
    ] {
        for statement_type in ["SCRIPT", "CALL"] {
            let (decision, requests) = decide(&metadata(statement_type, true), vec![(200, newest.clone())]);
            assert_eq!(decision.unwrap(), Some(ended), "{statement_type} {newest}");
            assert_eq!(requests, 1);
        }
    }
}

#[test]
fn unreadable_children_leave_the_transaction_unknown() {
    for response in [
        (403, error_body("accessDenied", "jobs.list denied")),
        (499, error_body("stopped", "jobs.list cancelled")),
        ok(json!({"jobs": "not a list"})),
        ok(json!({})),
        ok(json!({"jobs": [{}]})),
        ok(json!({"jobs": [{"statistics": {}}]})),
        ok(child("", true)),
    ] {
        let (decision, requests) = decide(&metadata("SCRIPT", true), vec![response]);
        assert_eq!(decision.unwrap(), None);
        assert_eq!(requests, 1);
    }
}

#[test]
fn a_cancelled_listing_reports_the_cancellation() {
    let runtime = new_runtime().unwrap();
    let state = ClientState::for_test_at(UNREACHABLE_ENDPOINT);
    let cancellation = Cancellation::new(runtime.clone(), state, "statement");
    let operation = cancellation.begin();
    OperationCancelHandle(cancellation).try_cancel().unwrap();

    let failure = runtime
        .block_on(ended_transaction(
            &RestClient::for_test(UNREACHABLE_ENDPOINT),
            &operation,
            &metadata("SCRIPT", true),
        ))
        .unwrap_err();
    assert_eq!(failure.status, Status::Cancelled);
}
