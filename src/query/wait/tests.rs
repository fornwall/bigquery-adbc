//! Waiting for a submitted job: how a completion poll paces itself, and how it classifies
//! BigQuery's answers (a rejected results read, a complete response carrying `errors`), which
//! decides whether a query may run again.

use std::time::Duration;

use adbc_core::CancelHandle as _;
use serde_json::{Value, json};

use super::*;
use crate::cancellation::{OperationCancelHandle, UNCANCELLABLE};
use crate::query::execute::tests::{about, plan, plan_at, run};
use crate::query::{ExecutionContext, ExecutionProgress, StatementQueryOptions};
use crate::rest::client::RestClient;
use crate::rest::retry::MAX_ATTEMPTS;
use crate::test_support::cancellation::operation_at;
use crate::test_support::errors::{assert_message, unique_detail};
use crate::test_support::http::{CapturedRequest, capture_requests, error_body, ok};

/// The job every fixture below polls.
const JOB: &str = "polled-job";

fn reference() -> JobReference {
    JobReference::new("project", Some("EU"), JOB.to_owned())
}

type Outcome = std::result::Result<(), QueryFailure>;

/// Polls [`JOB`] to completion.
fn poll_through(execution: Execution<'_>, results: ResultMode) -> (Outcome, QueryResponse) {
    let mut complete = QueryResponse::naming(reference());
    let wait = execution.wait(results, &mut complete, true);
    (execution.context.runtime.block_on(wait), complete)
}

/// Polls [`JOB`], which cannot be cancelled, and returns the outcome, what was requested, and the
/// processed bytes published as final.
fn poll(results: ResultMode, responses: Vec<(u16, Value)>) -> (Outcome, QueryResponse, Vec<CapturedRequest>, f64) {
    let (endpoint, requests) = capture_requests(responses);
    let context = ExecutionContext::for_test(&endpoint);
    let progress = ExecutionProgress::default();
    let execution = Execution::new(&context, &UNCANCELLABLE, &progress, "BigQuery query execution failed").unwrap();
    let (outcome, complete) = poll_through(execution, results);
    (outcome, complete, requests.join().unwrap(), progress.maximum())
}

/// How many identical reads the transport loop spends before the rejection reaches the caller.
const READS: usize = MAX_ATTEMPTS as usize;

fn unavailable() -> (u16, Value) {
    (503, error_body("backendError", "unavailable"))
}

/// An answer to the job's `jobs.get`, in `state`.
fn job_in(state: &str) -> (u16, Value) {
    about(JOB, json!({"status": {"state": state}}))
}

/// Reads that fail until their retries are spent, then `job`.
fn after_rejected_reads(job: (u16, Value)) -> Vec<(u16, Value)> {
    let mut responses = vec![(403, error_body("rateLimitExceeded", "read denied")); READS];
    responses.push(job);
    responses
}

/// BigQuery maps a failed job's reason onto the reads of its results, and may also refuse a read on
/// its own account, so only the job decides: rerunning DML on the read's reason could duplicate it.
/// `rateLimitExceeded` is a reason to rerun a failed job, so trusting the rejection would show.
///
/// A job that succeeded completes the query if a read could add nothing. Reporting committed DML
/// as failed invites a rerun that applies it twice. What only a read can supply, the rows or the
/// schema of a `SELECT`, is still waited for, so without an outage budget the rejection stands. So
/// does it where no answer names this job as finished.
#[test]
fn a_rejected_read_is_decided_by_its_job() {
    use ResultMode::{Metadata, Rows};
    let failed = |job: &str| {
        let status = json!({"state": "DONE", "errorResult": {"reason": "backendError", "message": "the job failed"}});
        vec![about(
            job,
            json!({"status": status, "statistics": {"query": {"statementType": "UPDATE"}}}),
        )]
    };
    let finished = |statement: &str, schema: Value| {
        let statistics = json!({"query": {
            "statementType": statement, "schema": schema, "numDmlAffectedRows": "3", "totalBytesProcessed": "42"
        }});
        vec![about(
            JOB,
            json!({"status": {"state": "DONE"}, "statistics": statistics}),
        )]
    };
    for (status, reason, reads) in [
        (403, "rateLimitExceeded", READS),
        (403, "accessDenied", 1),
        (400, "invalidQuery", 1),
        // Someone else cancelled the job.
        (499, "stopped", 1),
        // Retried first, since a new job can take a moment to appear.
        (404, "notFound", READS),
    ] {
        let mut cases = vec![
            ("failed", Rows, failed(JOB)),
            ("succeeded", Metadata, finished("UPDATE", Value::Null)),
            ("succeeded", Rows, finished("UPDATE", Value::Null)),
            ("succeeded", Metadata, finished("COMMIT_TRANSACTION", Value::Null)),
            ("succeeded", Metadata, finished("", Value::Null)),
            ("succeeded", Metadata, finished("SELECT", json!({"fields": []}))),
            ("rejected", Metadata, finished("SELECT", Value::Null)),
            ("rejected", Rows, finished("SELECT", Value::Null)),
            ("rejected", Rows, finished("SCRIPT", Value::Null)),
            ("rejected", Rows, finished("CALL", Value::Null)),
            ("rejected", Rows, finished("", Value::Null)),
            ("rejected", Rows, failed("other-job")),
            ("rejected", Rows, vec![ok(json!([]))]),
            ("rejected", Rows, vec![(403, error_body("accessDenied", "no jobs.get"))]),
            ("rejected", Rows, vec![(499, error_body("stopped", "no jobs.get"))]),
            ("rejected", Rows, vec![unavailable(); READS]),
        ];
        if reason != "rateLimitExceeded" {
            // Waiting cannot fix the read, even if the job still runs.
            cases.push(("rejected", Rows, vec![job_in("RUNNING")]));
        }
        for (expected, results, jobs) in cases {
            let case = format!("{reason}, {results:?}, {jobs:?}");
            let mut responses = vec![(status, error_body(reason, "read denied")); reads];
            responses.extend(jobs);
            let staged = responses.len();
            let (outcome, complete, requests, processed) = poll(results, responses);

            assert_eq!(requests.len(), staged, "{case}");
            assert!(requests[reads].line.contains("/jobs/polled-job"), "{case}");
            match outcome {
                Ok(()) => {
                    assert_eq!(expected, "succeeded", "{case}");
                    assert_eq!(complete.num_dml_affected_rows, Some(3), "{case}");
                    assert_eq!(processed, 42.0, "{case}");
                }
                Err(QueryFailure::Job(terminal)) => {
                    assert_eq!(expected, "failed", "{case}");
                    assert_eq!(terminal.job, Some(reference()), "{case}");
                    assert_eq!(terminal.errors[0].reason, "backendError", "{case}");
                    assert!(terminal.may_reissue(), "{case}");
                }
                Err(QueryFailure::Request(failure)) => {
                    assert_eq!(expected, "rejected", "{case}");
                    assert_message(
                        &failure,
                        &[&format!("{reason}: read denied"), "check the job before running"],
                    );
                }
                Err(failure @ QueryFailure::Rejected(_)) => panic!("{failure:?}"),
            }
        }
    }
}

/// An answer that cannot be read, or that is about another job, says nothing about this one.
#[test]
fn an_unreadable_answer_leaves_the_outcome_open() {
    for (answer, problem) in [
        (ok(json!([])), "failed to decode"),
        (about("other-job", json!({"jobComplete": true})), "other-job"),
    ] {
        let (outcome, ..) = poll(ResultMode::Rows, vec![answer]);
        let Err(QueryFailure::Request(failure)) = outcome else {
            panic!("unexpected {outcome:?}");
        };
        assert_message(&failure, &[problem, "; check the job before running it again (Query: "]);
    }
}

/// Asking for no rows after a page proved too large leaves the rows to Storage Read, which still
/// needs the result's schema.
#[test]
fn rows_too_large_to_read_still_need_a_schema() {
    let mut responses = vec![(403, error_body("responseTooLarge", "exceeds max row limit"))];
    let script = json!({"status": {"state": "DONE"}, "statistics": {"query": {"statementType": "SCRIPT"}}});
    responses.extend(after_rejected_reads(about(JOB, script)));
    let (outcome, complete, requests, _) = poll(ResultMode::Rows, responses);
    assert!(matches!(outcome, Err(QueryFailure::Request(_))));
    assert_eq!(requests.len(), READS + 2);
    assert!(complete.rows_exceed_rest);
}

/// `errors` on a complete response may be warnings, so the job decides, and one lost answer about it
/// does not. If nothing says what the job did, the errors are reported, never as a success and never
/// as a failure that permits a rerun.
#[test]
fn a_complete_responses_errors_are_decided_by_its_job() {
    let job = |state: &str, error_result: Value| {
        let warning = json!([{"reason": "stopped", "message": "a warning"}]);
        about(
            JOB,
            json!({"status": {"state": state, "errorResult": error_result, "errors": warning}}),
        )
    };
    let error = || json!({"reason": "invalidQuery", "message": "authoritative"});
    for (expected, jobs) in [
        ("succeeded", vec![job("DONE", Value::Null)]),
        ("succeeded", vec![unavailable(), job("DONE", Value::Null)]),
        ("failed", vec![job("DONE", error())]),
        ("unverified", vec![job("RUNNING", error())]),
        ("unverified", vec![job("", error())]),
        ("unverified", vec![ok(json!([]))]),
    ] {
        let mut responses = vec![about(
            JOB,
            json!({
                "jobComplete": true,
                "rows": [{"f": [{"v": "7"}]}],
                "errors": [{"reason": "backendError", "message": "unverified"}]
            }),
        )];
        responses.extend(jobs);
        let staged = responses.len();
        let (outcome, complete, requests, _) = poll(ResultMode::Rows, responses);

        assert_eq!(requests.len(), staged);
        assert_eq!(complete.rows.len(), 1);
        match outcome {
            Ok(()) => assert_eq!(expected, "succeeded"),
            Err(QueryFailure::Job(terminal)) => {
                assert_eq!(expected, "failed");
                assert_eq!(terminal.errors[0].reason, "invalidQuery");
            }
            Err(QueryFailure::Request(failure)) => {
                assert_eq!(expected, "unverified");
                assert_message(
                    &failure,
                    &["not whether the query failed (job project:EU.polled-job): backendError: unverified; check"],
                );
                assert_eq!(crate::error::job_verdict(&failure), None);
                assert_eq!(unique_detail(&failure, crate::error::DETAIL_JOB_ERROR_REASON), None);
            }
            Err(failure @ QueryFailure::Rejected(_)) => panic!("{failure:?}"),
        }
    }
}

#[test]
fn verified_terminal_jobs_are_not_cancelled_again() {
    for (state, failed) in [("DONE", false), ("DONE", true), ("RUNNING", false)] {
        let error = failed.then(|| json!({"reason": "backendError"}));
        let (endpoint, server) = capture_requests(vec![
            about(JOB, json!({"status": {"state": state, "errorResult": error}})),
            ok(json!({})),
        ]);
        let context = ExecutionContext::for_test(&endpoint);
        let (cancellation, operation) = operation_at(&context.runtime, &endpoint);
        let reference = JobReference::new("project", None, JOB.to_owned());
        operation.register_job(&reference, false).unwrap();
        let progress = ExecutionProgress::default();
        let execution = Execution::new(&context, &operation, &progress, "test").unwrap();
        match context
            .runtime
            .block_on(execution.verify(&reference, "SELECT"))
            .unwrap()
        {
            JobOutcome::Failed(terminal) => {
                assert!(failed);
                assert_eq!(terminal.job.unwrap().location.as_deref(), Some("EU"));
            }
            JobOutcome::Succeeded(_) => assert_eq!((state, failed), ("DONE", false)),
            JobOutcome::Running => assert_eq!(state, "RUNNING"),
            JobOutcome::Unverified => panic!("the job was fetched"),
        }
        OperationCancelHandle(cancellation).try_cancel().unwrap();
        operation.finish();
        let requests = server.stop();
        assert_eq!(requests.len(), if state == "DONE" { 1 } else { 2 });
        if state == "RUNNING" {
            assert!(requests[1].path().ends_with("/jobs/polled-job/cancel?location=EU"));
        }
    }
}

/// The retry budget is per request, not per job: running out of it says nothing about the job, and
/// ending the wait would cancel it. So however the requests fail, the wait goes on, and a job that
/// finishes is read without having been cancelled. A job known to be unfinished needs no outage
/// budget, since its end bounds the wait.
#[test]
fn a_wait_outlasts_failed_requests() {
    for (what, outage, mut responses) in [
        ("every request failing", 600, vec![unavailable(); 2 * READS]),
        (
            "reads failing for a running job",
            0,
            after_rejected_reads(job_in("RUNNING")),
        ),
        (
            "reads failing for a finished job",
            600,
            after_rejected_reads(job_in("DONE")),
        ),
    ] {
        let rows = json!([{"f": [{"v": "7"}]}]);
        responses.push(about(JOB, json!({"jobComplete": true, "rows": rows})));
        let staged = responses.len();
        let (endpoint, server) = capture_requests(responses);
        let context = ExecutionContext::for_test(&endpoint);
        let mut client = RestClient::for_test(&endpoint);
        client.timing.outage = Duration::from_secs(outage);
        let (cancellation, operation) = operation_at(&context.runtime, &endpoint);
        operation.register_job(&reference(), false).unwrap();
        let progress = ExecutionProgress::default();
        let execution = Execution {
            client: &client,
            ..Execution::new(&context, &operation, &progress, "test").unwrap()
        };
        let (outcome, complete) = poll_through(execution, ResultMode::Rows);

        assert!(outcome.is_ok(), "{what} ended the wait");
        assert_eq!(complete.rows.len(), 1, "{what}");
        // Delivers synchronously any cancellation still claimable, so none can be missed below.
        OperationCancelHandle(cancellation).try_cancel().unwrap();
        operation.finish();
        let requests = server.stop();
        assert_eq!(requests.len(), staged, "{what}");
        assert!(
            requests.iter().all(|request| !request.path().contains("/cancel")),
            "{what} cancelled the job"
        );
    }
}

/// The reader of a partition only has the name of a job, which has ended. If neither its results nor
/// the job can be read, BigQuery is out of reach, and the reader says so after its retries. Once the
/// job has been read, failing reads of its results are an outage as in any other wait.
#[test]
fn a_partition_reader_outlasts_an_outage_only_of_a_job_it_has_read() {
    let unreachable = vec![unavailable(); 2 * READS];
    let mut interrupted = after_rejected_reads(job_in("DONE"));
    interrupted.extend(unreachable.clone());
    interrupted.push(about(JOB, json!({"jobComplete": true, "rows": [{"f": [{"v": "7"}]}]})));
    for (responses, succeeds) in [(unreachable, false), (interrupted, true)] {
        let staged = responses.len();
        let (endpoint, server) = capture_requests(responses);
        let context = ExecutionContext::for_test(&endpoint);
        let mut client = RestClient::for_test(&endpoint);
        client.timing.outage = Duration::from_secs(600);
        let progress = ExecutionProgress::default();
        let execution = Execution {
            client: &client,
            ..Execution::new(&context, &UNCANCELLABLE, &progress, "test").unwrap()
        };
        match execution.attach(reference()) {
            Ok(complete) => assert!(succeeds && complete.rows.len() == 1),
            Err(failure) => {
                assert!(!succeeds && failure.status == Status::IO, "{failure}");
                assert!(!failure.message.contains("check the job"), "{failure}");
            }
        }
        assert_eq!(server.stop().len(), staged);
    }
}

/// Giving up on an outage cannot tell the caller what the job did, so the error says that, and the
/// operation's end still tries to stop the job. Without a job to cancel the error claims no cancel.
#[test]
fn an_abandoned_wait_says_the_job_may_still_run() {
    for cancellable in [true, false] {
        let mut responses = vec![unavailable(); 2 * READS];
        if cancellable {
            responses.push(ok(json!({})));
        }
        let (endpoint, requests) = capture_requests(responses);
        let context = ExecutionContext::for_test(&endpoint);
        let (_cancellation, tracked) = operation_at(&context.runtime, &endpoint);
        let operation = if cancellable { &tracked } else { &UNCANCELLABLE };
        operation.register_job(&reference(), false).unwrap();
        let progress = ExecutionProgress::default();
        let execution = Execution::new(&context, operation, &progress, "test").unwrap();
        let Err(QueryFailure::Request(failure)) = poll_through(execution, ResultMode::Rows).0 else {
            panic!("a spent outage budget must end the wait");
        };

        assert_eq!(failure.status, Status::IO);
        let stopped = "the driver stopped waiting for BigQuery job project:EU.polled-job after ";
        let left = if cancellable {
            " s of failed requests and is cancelling it if unfinished; check the job before running this again"
        } else {
            " s of failed requests; check the job"
        };
        assert_message(&failure, &[stopped, left]);
        tracked.finish();
        let requests = requests.join().unwrap();
        assert_eq!(requests.len(), 2 * READS + usize::from(cancellable));
        if cancellable {
            let cancel = requests[2 * READS].path();
            assert!(cancel.ends_with("/jobs/polled-job/cancel?location=EU"), "{cancel}");
        }
    }
}

/// An unfinished response's `errors` are only warnings, and its job is polled. Nothing enforces
/// BigQuery's long-poll `timeoutMs`, so answers that come back at once are paced.
#[test]
fn an_unfinished_query_is_polled() {
    let reference = json!({"projectId": "project", "jobId": "job-1"});
    let warning = json!([{"reason": "backendError", "message": "warning"}]);
    let unfinished = ok(json!({
        "jobComplete": false, "jobReference": reference, "statementType": "SELECT", "errors": warning
    }));
    let (endpoint, captured) = capture_requests(vec![
        unfinished.clone(),
        unfinished,
        ok(json!({"jobComplete": true, "jobReference": reference})),
    ]);
    let started = std::time::Instant::now();
    let completed = run(&endpoint, plan_at(&StatementQueryOptions::default(), None)).unwrap();
    let elapsed = started.elapsed();
    assert!(elapsed >= MINIMUM_POLL_INTERVAL, "the poll spun: {elapsed:?}");
    assert_eq!(completed.job_reference.unwrap().location, None);

    let captured = captured.served(3);
    assert!(captured[0].line.starts_with("POST "));
    assert_eq!(captured[0].body["jobCreationMode"], "JOB_CREATION_OPTIONAL");
    assert_eq!(captured[0].body["timeoutMs"], 10_000);
    for poll in &captured[1..] {
        assert!(poll.line.starts_with(
            "GET /bigquery/v2/projects/project/queries/job-1?maxResults=1000&timeoutMs=45000&formatOptions.useInt64Timestamp=true "
        ));
    }
}

/// BigQuery refuses every response holding a row over 20 MiB but keeps the job: the replayed
/// `jobs.query` names it in its 409, and the completion poll then waits without rows, marking the
/// result as one only Storage Read can return.
#[test]
fn a_row_too_large_for_rest_is_left_to_storage_read() {
    let too_large = || (403, error_body("responseTooLarge", "exceeds max row limit"));
    let (endpoint, captured) = capture_requests(vec![
        too_large(),
        (409, error_body("duplicate", "Already Exists: Job project:EU.job_large")),
        too_large(),
        about(
            "job_large",
            json!({"jobComplete": true, "schema": {"fields": [{"name": "big", "type": "STRING"}]}, "totalRows": "2"}),
        ),
    ]);
    let completed = run(&endpoint, plan(&StatementQueryOptions::default())).unwrap();

    assert_eq!(completed.job_reference.unwrap().job_id, "job_large");
    assert!(completed.rows_exceed_rest);
    assert_eq!(completed.total_rows, Some(2));
    assert!(completed.rows.is_empty() && completed.page_token.is_empty());
    let captured = captured.served(4);
    assert_eq!(captured[0].raw_body, captured[1].raw_body);
    for (poll, max_results) in captured[2..].iter().zip([1000, 0]) {
        let expected = format!("/bigquery/v2/projects/project/queries/job_large?maxResults={max_results}&");
        assert!(poll.path().starts_with(&expected), "{}", poll.path());
    }
}
