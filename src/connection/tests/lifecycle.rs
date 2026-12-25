//! Connection release and session lifecycle: what a released connection still owes BigQuery,
//! and what it must not issue.

use super::*;
use crate::options::BigQueryStatementOption;
use crate::test_support::driver::unlocated_connection_at;
use crate::test_support::errors::assert_message_omits;
use crate::test_support::http::{capture_statements, capture_statements_responding, done_job};
use crate::test_support::options::{option_string, set_option, set_option_error};

/// What a test runs once it has [opened a transaction](open_transaction).
const INSERT: &str = "INSERT dataset.table VALUES (43)";

/// A connection with an [open transaction](open_transaction), and its mock, which has answers left for
/// the two requests of a release.
fn connection_with_open_transaction() -> (crate::BigQueryConnection, CapturedServer) {
    connection_with_open_transaction_then(vec![(200, complete()), (200, complete())])
}

fn complete() -> serde_json::Value {
    json!({
        "jobComplete": true,
        "statementType": "INSERT",
        "jobReference": {"projectId":"fixture-project","jobId":"lifecycle-job"}
    })
}

/// The answer to the `BEGIN TRANSACTION` that creates `session_id`.
fn session_created(session_id: &str) -> serde_json::Value {
    let mut response = complete();
    response["sessionInfo"] = json!({"sessionId": session_id});
    response
}

/// Whether `request` is the `BEGIN TRANSACTION` that creates its transaction's session.
fn creates_a_session(request: &CapturedRequest) -> bool {
    request.body["configuration"]["query"]["createSession"] == true
}

/// [`connection_with_open_transaction`], with `then` answering the requests after
/// [`open_transaction`]'s.
fn connection_with_open_transaction_then(
    then: Vec<(u16, serde_json::Value)>,
) -> (crate::BigQueryConnection, CapturedServer) {
    let mut responses = vec![(200, session_created("mock-session")), (200, complete())];
    responses.extend(then);
    let (endpoint, requests) = capture_statements(responses);
    let mut connection = test_connection_at(&endpoint);
    open_transaction(&mut connection);
    (connection, requests)
}

/// Disables autocommit and runs a statement, whose `BEGIN` creates the session.
fn open_transaction(connection: &mut crate::BigQueryConnection) {
    set_option(connection, OptionConnection::AutoCommit, false);
    execute(connection, "INSERT dataset.table VALUES (42)").unwrap();
}

/// Runs `sql` in a statement of its own.
fn execute(connection: &mut crate::BigQueryConnection, sql: &str) -> adbc_core::error::Result<Option<i64>> {
    let mut statement = connection.new_statement().unwrap();
    statement.set_sql_query(sql).unwrap();
    statement.execute_update()
}

/// Asserts the statements after [`open_transaction`]'s, as [`exchange`] writes them.
#[track_caller]
fn assert_exchange(requests: CapturedServer, rest: &str) {
    assert_eq!(exchange(&requests.join().unwrap()), format!("BEGIN, INSERT 42, {rest}"));
}

/// The SQL of every statement in `requests`, in order. `END mock` stands for the call that ends
/// `mock-session`, and the other statements of these tests leave out what they have in common.
fn exchange(requests: &[CapturedRequest]) -> String {
    let within = |sql: &str, prefix, suffix| Some(sql.strip_prefix(prefix)?.strip_suffix(suffix)?.to_owned());
    let statements = requests.iter().filter(|request| request.line.starts_with("POST"));
    let labels = statements.map(|request| match request.sql() {
        sql @ ("BEGIN TRANSACTION" | "COMMIT TRANSACTION" | "ROLLBACK TRANSACTION") => sql.replace(" TRANSACTION", ""),
        sql => within(sql, "INSERT dataset.table VALUES (", ")")
            .map(|value| format!("INSERT {value}"))
            .or_else(|| within(sql, "CALL BQ.ABORT_SESSION(\"", "-session\")").map(|session| format!("END {session}")))
            .unwrap_or_else(|| sql.to_owned()),
    });
    labels.collect::<Vec<_>>().join(", ")
}

/// Asserts that `failure` ends with its job's console link, after everything the driver said
/// about the transaction and session, as `with_remedy` keeps it.
fn assert_job_link_last(failure: &adbc_core::error::Error) {
    let message = &failure.message;
    let link = message
        .find(" (Query: https://console.cloud.google.com/bigquery?")
        .unwrap_or_else(|| panic!("the failure links its job: {message}"));
    assert!(
        message[link..].ends_with("&page=queryresults)") && !message[link..].contains(';'),
        "{message}"
    );
}

/// A released connection ends its session rather than leaving its open transaction's locks to
/// BigQuery's session timeout. dbt 2.0 links the driver as an rlib inside its own Tokio runtime,
/// so a release can land on a worker thread where `block_on` panics; the cleanup still runs.
#[test]
fn release_rolls_back_an_open_transaction() {
    for in_tokio_host in [false, true] {
        let (connection, requests) = connection_with_open_transaction();
        if in_tokio_host {
            let host = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            host.block_on(async move { drop(connection) });
        } else {
            drop(connection);
        }
        assert_exchange(requests, "ROLLBACK, END mock");
    }
}

/// A transaction that only read has no locks, so its release does not wait for a rollback. A statement
/// that failed, or wrote its result to a table, may have changed something.
#[test]
fn release_does_not_roll_back_reads() {
    let [select, insert] =
        ["SELECT", "INSERT"].map(|statement| ok(json!({"jobComplete": true, "statementType": statement})));
    let failed = (400, error_body("invalidQuery", "division by zero"));
    for (destination, answers, outcomes, rollback) in [
        ("", vec![&select], vec![true], ""),
        ("", vec![&select; 2], vec![true; 2], ""),
        ("", vec![&insert, &select], vec![true; 2], "ROLLBACK, "),
        ("", vec![&select, &failed], vec![true, false], "ROLLBACK, "),
        // A job, and then its results.
        ("dataset.table", vec![&select; 2], vec![true], "ROLLBACK, "),
    ] {
        let mut responses = vec![ok(session_created("mock-session"))];
        responses.extend(answers.into_iter().cloned());
        responses.extend([ok(complete()), ok(complete())]);
        let (endpoint, requests) = capture_statements(responses);
        let mut connection = test_connection_at(&endpoint);
        set_option(&mut connection, OptionConnection::AutoCommit, false);
        for succeeds in &outcomes {
            let mut statement = connection.new_statement().unwrap();
            statement.set_sql_query("SELECT 1").unwrap();
            set_option(&mut statement, BigQueryStatementOption::DestinationTable, destination);
            assert_eq!(statement.execute_update().is_ok(), *succeeds);
        }
        drop(connection);
        let selects = "SELECT 1, ".repeat(outcomes.len());
        let expected = format!("BEGIN, {selects}{rollback}END mock");
        assert_eq!(exchange(&requests.stop()), expected);
    }
}

/// On a host thread, the release returns only once BigQuery has run the rollback, so another
/// transaction can change the rows at once. A rollback left running in the background would race
/// that transaction and fail it with a concurrent-update conflict. The job that ends the session only
/// has to be submitted.
#[test]
fn release_waits_for_its_rollback() {
    let (polled, rollback_polled) = std::sync::mpsc::channel();
    let (finish, rollback_finished) = std::sync::mpsc::channel::<()>();
    // A sixth request, which must not arrive, would poll the job that ends the session.
    let (endpoint, requests) = capture_statements_responding(6, move |request| {
        if creates_a_session(request) {
            return Some((200, session_created("mock-session")));
        }
        if request.line.starts_with("GET") {
            polled.send(()).unwrap();
            let _ = rollback_finished.recv();
            return Some(ok(json!({"jobComplete": true})));
        }
        let mut running = complete();
        running["status"] = json!({"state": "RUNNING"});
        Some((200, running))
    });
    let mut connection = test_connection_at(&endpoint);
    open_transaction(&mut connection);
    let (released, release_returned) = std::sync::mpsc::channel();
    let releaser = thread::spawn(move || {
        drop(connection);
        released.send(()).unwrap();
    });

    rollback_polled.recv().unwrap();
    assert!(
        release_returned
            .recv_timeout(std::time::Duration::from_millis(300))
            .is_err(),
        "the release returned before BigQuery had run its rollback"
    );
    drop(finish);
    release_returned.recv().unwrap();
    releaser.join().unwrap();
    let requests = requests.stop();
    assert_eq!(exchange(&requests), "BEGIN, INSERT 42, ROLLBACK, END mock");
    assert_eq!(requests.len(), 5);
}

/// A committed transaction leaves its session for the next one, so release still ends it, with
/// nothing to roll back.
#[test]
fn release_ends_an_idle_session() {
    let (mut connection, requests) = connection_with_open_transaction();
    connection.commit().unwrap();
    drop(connection);
    assert_exchange(requests, "COMMIT, END mock");
}

/// A `fork` child inherits the connection but not the session, which the parent may still be
/// using, so a release there issues nothing.
#[test]
fn a_forked_child_leaves_the_session_alone() {
    let (mut connection, requests) = connection_with_open_transaction_then(Vec::new());
    connection.context.runtime = crate::runtime::orphaned_runtime();
    drop(connection);
    requests.served(2);
}

/// An autocommit connection opened no session, so releasing it must issue nothing at all.
#[test]
fn release_in_autocommit_sends_nothing() {
    let (endpoint, requests) = capture_requests(Vec::new());
    drop(test_connection_at(&endpoint));
    assert!(requests.join().unwrap().is_empty());
}

/// BigQuery's answer to `COMMIT` or `ROLLBACK` once the session's transaction is gone: the
/// session expired, or a script's own `COMMIT`/`ROLLBACK` ended it.
fn transaction_lost() -> serde_json::Value {
    error_body("invalidQuery", "No active transaction found")
}

/// BigQuery's answer to any query in a session that has ended: after 24 idle hours, or once
/// `BQ.ABORT_SESSION` ended it (verified live).
fn session_expired() -> serde_json::Value {
    error_body(
        "resourcesExceeded",
        "Session mock-session has expired and is no longer available.",
    )
}

/// The answers of a fresh session: the `BEGIN` that creates it, one statement, and the release's
/// `ROLLBACK` and abort.
fn a_fresh_session() -> Vec<(u16, serde_json::Value)> {
    let mut answers = vec![(200, session_created("fresh-session"))];
    answers.extend(vec![(200, complete()); 3]);
    answers
}

/// A `COMMIT` or `ROLLBACK` that finds the transaction gone ends the session; otherwise later
/// statements would autocommit there and every retry would fail the same way. The transaction is
/// gone when a `COMMIT` or `ROLLBACK` in a script ended it unseen, or when the session expired with
/// it. The connection stays in manual mode with nothing to roll back, and the next statement opens
/// a fresh session with its own transaction.
#[test]
fn a_lost_transaction_ends_the_session() {
    for (finish, failure, fragments) in [
        (
            "ROLLBACK",
            transaction_lost(),
            &["No active transaction found", "session was ended"][..],
        ),
        (
            "COMMIT",
            transaction_lost(),
            &[
                "No active transaction found",
                "a script ran COMMIT or ROLLBACK",
                "next statement starts a new transaction",
            ],
        ),
        (
            "COMMIT",
            session_expired(),
            &[
                "has expired and is no longer available",
                "its session expired, which rolled it back",
                "next statement starts a new transaction",
            ],
        ),
    ] {
        let (mut connection, requests) = connection_with_open_transaction_then(
            [vec![(400, failure), (200, complete())], a_fresh_session()].concat(),
        );
        let failure = if finish == "COMMIT" {
            connection.commit()
        } else {
            connection.rollback()
        }
        .unwrap_err();
        assert_failure(&failure, Status::InvalidState, fragments);
        assert_job_link_last(&failure);
        assert_eq!(
            option_string(&connection, OptionConnection::AutoCommit),
            ADBC_OPTION_VALUE_DISABLED
        );
        connection.rollback().unwrap();

        execute(&mut connection, INSERT).unwrap();
        drop(connection);
        assert_exchange(
            requests,
            &format!("{finish}, END mock, BEGIN, INSERT 43, ROLLBACK, END fresh"),
        );
    }
}

/// A dry run describes a statement in the idle session a committed transaction left. Once
/// BigQuery has ended that session, the dry run is repeated outside it and the session is
/// forgotten, so the next statement opens a new one without first sending `BEGIN` to the ended
/// session.
#[test]
fn a_dry_run_leaves_an_expired_session() {
    let described = json!({
        "statistics": {"query": {"statementType": "INSERT"}},
        "status": {"state": "DONE"}
    });
    let (mut connection, requests) = connection_with_open_transaction_then(
        [
            vec![(200, complete()), (400, session_expired()), (200, described)],
            a_fresh_session(),
        ]
        .concat(),
    );
    connection.commit().unwrap();
    let mut statement = connection.new_statement().unwrap();
    statement.set_sql_query(INSERT).unwrap();
    assert!(statement.execute_schema().unwrap().fields().is_empty());
    statement.execute_update().unwrap();
    drop(statement);
    drop(connection);

    let requests = requests.join().unwrap();
    // A dry run is a `jobs.insert`, which nests the session in its configuration.
    let session = |index: usize| requests[index].connection_properties().clone();
    assert_eq!(session(3), json!([{"key": "session_id", "value": "mock-session"}]));
    assert_eq!(session(4), serde_json::Value::Null);
    assert_eq!(
        exchange(&requests),
        "BEGIN, INSERT 42, COMMIT, INSERT 43, INSERT 43, BEGIN, INSERT 43, ROLLBACK, END fresh"
    );
}

/// A committed transaction leaves its session for the next one, and BigQuery may end that session
/// before then (after 24 idle hours). Nothing of the transaction is lost with it, so the next
/// statement begins its transaction in a new session instead of failing.
#[test]
fn an_expired_session_is_replaced_at_begin() {
    let (mut connection, requests) = connection_with_open_transaction_then(
        [vec![(200, complete()), (400, session_expired())], a_fresh_session()].concat(),
    );
    connection.commit().unwrap();

    execute(&mut connection, INSERT).unwrap();
    drop(connection);

    assert_exchange(requests, "COMMIT, BEGIN, BEGIN, INSERT 43, ROLLBACK, END fresh");
}

/// BigQuery ends a session asynchronously, so it can accept a transaction's `BEGIN` and then refuse
/// the statement that sent it. The statement is not run again. Its error says that nothing ran, the
/// commit or rollback that the caller owes reports the lost transaction, and the next statement
/// begins one in a new session.
#[test]
fn a_session_that_ends_after_begin_fails_the_statement() {
    for finish in ["COMMIT", "ROLLBACK"] {
        let ended = (400, session_expired());
        let (mut connection, requests) = connection_with_open_transaction_then(
            [
                vec![
                    (200, complete()),
                    (200, complete()),
                    ended.clone(),
                    ended.clone(),
                    ended,
                ],
                a_fresh_session(),
            ]
            .concat(),
        );
        connection.commit().unwrap();
        let failure = execute(&mut connection, INSERT).unwrap_err();
        assert_message(
            &failure,
            &[
                "has expired",
                "ended before this query ran",
                "run the whole transaction again",
            ],
        );
        let lost = if finish == "COMMIT" {
            connection.commit()
        } else {
            connection.rollback()
        }
        .unwrap_err();
        assert_failure(
            &lost,
            Status::InvalidState,
            &[
                "its session expired, which rolled it back",
                "next statement starts a new transaction",
            ],
        );
        execute(&mut connection, INSERT).unwrap();
        drop(connection);

        assert_exchange(
            requests,
            &format!("COMMIT, BEGIN, INSERT 43, {finish}, END mock, BEGIN, INSERT 43, ROLLBACK, END fresh"),
        );
    }
}

/// Two failures with the same message do not say that nothing ran: a script that the session's end
/// stopped partway, and a refused replay of a statement whose first answer was lost.
#[test]
fn an_ended_session_may_have_run_the_statement() {
    let script = "INSERT dataset.table VALUES (43); COMMIT TRANSACTION";
    for (sql, sent, answers) in [
        (
            script,
            "INSERT dataset.table VALUES (43); COMMIT TRANSACTION, ",
            vec![(
                400,
                error_body(
                    "invalidQuery",
                    "Session mock-session has expired and is no longer available. at [2:1]",
                ),
            )],
        ),
        (
            INSERT,
            "INSERT 43, ",
            vec![
                (503, error_body("backendError", "unavailable")),
                (400, session_expired()),
            ],
        ),
    ] {
        let attempts = answers.len();
        let (mut connection, requests) =
            connection_with_open_transaction_then([answers, vec![(200, complete()); 2]].concat());
        let failure = execute(&mut connection, sql).unwrap_err();
        assert_message(&failure, &["has expired and is no longer available"]);
        assert_message_omits(&failure, &["before this query ran"]);
        drop(connection);
        assert_exchange(requests, &format!("{}ROLLBACK, END mock", sent.repeat(attempts)));
    }
}

/// Releasing a manual-commit connection rolls its transaction back, so a statement that outlives
/// it must refuse to run rather than silently autocommit what its caller meant for a transaction.
#[test]
fn a_statement_outliving_manual_commit_is_refused() {
    let (endpoint, requests) = capture_requests(Vec::new());
    let mut connection = test_connection_at(&endpoint);
    set_option(&mut connection, OptionConnection::AutoCommit, false);
    let mut statement = connection.new_statement().unwrap();
    drop(connection);

    statement.set_sql_query("INSERT dataset.table VALUES (42)").unwrap();
    let failure = statement.execute_update().unwrap_err();
    assert_failure(
        &failure,
        Status::InvalidState,
        &["was released with autocommit disabled"],
    );
    assert!(requests.join().unwrap().is_empty());
}

/// Without `bigquery.location`, BigQuery creates a session in the US, and every query in it then
/// fails on data elsewhere with `Access Denied` (verified live with an EU dataset). The session
/// is created in the default dataset's location instead; the queries in it need none. A dataset
/// that cannot be read leaves the location to BigQuery, and its failure to the queries that use it.
#[test]
fn a_session_starts_in_the_default_datasets_location() {
    for (dataset, location) in [
        ((200, json!({"location": "europe-west4"})), Some("europe-west4")),
        ((404, not_found_response()), None),
    ] {
        let mut responses = vec![dataset, (200, session_created("mock-session"))];
        responses.extend(std::iter::repeat_n((200, complete()), 3));
        let (endpoint, requests) = capture_statements(responses);
        let mut connection = unlocated_connection_with_dataset(&endpoint);
        open_transaction(&mut connection);
        drop(connection);

        let requests = requests.join().unwrap();
        assert!(
            requests[0]
                .path()
                .contains("/projects/fixture-project/datasets/analytics?fields=location"),
            "{}",
            requests[0].path()
        );
        assert_eq!(exchange(&requests), "BEGIN, INSERT 42, ROLLBACK, END mock");
        assert!(creates_a_session(&requests[1]));
        assert_eq!(requests[1].body["jobReference"]["location"].as_str(), location);
        for request in &requests[2..] {
            for body in [&request.body, &request.body["jobReference"]] {
                assert!(body.get("location").is_none(), "{}", request.sql());
            }
        }
    }
}

/// A connection without `bigquery.location` whose default dataset is `analytics`.
fn unlocated_connection_with_dataset(endpoint: &str) -> crate::BigQueryConnection {
    crate::test_support::driver::test_connection_with(
        endpoint,
        [
            (BigQueryDatabaseOption::Location.into(), "".into()),
            (BigQueryDatabaseOption::DatasetId.into(), "analytics".into()),
        ],
    )
}

/// The two ends of a request a [`holding`] mock is sitting on.
struct Held {
    seen: std::sync::mpsc::Receiver<()>,
    resume: std::sync::mpsc::SyncSender<()>,
}

impl Held {
    /// Cancels through `cancel` once the request arrives, then lets it finish.
    fn cancel_with(self, cancel: Box<dyn adbc_core::CancelHandle>) -> thread::JoinHandle<()> {
        thread::spawn(move || {
            self.seen.recv().unwrap();
            cancel.try_cancel().unwrap();
            self.resume.send(()).unwrap();
        })
    }
}

/// A mock of `count` statements that opens a session and holds `sql`, when run in that session,
/// until told to answer it.
fn holding(sql: &'static str, count: usize) -> (String, CapturedServer, Held) {
    let (arrived, seen) = std::sync::mpsc::sync_channel(0);
    let (resume, resumed) = std::sync::mpsc::sync_channel(0);
    let (endpoint, requests) = capture_statements_responding(count, move |request| {
        if creates_a_session(request) {
            return Some((200, session_created("mock-session")));
        }
        if request.sql() == sql {
            arrived.send(()).unwrap();
            resumed.recv().unwrap();
        }
        Some((200, complete()))
    });
    (endpoint, requests, Held { seen, resume })
}

/// A `COMMIT` already sent can land after its caller is cancelled. Reporting it cancelled would
/// leave the transaction active in the driver while BigQuery autocommits every later statement in
/// the session, so a cancel waits for the commit and the next statement begins a new transaction.
#[test]
fn a_cancel_during_commit_waits_for_its_outcome() {
    let (endpoint, requests, held) = holding("COMMIT TRANSACTION", 7);
    let mut connection = test_connection_at(&endpoint);
    open_transaction(&mut connection);
    let canceller = held.cancel_with(connection.get_cancel_handle());

    connection.commit().unwrap();
    canceller.join().unwrap();
    execute(&mut connection, INSERT).unwrap();
    drop(connection);

    assert_exchange(requests, "COMMIT, BEGIN, INSERT 43, ROLLBACK, END mock");
}

/// A `BEGIN` BigQuery refuses in the session a committed transaction left leaves nothing
/// started, so the session, with its temporary tables and variables, stays for the next
/// statement instead of being ended.
#[test]
fn a_refused_begin_keeps_the_session() {
    let (mut connection, requests) = connection_with_open_transaction_then(
        [
            vec![(200, complete()), (400, error_body("invalidQuery", "mock refusal"))],
            vec![(200, complete()); 4],
        ]
        .concat(),
    );
    connection.commit().unwrap();
    assert_message(&execute(&mut connection, INSERT).unwrap_err(), &["mock refusal"]);
    execute(&mut connection, INSERT).unwrap();
    drop(connection);

    assert_exchange(requests, "COMMIT, BEGIN, BEGIN, INSERT 43, ROLLBACK, END mock");
}

/// A cancel that lands while `BEGIN` is in flight in the session a committed transaction left
/// waits for it: once sent it can begin the transaction, which the driver must then know about.
/// The statement reports the cancel, and the next one runs in the transaction that began. (A
/// `BEGIN` that creates its session can be cancelled, since the driver then ends that session.)
#[test]
fn a_cancel_during_begin_keeps_its_transaction() {
    let (endpoint, requests, held) = holding("BEGIN TRANSACTION", 7);
    let mut connection = test_connection_at(&endpoint);
    open_transaction(&mut connection);
    connection.commit().unwrap();
    let mut statement = connection.new_statement().unwrap();
    statement.set_sql_query(INSERT).unwrap();
    let canceller = held.cancel_with(statement.get_cancel_handle());

    let failure = statement.execute_update().unwrap_err();
    canceller.join().unwrap();
    assert_eq!(failure.status, Status::Cancelled, "{failure}");
    statement.execute_update().unwrap();
    drop(statement);
    drop(connection);

    assert_exchange(requests, "COMMIT, BEGIN, INSERT 43, ROLLBACK, END mock");
}

/// The answers to a `COMMIT` that meets a server error on every attempt and whose job never
/// appears, which leaves BigQuery's verdict unknown.
fn commit_without_a_verdict() -> Vec<(u16, serde_json::Value)> {
    let unavailable = error_body("backendError", "Service unavailable");
    let mut answers = vec![(503, unavailable); crate::rest::retry::MAX_ATTEMPTS as usize];
    answers.extend(vec![
        (404, not_found_response());
        crate::rest::retry::MAX_ATTEMPTS as usize
    ]);
    answers
}

/// Re-enabling autocommit commits the open transaction. When that finds the transaction gone, or
/// gets no verdict, the caller learns it, the session is ended, and autocommit is still enabled.
#[test]
fn enabling_autocommit_reports_a_failed_commit() {
    for (commit, status, problem) in [
        (
            vec![(400, transaction_lost())],
            Status::InvalidState,
            "No active transaction found",
        ),
        (
            commit_without_a_verdict(),
            Status::IO,
            "did not say whether the transaction was committed",
        ),
    ] {
        let (mut connection, requests) =
            connection_with_open_transaction_then([commit, vec![(200, complete())]].concat());
        let failure = set_option_error(&mut connection, OptionConnection::AutoCommit, "true");
        assert_failure(&failure, status, &[problem, "autocommit is now enabled"]);
        assert_eq!(
            option_string(&connection, OptionConnection::AutoCommit),
            ADBC_OPTION_VALUE_ENABLED
        );
        drop(connection);
        assert!(exchange(&requests.join().unwrap()).ends_with(", END mock"));
    }
}

/// BigQuery does not deduplicate `BEGIN`, `COMMIT` or `ROLLBACK` by `jobs.query` request ID, so
/// replaying one whose answer was lost runs it again, and the second run's failure hides that the
/// first took effect (verified live). A job ID does hold: the replay answers 409, and the job says
/// what happened. Serves `count` requests, running `lost` once and losing its first answer.
///
/// Every job names `mock-session`, so a lost `BEGIN` that created it is recovered with it.
fn bigquery_losing_the_answer_to(lost: &'static str, count: usize) -> (String, CapturedServer) {
    let mut ran = false;
    capture_statements_responding(count, move |request| {
        if request.line.starts_with("GET") {
            let job = request.path().rsplit('/').next().unwrap();
            let session = json!({"statistics": {"sessionInfo": {"sessionId": "mock-session"}}});
            return Some(done_job(job.split('?').next().unwrap(), session));
        }
        if request.sql() != lost {
            return Some((
                200,
                if creates_a_session(request) {
                    session_created("mock-session")
                } else {
                    complete()
                },
            ));
        }
        if !std::mem::replace(&mut ran, true) {
            return None;
        }
        Some(match request.body["jobReference"]["jobId"].as_str() {
            Some(job) => (
                409,
                error_body("duplicate", &format!("Already Exists: Job fixture-project:EU.{job}")),
            ),
            None => (400, transaction_lost()),
        })
    })
}

/// A lost answer leaves the statement run exactly once, under one job, and reports what it did:
/// the caller sees neither a transaction it committed as lost nor one it began as refused.
#[test]
fn a_lost_control_answer_is_recovered() {
    for (lost, rollback) in [
        ("BEGIN TRANSACTION", false),
        ("COMMIT TRANSACTION", false),
        ("ROLLBACK TRANSACTION", true),
    ] {
        let (endpoint, requests) = bigquery_losing_the_answer_to(lost, 6);
        let mut connection = test_connection_at(&endpoint);
        open_transaction(&mut connection);
        if rollback {
            connection.rollback().unwrap();
        } else {
            connection.commit().unwrap();
        }
        drop(connection);

        let requests = requests.join().unwrap();
        let attempts = requests
            .iter()
            .filter(|request| request.line.starts_with("POST") && request.sql() == lost)
            .map(|request| request.body["jobReference"]["jobId"].as_str().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(attempts, [attempts[0]; 2], "{lost}");
    }
}

/// Answers every run of `sql` in `mock-session` and every `GET` through `answer`. Serves `count`
/// requests, handing out two sessions.
fn bigquery_giving_no_verdict_on(
    sql: &'static str,
    count: usize,
    mut answer: impl FnMut(&CapturedRequest) -> Option<(u16, serde_json::Value)> + Send + 'static,
) -> (String, CapturedServer) {
    let mut sessions = vec!["fresh-session", "mock-session"];
    capture_statements_responding(count, move |request| {
        if request.line.starts_with("GET") {
            return answer(request);
        }
        if creates_a_session(request) {
            return Some((200, session_created(sessions.pop().unwrap())));
        }
        if request.sql() == sql && request.connection_properties()[0]["value"] == "mock-session" {
            return answer(request);
        }
        Some((200, complete()))
    })
}

/// A statement whose job BigQuery accepted but never shows: its first answer is lost, the replay's
/// 409 names the job, and `jobs.get` keeps answering 404 through the propagation delay.
fn a_lost_answer_and_an_invisible_job()
-> impl FnMut(&CapturedRequest) -> Option<(u16, serde_json::Value)> + Send + 'static {
    let mut sent = false;
    move |request| {
        if request.line.starts_with("GET") {
            return Some((404, not_found_response()));
        }
        if !std::mem::replace(&mut sent, true) {
            return None;
        }
        let job = request.body["jobReference"]["jobId"].as_str().unwrap();
        let message = format!("Already Exists: Job fixture-project:EU.{job}");
        Some((409, error_body("duplicate", &message)))
    }
}

/// A `COMMIT` without a verdict may still have landed. Keeping the transaction active would then let
/// later statements autocommit unseen, so the session is ended, the caller is told that the outcome is
/// unknown, and the next statement begins in a fresh session.
#[test]
fn a_commit_without_a_verdict_ends_the_session() {
    let commit = "COMMIT TRANSACTION";
    let attempts = crate::rest::retry::MAX_ATTEMPTS as usize;
    let unavailable = |request: &CapturedRequest| {
        Some(if !request.line.starts_with("GET") {
            (503, error_body("backendError", "Service unavailable"))
        } else if request.path().contains("/jobs/") {
            (404, not_found_response())
        } else {
            (403, error_body("accessDenied", "needs bigquery.jobs.list"))
        })
    };
    for (connect, commits, (endpoint, requests)) in [
        (
            test_connection_at as fn(&str) -> crate::BigQueryConnection,
            attempts,
            bigquery_giving_no_verdict_on(commit, 7 + 2 * attempts, unavailable),
        ),
        // Without a location the job is searched for, and a principal without `bigquery.jobs.list`
        // is refused the search. That refusal is about the listing, not the commit.
        (
            unlocated_connection_at,
            attempts,
            bigquery_giving_no_verdict_on(commit, 18, unavailable),
        ),
        // The 409 proves the job exists, so a job `jobs.get` cannot see yet says nothing about the
        // commit.
        (
            test_connection_at,
            2,
            bigquery_giving_no_verdict_on(commit, 14, a_lost_answer_and_an_invisible_job()),
        ),
    ] {
        let mut connection = connect(&endpoint);
        open_transaction(&mut connection);
        assert_failure(
            &connection.commit().unwrap_err(),
            Status::IO,
            &[
                "did not say whether the transaction was committed",
                "The session was ended",
                "next statement starts a new transaction",
            ],
        );
        execute(&mut connection, INSERT).unwrap();
        drop(connection);
        let commits = "COMMIT, ".repeat(commits);
        assert_exchange(
            requests,
            &format!("{commits}END mock, BEGIN, INSERT 43, ROLLBACK, END fresh"),
        );
    }
}

/// Kept, a session whose `BEGIN` landed would hold an open transaction the driver does not know
/// of, and every later `BEGIN` there would be refused with "Only one transaction at a time".
#[test]
fn a_begin_without_a_verdict_ends_the_session() {
    let (endpoint, requests) =
        bigquery_giving_no_verdict_on("BEGIN TRANSACTION", 15, a_lost_answer_and_an_invisible_job());
    let mut connection = test_connection_at(&endpoint);
    open_transaction(&mut connection);
    connection.commit().unwrap();

    let failure = execute(&mut connection, INSERT).unwrap_err();
    assert_failure(&failure, Status::IO, &["whether the transaction began is unknown"]);
    assert_job_link_last(&failure);
    execute(&mut connection, INSERT).unwrap();
    drop(connection);
    assert_exchange(
        requests,
        "COMMIT, BEGIN, BEGIN, END mock, BEGIN, INSERT 43, ROLLBACK, END fresh",
    );
}

/// A job that reports its own failure is a verdict: the transaction stays open for a retry or a
/// rollback, and the next statement joins it without a `BEGIN`.
#[test]
fn a_commit_bigquery_refused_keeps_the_transaction() {
    let mut then = vec![(200, complete()); 4];
    then[0] = (400, error_body("invalidQuery", "mock refusal"));
    let (mut connection, requests) = connection_with_open_transaction_then(then);
    let failure = connection.commit().unwrap_err();
    assert_message(&failure, &["mock refusal"]);
    assert_message_omits(&failure, &["session was ended"]);
    execute(&mut connection, INSERT).unwrap();
    drop(connection);
    assert_exchange(requests, "COMMIT, INSERT 43, ROLLBACK, END mock");
}

/// A `COMMIT TRANSACTION` in the caller's SQL runs on `jobs.query`, so losing its answer reports
/// "No active transaction found" from the replay. That answer proves the session has no
/// transaction, so the next statement begins one rather than autocommitting there unseen. It says
/// nothing of the lost attempt, which may have committed: a host that took it for a refusal and
/// ran the transaction again would duplicate its writes.
#[test]
fn a_lost_transaction_makes_the_next_statement_begin() {
    let (endpoint, requests) = bigquery_losing_the_answer_to("COMMIT TRANSACTION", 8);
    let mut connection = test_connection_at(&endpoint);
    open_transaction(&mut connection);
    let failure = execute(&mut connection, "COMMIT TRANSACTION").unwrap_err();
    assert_message(
        &failure,
        &[
            "No active transaction found",
            "BigQuery may still have run this statement",
        ],
    );
    assert_message_omits(&failure, &["BigQuery rejected the query"]);
    execute(&mut connection, INSERT).unwrap();
    drop(connection);
    assert_exchange(requests, "COMMIT, COMMIT, BEGIN, INSERT 43, ROLLBACK, END mock");
}

/// `CALL BQ.ABORT_SESSION` queues behind whatever its session is running, and no one can cancel
/// it, so the caller stops waiting for it. The job keeps running, so the session may yet end, and
/// the caller claims neither outcome.
#[test]
fn an_unanswered_session_end_does_not_block() {
    let (release, released) = std::sync::mpsc::channel();
    let (endpoint, requests) = capture_statements_responding(4, move |request| {
        if creates_a_session(request) {
            return Some((200, session_created("mock-session")));
        }
        if request.sql() == "COMMIT TRANSACTION" {
            return Some((400, transaction_lost()));
        }
        if request.sql().starts_with("CALL") {
            released.recv().unwrap();
        }
        Some((200, complete()))
    });
    let mut connection = test_connection_at(&endpoint);
    open_transaction(&mut connection);

    let failure = connection.commit().unwrap_err();
    release.send(()).unwrap();
    assert_message(
        &failure,
        &["could not confirm that the session ended", "keeps its locks"],
    );
    assert_message_omits(&failure, &["session was ended", "could not end the session"]);
    assert_exchange(requests, "COMMIT, END mock");
}

/// BigQuery refusing to end the session proves it lives on, unlike a wait that ran out.
#[test]
fn a_refused_session_end_says_the_session_lives_on() {
    let (mut connection, requests) = connection_with_open_transaction_then(vec![
        (400, transaction_lost()),
        (403, error_body("accessDenied", "mock refusal")),
    ]);
    let failure = connection.commit().unwrap_err();
    assert_message(&failure, &["could not end the session", "keeps its locks"]);
    assert_exchange(requests, "COMMIT, END mock");
}

/// A session placed by its default dataset's location runs its jobs there, where `jobs.get`
/// without a location answers 404 (verified live in `asia-northeast1`). A commit whose answers were
/// all lost is then found among the caller's recent jobs.
#[test]
fn a_lost_regional_commit_is_found() {
    let mut job = String::new();
    let (endpoint, requests) = bigquery_giving_no_verdict_on("COMMIT TRANSACTION", 16, move |request| {
        let path = request.path();
        let resource = |job: &str| {
            json!({
                "jobReference": {"projectId": "fixture-project", "jobId": job, "location": "asia-northeast1"},
                "status": {"state": "DONE"}
            })
        };
        Some(if !request.line.starts_with("GET") {
            job = request.body["jobReference"]["jobId"].as_str().unwrap().to_owned();
            (503, error_body("backendError", "Service unavailable"))
        } else if path.contains("/datasets/analytics") {
            ok(json!({"location": "asia-northeast1"}))
        } else if path.contains("/jobs?") {
            ok(json!({"jobs": [resource(&job)]}))
        } else if path.ends_with(&format!("/jobs/{job}?location=asia-northeast1")) {
            ok(resource(&job))
        } else {
            (404, not_found_response())
        })
    });
    let mut connection = unlocated_connection_with_dataset(&endpoint);
    open_transaction(&mut connection);
    connection.commit().unwrap();
    drop(connection);

    let commits = "COMMIT, ".repeat(crate::rest::retry::MAX_ATTEMPTS as usize);
    assert_exchange(requests, &format!("{commits}END mock"));
}

/// A `COMMIT TRANSACTION` statement in the caller's SQL ends BigQuery's transaction, so the next
/// statement must begin a new one in the same session rather than autocommit there unseen.
#[test]
fn a_commit_statement_makes_the_next_one_begin() {
    let mut then = vec![(200, complete()); 5];
    then[0].1["statementType"] = json!("COMMIT_TRANSACTION");
    let (mut connection, requests) = connection_with_open_transaction_then(then);
    execute(&mut connection, "COMMIT TRANSACTION").unwrap();
    execute(&mut connection, INSERT).unwrap();
    drop(connection);

    assert_exchange(requests, "COMMIT, BEGIN, INSERT 43, ROLLBACK, END mock");
}

#[test]
fn an_uninspectable_script_blocks_further_sql() {
    let script = "COMMIT TRANSACTION; SELECT 1";
    let mut completed = complete();
    completed["statementType"] = json!("SCRIPT");
    let (mut connection, requests) = connection_with_open_transaction_then(vec![
        ok(completed),
        (403, error_body("accessDenied", "jobs.list denied")),
        (400, transaction_lost()),
        ok(complete()),
        ok(session_created("new-session")),
        ok(complete()),
        ok(complete()),
        ok(complete()),
    ]);
    execute(&mut connection, script).unwrap();
    let failure = execute(&mut connection, INSERT).unwrap_err();
    assert_failure(&failure, Status::InvalidState, &["transaction state is unknown"]);
    assert_eq!(connection.rollback().unwrap_err().status, Status::InvalidState);
    execute(&mut connection, "INSERT dataset.table VALUES (44)").unwrap();
    drop(connection);
    assert_exchange(
        requests,
        "COMMIT TRANSACTION; SELECT 1, ROLLBACK, END mock, BEGIN, INSERT 44, ROLLBACK, END new",
    );
}
