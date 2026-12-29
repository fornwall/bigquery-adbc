use std::collections::HashMap;
use std::iter;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use adbc_core::CancelHandle as _;
use adbc_core::error::Status;
use adbc_core::options::IngestMode;
use arrow_array::{
    Array, ArrayRef, Date32Array, Int64Array, NullArray, RecordBatch, RecordBatchIterator, RecordBatchReader,
    StringArray,
};
use arrow_schema::{ArrowError, DataType, Field, Schema};
use serde_json::{Value as JsonValue, json};

use crate::cancellation::{Cancellation, Operation, OperationCancelHandle};
use crate::clients::ClientState;
use crate::connection::Namespace;
use crate::error::{DETAIL_HTTP_STATUS, DETAIL_REASON};
use crate::identifiers::ProjectIdentifier;
use crate::ingest::{IngestContext, IngestOptions, execute_ingest, resolve_table, validate_ingest};
use crate::query::ExecutionContext;
use crate::rest::metadata::TableId;
use crate::runtime::{SharedRuntime, new_runtime};
use crate::storage_api::APPEND_TIMEOUT;
use crate::test_support::cancellation::operation;
use crate::test_support::errors::{assert_failure, assert_message, assert_message_omits};
use crate::test_support::grpc::{
    ABORTED, ALREADY_EXISTS, Gate, INVALID_ARGUMENT, MockPlan, NOT_FOUND, StorageMock, UNAVAILABLE, UNKNOWN,
};
use crate::test_support::http::{
    CapturedRequest, CapturedServer, capture_requests, capture_requests_gated, capture_requests_responding, error_body,
    ok,
};

use IngestMode::{Append, Create, CreateAppend, Replace};

/// Runs an ingest without rows: all that another would do, except to write them.
fn without_rows(context: &IngestContext<'_>, mode: IngestMode) -> adbc_core::error::Result<()> {
    execute_ingest(*context, &target_options(mode), reading(one_id_batch().slice(0, 0))).map(drop)
}

const TARGET: TableId<'static> = TableId {
    project_id: "project",
    dataset_id: "dataset",
    table_id: "events",
};

/// Options naming [`TARGET`] for an ingest in `mode`.
fn target_options(mode: IngestMode) -> IngestOptions {
    IngestOptions {
        mode,
        target_catalog: Some(ProjectIdentifier::try_new(TARGET.project_id).unwrap()),
        target_db_schema: Some(TARGET.dataset_id.to_owned()),
        target_table: Some(TARGET.table_id.to_owned()),
    }
}

/// Runs `run` in an ingest context over `clients`, billed to `billing-project`.
fn in_context<T>(
    runtime: &SharedRuntime,
    clients: &Arc<ClientState>,
    operation: &Operation,
    run: impl FnOnce(&IngestContext<'_>) -> T,
) -> T {
    let billing_project = ProjectIdentifier::try_new("billing-project").unwrap();
    let execution = ExecutionContext {
        runtime: runtime.clone(),
        state: clients.clone(),
        billing_project_id: Some(billing_project),
        location: Some("EU".into()),
        ..ExecutionContext::for_test(crate::test_support::UNREACHABLE_ENDPOINT)
    };
    run(&IngestContext {
        execution: &execution,
        operation,
    })
}

/// Runs `run` against the mock BigQuery at `endpoint`.
fn at_bigquery<T>(endpoint: &str, run: impl FnOnce(&IngestContext<'_>) -> T) -> T {
    let runtime = new_runtime().unwrap();
    let clients = ClientState::for_test_at(endpoint);
    let (_cancellation, operation) = operation(&runtime, clients.clone());
    let outcome = in_context(&runtime, &clients, &operation, run);
    operation.finish();
    outcome
}

/// Runs `run` against a mock BigQuery serving `responses`, and hands back what it captured.
fn against_bigquery<T>(
    responses: Vec<(u16, JsonValue)>,
    run: impl FnOnce(&IngestContext<'_>) -> T,
) -> (T, Vec<CapturedRequest>) {
    let (endpoint, captured) = capture_requests(responses);
    let outcome = at_bigquery(&endpoint, run);
    (outcome, captured.join().unwrap())
}

/// The `tables.get` answer for [`TARGET`] with columns `fields`.
fn table(fields: &JsonValue) -> JsonValue {
    json!({
        "tableReference": {"projectId": "project", "datasetId": "dataset", "tableId": "events"},
        "type": "TABLE",
        "schema": {"fields": fields},
    })
}

/// The `tables.get` answer for a table that takes the rows of [`one_id_batch`].
fn matching_table() -> (u16, JsonValue) {
    ok(table(&json!([{"name": "id", "type": "INTEGER", "mode": "REQUIRED"}])))
}

/// The `tables.get` answer for a table that does not.
fn differing_table() -> (u16, JsonValue) {
    ok(table(&json!([{"name": "other", "type": "STRING", "mode": "NULLABLE"}])))
}

/// The `tables.get` answer for a target that does not exist.
fn missing_table() -> (u16, JsonValue) {
    let body = json!({"error": {"code": 404, "message": "Not found: Table"}});
    (404, body)
}

/// One finished, empty `jobs.query` answer, which is what BigQuery returns for DDL.
fn ddl_answer() -> (u16, JsonValue) {
    ok(json!({
        "jobComplete": true,
        "jobReference": {"projectId": "billing-project", "jobId": "job-1"},
        "totalRows": "0",
        "schema": {"fields": []}
    }))
}

/// The HTTP method of each captured request.
fn methods(requests: &[CapturedRequest]) -> Vec<&str> {
    requests
        .iter()
        .map(|request| request.line.split(' ').next().unwrap())
        .collect()
}

/// The clients of a BigQuery mock serving up to `responses` and of a Storage Write mock.
fn mocks(
    responses: Vec<(u16, JsonValue)>,
    plan: MockPlan,
) -> (SharedRuntime, Arc<ClientState>, CapturedServer, StorageMock) {
    let (endpoint, server) = capture_requests(responses);
    let runtime = new_runtime().unwrap();
    let storage = StorageMock::start(&runtime, plan);
    let mut config = crate::clients::test_config();
    config.endpoints.bigquery = Some(endpoint.into());
    config.endpoints.storage = Some(storage.endpoint().into());
    let clients = ClientState::for_test_with(&config);
    (runtime, clients, server, storage)
}

/// Runs one whole ingest of what `reader` yields into [`TARGET`] in `mode`, against a
/// BigQuery mock serving up to `responses` and a Storage Write mock, and hands back the
/// outcome, the BigQuery requests sent, and the Storage Write mock.
fn ingest_against_mocks(
    responses: Vec<(u16, JsonValue)>,
    plan: MockPlan,
    mode: IngestMode,
    reader: Box<dyn RecordBatchReader + Send>,
) -> (adbc_core::error::Result<i64>, Vec<CapturedRequest>, StorageMock) {
    ingest_cancelled_at(None, responses, plan, mode, reader)
}

/// Like [`ingest_against_mocks`], but cancelled when something arrives at `gate`, which then opens
/// for good.
fn ingest_cancelled_at(
    gate: Option<Gate>,
    responses: Vec<(u16, JsonValue)>,
    plan: MockPlan,
    mode: IngestMode,
    reader: Box<dyn RecordBatchReader + Send>,
) -> (adbc_core::error::Result<i64>, Vec<CapturedRequest>, StorageMock) {
    let (runtime, clients, server, storage) = mocks(responses, plan);
    let (cancellation, operation) = operation(&runtime, clients.clone());
    if let Some(gate) = gate {
        runtime.spawn(async move {
            gate.0.notified().await;
            OperationCancelHandle(cancellation).try_cancel().unwrap();
            loop {
                gate.1.notify_one();
                gate.0.notified().await;
            }
        });
    }
    let outcome = in_context(&runtime, &clients, &operation, |context| {
        execute_ingest(*context, &target_options(mode), reader)
    });
    operation.finish();
    (outcome, server.stop(), storage)
}

/// A reader that yields what `batches` does.
fn streaming(
    mut batches: impl Iterator<Item = Result<RecordBatch, ArrowError>> + Send + 'static,
) -> Box<dyn RecordBatchReader + Send> {
    let first = batches.next().unwrap().unwrap();
    let schema = first.schema();
    Box::new(RecordBatchIterator::new(iter::once(Ok(first)).chain(batches), schema))
}

/// A reader that yields `batch`.
fn reading(batch: RecordBatch) -> Box<dyn RecordBatchReader + Send> {
    streaming(iter::once(Ok(batch)))
}

/// One batch holding `id` 1.
fn one_id_batch() -> RecordBatch {
    RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(vec![1])) as ArrayRef)]).unwrap()
}

/// The end of a source that fails.
fn broken() -> Result<RecordBatch, ArrowError> {
    Err(ArrowError::ComputeError("the source broke".to_owned()))
}

/// `StorageError.StorageErrorCode` numbers.
const TABLE_NOT_FOUND: i64 = 1;
const STREAM_ALREADY_COMMITTED: i64 = 2;
const INVALID_STREAM_STATE: i64 = 5;

/// The failure tells what the ingest did to its table, which decides how to retry. Appending is only
/// suggested when no row can be committed: after a commit without a verdict it could write each twice.
/// That a repeated commit was refused says nothing about the first.
#[test]
fn a_failed_ingest_says_what_it_left_behind() {
    use Status::{IO, InvalidArguments, InvalidData, InvalidState, NotFound, Unknown};

    // Without a plan for the commit, the source breaks.
    let fail = |mode, answers: &[(u16, JsonValue)], plan: Option<MockPlan>| {
        let batches = [Ok(one_id_batch()), broken()].into_iter();
        let reader = streaming(batches.take(if plan.is_some() { 1 } else { 2 }));
        // A cleanup would have received a valid answer.
        let staged = [answers, &[ddl_answer()]].concat();
        let (outcome, requests, storage) = ingest_against_mocks(staged, plan.unwrap_or_default(), mode, reader);
        let failure = outcome.unwrap_err();
        assert_eq!(requests.len(), answers.len(), "{failure}");
        assert_eq!(storage.finalized().0, Some(1));
        failure
    };
    let commit = |failures: &[u32], errors: Option<&[(i64, &'static str)]>| MockPlan {
        commit_failures: failures.to_vec(),
        commit_errors: errors.map(<[_]>::to_vec),
        ..MockPlan::default()
    };
    let refusal = Some(&[(INVALID_STREAM_STATE, "not finalized")][..]);
    // Another stream's commit is not this one's.
    let mixed = Some(&[(TABLE_NOT_FOUND, "no table"), (STREAM_ALREADY_COMMITTED, "")][..]);
    let no_table = format!("TABLE_NOT_FOUND on {TABLE}/streams/mock: no table; STREAM_ALREADY_COMMITTED");

    let created = [ok(json!({}))];
    let none = "none of its 1 rows were written, so the ingest can be retried";
    let retry = "the ingest committed no rows but kept the table it created, project.dataset.events; retry with \
                 adbc.ingest.mode=\"adbc.ingest.mode.append\", or drop the table and retry";
    let unknown = "whether its 1 rows were committed is unknown";
    let check = "the ingest kept the table it created, project.dataset.events; check its rows before any retry";
    for (failures, errors, status, says) in [
        (&[][..], refusal, InvalidState, [none, retry]),
        (&[INVALID_ARGUMENT], None, InvalidArguments, [none, retry]),
        (&[], mixed, NotFound, [&no_table, retry]),
        (&[], Some(&[][..]), IO, [unknown, check]),
        (&[UNKNOWN], None, Unknown, [unknown, check]),
        (&[UNAVAILABLE], refusal, InvalidState, [unknown, check]),
        (&[UNAVAILABLE, NOT_FOUND], None, NotFound, [unknown, check]),
    ] {
        let failure = fail(Create, &created, Some(commit(failures, errors)));
        assert_failure(&failure, status, &says);
        if says.contains(&check) {
            assert_message_omits(&failure, &["adbc.ingest.mode", "drop the table", "can be retried"]);
        }
    }

    let recreated = [differing_table(), ddl_answer()];
    let gone = "this replace had already recreated project.dataset.events with the bound schema, so its previous rows \
                are gone";
    let source = "the source broke";
    assert_failure(&fail(Create, &created, None), InvalidData, &[source, retry]);
    assert_failure(&fail(Replace, &recreated, None), InvalidData, &[source, gone]);
    let refused = fail(Replace, &recreated, Some(commit(&[], refusal)));
    assert_failure(&refused, InvalidState, &[none, gone]);
    // Nothing was truncated.
    let untouched = fail(Replace, &[matching_table()], None);
    assert!(untouched.message.ends_with(source), "{untouched}");
}

/// A cancel during the upload leaves the table as it was. A commit under way is awaited instead: if
/// it were reported as cancelled, a retry could write every row twice. Without a verdict it is not
/// repeated, and its outcome is unknown, unless a `replace` has already emptied the table.
#[test]
fn a_cancel_counts_until_the_commit() {
    const FINALIZE: &str = "FinalizeWriteStream";
    const COMMIT: &str = "BatchCommitWriteStreams";

    let cancelled = Err((Status::Cancelled, &[][..]));
    let unknown = "whether its 1 rows were committed is unknown";
    let emptied = "this replace had already emptied project.dataset.events";
    let unknown_and_emptied = Err((Status::Unknown, &[unknown, emptied][..]));
    for (mode, method, commit_failures, commits, expected) in [
        (Append, FINALIZE, vec![], 0, cancelled),
        (Replace, FINALIZE, vec![], 0, cancelled),
        (Append, COMMIT, vec![], 1, Ok(1)),
        (Append, COMMIT, vec![UNAVAILABLE], 1, Err((Status::IO, &[unknown]))),
        (Replace, COMMIT, vec![UNAVAILABLE], 2, Ok(1)),
        (Replace, COMMIT, vec![UNAVAILABLE, UNKNOWN], 2, unknown_and_emptied),
    ] {
        let case = format!("{mode:?}, {method}, {commit_failures:?}");
        let committing = method == COMMIT;
        let gate = Gate::default();
        // The count is wrong for a cancelled finalize, so that a wait for its answer is noticed.
        let finalized = i64::from(committing);
        let plan = MockPlan {
            call_gate: Some((method, gate.clone())),
            finalized_row_count: Some(finalized),
            commit_failures,
            ..MockPlan::default()
        };
        let answers = vec![matching_table(), ddl_answer()];
        let (outcome, requests, storage) =
            ingest_cancelled_at(Some(gate), answers, plan, mode, reading(one_id_batch()));
        match expected {
            Ok(rows) => assert_eq!(outcome.unwrap(), rows, "{case}"),
            Err((status, fragments)) => assert_failure(&outcome.unwrap_err(), status, fragments),
        }
        assert_eq!(storage.finalized(), (Some(finalized), committing), "{case}");
        assert_eq!(storage.calls("BatchCommitWriteStreams"), commits, "{case}");
        // A cancelled upload only read the table: nothing was truncated.
        let truncated = mode == Replace && committing;
        assert_eq!(requests.len(), 1 + usize::from(truncated), "{case}");
    }
}

/// A refusal for the configuration needs no answer from BigQuery, so it comes before any change. A
/// `replace` would otherwise have lost the old rows to it, and a `create` left an empty table.
#[test]
fn a_refused_configuration_changes_no_table() {
    for (mode, answers) in [
        (Create, vec![ok(json!({}))]),
        (Replace, vec![differing_table(), ddl_answer()]),
    ] {
        let (endpoint, server) = capture_requests(answers);
        let mut config = crate::clients::other_universe_config();
        config.endpoints.bigquery = Some(endpoint.into());
        let clients = ClientState::for_test_with(&config);
        let runtime = new_runtime().unwrap();
        let (_cancellation, operation) = operation(&runtime, clients.clone());
        let options = target_options(mode);
        let (dry_run, ingest) = in_context(&runtime, &clients, &operation, |context| {
            let batch = one_id_batch();
            let dry_run = validate_ingest(*context, &options, &batch.schema());
            (dry_run, execute_ingest(*context, &options, reading(batch)))
        });
        operation.finish();
        for failure in [dry_run.unwrap_err(), ingest.unwrap_err()] {
            assert_failure(&failure, Status::InvalidArguments, &["bigquery.storage_endpoint"]);
        }
        assert_eq!(methods(&server.stop()), [""; 0], "{mode:?}");
    }
}

/// The first batch is checked before its table is created or replaced: also past its first chunk, for
/// a value out of range, and for a row that is too large on its own.
#[test]
fn bad_data_is_refused_before_table_changes() {
    let texts = |values: [usize; 2]| Arc::new(StringArray::from_iter_values(values.map(|size| "x".repeat(size))));
    let oversized_row = RecordBatch::try_from_iter([("id", texts([5, 10_000_000]) as ArrayRef)]).unwrap();
    let late_invalid_value = RecordBatch::try_from_iter([
        ("label", texts([9_500_000, 1]) as ArrayRef),
        ("day", Arc::new(Date32Array::from(vec![0, 3_000_000]))),
    ])
    .unwrap();
    for (batch, status, cause) in [
        (oversized_row, Status::InvalidArguments, "input row 1 serializes"),
        (late_invalid_value, Status::InvalidData, "value at row 1 outside"),
    ] {
        for (mode, answers) in [
            (Create, vec![ok(json!({}))]),
            (Replace, vec![differing_table(), ddl_answer()]),
        ] {
            let (outcome, requests, storage) =
                ingest_against_mocks(answers, MockPlan::default(), mode, reading(batch.clone()));
            assert_failure(&outcome.unwrap_err(), status, &[cause]);
            assert_eq!(methods(&requests), [""; 0], "{mode:?}");
            assert_eq!(storage.write_calls(), (0, 0), "{mode:?}");
        }
    }
}

/// What the bound schema or the target rules out is refused before a row is read, by a dry run too.
/// Only an append looks at its target before that, and only once the bound schema has passed alone.
#[test]
fn an_unfit_schema_or_target_is_refused_before_any_row() {
    use Status::{AlreadyExists, InvalidArguments, NotFound, NotImplemented, Unauthorized};

    let id = |data_type| Schema::new(vec![Field::new("id", data_type, true)]);
    let untyped = || id(DataType::Null);
    let wide = HashMap::from([("pandas".to_owned(), "x".repeat(10_000_000))]);
    let oversized = id(DataType::Int64).with_metadata(wide);
    let (_, mut snapshot) = matching_table();
    snapshot["type"] = json!("SNAPSHOT");
    let denied = (403, error_body("accessDenied", "Access Denied"));

    let no_room = "leaving no room for rows";
    let no_type = "\"id\" has type Null";
    let missing = "BigQuery ingest target project.dataset.events does not exist";
    let not_found = "bound column \"id\" is not in the table";
    let not_a_table = "project.dataset.events is a SNAPSHOT, not a table";
    let unread = "failed to inspect BigQuery ingest target project.dataset.events";
    for (mode, answer, schema, status, cause) in [
        (Append, None, Schema::empty(), InvalidArguments, "has no fields"),
        (Replace, None, oversized.clone(), InvalidArguments, no_room),
        (Append, Some(matching_table()), oversized, InvalidArguments, no_room),
        // Only an append's table can type a column that holds only nulls.
        (Replace, None, untyped(), NotImplemented, no_type),
        (CreateAppend, Some(missing_table()), untyped(), NotImplemented, no_type),
        // The statuses adbc.h asks for.
        (Append, Some(missing_table()), untyped(), NotFound, missing),
        (Append, Some(differing_table()), untyped(), AlreadyExists, not_found),
        // Rather than that its REQUIRED column takes no nulls.
        (Append, Some(ok(snapshot)), untyped(), InvalidArguments, not_a_table),
        // Only a 404 means that there is no table to append to.
        (CreateAppend, Some(denied), id(DataType::Int64), Unauthorized, unread),
    ] {
        let options = target_options(mode);
        let answers: Vec<_> = answer.into_iter().collect();
        let (executed, _) = against_bigquery(answers.clone(), |context| {
            let reader = RecordBatchIterator::new([broken()], Arc::new(schema.clone()));
            execute_ingest(*context, &options, Box::new(reader)).map(drop)
        });
        let (validated, _) = against_bigquery(answers, |context| validate_ingest(*context, &options, &schema));
        for outcome in [executed, validated] {
            assert_failure(&outcome.unwrap_err(), status, &[cause]);
        }
    }
}

/// BigQuery can finish a statement that it was asked to cancel, or whose answer was lost, so the old
/// rows may be gone, also if it then refuses a replay. A statement it only refused left them.
#[test]
fn a_failed_replace_warns_about_the_old_rows() {
    for (existing, verb, done) in [
        (matching_table(), "empty", "emptied"),
        (differing_table(), "replace", "replaced"),
    ] {
        let denied = (403, error_body("accessDenied", "Access Denied"));
        for (answers, status) in [
            (vec![None], Status::Cancelled),
            (vec![None], Status::IO),
            (vec![None, Some((401, json!({})))], Status::Unauthenticated),
            (vec![Some(denied)], Status::Unauthorized),
        ] {
            let requests = 1 + answers.len();
            let mut answers = answers.into_iter();
            let statement: Arc<OnceLock<Arc<Cancellation>>> = Arc::default();
            let (cancelled, existing) = (statement.clone(), existing.clone());
            let (endpoint, server) = capture_requests_responding(requests, move |request| {
                if request.line.starts_with("GET") {
                    return Some(existing.clone());
                }
                if status == Status::Cancelled {
                    let cancellation = cancelled.get().unwrap().clone();
                    OperationCancelHandle(cancellation).try_cancel().unwrap();
                }
                answers.next().flatten()
            });
            let runtime = new_runtime().unwrap();
            let clients = ClientState::for_test_at(&endpoint);
            let (cancellation, operation) = operation(&runtime, clients.clone());
            assert!(statement.set(cancellation).is_ok());
            let failure =
                in_context(&runtime, &clients, &operation, |context| without_rows(context, Replace)).unwrap_err();
            operation.finish();
            server.served(requests);
            let failed = format!("failed to {verb} BigQuery ingest target project.dataset.events");
            assert_failure(&failure, status, &[&failed]);
            let warning = format!(
                "BigQuery may still have {done} project.dataset.events, in which case its previous rows are gone"
            );
            assert_eq!(
                failure.message.contains(&warning),
                status != Status::Unauthorized,
                "{failure}"
            );
        }
    }
}

/// The `TRUNCATE` before a `replace`'s commit runs outside cancellation, so only BigQuery can
/// end it: queued behind a busy reservation it would otherwise hold the statement forever. It
/// carries a job timeout of the driver's own, which no option named in the failure can change,
/// and the failure says the new rows went uncommitted, ahead of the job's console link once the
/// job is known. The old rows may be gone unless BigQuery says that the job failed.
#[test]
fn a_failed_truncate_commits_nothing() {
    let stopped = json!({
        "reason": "stopped",
        "message": "Job execution was cancelled: Job timed out after 600 sec"
    });
    let job = json!({"projectId": "billing-project", "jobId": "job-1", "location": "EU"});
    let link = " (Query: https://console.cloud.google.com/bigquery?project=billing-project\
                &j=bq:EU:job-1&page=queryresults)";
    let accepted = ok(json!({"jobComplete": false, "jobReference": job}));
    let denied = (403, error_body("accessDenied", "Access Denied"));
    for (answers, status, may_be_empty, ending) in [
        (
            vec![(499, json!({"error": {"errors": [stopped]}}))],
            Status::Timeout,
            true,
            "",
        ),
        (
            vec![
                accepted.clone(),
                ok(json!({"jobComplete": true, "jobReference": job, "errors": [stopped]})),
                ok(json!({"jobReference": job, "status": {"state": "DONE", "errorResult": stopped}})),
            ],
            Status::Timeout,
            false,
            link,
        ),
        // Neither the results nor the job can be read.
        (vec![accepted, denied.clone(), denied], Status::Unauthorized, true, link),
    ] {
        let (outcome, requests, storage) = ingest_against_mocks(
            [vec![matching_table()], answers].concat(),
            MockPlan::default(),
            Replace,
            reading(one_id_batch()),
        );
        let failure = outcome.unwrap_err();
        assert_failure(
            &failure,
            status,
            &["failed to empty BigQuery ingest target project.dataset.events"],
        );
        let warning =
            "; BigQuery may still have emptied project.dataset.events, in which case its previous rows are gone";
        assert_eq!(failure.message.contains(warning), may_be_empty, "{failure}");
        assert!(
            failure
                .message
                .ends_with(&format!("none of this ingest's rows were committed{ending}")),
            "{}",
            failure.message
        );
        assert_message_omits(&failure, &["bigquery.query.job_timeout"]);
        assert_eq!(requests[1].sql(), "TRUNCATE TABLE `project.dataset.events`");
        assert_eq!(requests[1].body["jobTimeoutMs"], json!("600000"));
        assert_eq!(storage.finalized(), (Some(1), false));
    }
}

/// An append of a column pandas typed `Null` (it holds only nulls) fills the table's column of
/// that name with NULLs, reading the table once, both to type the column and to plan.
#[test]
fn a_null_column_is_appended_as_the_tables_type() {
    let existing = table(&json!([
        {"name": "id", "type": "INTEGER", "mode": "REQUIRED"},
        {"name": "note", "type": "STRING", "mode": "NULLABLE"},
    ]));
    let batch = RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef),
        ("note", Arc::new(NullArray::new(2)) as ArrayRef),
    ])
    .unwrap();
    let (outcome, requests, storage) =
        ingest_against_mocks(vec![ok(existing)], MockPlan::default(), Append, reading(batch));
    assert_eq!(outcome.unwrap(), 2);
    assert_eq!(storage.finalized(), (Some(2), true));
    assert_eq!(methods(&requests), ["GET"]);
}

/// An input without rows does the same to its table, but needs no stream, and a cancel can still stop
/// its `TRUNCATE`. A table that another writer creates after the lookup is used as if it was found.
#[test]
fn every_mode_prepares_its_table_and_commits() {
    let created = || ok(json!({}));
    let conflict = || (409, error_body("duplicate", "Already Exists: Table"));
    let raced = || vec![missing_table(), conflict(), matching_table(), ddl_answer()];
    let truncate = "TRUNCATE TABLE `project.dataset.events`";
    // One statement: a DELETE and an INSERT of the table could end in between.
    let recreate = "CREATE OR REPLACE TABLE `project.dataset.events` (`id` INT64 NOT NULL)";
    for (mode, answers, sent, ddl) in [
        (Append, vec![matching_table()], "GET", ""),
        (CreateAppend, vec![matching_table()], "GET", ""),
        (CreateAppend, vec![missing_table(), created()], "GET POST", ""),
        (CreateAppend, raced(), "GET POST GET", ""),
        (Create, vec![created()], "POST", ""),
        (Replace, vec![missing_table(), created()], "GET POST", ""),
        (Replace, vec![matching_table(), ddl_answer()], "GET POST", truncate),
        (Replace, raced(), "GET POST GET POST", truncate),
        (Replace, vec![differing_table(), ddl_answer()], "GET POST", recreate),
    ] {
        for (rows, finalized) in [(1, (Some(1), true)), (0, (None, false))] {
            let input = reading(one_id_batch().slice(0, rows));
            let (outcome, requests, storage) = ingest_against_mocks(answers.clone(), MockPlan::default(), mode, input);
            assert_eq!(outcome.unwrap(), finalized.0.unwrap_or(0), "{mode:?}");
            assert_eq!(methods(&requests).join(" "), sent, "{mode:?}");
            assert_eq!(storage.finalized(), finalized, "{mode:?}");
            if !ddl.is_empty() {
                let request = requests.last().unwrap();
                assert_eq!((request.sql(), &request.body["location"]), (ddl, &json!("EU")));
                let uncancellable = !request.body["jobTimeoutMs"].is_null();
                assert_eq!(uncancellable, ddl == truncate && rows == 1, "{ddl}");
            }
        }
    }
}

/// The schema that arrived is the clue to what the source did.
#[test]
fn a_batch_of_another_schema_ends_the_ingest() {
    let other = RecordBatch::try_from_iter([("id", Arc::new(StringArray::from(vec!["1"])) as ArrayRef)]).unwrap();
    let batches = [Ok(one_id_batch()), Ok(other)];
    let (outcome, storage) = ingest_from(MockPlan::default(), streaming(batches.into_iter()));
    let cause = "changed schema mid-stream: expected ";
    assert_failure(&outcome.unwrap_err(), Status::InvalidData, &[cause, "Int64", "Utf8"]);
    assert_eq!(storage.finalized(), (Some(1), false));
}

/// `CREATE OR REPLACE TABLE` would replace a view too.
#[test]
fn a_replace_leaves_a_view_alone() {
    let (_, mut view) = differing_table();
    view["type"] = json!("VIEW");
    let (outcome, _) = against_bigquery(vec![ok(view)], |context| without_rows(context, Replace));
    let refusal = "project.dataset.events is a VIEW, not a table";
    assert_failure(&outcome.unwrap_err(), Status::InvalidArguments, &[refusal]);
}

/// Create mode skips the preflight read, so the insert's conflict has to give the remedy the
/// preflight would have, while keeping the service's reason and HTTP status as details.
#[test]
fn a_create_over_a_table_names_the_other_modes() {
    let conflict = json!({"error": {
        "code": 409,
        "message": "Already Exists: Table project:dataset.events",
        "errors": [{
            "reason": "duplicate",
            "message": "Already Exists: Table project:dataset.events"
        }]
    }});
    let (outcome, _) = against_bigquery(vec![(409, conflict)], |context| without_rows(context, Create));
    let failure = outcome.unwrap_err();
    assert_eq!(failure.status, Status::AlreadyExists);
    assert_eq!(
        failure.message,
        "BigQuery ingest target project.dataset.events already exists; set adbc.ingest.mode \
             to \"adbc.ingest.mode.append\" or \"adbc.ingest.mode.replace\" (HTTP 409)"
    );
    assert_eq!(
        failure.details,
        Some(vec![
            (DETAIL_REASON.to_owned(), b"duplicate".to_vec()),
            (DETAIL_HTTP_STATUS.to_owned(), b"409".to_vec()),
        ])
    );
}

/// A `tables.insert` that failed without a verdict, such as a 503 or a lost response, may still
/// have created the target, after which a `create` retry would only meet it: the failure says so
/// and names the mode that writes either way. A refusal created nothing and says nothing more.
#[test]
fn a_lost_create_says_the_table_may_exist() {
    const FAILED: &str = "failed to create BigQuery ingest target project.dataset.events";
    const MAY_EXIST: &str = "BigQuery may still have created project.dataset.events";
    const RETRY: &str = "retry with adbc.ingest.mode=\"adbc.ingest.mode.create_append\"";
    let unavailable = || (503, error_body("backendError", "try again"));
    for (mode, answers, says, omits) in [
        (Create, vec![unavailable()], &[FAILED, MAY_EXIST, RETRY][..], &[][..]),
        (
            CreateAppend,
            vec![missing_table(), unavailable()],
            &[FAILED, MAY_EXIST],
            &[RETRY],
        ),
        (
            Create,
            vec![(400, error_body("invalid", "Invalid table ID"))],
            &[FAILED],
            &[MAY_EXIST, RETRY],
        ),
    ] {
        let (outcome, _) = against_bigquery(answers, |context| without_rows(context, mode));
        let failure = outcome.unwrap_err();
        assert_message(&failure, says);
        assert_message_omits(&failure, omits);
    }

    // The insert landed, but its answer never arrived. It is not sent again.
    let (endpoint, server) = capture_requests_gated(vec![ok(json!({}))], || false);
    let failure = at_bigquery(&endpoint, |context| without_rows(context, Create)).unwrap_err();
    assert_message(&failure, &[FAILED, MAY_EXIST, RETRY]);
    server.served(1);

    // One that could not connect created nothing.
    let endpoint = crate::test_support::UNREACHABLE_ENDPOINT;
    let failure = at_bigquery(endpoint, |context| without_rows(context, Create)).unwrap_err();
    assert_failure(&failure, Status::IO, &[FAILED]);
    assert_message_omits(&failure, &[MAY_EXIST, RETRY]);
}

// A live ingest cannot tear an `AppendRows` call on demand, so these cover replays. The mock keeps a
// write cursor: it applies an append only there, answers `ALREADY_EXISTS` before it, and reports its
// own row count at finalize, so a replay that wrote rows twice fails the check of that count.

const TABLE: &str = "projects/project/datasets/dataset/tables/events";
/// Five batches of two rows, so the ingest sends one append per batch at offsets 0, 2, 4, 6
/// and 8. That exceeds the append pipeline's depth, so a tear leaves successors queued behind
/// the failed append.
const BATCHES: i64 = 5;
const ROWS_PER_BATCH: i64 = 2;
const TOTAL: i64 = BATCHES * ROWS_PER_BATCH;

fn ingest_batches() -> impl Iterator<Item = RecordBatch> {
    (0..BATCHES).map(|batch| {
        let ids = batch * ROWS_PER_BATCH..(batch + 1) * ROWS_PER_BATCH;
        let names = StringArray::from_iter_values(ids.clone().map(|id| format!("row-{id}")));
        let ids = Int64Array::from_iter_values(ids);
        RecordBatch::try_from_iter([("id", Arc::new(ids) as ArrayRef), ("name", Arc::new(names))]).unwrap()
    })
}

/// Runs a `create` ingest of [`ingest_batches`] against a Storage Write mock following `plan`.
fn ingest(plan: MockPlan) -> (adbc_core::error::Result<i64>, StorageMock) {
    ingest_from(plan, streaming(ingest_batches().map(Ok)))
}

/// Like [`ingest`], with the batches `reader` yields.
fn ingest_from(
    plan: MockPlan,
    reader: Box<dyn RecordBatchReader + Send>,
) -> (adbc_core::error::Result<i64>, StorageMock) {
    let (outcome, _, mock) = ingest_against_mocks(vec![ok(json!({}))], plan, Create, reader);
    (outcome, mock)
}

/// The source can reuse or free the memory of a batch once the next one is read.
#[test]
fn a_batch_is_released_before_the_next_is_read() {
    let mut previous: Option<arrow_buffer::Buffer> = None;
    let batches = ingest_batches().map(move |batch| {
        let values = batch.column(0).to_data().buffers()[0].clone();
        assert!(previous.replace(values).is_none_or(|values| values.strong_count() == 1));
        Ok(batch)
    });
    let (outcome, _) = ingest_from(MockPlan::default(), streaming(batches));
    assert_eq!(outcome.unwrap(), TOTAL);
}

/// Rows that BigQuery has yet to take can fill the send window of their connection, which stops every
/// call on it. An ingest that committed leaves its connection to the next, and so does a dry run.
#[test]
fn an_ingest_has_its_connection_to_itself() {
    let gate = Gate::default();
    let plan = MockPlan {
        call_gate: Some(("AppendRows", gate.clone())),
        ..MockPlan::default()
    };
    let (runtime, clients, _server, storage) = mocks(vec![ok(json!({})), missing_table()], plan);
    let (_cancellation, operation) = operation(&runtime, clients.clone());
    let another = {
        let (runtime, clients) = (runtime.clone(), clients.clone());
        async move {
            gate.0.notified().await;
            let mut client = clients.storage_client(&runtime).await.unwrap();
            let creating = client.create_pending_stream(TABLE);
            let created = tokio::time::timeout(Duration::from_secs(10), creating).await;
            gate.1.notify_one();
            created
        }
    };
    let another = runtime.spawn(another);
    // More than the window of 64 KB.
    let ids = Int64Array::from_iter_values(0..10_000);
    let batch = RecordBatch::try_from_iter([("id", Arc::new(ids) as ArrayRef)]).unwrap();
    let outcome = in_context(&runtime, &clients, &operation, |context| {
        execute_ingest(*context, &target_options(Create), reading(batch))
    });
    assert_eq!(outcome.unwrap(), 10_000);
    runtime.block_on(another).unwrap().unwrap().unwrap();
    assert_eq!(storage.connections(), 2);

    let schema = one_id_batch().schema();
    in_context(&runtime, &clients, &operation, |context| {
        validate_ingest(*context, &target_options(Create), &schema)
    })
    .unwrap();
    let mut next = runtime.block_on(clients.storage_client(&runtime)).unwrap();
    runtime.block_on(next.create_pending_stream(TABLE)).unwrap();
    assert_eq!(storage.connections(), 2);
}

/// Checks that an ingest which follows `plan` replaces its `AppendRows` call by one that resumes the
/// stream. That one repeats the unanswered appends, from the offset `resumed` on, and absorbs the
/// `ALREADY_EXISTS` for each that had `landed`. The row count would show a row that was written twice.
fn check_resumed(plan: MockPlan, resumed: i64, landed: &[i64]) {
    let (outcome, mock) = ingest(plan);
    assert_eq!(outcome.unwrap(), TOTAL);
    assert_eq!(mock.finalized(), (Some(TOTAL), true));
    assert_eq!(mock.write_calls(), (1, 2));
    let repeated: Vec<_> = (resumed..TOTAL).step_by(2).collect();
    let sent = mock.append_offsets();
    assert!(sent.ends_with(&repeated), "{sent:?}");
    assert_eq!(mock.already_exists_offsets(), landed);
}

#[test]
fn a_broken_append_call_is_replaced() {
    let torn = |appends| MockPlan {
        torn_appends: Some(appends),
        ..MockPlan::default()
    };
    let unopened = MockPlan {
        lose_first_call: true,
        ..MockPlan::default()
    };
    check_resumed(torn(2..3), 4, &[4]);
    check_resumed(torn(1..4), 2, &[2, 4, 6]);
    check_resumed(unopened, 0, &[0]);
}

/// The tests of `crate::diag` run this one for the event that it writes.
#[test]
fn a_transient_refusal_is_replayed_once() {
    let refused = MockPlan {
        reject_at: Some((2, ABORTED)),
        ..MockPlan::default()
    };
    check_resumed(refused, 2, &[]);
}

/// A rejected append is reported, not the `OUT_OF_RANGE` its queued successors then earn, and is not
/// sent again. A table that took rows before is not a new one that is yet to appear, so `NOT_FOUND`
/// counts too, as does `ALREADY_EXISTS` for rows that were sent once: absorbing it would hide that the
/// driver lost count.
#[test]
fn a_rejected_append_ends_the_ingest() {
    for (code, rejected_rows, status, cause) in [
        (INVALID_ARGUMENT, vec![], Status::InvalidArguments, "INVALID_ARGUMENT"),
        (NOT_FOUND, vec![], Status::NotFound, "NOT_FOUND"),
        (ALREADY_EXISTS, vec![], Status::AlreadyExists, "ALREADY_EXISTS"),
        (
            INVALID_ARGUMENT,
            vec![(1, "invalid timestamp")],
            Status::InvalidData,
            "input row 3 (row 1 of",
        ),
    ] {
        let (outcome, mock) = ingest(MockPlan {
            reject_at: Some((ROWS_PER_BATCH, code)),
            rejected_rows,
            ..MockPlan::default()
        });
        // The mock holds a rejection until it has answered a successor, or this proves nothing.
        assert!(!mock.out_of_range_offsets().is_empty(), "{cause}");
        let failure = outcome.unwrap_err();
        assert_failure(&failure, status, &[cause]);
        // dbt matches on how the message starts.
        let start = format!("failed to append rows to BigQuery ingest target {TABLE}: ");
        assert!(failure.message.starts_with(&start), "{failure}");
        assert_message_omits(&failure, &["OUT_OF_RANGE"]);
        assert_eq!(mock.write_calls(), (1, 1), "{cause}");
        assert_eq!(mock.finalized(), (Some(ROWS_PER_BATCH), false), "{cause}");
    }
}

/// BigQuery's own row positions have to agree with the driver's, if it names them.
#[test]
fn an_unexpected_row_position_commits_nothing() {
    let misplaced = |acknowledged| MockPlan {
        acknowledge_as: Some((ROWS_PER_BATCH, acknowledged)),
        ..MockPlan::default()
    };
    let miscounted = MockPlan {
        finalized_row_count: Some(TOTAL - 1),
        ..MockPlan::default()
    };
    let wrong_offset = "at stream offset 3, but it was sent at offset 2; this is a driver defect";
    let wrong_count = "with 9 rows, but 10 were appended; no rows were committed";
    for (plan, refusal) in [
        (misplaced(None), None),
        (misplaced(Some(3)), Some((Status::Internal, wrong_offset))),
        (miscounted, Some((Status::InvalidData, wrong_count))),
    ] {
        let (outcome, mock) = ingest(plan);
        assert_eq!(mock.finalized().1, refusal.is_none());
        match refusal {
            None => assert_eq!(outcome.unwrap(), TOTAL),
            Some((status, message)) => assert_failure(&outcome.unwrap_err(), status, &[message]),
        }
    }
}

#[test]
fn a_reader_failure_ends_a_stalled_append() {
    let plan = MockPlan {
        append_gate: Some((ROWS_PER_BATCH, Gate::default())),
        ..MockPlan::default()
    };
    let started = Instant::now();
    let (outcome, mock) = ingest_from(plan, streaming(ingest_batches().take(2).map(Ok).chain([broken()])));
    assert_failure(&outcome.unwrap_err(), Status::InvalidData, &["the source broke"]);
    assert!(
        started.elapsed() < APPEND_TIMEOUT / 2,
        "the failure waited for the append"
    );
    assert_eq!(mock.finalized(), (Some(ROWS_PER_BATCH), false));
}

#[test]
fn a_failed_finalize_keeps_the_original_error() {
    for (cleanup, finalized) in [(None, Some(TOTAL)), (Some(UNAVAILABLE), None)] {
        let (outcome, mock) = ingest(MockPlan {
            finalize_refusals: [INVALID_ARGUMENT].into_iter().chain(cleanup).collect(),
            ..MockPlan::default()
        });
        let causes = ["failed to finalize", TABLE];
        assert_failure(&outcome.unwrap_err(), Status::InvalidArguments, &causes);
        assert_eq!(mock.calls("FinalizeWriteStream"), 2);
        assert_eq!(mock.finalized(), (finalized, false));
    }
}

/// The stream's first append is sent alone, so it carries about 1 MB rather than a full
/// request; the rest of the batch then fills requests of their usual size.
#[test]
fn appends_grow_after_the_first() {
    let texts = StringArray::from_iter_values(iter::repeat_n("x".repeat(1_000), 6_000));
    let batch = RecordBatch::try_from_iter([("text", Arc::new(texts) as ArrayRef)]).unwrap();
    let (rows, mock) = ingest_from(MockPlan::default(), reading(batch));
    assert_eq!(rows.unwrap(), 6_000);
    let offsets = mock.append_offsets();
    assert!(matches!(offsets[..], [0, 800..1_200]), "{offsets:?}");
}

/// A row that is only refused after others were appended is named by its row in the bound stream, as
/// BigQuery's own row errors are.
#[test]
fn a_refused_row_is_named_by_its_stream_row() {
    let day = Arc::new(Date32Array::from(vec![0, 3_000_000])) as ArrayRef;
    let label = Arc::new(StringArray::from(vec!["x".to_owned(), "x".repeat(10_000_000)]));
    for (column, cause) in [
        (day, "value at row 4 outside"),
        (label as ArrayRef, "input row 4 serializes"),
    ] {
        let later = RecordBatch::try_from_iter([("value", column)]).unwrap();
        let earlier = later.slice(0, 1);
        let batches = [earlier.clone(), earlier.clone(), earlier, later];
        let (outcome, mock) = ingest_from(MockPlan::default(), streaming(batches.into_iter().map(Ok)));
        assert_message(&outcome.unwrap_err(), &[cause]);
        assert!(matches!(mock.finalized(), (Some(1..), false)));
    }
}

#[test]
fn a_lost_final_answer_duplicates_no_rows() {
    let (outcome, mock) = ingest(MockPlan {
        finalize_refusals: vec![UNAVAILABLE],
        commit_failures: vec![UNAVAILABLE],
        commit_errors: Some(vec![(STREAM_ALREADY_COMMITTED, "")]),
        ..MockPlan::default()
    });
    assert_eq!(outcome.unwrap(), TOTAL);
    assert_eq!(mock.finalized(), (Some(TOTAL), true));
    assert_eq!(mock.append_offsets(), [0, 2, 4, 6, 8]);
}

#[test]
fn a_target_takes_each_part_from_the_options_or_the_defaults() {
    let project = |id: &str| ProjectIdentifier::try_new(id).unwrap();
    let resolve = |[default_project, default_schema]: [Option<&str>; 2],
                   [catalog, schema, table]: [Option<&str>; 3]| {
        let defaults = Namespace {
            catalog: default_project.map(project),
            schema: default_schema.map(Arc::from),
        };
        let options = IngestOptions {
            target_catalog: catalog.map(project),
            target_db_schema: schema.map(str::to_owned),
            target_table: table.map(str::to_owned),
            ..IngestOptions::default()
        };
        resolve_table(&defaults, &options).map(|table| table.to_string())
    };
    let [p, d, t] = ["p", "d", "t"].map(Some);
    assert_eq!(resolve([p, d], [None, None, Some("t t")]).unwrap(), "p.d.t t");
    assert_eq!(resolve([p, d], [Some("other-p"), t, t]).unwrap(), "other-p.t.t");
    for (defaults, table, needs) in [
        (
            [None, d],
            t,
            "BigQuery project; set adbc.ingest.target_catalog or bigquery.project_id",
        ),
        (
            [p, None],
            t,
            "BigQuery dataset; set adbc.ingest.target_db_schema or bigquery.dataset_id",
        ),
        ([p, d], None, "target table; set adbc.ingest.target_table"),
    ] {
        let needs = format!("bulk ingest needs a {needs}");
        assert_failure(
            &resolve(defaults, [None, None, table]).unwrap_err(),
            Status::InvalidState,
            &[&needs],
        );
    }
}
