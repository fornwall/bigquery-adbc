use std::collections::HashMap;
use std::iter;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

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
use crate::test_support::cancellation::operation;
use crate::test_support::errors::{assert_failure, assert_message, assert_message_omits};
use crate::test_support::grpc::{
    ABORTED, Gate, INVALID_ARGUMENT, MockPlan, NOT_FOUND, StorageMock, UNAVAILABLE, UNKNOWN,
};
use crate::test_support::http::{
    CapturedRequest, capture_requests, capture_requests_gated, capture_requests_responding, error_body, ok,
};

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
    let (endpoint, server) = capture_requests(responses);
    let runtime = new_runtime().unwrap();
    let storage = StorageMock::start(&runtime, plan);
    let mut config = crate::clients::test_config();
    config.endpoints.bigquery = Some(endpoint.into());
    config.endpoints.storage = Some(storage.endpoint().into());
    let clients = ClientState::for_test_with(&config);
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
    let commit = |failures: &[u32], errors: Option<&[(i64, &'static str)]>| MockPlan {
        commit_failures: failures.to_vec(),
        commit_errors: errors.map(<[_]>::to_vec),
        ..MockPlan::default()
    };
    let refusal = &[(INVALID_STREAM_STATE, "stream not finalized")][..];
    let broken_source = None;

    let refused = "stream not finalized; none of its 1 rows were written";
    let kept = "kept the table it created, project.dataset.events; ";
    let append = "retry with adbc.ingest.mode=\"adbc.ingest.mode.append\", or drop the table and retry";
    let unknown = "whether its 1 rows were committed is unknown";
    let check = "check its rows before any retry";
    let gone = "this replace had already recreated project.dataset.events with the bound schema, so its previous rows \
                are gone";
    let created = vec![ok(json!({}))];
    let recreated = vec![differing_table(), ddl_answer()];
    for (mode, answers, plan, status, says) in [
        (
            IngestMode::Create,
            &created,
            broken_source.clone(),
            Status::InvalidData,
            &["the source broke", "committed no rows but kept", kept, append][..],
        ),
        (
            IngestMode::Create,
            &created,
            Some(commit(&[], Some(refusal))),
            Status::InvalidState,
            &[refused, kept, append],
        ),
        (
            IngestMode::Create,
            &created,
            Some(commit(&[INVALID_ARGUMENT], None)),
            Status::InvalidArguments,
            &["INVALID_ARGUMENT; none of its 1 rows were written", kept, append],
        ),
        (
            IngestMode::Create,
            &created,
            Some(commit(&[], Some(&[]))),
            Status::IO,
            &[unknown, kept, check],
        ),
        (
            IngestMode::Create,
            &created,
            Some(commit(&[UNKNOWN], None)),
            Status::Unknown,
            &[unknown, kept, check],
        ),
        (
            IngestMode::Create,
            &created,
            Some(commit(&[UNAVAILABLE], Some(refusal))),
            Status::InvalidState,
            &[unknown, kept, check],
        ),
        (
            IngestMode::Create,
            &created,
            Some(commit(&[UNAVAILABLE, INVALID_ARGUMENT], None)),
            Status::InvalidArguments,
            &["an earlier attempt ended without a verdict", unknown, kept, check],
        ),
        (
            IngestMode::Replace,
            &recreated,
            broken_source.clone(),
            Status::InvalidData,
            &["the source broke", gone],
        ),
        (
            IngestMode::Replace,
            &recreated,
            Some(commit(&[], Some(refusal))),
            Status::InvalidState,
            &[refused, gone],
        ),
        // Nothing was truncated.
        (
            IngestMode::Replace,
            &vec![matching_table()],
            broken_source,
            Status::InvalidData,
            &["the source broke"],
        ),
    ] {
        let batches = [Ok(one_id_batch()), broken()].into_iter();
        let reader = streaming(batches.take(if plan.is_some() { 1 } else { 2 }));
        // A cleanup would have received a valid answer.
        let staged = [&answers[..], &[ddl_answer()]].concat();
        let (outcome, requests, storage) = ingest_against_mocks(staged, plan.unwrap_or_default(), mode, reader);
        let failure = outcome.unwrap_err();
        assert_failure(&failure, status, says);
        assert_eq!(requests.len(), answers.len(), "{failure}");
        assert_eq!(storage.finalized().0, Some(1));
        if says.contains(&check) {
            assert_message_omits(
                &failure,
                &["retry with adbc.ingest.mode", "drop the table", "can be retried"],
            );
        }
    }
}

/// A cancel during the upload leaves the table as it was. A commit under way is awaited instead: if
/// it were reported as cancelled, a retry could write every row twice. Without a verdict it is not
/// repeated, and its outcome is unknown, unless a `replace` has already emptied the table.
#[test]
fn a_cancel_counts_until_the_commit() {
    const FINALIZE: &str = "FinalizeWriteStream";
    const COMMIT: &str = "BatchCommitWriteStreams";

    let matching = table(&json!([{"name": "id", "type": "INTEGER", "mode": "REQUIRED"}]));
    let cancelled = Err((Status::Cancelled, &[][..]));
    let unknown = "whether its 1 rows were committed is unknown";
    let emptied = "this replace had already emptied project.dataset.events";
    for (mode, method, commit_failures, commits, expected) in [
        (IngestMode::Append, FINALIZE, vec![], 0, cancelled),
        (IngestMode::Replace, FINALIZE, vec![], 0, cancelled),
        (IngestMode::Append, COMMIT, vec![], 1, Ok(1)),
        (
            IngestMode::Append,
            COMMIT,
            vec![UNAVAILABLE],
            1,
            Err((Status::IO, &[unknown][..])),
        ),
        (IngestMode::Replace, COMMIT, vec![UNAVAILABLE], 2, Ok(1)),
        (
            IngestMode::Replace,
            COMMIT,
            vec![UNAVAILABLE, UNKNOWN],
            2,
            Err((Status::Unknown, &[unknown, emptied])),
        ),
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
        let answers = vec![ok(matching.clone()), ddl_answer()];
        let (outcome, requests, storage) =
            ingest_cancelled_at(Some(gate), answers, plan, mode, reading(one_id_batch()));
        match expected {
            Ok(rows) => assert_eq!(outcome.unwrap(), rows, "{case}"),
            Err((status, fragments)) => assert_failure(&outcome.unwrap_err(), status, fragments),
        }
        assert_eq!(storage.finalized(), (Some(finalized), committing), "{case}");
        assert_eq!(storage.commit_calls(), commits, "{case}");
        // A cancelled upload only read the table: nothing was truncated.
        let truncated = mode == IngestMode::Replace && committing;
        assert_eq!(methods(&requests).len(), 1 + usize::from(truncated), "{case}");
    }
}

/// A refusal for the configuration needs no answer from BigQuery, so it comes before any change. A
/// `replace` would otherwise have lost the old rows to it, and a `create` left an empty table.
#[test]
fn a_refused_configuration_changes_no_table() {
    let differing = table(&json!([{"name": "other", "type": "STRING", "mode": "NULLABLE"}]));
    for (mode, answers) in [
        (IngestMode::Create, vec![ok(json!({}))]),
        (IngestMode::Replace, vec![ok(differing), ddl_answer()]),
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
            (IngestMode::Create, vec![ok(json!({}))]),
            (IngestMode::Replace, vec![differing_table(), ddl_answer()]),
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
    let schema = |name: &str, data_type| Schema::new(vec![Field::new(name, data_type, true)]);
    let id = || schema("id", DataType::Int64);
    let untyped = || schema("id", DataType::Null);
    let wide = HashMap::from([("pandas".to_owned(), "x".repeat(10_000_000))]);
    let oversized = id().with_metadata(wide);
    let no_room = "leaving no room for rows";
    let mut snapshot = table(&json!([{"name": "id", "type": "INTEGER", "mode": "REQUIRED"}]));
    snapshot["type"] = json!("SNAPSHOT");
    let denied = (403, error_body("accessDenied", "Access Denied"));
    for (mode, answer, schema, status, cause) in [
        (
            IngestMode::Append,
            None,
            Schema::empty(),
            Status::InvalidArguments,
            "has no fields",
        ),
        (
            IngestMode::Create,
            None,
            oversized.clone(),
            Status::InvalidArguments,
            no_room,
        ),
        (
            IngestMode::Replace,
            None,
            oversized.clone(),
            Status::InvalidArguments,
            no_room,
        ),
        (
            IngestMode::Append,
            Some(matching_table()),
            oversized,
            Status::InvalidArguments,
            no_room,
        ),
        // Only an append's table can type a column that holds only nulls.
        (
            IngestMode::Create,
            None,
            untyped(),
            Status::NotImplemented,
            "\"id\" has type Null",
        ),
        (
            IngestMode::Replace,
            None,
            untyped(),
            Status::NotImplemented,
            "\"id\" has type Null",
        ),
        (
            IngestMode::CreateAppend,
            Some(missing_table()),
            untyped(),
            Status::NotImplemented,
            "\"id\" has type Null",
        ),
        // The statuses adbc.h asks for.
        (
            IngestMode::Append,
            Some(missing_table()),
            untyped(),
            Status::NotFound,
            "BigQuery ingest target project.dataset.events does not exist",
        ),
        (
            IngestMode::Append,
            Some(differing_table()),
            untyped(),
            Status::AlreadyExists,
            "bound column \"id\" is not in the table",
        ),
        // Rather than that its REQUIRED column takes no nulls.
        (
            IngestMode::Append,
            Some(ok(snapshot)),
            untyped(),
            Status::InvalidArguments,
            "project.dataset.events is a SNAPSHOT, not a table",
        ),
        // Only a 404 means that there is no table to append to.
        (
            IngestMode::CreateAppend,
            Some(denied),
            id(),
            Status::Unauthorized,
            "failed to inspect BigQuery ingest target project.dataset.events",
        ),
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
/// rows may be gone. A statement it refused left them.
#[test]
fn a_failed_replace_warns_about_the_old_rows() {
    for (existing, verb, done) in [
        (matching_table(), "empty", "emptied"),
        (differing_table(), "replace", "replaced"),
    ] {
        for status in [Status::Cancelled, Status::IO, Status::Unauthorized] {
            let statement: Arc<OnceLock<Arc<Cancellation>>> = Arc::default();
            let (cancelled, existing) = (statement.clone(), existing.clone());
            let (endpoint, server) = capture_requests_responding(2, move |request| {
                if request.line.starts_with("GET") {
                    return Some(existing.clone());
                }
                if status == Status::Cancelled {
                    let cancellation = cancelled.get().unwrap().clone();
                    OperationCancelHandle(cancellation).try_cancel().unwrap();
                }
                (status == Status::Unauthorized).then(|| (403, error_body("accessDenied", "Access Denied")))
            });
            let runtime = new_runtime().unwrap();
            let clients = ClientState::for_test_at(&endpoint);
            let (cancellation, operation) = operation(&runtime, clients.clone());
            assert!(statement.set(cancellation).is_ok());
            let failure = in_context(&runtime, &clients, &operation, |context| {
                without_rows(context, IngestMode::Replace)
            })
            .unwrap_err();
            operation.finish();
            server.served(2);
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
/// job is known.
#[test]
fn a_stopped_truncate_commits_nothing() {
    let matching = table(&json!([{"name": "id", "type": "INTEGER", "mode": "REQUIRED"}]));
    let stopped = json!({
        "reason": "stopped",
        "message": "Job execution was cancelled: Job timed out after 600 sec"
    });
    let job = json!({"projectId": "billing-project", "jobId": "job-1", "location": "EU"});
    let link = " (Query: https://console.cloud.google.com/bigquery?project=billing-project\
                &j=bq:EU:job-1&page=queryresults)";
    for (answers, ending) in [
        (vec![(499, json!({"error": {"errors": [stopped]}}))], ""),
        (
            vec![
                ok(json!({"jobComplete": false, "jobReference": job})),
                ok(json!({"jobComplete": true, "jobReference": job, "errors": [stopped]})),
                ok(json!({"jobReference": job, "status": {"state": "DONE", "errorResult": stopped}})),
            ],
            link,
        ),
    ] {
        let (outcome, requests, storage) = ingest_against_mocks(
            [vec![ok(matching.clone())], answers].concat(),
            MockPlan::default(),
            IngestMode::Replace,
            reading(one_id_batch()),
        );
        let failure = outcome.unwrap_err();
        assert_failure(
            &failure,
            Status::Timeout,
            &[
                "failed to empty BigQuery ingest target project.dataset.events",
                "BigQuery may still have emptied project.dataset.events",
                "none of this ingest's rows were committed",
            ],
        );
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
    let (outcome, requests, storage) = ingest_against_mocks(
        vec![ok(existing)],
        MockPlan::default(),
        IngestMode::Append,
        reading(batch),
    );
    assert_eq!(outcome.unwrap(), 2);
    assert_eq!(storage.written_rows(), 2);
    assert_eq!(methods(&requests), ["GET"]);
}

/// An input without rows does the same to its table, but needs no stream, and a cancel can still stop
/// its `TRUNCATE`. A table that another writer creates after the lookup is used as if it was found.
#[test]
fn every_mode_prepares_its_table_and_commits() {
    let created = || ok(json!({}));
    let conflict = || (409, error_body("duplicate", "Already Exists: Table"));
    let truncate = "TRUNCATE TABLE `project.dataset.events`";
    // One statement: a DELETE and an INSERT of the table could end in between.
    let recreate = "CREATE OR REPLACE TABLE `project.dataset.events` (`id` INT64 NOT NULL)";
    for (mode, answers, sent, ddl) in [
        (IngestMode::Append, vec![matching_table()], &["GET"][..], None),
        (IngestMode::CreateAppend, vec![matching_table()], &["GET"], None),
        (
            IngestMode::CreateAppend,
            vec![missing_table(), created()],
            &["GET", "POST"],
            None,
        ),
        (
            IngestMode::CreateAppend,
            vec![missing_table(), conflict(), matching_table()],
            &["GET", "POST", "GET"],
            None,
        ),
        (IngestMode::Create, vec![created()], &["POST"], None),
        (
            IngestMode::Replace,
            vec![missing_table(), created()],
            &["GET", "POST"],
            None,
        ),
        (
            IngestMode::Replace,
            vec![matching_table(), ddl_answer()],
            &["GET", "POST"],
            Some(truncate),
        ),
        (
            IngestMode::Replace,
            vec![missing_table(), conflict(), matching_table(), ddl_answer()],
            &["GET", "POST", "GET", "POST"],
            Some(truncate),
        ),
        (
            IngestMode::Replace,
            vec![differing_table(), ddl_answer()],
            &["GET", "POST"],
            Some(recreate),
        ),
    ] {
        for (rows, finalized) in [(1, (Some(1), true)), (0, (None, false))] {
            let input = reading(one_id_batch().slice(0, rows));
            let (outcome, requests, storage) = ingest_against_mocks(answers.clone(), MockPlan::default(), mode, input);
            assert_eq!(outcome.unwrap(), finalized.0.unwrap_or(0), "{mode:?}");
            assert_eq!(methods(&requests), sent, "{mode:?}");
            assert_eq!(storage.finalized(), finalized, "{mode:?}");
            if let Some(ddl) = ddl {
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

/// An append finds a refused value as it sends the row, after the rows before it are on the
/// stream, and abandons the stream without committing or touching the table.
#[test]
fn a_later_bad_value_commits_nothing() {
    let existing = table(&json!([
        {"name": "label", "type": "STRING", "mode": "NULLABLE"},
        {"name": "day", "type": "DATE", "mode": "NULLABLE"},
    ]));
    let batch = RecordBatch::try_from_iter([
        (
            "label",
            Arc::new(StringArray::from(vec!["x".repeat(1_500_000), "y".to_owned()])) as ArrayRef,
        ),
        ("day", Arc::new(Date32Array::from(vec![0, 3_000_000])) as ArrayRef),
    ])
    .unwrap();
    let (outcome, requests, storage) = ingest_against_mocks(
        vec![ok(existing)],
        MockPlan::default(),
        IngestMode::Append,
        reading(batch),
    );
    assert_failure(
        &outcome.unwrap_err(),
        Status::InvalidData,
        &["\"day\"", "value at row 1 outside"],
    );
    assert_eq!(methods(&requests), ["GET"]);
    assert_eq!(storage.append_offsets(), [0]);
    assert_eq!(storage.finalized(), (Some(1), false));
}

/// `CREATE OR REPLACE TABLE` would replace a view too.
#[test]
fn a_replace_leaves_a_view_alone() {
    let (_, mut view) = differing_table();
    view["type"] = json!("VIEW");
    let (outcome, _) = against_bigquery(vec![ok(view)], |context| without_rows(context, IngestMode::Replace));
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
    let (outcome, _) = against_bigquery(vec![(409, conflict)], |context| {
        without_rows(context, IngestMode::Create)
    });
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
        (
            IngestMode::Create,
            vec![unavailable()],
            &[FAILED, MAY_EXIST, RETRY][..],
            &[][..],
        ),
        (
            IngestMode::CreateAppend,
            vec![missing_table(), unavailable()],
            &[FAILED, MAY_EXIST],
            &[RETRY],
        ),
        (
            IngestMode::Create,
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
    let failure = at_bigquery(&endpoint, |context| without_rows(context, IngestMode::Create)).unwrap_err();
    assert_message(&failure, &[FAILED, MAY_EXIST, RETRY]);
    server.served(1);

    // One that could not connect created nothing.
    let endpoint = crate::test_support::UNREACHABLE_ENDPOINT;
    let failure = at_bigquery(endpoint, |context| without_rows(context, IngestMode::Create)).unwrap_err();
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

/// How many appends `mock` received at `offset`.
fn sends_at(mock: &StorageMock, offset: i64) -> usize {
    let offsets = mock.append_offsets();
    offsets.iter().filter(|&&sent| sent == offset).count()
}

/// Like [`ingest`], with the batches `reader` yields.
fn ingest_from(
    plan: MockPlan,
    reader: Box<dyn RecordBatchReader + Send>,
) -> (adbc_core::error::Result<i64>, StorageMock) {
    let (outcome, _, mock) = ingest_against_mocks(vec![ok(json!({}))], plan, IngestMode::Create, reader);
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

/// A torn `AppendRows` call is replaced by one that resumes the same stream.
///
/// The mock writes one or three appends, or that of a call it does not even open, and ends the call
/// without acknowledging them. Recovery must replay them and their queued successors at their
/// original offsets, and absorb the `ALREADY_EXISTS` for each that landed. The mock's row count at
/// finalize catches any double write.
#[test]
fn a_torn_append_call_resumes_its_stream() {
    let torn = |appends| MockPlan {
        torn_appends: Some(appends),
        ..MockPlan::default()
    };
    let unopened = MockPlan {
        lose_first_call: true,
        ..MockPlan::default()
    };
    for (plan, sent, landed) in [
        (torn(2..3), vec![0, 2, 4, 4, 6, 8], vec![4]),
        (torn(1..4), vec![0, 2, 4, 6, 2, 4, 6, 8], vec![2, 4, 6]),
        (unopened, vec![0, 0, 2, 4, 6, 8], vec![0]),
    ] {
        let (outcome, mock) = ingest(plan);
        assert_eq!(outcome.unwrap(), TOTAL);
        assert_eq!(mock.written_rows(), TOTAL, "the replay wrote rows twice");
        assert_eq!(mock.finalized(), (Some(TOTAL), true));
        assert_eq!(mock.write_calls(), (1, 2));
        assert_eq!(mock.append_offsets(), sent);
        assert_eq!(mock.already_exists_offsets(), landed);
    }
}

/// A rejected append is reported, not the `OUT_OF_RANGE` its queued successors then earn, and is not
/// sent again. A table that took rows before is not a new one that is yet to appear, so `NOT_FOUND`
/// counts too, as does `ALREADY_EXISTS` for rows that were sent once: absorbing it would hide that the
/// driver lost count.
#[test]
fn a_rejected_append_ends_the_ingest() {
    let reject = |code, rejected_rows| MockPlan {
        reject_at: Some((ROWS_PER_BATCH, code)),
        rejected_rows,
        ..MockPlan::default()
    };
    let taken = MockPlan {
        already_exists_at: Some(ROWS_PER_BATCH),
        ..MockPlan::default()
    };
    let bad_row = vec![(1, "invalid timestamp")];
    for (plan, status, cause) in [
        (
            reject(INVALID_ARGUMENT, vec![]),
            Status::InvalidArguments,
            "INVALID_ARGUMENT",
        ),
        (reject(NOT_FOUND, vec![]), Status::NotFound, "NOT_FOUND"),
        (
            reject(INVALID_ARGUMENT, bad_row),
            Status::InvalidData,
            "input row 3 (row 1 of",
        ),
        (taken, Status::AlreadyExists, TABLE),
    ] {
        // The mock holds a rejection until it has answered a successor, or this proves nothing.
        let rejects = plan.reject_at.is_some();
        let (outcome, mock) = ingest(plan);
        assert_eq!(!mock.out_of_range_offsets().is_empty(), rejects, "{cause}");
        let failure = outcome.unwrap_err();
        assert_failure(&failure, status, &[cause]);
        assert_message_omits(&failure, &["OUT_OF_RANGE"]);
        assert_eq!(mock.write_calls(), (1, 1), "{cause}");
        let (finalized, committed) = mock.finalized();
        assert!(finalized.is_some() && !committed, "{cause}");
    }
}

/// An append refused with a transient status is replayed at its own offset, together with
/// the successors the refusal pushed past the stream's cursor, and every row lands once.
#[test]
fn a_transient_refusal_is_replayed_once() {
    let (outcome, mock) = ingest(MockPlan {
        reject_at: Some((ROWS_PER_BATCH, ABORTED)),
        ..MockPlan::default()
    });
    assert_eq!(outcome.unwrap(), TOTAL);
    assert_eq!(mock.written_rows(), TOTAL, "the replay wrote rows twice");
    assert_eq!(mock.finalized(), (Some(TOTAL), true));
    assert_eq!(mock.write_calls(), (1, 2));
    assert_eq!(sends_at(&mock, ROWS_PER_BATCH), 2);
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
    let runtime = new_runtime().unwrap();
    let gate = Gate::default();
    let plan = MockPlan {
        append_gate: Some((ROWS_PER_BATCH, gate.clone())),
        ..MockPlan::default()
    };
    let (fail, failure_allowed) = std::sync::mpsc::channel();
    let reader = streaming(ingest_batches().take(2).map(Ok).chain(iter::once_with(move || {
        failure_allowed.recv_timeout(Duration::from_secs(5)).unwrap();
        broken()
    })));
    let (sent, received) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        scope.spawn(|| sent.send(ingest_from(plan, reader)).unwrap());
        runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(5), gate.0.notified())
                .await
                .expect("the queued append never arrived");
        });
        fail.send(()).unwrap();
        let result = received.recv_timeout(Duration::from_secs(5));
        // Release the server even on failure, so the regression cannot hang the test.
        gate.1.notify_one();
        let (outcome, mock) = result.expect("input failure waited for an append");
        assert_failure(&outcome.unwrap_err(), Status::InvalidData, &["the source broke"]);
        assert!(mock.finalized().0.is_some());
        assert!(!mock.finalized().1);
    });
}

#[test]
fn a_failed_finalize_keeps_the_original_error() {
    for cleanup_fails in [false, true] {
        let mut finalize_refusals = vec![INVALID_ARGUMENT];
        if cleanup_fails {
            finalize_refusals.push(UNAVAILABLE);
        }
        let (outcome, mock) = ingest(MockPlan {
            finalize_refusals,
            ..MockPlan::default()
        });
        assert_failure(
            &outcome.unwrap_err(),
            Status::InvalidArguments,
            &["failed to finalize", TABLE],
        );
        assert_eq!(mock.finalize_calls(), 2);
        assert_eq!(mock.written_rows(), TOTAL);
        assert_eq!(mock.finalized(), ((!cleanup_fails).then_some(TOTAL), false));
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

/// A row the driver refuses in a later batch is named by its row in the whole bound stream, as
/// BigQuery's own row errors are, not by its row in that batch.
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
        assert!(!mock.finalized().1);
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
    assert_eq!(mock.written_rows(), TOTAL);
    assert_eq!(mock.finalized(), (Some(TOTAL), true));
    assert_eq!(mock.append_offsets(), vec![0, 2, 4, 6, 8]);
}

/// Only this ingest knows its stream, so an already committed one is its own success. Any other
/// refusal is reported, also beside that one, with the stream it concerns.
#[test]
fn only_a_committed_stream_passes_for_a_commit() {
    let commit = |errors| {
        let plan = MockPlan {
            commit_errors: Some(errors),
            ..MockPlan::default()
        };
        ingest(plan).0
    };
    assert_eq!(commit(vec![(STREAM_ALREADY_COMMITTED, "")]).unwrap(), TOTAL);
    let failure = commit(vec![(TABLE_NOT_FOUND, "no table"), (STREAM_ALREADY_COMMITTED, "")]).unwrap_err();
    let cause = format!("TABLE_NOT_FOUND on {TABLE}/streams/mock: no table; STREAM_ALREADY_COMMITTED");
    assert_failure(
        &failure,
        Status::NotFound,
        &[&cause, "none of its 10 rows were written"],
    );
}

#[test]
fn a_target_takes_each_part_from_the_options_or_the_defaults() {
    let project = |id: &str| ProjectIdentifier::try_new(id).unwrap();
    for (default_project, default_schema, options, expected) in [
        (Some("p"), Some("d"), [None, None, Some("t t")], Ok("p.d.t t")),
        (
            Some("p"),
            Some("d"),
            [Some("other-p"), Some("other"), Some("t")],
            Ok("other-p.other.t"),
        ),
        (
            None,
            Some("d"),
            [None, None, Some("t")],
            Err("bulk ingest needs a BigQuery project; set adbc.ingest.target_catalog or bigquery.project_id"),
        ),
        (
            Some("p"),
            None,
            [None, None, Some("t")],
            Err("bulk ingest needs a BigQuery dataset; set adbc.ingest.target_db_schema or bigquery.dataset_id"),
        ),
        (
            Some("p"),
            Some("d"),
            [None, None, None],
            Err("bulk ingest needs a target table; set adbc.ingest.target_table"),
        ),
    ] {
        let defaults = Namespace {
            catalog: default_project.map(project),
            schema: default_schema.map(Arc::from),
        };
        let [catalog, schema, table] = options;
        let options = IngestOptions {
            target_catalog: catalog.map(project),
            target_db_schema: schema.map(str::to_owned),
            target_table: table.map(str::to_owned),
            ..IngestOptions::default()
        };
        match (resolve_table(&defaults, &options), expected) {
            (Ok(table), Ok(expected)) => assert_eq!(table.to_string(), expected),
            (Err(failure), Err(message)) => {
                assert_eq!(
                    (failure.status, failure.message.as_str()),
                    (Status::InvalidState, message)
                );
            }
            (resolved, _) => panic!("{expected:?}, not {:?}", resolved.map(|table| table.to_string())),
        }
    }
}
