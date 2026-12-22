use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use adbc_core::CancelHandle as _;
use adbc_core::error::Status;
use adbc_core::options::IngestMode;
use arrow_array::{
    Array, ArrayRef, Date32Array, Int64Array, NullArray, RecordBatch, RecordBatchIterator, RecordBatchOptions,
    RecordBatchReader, StringArray, StructArray, new_empty_array,
};
use arrow_schema::{ArrowError, DataType, Field, Fields, Schema, SchemaRef, TimeUnit};
use serde_json::{Value as JsonValue, json};
use tokio::sync::Notify;

use super::write::{FirstBatch, NORMALIZED_ROWS, write_batches};
use crate::cancellation::{Cancellation, Operation, OperationCancelHandle, UNCANCELLABLE};
use crate::clients::ClientState;
use crate::connection::Namespace;
use crate::error::{DETAIL_HTTP_STATUS, DETAIL_REASON};
use crate::identifiers::ProjectIdentifier;
use crate::ingest::{IngestContext, IngestOptions, TablePlan, Target, execute_ingest, resolve_table, validate_ingest};
use crate::query::ExecutionContext;
use crate::rest::metadata::TableId;
use crate::rest::model::TableSchema;
use crate::runtime::{SharedRuntime, new_runtime};
use crate::test_support::arrow::{bigquery_typed, range_bounds};
use crate::test_support::cancellation::operation;
use crate::test_support::errors::{assert_failure, assert_message, assert_message_omits};
use crate::test_support::grpc::{
    ABORTED, Gate, INVALID_ARGUMENT, MockPlan, NOT_FOUND, StorageMock, UNAVAILABLE, UNKNOWN,
};
use crate::test_support::http::{CapturedRequest, capture_requests, capture_requests_gated, error_body, ok};
use crate::test_support::schema::{field_mode, table_schema};

/// [`TARGET`] for an ingest in `mode`, reached through `context`.
fn target<'a>(context: &IngestContext<'a>, mode: IngestMode) -> Target<'a> {
    Target {
        context: *context,
        client: context.execution.state.rest_client(&context.execution.runtime).unwrap(),
        table: TARGET,
        mode,
    }
}

/// Plans the target and prepares it as an execution does: a `create` reads nothing first.
fn plan_and_prepare(
    context: &IngestContext<'_>,
    mode: IngestMode,
    schema: &TableSchema,
) -> adbc_core::error::Result<TablePlan> {
    let target = target(context, mode);
    let plan = if mode == IngestMode::Create {
        TablePlan::Create
    } else {
        target.plan(schema)?
    };
    target.prepare(schema, plan)
}

const TARGET: TableId<'static> = TableId {
    project_id: "project",
    dataset_id: "dataset",
    table_id: "events",
};

const MODES: [IngestMode; 4] = [
    IngestMode::Create,
    IngestMode::Append,
    IngestMode::CreateAppend,
    IngestMode::Replace,
];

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

/// Ingest DDL carries only the location: every other statement query option describes a user
/// query, and `destination_table` makes BigQuery reject DDL, `priority` can queue it behind a
/// batch slot, and `create_session` would leak a session per ingest.
fn assert_carries_only_the_location(body: &JsonValue) {
    assert_eq!(body.get("location").and_then(JsonValue::as_str), Some("EU"));
    for leaked in [
        "destinationTable",
        "createDisposition",
        "writeDisposition",
        "maximumBytesBilled",
        "jobTimeoutMs",
        "priority",
        "createSession",
        "useQueryCache",
        "dryRun",
    ] {
        assert!(
            body.get(leaked).is_none(),
            "the ingest DDL request carried {leaked}: {body}"
        );
    }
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

/// A reader that yields `batch`.
fn reading(batch: RecordBatch) -> Box<dyn RecordBatchReader + Send> {
    let schema = batch.schema();
    Box::new(RecordBatchIterator::new([Ok(batch)], schema))
}

/// One batch holding `id` 1.
fn one_id_batch() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1]))]).unwrap()
}

/// [`one_id_batch`], then a reader error.
fn fails_after_first_batch() -> Box<dyn RecordBatchReader + Send> {
    let batch = one_id_batch();
    let schema = batch.schema();
    Box::new(RecordBatchIterator::new(
        [Ok(batch), Err(ArrowError::ComputeError("the source broke".to_owned()))],
        schema,
    ))
}

/// `StorageError.StorageErrorCode` numbers.
const TABLE_NOT_FOUND: i64 = 1;
const STREAM_ALREADY_COMMITTED: i64 = 2;
const INVALID_STREAM_STATE: i64 = 5;

/// A Storage Write mock whose commit BigQuery refuses.
fn refusing_commit() -> MockPlan {
    MockPlan {
        commit_errors: Some(vec![(INVALID_STREAM_STATE, "stream not finalized")]),
        ..MockPlan::default()
    }
}

#[test]
fn a_failed_create_says_how_to_retry() {
    // The source fails after the first batch was written. A DROP job would receive a valid
    // answer too, so the request count detects accidental cleanup.
    let (outcome, requests, storage) = ingest_against_mocks(
        vec![ok(json!({})), ddl_answer()],
        MockPlan::default(),
        IngestMode::Create,
        fails_after_first_batch(),
    );
    let failure = outcome.unwrap_err();
    assert_failure(
        &failure,
        Status::InvalidData,
        &[
            "the source broke",
            "committed no rows",
            "project.dataset.events",
            "adbc.ingest.mode.append",
            "drop the table and retry",
        ],
    );
    assert_eq!(requests.len(), 1);
    assert!(requests[0].path().contains("/datasets/dataset/tables"));
    assert_eq!(storage.finalized(), (Some(1), false));

    // A refused commit, too, leaves the created table behind, so a retry in `create` mode would
    // only meet the table: the remedy is the same.
    let (outcome, _requests, storage) = ingest_against_mocks(
        vec![ok(json!({})), ddl_answer()],
        refusing_commit(),
        IngestMode::Create,
        reading(one_id_batch()),
    );
    assert_failure(
        &outcome.unwrap_err(),
        Status::InvalidState,
        &[
            "stream not finalized",
            "none of its 1 rows were written",
            "kept the table it created, project.dataset.events",
            "adbc.ingest.mode.append",
        ],
    );
    assert!(!storage.finalized().1);
}

/// A `create` whose commit ended without BigQuery's verdict may have committed every row, so
/// it names the table it kept but suggests no append, which could write each row twice. That a
/// repeated commit was refused says nothing about the first.
#[test]
fn an_unknown_create_outcome_suggests_no_append() {
    let without_commit_time = MockPlan {
        commit_errors: Some(vec![]),
        ..MockPlan::default()
    };
    let without_verdict = MockPlan {
        commit_failures: vec![UNKNOWN],
        ..MockPlan::default()
    };
    let refused_later = MockPlan {
        commit_failures: vec![UNAVAILABLE],
        ..refusing_commit()
    };
    for (plan, status) in [
        (without_commit_time, Status::IO),
        (without_verdict, Status::Unknown),
        (refused_later, Status::InvalidState),
    ] {
        let (outcome, _requests, _storage) = ingest_against_mocks(
            vec![ok(json!({})), ddl_answer()],
            plan,
            IngestMode::Create,
            reading(one_id_batch()),
        );
        let failure = outcome.unwrap_err();
        assert_failure(
            &failure,
            status,
            &[
                "whether its 1 rows were committed is unknown",
                "kept the table it created, project.dataset.events",
                "check its rows before any retry",
            ],
        );
        let remedies = ["retry with adbc.ingest.mode", "drop the table", "can be retried"];
        assert_message_omits(&failure, &remedies);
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

/// The clock stands still, so that only the cancel can end the wait for another attempt.
#[test]
fn a_cancel_ends_the_wait_to_repeat_a_commit() {
    let runtime = new_runtime().unwrap();
    let plan = MockPlan {
        commit_failures: vec![UNAVAILABLE],
        ..MockPlan::default()
    };
    let mock = StorageMock::start(&runtime, plan);
    let clients = ClientState::for_test_storage_at(mock.endpoint());
    let client = runtime.block_on(clients.write_client(&runtime)).unwrap();
    let (cancellation, operation) = operation(&runtime, clients);
    let failure = crate::test_support::block_on_paused_clock(async {
        let batch = one_id_batch();
        let schema = batch.schema();
        let first = FirstBatch::new(schema.clone(), batch, false, &operation).unwrap();
        let rest = Box::new(RecordBatchIterator::new([], schema.clone()));
        let written = write_batches(client, TABLE, schema, first, rest, &operation).await;
        let stream = written.ok().unwrap();
        let passing = async || {
            std::thread::sleep(Duration::from_millis(1));
            tokio::task::yield_now().await;
        };
        let cancelling = async {
            while mock.commit_calls() == 0 {
                passing().await;
            }
            OperationCancelHandle(cancellation).try_cancel().unwrap();
            for _ in 0..5_000 {
                passing().await;
            }
        };
        tokio::select! {
            outcome = stream.commit(TABLE, &operation) => outcome.err().unwrap(),
            () = cancelling => panic!("the commit is still waiting"),
        }
    });
    operation.finish();
    assert!(failure.outcome_unknown, "{}", failure.error);
    assert_eq!(mock.commit_calls(), 1);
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

/// A `replace` whose schema differs recreates the target before uploading, so a failure after
/// that, while uploading or at the commit, has to say the old table and its rows are gone.
#[test]
fn a_failed_replace_says_the_old_rows_are_gone() {
    let differing = table(&json!([{"name": "other", "type": "STRING", "mode": "NULLABLE"}]));
    for (plan, reader, status, cause) in [
        (
            MockPlan::default(),
            fails_after_first_batch(),
            Status::InvalidData,
            "the source broke",
        ),
        (
            refusing_commit(),
            reading(one_id_batch()),
            Status::InvalidState,
            "stream not finalized",
        ),
    ] {
        let (outcome, requests, _storage) = ingest_against_mocks(
            vec![ok(differing.clone()), ddl_answer()],
            plan,
            IngestMode::Replace,
            reader,
        );
        let failure = outcome.unwrap_err();
        assert_failure(
            &failure,
            status,
            &[cause, "already recreated project.dataset.events", "rows are gone"],
        );
        assert!(requests[1].sql().starts_with("CREATE OR REPLACE TABLE"));
    }
}

/// Data no AppendRows request can carry or BigQuery would refuse is refused before the target
/// is created or replaced: a row too large on its own and an out-of-range value, even past the
/// first chunk of the first batch, which is normalized a chunk at a time, and a schema that
/// leaves no room for rows. The staged answers would let a premature mutation through.
#[test]
fn oversized_data_is_refused_before_table_changes() {
    let differing = table(&json!([{"name": "other", "type": "STRING", "mode": "NULLABLE"}]));
    let oversized_row = {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));
        let large = "x".repeat(10_000_000);
        RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(vec!["small", large.as_str()]))]).unwrap()
    };
    let oversized_schema = {
        let schema = Arc::new(Schema::new_with_metadata(
            vec![Field::new("id", DataType::Int64, false)],
            HashMap::from([("pandas".to_owned(), "x".repeat(10_000_000))]),
        ));
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1]))]).unwrap()
    };
    let late_invalid_value = RecordBatch::try_from_iter([
        (
            "label",
            Arc::new(StringArray::from(vec!["x".repeat(9_500_000), "y".to_owned()])) as ArrayRef,
        ),
        ("day", Arc::new(Date32Array::from(vec![0, 3_000_000])) as ArrayRef),
    ])
    .unwrap();
    let invalid_range = {
        let bounds = range_bounds(DataType::Date32);
        let field = bigquery_typed(
            Field::new("period", DataType::Struct(bounds.clone()), true),
            "RANGE<DATE>",
        );
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![field])),
            vec![Arc::new(StructArray::new(
                bounds,
                vec![
                    Arc::new(Date32Array::from(vec![1])),
                    Arc::new(Date32Array::from(vec![0])),
                ],
                None,
            ))],
        )
        .unwrap()
    };
    for (batch, status, cause) in [
        (oversized_row, Status::InvalidArguments, "input row 1 serializes"),
        (oversized_schema, Status::InvalidArguments, "Arrow schema serializes"),
        (late_invalid_value, Status::InvalidData, "value at row 1 outside"),
        (invalid_range, Status::InvalidData, "lower bound"),
    ] {
        for (mode, responses) in [
            (IngestMode::Create, vec![ok(json!({}))]),
            (IngestMode::Replace, vec![ok(differing.clone()), ddl_answer()]),
        ] {
            let (outcome, requests, storage) =
                ingest_against_mocks(responses, MockPlan::default(), mode, reading(batch.clone()));
            assert_failure(&outcome.unwrap_err(), status, &[cause]);
            assert_eq!(methods(&requests), [""; 0], "{mode:?}");
            assert_eq!(storage.write_calls(), (0, 0), "{mode:?}");
        }
    }
}

/// A dry run refuses a schema that leaves no room for rows in an AppendRows request, as the
/// ingest it validates would. Only an append reads its target first, since the target's columns
/// can settle the schema it writes under.
#[test]
fn a_dry_run_refuses_an_oversized_schema() {
    let schema = Schema::new_with_metadata(
        vec![Field::new("id", DataType::Int64, false)],
        HashMap::from([("pandas".to_owned(), "x".repeat(10_000_000))]),
    );
    let existing = table(&json!([{"name": "id", "type": "INTEGER", "mode": "NULLABLE"}]));
    for mode in MODES {
        let appends = matches!(mode, IngestMode::Append | IngestMode::CreateAppend);
        let options = target_options(mode);
        let lookup = appends.then(|| ok(existing.clone()));
        let (outcome, requests) = against_bigquery(lookup.into_iter().collect(), |context| {
            validate_ingest(*context, &options, &schema)
        });
        assert_failure(
            &outcome.unwrap_err(),
            Status::InvalidArguments,
            &["Arrow schema serializes", "leaving no room for rows"],
        );
        assert_eq!(requests.len(), usize::from(appends), "{mode:?}");
    }
}

/// A `replace` over a table whose schema no longer matches is one atomic statement.
///
/// `tables.delete` then `tables.insert` would leave a window without the table, in which a
/// cancel, a rejected insert or a lost process destroys it. This is the dbt full-refresh path
/// for changed columns.
#[test]
fn a_mismatched_replace_never_deletes_first() {
    let existing = table(&json!([{"name": "id", "type": "STRING", "mode": "NULLABLE"}]));
    let bound = table_schema([
        field_mode("id", "INTEGER", "REQUIRED"),
        field_mode("name", "STRING", "NULLABLE"),
    ]);
    let (outcome, requests) = against_bigquery(vec![ok(existing), ddl_answer()], |context| {
        plan_and_prepare(context, IngestMode::Replace, &bound)
    });
    outcome.unwrap();

    assert_eq!(methods(&requests), ["GET", "POST"]);
    let body = &requests[1].body;
    assert_eq!(
        requests[1].sql(),
        "CREATE OR REPLACE TABLE `project.dataset.events` (`id` INT64 NOT NULL, `name` STRING)"
    );
    assert_carries_only_the_location(body);
}

/// A refused replace names the target, and leaves it standing.
#[test]
fn a_refused_replace_names_the_target() {
    let existing = table(&json!([{"name": "id", "type": "STRING", "mode": "NULLABLE"}]));
    let bound = table_schema([field_mode("id", "INTEGER", "REQUIRED")]);
    let refusal = json!({"error": {"code": 403, "message": "Permission denied on table"}});
    let (outcome, _requests) = against_bigquery(vec![ok(existing), (403, refusal)], |context| {
        plan_and_prepare(context, IngestMode::Replace, &bound)
    });
    let failure = outcome.unwrap_err();
    assert_message(
        &failure,
        &["failed to replace BigQuery ingest target project.dataset.events"],
    );
    assert_message_omits(&failure, &["previous rows"]);
}

/// A replace cancelled during its `CREATE OR REPLACE TABLE`, or the `TRUNCATE TABLE` an empty
/// replace runs, cannot say the old rows stand: BigQuery can finish a statement it was asked
/// to cancel. A cancel that came before the statement was sent changed nothing, and its
/// failure says nothing more.
#[test]
fn a_cancelled_replace_warns_about_the_old_rows() {
    type Statement = fn(&IngestContext<'_>) -> adbc_core::error::Result<()>;
    let recreate: Statement = |context| {
        target(context, IngestMode::Replace).recreate(&table_schema([field_mode("id", "INTEGER", "REQUIRED")]))
    };
    let truncate: Statement = |context| target(context, IngestMode::Replace).truncate(context.operation);
    for (statement, label, hedge) in [
        (
            recreate,
            "failed to replace BigQuery ingest target project.dataset.events",
            "BigQuery may still have replaced project.dataset.events, in which case its \
                 previous rows are gone",
        ),
        (
            truncate,
            "failed to empty BigQuery ingest target project.dataset.events",
            "BigQuery may still have emptied project.dataset.events, in which case its \
                 previous rows are gone",
        ),
    ] {
        for sent in [false, true] {
            // The server cancels the statement once it has read its request, then hangs up.
            let cancellation_slot: Arc<Mutex<Option<Arc<Cancellation>>>> = Arc::default();
            let slot = cancellation_slot.clone();
            let (endpoint, captured) = if sent {
                capture_requests_gated(vec![ddl_answer()], move || {
                    if let Some(cancellation) = slot.lock().unwrap().take() {
                        OperationCancelHandle(cancellation).try_cancel().unwrap();
                    }
                    false
                })
            } else {
                capture_requests(Vec::new())
            };
            let runtime = new_runtime().unwrap();
            let clients = ClientState::for_test_at(&endpoint);
            let (cancellation, operation) = operation(&runtime, clients.clone());
            if sent {
                *cancellation_slot.lock().unwrap() = Some(cancellation);
            } else {
                OperationCancelHandle(cancellation).try_cancel().unwrap();
            }
            let failure = in_context(&runtime, &clients, &operation, statement).unwrap_err();
            operation.finish();
            let requests = captured.join().unwrap();
            assert_eq!(requests.len(), usize::from(sent), "{label}");
            assert_failure(&failure, Status::Cancelled, &[label]);
            assert_eq!(
                failure.message.contains(hedge),
                sent,
                "{label}, sent {sent}: {}",
                failure.message
            );
        }
    }
}

/// A statement whose answer is lost may still have run, like one cancelled once it was sent:
/// a `replace` whose `TRUNCATE` went unanswered, with its new rows still uncommitted, cannot
/// let the caller believe the old rows stand.
#[test]
fn a_lost_truncate_warns_about_the_old_rows() {
    let (endpoint, captured) = capture_requests_gated(vec![ddl_answer()], || false);
    let failure = at_bigquery(&endpoint, |context| {
        target(context, IngestMode::Replace).truncate(&UNCANCELLABLE)
    })
    .unwrap_err();
    captured.join().unwrap();
    assert_failure(
        &failure,
        Status::IO,
        &[
            "failed to empty BigQuery ingest target project.dataset.events",
            "BigQuery may still have emptied project.dataset.events",
            "its previous rows are gone",
        ],
    );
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

/// A bound schema with no columns is refused before any request in every mode. `tables.insert`
/// accepts it and creates a table with no schema, which no query can read and no later
/// ingest can append to.
#[test]
fn an_ingest_without_columns_is_refused() {
    let schema = Arc::new(Schema::empty());
    for mode in MODES {
        let options = target_options(mode);
        let batch = RecordBatch::try_new_with_options(
            schema.clone(),
            Vec::new(),
            &RecordBatchOptions::new().with_row_count(Some(2)),
        )
        .unwrap();
        let (executed, _) = against_bigquery(Vec::new(), |context| {
            execute_ingest(*context, &options, reading(batch)).map(|_| ())
        });
        let (validated, _) = against_bigquery(Vec::new(), |context| validate_ingest(*context, &options, &schema));
        for outcome in [executed, validated] {
            assert_failure(&outcome.unwrap_err(), Status::InvalidArguments, &["no fields"]);
        }
    }
}

/// A `REPEATED TIMESTAMP` field, at any depth and from any Arrow list or timestamp layout that
/// normalizes to one, is refused before any request in every mode and in a dry run: Storage
/// Write fails every append carrying one, after `create` has made the table. Repeated
/// DATE, DATETIME and TIME, and timestamps inside an array of structs, are not refused.
#[test]
fn an_array_of_timestamps_sends_no_request() {
    let timestamp = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    let list = |item: DataType| DataType::new_list(item, true);
    let record =
        |name: &str, data_type: DataType| DataType::Struct(Fields::from(vec![Field::new(name, data_type, true)]));
    let refused = [
        ("ts", list(timestamp.clone())),
        (
            "ts",
            DataType::LargeList(Arc::new(Field::new(
                "element",
                DataType::Timestamp(TimeUnit::Nanosecond, Some("+01:00".into())),
                false,
            ))),
        ),
        (
            "ts",
            DataType::FixedSizeList(
                Arc::new(Field::new(
                    "item",
                    DataType::Timestamp(TimeUnit::Second, Some("UTC".into())),
                    true,
                )),
                2,
            ),
        ),
        ("record.ts", record("ts", list(timestamp.clone()))),
        ("outer.inner.ts", record("inner", record("ts", list(timestamp.clone())))),
        ("items.ts", list(record("ts", list(timestamp.clone())))),
    ];
    let accepted = [
        list(record("ts", timestamp.clone())),
        list(DataType::Date32),
        list(DataType::Timestamp(TimeUnit::Microsecond, None)),
        list(DataType::Time64(TimeUnit::Microsecond)),
        record("ts", timestamp),
    ];

    let column = |path: &str, data_type: DataType| -> SchemaRef {
        let name = path.split('.').next().unwrap();
        Arc::new(Schema::new(vec![Field::new(name, data_type, true)]))
    };
    for (path, data_type) in refused {
        let schema = column(path, data_type);
        for mode in MODES {
            let options = target_options(mode);
            let batch =
                RecordBatch::try_new(schema.clone(), vec![new_empty_array(schema.field(0).data_type())]).unwrap();
            let (executed, _) = against_bigquery(Vec::new(), |context| {
                execute_ingest(*context, &options, reading(batch)).map(|_| ())
            });
            let (validated, _) = against_bigquery(Vec::new(), |context| validate_ingest(*context, &options, &schema));
            for outcome in [executed, validated] {
                let failure = outcome.unwrap_err();
                assert_eq!(failure.status, Status::NotImplemented, "{path} {mode:?}");
                assert_eq!(
                    failure.message,
                    format!(
                        "ingest field {path:?} is ARRAY<TIMESTAMP>, which BigQuery Storage Write \
                         cannot append; ingest it as ARRAY<STRUCT<ts TIMESTAMP>> into a staging \
                         table and convert it with SQL"
                    )
                );
            }
        }
    }

    for data_type in accepted {
        let schema = column("values", data_type);
        let options = target_options(IngestMode::Create);
        let (outcome, requests) = against_bigquery(vec![missing_table()], |context| {
            validate_ingest(*context, &options, &schema)
        });
        outcome.unwrap_or_else(|failure| panic!("{}: {failure}", schema.field(0)));
        assert_eq!(requests.len(), 1, "only the table lookup was sent");
    }
}

/// Cancel reaches the table setup an ingest runs before its first append: a cancelled ingest
/// sends none of `get_table`, `insert_table` or the DDL a `replace` runs.
#[test]
fn cancelling_an_ingest_stops_its_table_setup() {
    for mode in [IngestMode::Create, IngestMode::Append, IngestMode::Replace] {
        let (endpoint, captured) = capture_requests(Vec::new());
        let runtime = new_runtime().unwrap();
        let clients = ClientState::for_test_at(&endpoint);
        let (cancellation, operation) = operation(&runtime, clients.clone());
        OperationCancelHandle(cancellation).try_cancel().unwrap();
        let failure = in_context(&runtime, &clients, &operation, |context| {
            plan_and_prepare(context, mode, &TableSchema::default())
        })
        .unwrap_err();
        operation.finish();
        assert_eq!(failure.status, Status::Cancelled, "{mode:?}: {failure}");
        assert!(captured.join().unwrap().is_empty(), "{mode:?}");
    }
}

/// A table another writer creates between the preflight read and the insert is written into
/// rather than reported: `create_append` appends to it and `replace` truncates it, exactly as
/// they would have had the read seen it.
#[test]
fn a_target_created_concurrently_is_planned_again() {
    let conflict = json!({"error": {"code": 409, "message": "Already Exists: Table"}});
    let existing = table(&json!([{"name": "id", "type": "INTEGER", "mode": "REQUIRED"}]));
    let bound = table_schema([field_mode("id", "INTEGER", "REQUIRED")]);
    for (mode, expected) in [
        (IngestMode::CreateAppend, TablePlan::Reuse),
        (IngestMode::Replace, TablePlan::Truncate),
    ] {
        let (outcome, requests) = against_bigquery(
            vec![missing_table(), (409, conflict.clone()), ok(existing.clone())],
            |context| plan_and_prepare(context, mode, &bound),
        );
        assert_eq!(outcome.unwrap(), expected, "{mode:?}");
        assert_eq!(methods(&requests), ["GET", "POST", "GET"], "{mode:?}");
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

/// An all-null column the table cannot type is reported as adbc.h asks for an append: the
/// target's absence as `NOT_FOUND`, and a column it lacks as the `ALREADY_EXISTS` of a
/// schema mismatch, not as an untypable `Null`. A dry run reports the same.
#[test]
fn a_null_column_needs_a_table_column() {
    let lacking = table(&json!([{"name": "id", "type": "INTEGER", "mode": "NULLABLE"}]));
    let batch = RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
        ("extra", Arc::new(NullArray::new(1)) as ArrayRef),
    ])
    .unwrap();
    for (target, status, message) in [
        (
            missing_table(),
            Status::NotFound,
            "BigQuery ingest target project.dataset.events does not exist",
        ),
        (
            ok(lacking),
            Status::AlreadyExists,
            "bound column \"extra\" is not in the table",
        ),
    ] {
        let (outcome, _, _) = ingest_against_mocks(
            vec![target.clone()],
            MockPlan::default(),
            IngestMode::Append,
            reading(batch.clone()),
        );
        assert_failure(&outcome.unwrap_err(), status, &[message]);

        let options = target_options(IngestMode::Append);
        let (outcome, _) = against_bigquery(vec![target], |context| {
            validate_ingest(*context, &options, &batch.schema())
        });
        assert_eq!(outcome.unwrap_err().status, status, "dry run");
    }
}

/// No mode creates a column for an all-null field: `create` and `replace` refuse it before any
/// request, and `create_append` once it knows there is no table to type it. A dry run does too.
#[test]
fn an_all_null_column_creates_no_table() {
    let batch = RecordBatch::try_from_iter([("note", Arc::new(NullArray::new(1)) as ArrayRef)]).unwrap();
    for (mode, responses) in [
        (IngestMode::Create, vec![]),
        (IngestMode::Replace, vec![]),
        (IngestMode::CreateAppend, vec![missing_table()]),
    ] {
        let options = target_options(mode);
        let (executed, _) = against_bigquery(responses.clone(), |context| {
            execute_ingest(*context, &options, reading(batch.clone())).map(|_| ())
        });
        let (validated, _) = against_bigquery(responses, |context| {
            validate_ingest(*context, &options, &batch.schema())
        });
        for outcome in [executed, validated] {
            assert_failure(
                &outcome.unwrap_err(),
                Status::NotImplemented,
                &["\"note\"", "type Null"],
            );
        }
    }
}

/// A target that is not a table is the refusal an append reports, before its columns are used to
/// type the bound data, which a snapshot's REQUIRED column would refuse for an all-null field.
#[test]
fn an_append_into_a_snapshot_is_refused() {
    let mut snapshot = table(&json!([{"name": "id", "type": "INTEGER", "mode": "REQUIRED"}]));
    snapshot["type"] = json!("SNAPSHOT");
    let batch = RecordBatch::try_from_iter([("id", Arc::new(NullArray::new(1)) as ArrayRef)]).unwrap();
    let (outcome, _, _) = ingest_against_mocks(
        vec![ok(snapshot)],
        MockPlan::default(),
        IngestMode::Append,
        reading(batch),
    );
    assert_failure(
        &outcome.unwrap_err(),
        Status::InvalidArguments,
        &["BigQuery ingest target project.dataset.events is a SNAPSHOT, not a table"],
    );
}

/// Only a 404 means that the target does not exist. `create` looks up nothing.
#[test]
fn a_refused_lookup_ends_the_ingest() {
    for mode in [IngestMode::Append, IngestMode::CreateAppend, IngestMode::Replace] {
        let denied = (403, error_body("accessDenied", "Access Denied"));
        let (outcome, requests, storage) = ingest_against_mocks(
            vec![denied, ok(json!({})), ddl_answer()],
            MockPlan::default(),
            mode,
            reading(one_id_batch()),
        );
        assert_failure(
            &outcome.unwrap_err(),
            Status::Unauthorized,
            &["failed to inspect BigQuery ingest target project.dataset.events"],
        );
        assert_eq!(methods(&requests), ["GET"], "{mode:?}");
        assert_eq!(storage.write_calls(), (0, 0), "{mode:?}");
    }
}

/// An append reads its target before its rows, so a target it cannot write into is reported
/// before the bound stream is read: the reader here fails if it is ever asked for a batch.
#[test]
fn an_append_into_a_mismatched_table_reads_no_rows() {
    let existing = table(&json!([{"name": "other", "type": "STRING", "mode": "NULLABLE"}]));
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let reader = RecordBatchIterator::new([Err(ArrowError::ComputeError("the rows were read".to_owned()))], schema);
    let (outcome, _, storage) = ingest_against_mocks(
        vec![ok(existing)],
        MockPlan::default(),
        IngestMode::Append,
        Box::new(reader),
    );
    let failure = outcome.unwrap_err();
    assert_failure(
        &failure,
        Status::AlreadyExists,
        &["bound column \"id\" is not in the table"],
    );
    assert_eq!(storage.write_calls(), (0, 0));
}

/// Only an ingest that creates or replaces its target normalizes its first batch whole before
/// preparing the target. An append into an existing table changes nothing before its commit, so
/// it normalizes each row once, as it is sent.
#[test]
fn first_batches_are_checked_before_table_changes() {
    let existing = table(&json!([{"name": "id", "type": "INTEGER", "mode": "REQUIRED"}]));
    for (mode, responses, normalized_rows) in [
        (IngestMode::Append, vec![ok(existing.clone())], 1),
        (IngestMode::CreateAppend, vec![ok(existing.clone())], 1),
        (IngestMode::CreateAppend, vec![missing_table(), ok(json!({}))], 2),
        (IngestMode::Create, vec![ok(json!({}))], 2),
        (IngestMode::Replace, vec![ok(existing), ddl_answer()], 2),
    ] {
        NORMALIZED_ROWS.with(|rows| rows.set(0));
        let (outcome, _, storage) = ingest_against_mocks(responses, MockPlan::default(), mode, reading(one_id_batch()));
        assert_eq!(outcome.unwrap(), 1, "{mode:?}");
        assert_eq!(NORMALIZED_ROWS.with(std::cell::Cell::get), normalized_rows, "{mode:?}");
        assert_eq!(storage.finalized(), (Some(1), true), "{mode:?}");
    }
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
    let (outcome, requests) = against_bigquery(vec![(409, conflict)], |context| {
        plan_and_prepare(
            context,
            IngestMode::Create,
            &table_schema([field_mode("id", "INTEGER", "REQUIRED")]),
        )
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
    assert_eq!(requests.len(), 1, "only the insert was sent");
}

/// A `tables.insert` that failed without a verdict, such as a 503 or a lost response, may still
/// have created the target, after which a `create` retry would only meet it: the failure says so
/// and names the mode that writes either way. A refusal created nothing and says nothing more.
#[test]
fn a_lost_create_says_the_table_may_exist() {
    let schema = table_schema([field_mode("id", "INTEGER", "NULLABLE")]);
    let create = |context: &IngestContext<'_>, mode| target(context, mode).prepare(&schema, TablePlan::Create);
    for (mode, answer, remedies) in [
        (
            IngestMode::Create,
            (503, error_body("backendError", "try again")),
            &[
                "BigQuery may still have created project.dataset.events",
                "retry with adbc.ingest.mode=\"adbc.ingest.mode.create_append\"",
            ][..],
        ),
        (
            IngestMode::CreateAppend,
            (503, error_body("backendError", "try again")),
            &["BigQuery may still have created project.dataset.events"][..],
        ),
        (
            IngestMode::Create,
            (400, error_body("invalid", "Invalid table ID")),
            &[][..],
        ),
    ] {
        let (outcome, requests) = against_bigquery(vec![answer.clone()], |context| create(context, mode));
        let failure = outcome.unwrap_err();
        assert_message(
            &failure,
            &["failed to create BigQuery ingest target project.dataset.events"],
        );
        if remedies.is_empty() {
            assert_message_omits(&failure, &["may still have created"]);
        } else {
            assert_message(&failure, remedies);
        }
        if mode != IngestMode::Create {
            assert_message_omits(&failure, &["create_append"]);
        }
        assert_eq!(requests.len(), 1, "{mode:?} {}", answer.0);
    }

    // The insert landed, but its answer never arrived.
    let (endpoint, server) = capture_requests_gated(vec![ok(json!({}))], || false);
    let outcome = at_bigquery(&endpoint, |context| create(context, IngestMode::Create));
    assert_message(
        &outcome.unwrap_err(),
        &[
            "BigQuery may still have created project.dataset.events",
            "retry with adbc.ingest.mode=\"adbc.ingest.mode.create_append\"",
        ],
    );
    assert_eq!(server.join().unwrap().len(), 1, "the insert was not resent");

    // An insert that could not connect sent nothing, so it created nothing either.
    let outcome = at_bigquery(crate::test_support::UNREACHABLE_ENDPOINT, |context| {
        create(context, IngestMode::Create)
    });
    let failure = outcome.unwrap_err();
    assert_failure(
        &failure,
        Status::IO,
        &["failed to create BigQuery ingest target project.dataset.events"],
    );
    assert_message_omits(&failure, &["may still have created", "create_append"]);
}

// Ingests driven end to end against a scripted Storage Write server.
//
// A live ingest cannot tear an `AppendRows` stream on demand, so these cover
// replays and their interaction with the append pipeline and finalize. The mock keeps a real write cursor: it applies an append only at
// the cursor, answers `ALREADY_EXISTS` behind it, and reports its own row count at finalize, so
// a replay that wrote rows twice fails the finalize check.

const TABLE: &str = "projects/project/datasets/dataset/tables/events";
/// Five batches of two rows, so the ingest sends one append per batch at offsets 0, 2, 4, 6
/// and 8. That exceeds the append pipeline's depth, so a tear leaves successors queued behind
/// the failed append.
const BATCHES: i64 = 5;
const ROWS_PER_BATCH: i64 = 2;
const TOTAL: i64 = BATCHES * ROWS_PER_BATCH;

fn ingest_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
    ]))
}

fn ingest_batches(schema: &SchemaRef) -> Vec<RecordBatch> {
    (0..BATCHES)
        .map(|batch| {
            let ids = (0..ROWS_PER_BATCH)
                .map(|row| batch * ROWS_PER_BATCH + row)
                .collect::<Vec<_>>();
            let names = ids.iter().map(|id| format!("row-{id}")).collect::<Vec<_>>();
            RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int64Array::from(ids)), Arc::new(StringArray::from(names))],
            )
            .unwrap()
        })
        .collect()
}

/// Runs a `create` ingest of [`ingest_batches`] against a Storage Write mock following `plan`.
fn ingest(plan: MockPlan) -> (adbc_core::error::Result<i64>, StorageMock) {
    let schema = ingest_schema();
    let batches = ingest_batches(&schema);
    ingest_from(
        plan,
        Box::new(RecordBatchIterator::new(batches.into_iter().map(Ok), schema)),
    )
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

#[test]
fn the_first_batch_is_released_early() {
    let schema = ingest_schema();
    let array = Arc::new(Int64Array::from(vec![1; 1024 * 1024]).slice(0, 2));
    assert_eq!(array.get_buffer_memory_size(), 8 * 1024 * 1024);
    let first = RecordBatch::try_new(
        schema.clone(),
        vec![array, Arc::new(StringArray::from(vec!["first", "second"]))],
    )
    .unwrap();
    let mut batches = std::iter::once(first).chain(ingest_batches(&schema));
    let mut previous: Option<arrow_buffer::Buffer> = None;
    let reader = RecordBatchIterator::new(
        std::iter::from_fn(move || {
            if let Some(buffer) = previous.as_ref() {
                assert_eq!(
                    buffer.strong_count(),
                    1,
                    "only the test's observer may retain the previous input buffer"
                );
            }
            let next = batches.next();
            previous = next
                .as_ref()
                .map(|batch| batch.column(0).to_data().buffers()[0].clone());
            next.map(Ok)
        }),
        schema,
    );

    let (rows, mock) = ingest_from(MockPlan::default(), Box::new(reader));
    let rows = rows.unwrap();
    assert_eq!(rows, TOTAL + ROWS_PER_BATCH);
    assert_eq!(mock.finalized(), (Some(rows), true));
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

/// A rejected append is reported, not the `OUT_OF_RANGE` its queued successors then earn.
///
/// The test first asserts that a successor was answered `OUT_OF_RANGE`, or it would pass for a
/// driver with nothing to drop. The mock holds the refusal until a successor arrives (see
/// `MockPlan::reject_at`), so that record is complete when the driver returns.
///
/// A table that took rows before is not a new one that is yet to appear, so `NOT_FOUND` counts too.
#[test]
fn the_first_rejected_append_is_the_one_reported() {
    for (code, status, name) in [
        (INVALID_ARGUMENT, Status::InvalidArguments, "INVALID_ARGUMENT"),
        (NOT_FOUND, Status::NotFound, "NOT_FOUND"),
    ] {
        let (outcome, mock) = ingest(MockPlan {
            reject_at: Some((ROWS_PER_BATCH, code)),
            ..MockPlan::default()
        });
        let rejected_successors = mock.out_of_range_offsets();
        assert!(!rejected_successors.is_empty());
        assert!(
            rejected_successors.iter().all(|offset| *offset > ROWS_PER_BATCH),
            "{rejected_successors:?}"
        );

        let failure = outcome.unwrap_err();
        assert_failure(&failure, status, &[TABLE, name]);
        assert_message_omits(&failure, &["OUT_OF_RANGE"]);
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

/// `ALREADY_EXISTS` on the first send of a driver-assigned offset is a failure: absorbing it
/// would turn the signal of drifted offset accounting into a silently short ingest.
#[test]
fn already_exists_on_a_first_send_is_reported() {
    let (outcome, mock) = ingest(MockPlan {
        already_exists_at: Some(ROWS_PER_BATCH),
        ..MockPlan::default()
    });
    assert_failure(&outcome.unwrap_err(), Status::AlreadyExists, &[TABLE]);
    // The abandoned stream is finalized best-effort, and nothing is committed.
    let (finalized, committed) = mock.finalized();
    assert!(finalized.is_some(), "the abandoned stream was left open");
    assert!(!committed, "a failed ingest must not commit its stream");
}

#[test]
fn a_reader_failure_ends_a_stalled_append() {
    let runtime = new_runtime().unwrap();
    let schema = ingest_schema();
    let gate = Arc::new((Notify::new(), Notify::new()));
    let plan = MockPlan {
        append_gate: Some((ROWS_PER_BATCH, gate.clone())),
        ..MockPlan::default()
    };
    let batches = ingest_batches(&schema);
    let (fail, failure_allowed) = std::sync::mpsc::channel();
    let reader = RecordBatchIterator::new(
        batches.into_iter().take(2).map(Ok).chain(std::iter::once_with(move || {
            failure_allowed.recv_timeout(Duration::from_secs(5)).unwrap();
            Err(ArrowError::ComputeError("the source broke".to_owned()))
        })),
        schema,
    );
    let (sent, received) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        scope.spawn(|| sent.send(ingest_from(plan, Box::new(reader))).unwrap());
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
    const ROWS: i64 = 300_000;

    let schema = ingest_schema();
    // About 22 bytes a row, so 6.6 MB in all.
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from_iter_values(0..ROWS)),
            Arc::new(StringArray::from_iter_values((0..ROWS).map(|row| format!("{row:010}")))),
        ],
    )
    .unwrap();
    let (rows, mock) = ingest_from(MockPlan::default(), reading(batch));
    assert_eq!(rows.unwrap(), ROWS);
    let offsets = mock.append_offsets();
    assert_eq!(offsets.len(), 2, "{offsets:?}");
    assert!(
        (ROWS / 10..ROWS / 4).contains(&offsets[1]),
        "the first append carried {} of {ROWS} rows",
        offsets[1]
    );
}

#[test]
fn rejected_rows_are_never_replayed() {
    let (outcome, mock) = ingest(MockPlan {
        reject_at: Some((ROWS_PER_BATCH, INVALID_ARGUMENT)),
        rejected_rows: vec![(1, "invalid timestamp")],
        ..MockPlan::default()
    });
    assert_failure(
        &outcome.unwrap_err(),
        Status::InvalidData,
        &["input row 3", "invalid timestamp"],
    );
    assert_eq!(mock.write_calls(), (1, 1));
    assert!(!mock.finalized().1);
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
        let schema = later.schema();
        let earlier = RecordBatch::try_new(schema.clone(), vec![later.column(0).slice(0, 1)]).unwrap();
        let batches = [earlier.clone(), earlier.clone(), earlier, later];
        let reader = RecordBatchIterator::new(batches.map(Ok), schema);
        let (outcome, mock) = ingest_from(MockPlan::default(), Box::new(reader));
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
fn ingest_options_override_statement_defaults() {
    let default_project = ProjectIdentifier::try_new("default-project").unwrap();
    let explicit_project = ProjectIdentifier::try_new("explicit-project").unwrap();
    let mut options = IngestOptions {
        target_table: Some("target table".to_owned()),
        ..IngestOptions::default()
    };
    let defaults = |catalog: Option<&ProjectIdentifier>, schema: Option<&str>| Namespace {
        catalog: catalog.cloned(),
        schema: schema.map(Arc::from),
    };
    let resolve = |options: &IngestOptions| {
        let defaults = defaults(Some(&default_project), Some("default_dataset"));
        resolve_table(&defaults, options).map(|table| table.to_string())
    };
    assert_eq!(
        resolve(&options).unwrap(),
        "default-project.default_dataset.target table"
    );
    options.target_catalog = Some(explicit_project);
    options.target_db_schema = Some("explicit_dataset".to_owned());
    assert_eq!(
        resolve(&options).unwrap(),
        "explicit-project.explicit_dataset.target table"
    );

    // Each missing part names the options that would supply it.
    for (catalog, schema, table, message) in [
        (
            None,
            Some("dataset"),
            Some("table"),
            "bulk ingest needs a BigQuery project; set adbc.ingest.target_catalog or \
             bigquery.project_id",
        ),
        (
            Some(&default_project),
            None,
            Some("table"),
            "bulk ingest needs a BigQuery dataset; set adbc.ingest.target_db_schema or \
             bigquery.dataset_id",
        ),
        (
            Some(&default_project),
            Some("dataset"),
            None,
            "bulk ingest needs a target table; set adbc.ingest.target_table",
        ),
    ] {
        let options = IngestOptions {
            target_table: table.map(str::to_owned),
            ..IngestOptions::default()
        };
        let failure = resolve_table(&defaults(catalog, schema), &options).unwrap_err();
        assert_eq!(failure.status, Status::InvalidState);
        assert_eq!(failure.message, message);
    }
}
