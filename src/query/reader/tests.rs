use std::sync::Arc;

use adbc_core::CancelHandle;
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{ArrowError, DataType, Field, Schema};
use serde_json::{Value, json};

use crate::cancellation::{Cancellation, Operation, OperationCancelHandle, operation_reader};
use crate::clients::ClientState;
use crate::metadata;
use crate::query::ExecutionProgress;
use crate::runtime::SharedRuntime;
use crate::test_support::errors::{assert_failure, assert_message};
use crate::test_support::grpc::{MockPlan, StorageMock, ipc_messages};
use crate::test_support::http::{capture_requests, error_body, ok};

use super::*;

/// `body` with `fields`.
fn with(mut body: Value, fields: Value) -> Value {
    let Value::Object(fields) = fields else {
        panic!("not an object: {fields}")
    };
    body.as_object_mut().unwrap().extend(fields);
    body
}

fn schema_of(name: &str, data_type: &str) -> Value {
    json!({"fields": [{"name": name, "type": data_type}]})
}

/// Rows of one column.
fn rows(values: impl IntoIterator<Item = impl ToString>) -> Value {
    values
        .into_iter()
        .map(|value| json!({"f": [{"v": value.to_string()}]}))
        .collect()
}

/// The complete answer of `SELECT 7 AS value` as job `project:US.job`, with `fields`, where null
/// leaves one out.
fn answer(fields: Value) -> QueryResponse {
    let body = json!({
        "jobComplete": true,
        "jobReference": {"projectId": "project", "jobId": "job", "location": "US"},
        "statementType": "SELECT",
        "schema": schema_of("value", "INTEGER"),
        "rows": rows([7])
    });
    let mut body = with(body, fields);
    body.as_object_mut().unwrap().retain(|_, value| !value.is_null());
    QueryResponse::decode(body.to_string().as_bytes(), "query response").unwrap()
}

/// The finished job of [`answer`], with `fields`.
fn job(fields: Value) -> (u16, Value) {
    let body = json!({
        "jobReference": {"projectId": "project", "jobId": "job", "location": "US"},
        "status": {"state": "DONE"}
    });
    ok(with(body, fields))
}

/// Settings for results that need no further request.
fn offline() -> ExecutionContext {
    ExecutionContext::for_test(crate::test_support::UNREACHABLE_ENDPOINT)
}

fn reader_of(
    context: &ExecutionContext,
    complete: QueryResponse,
    operation: &Operation,
) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
    let progress = ExecutionProgress::default();
    result_reader(Execution::new(context, operation, &progress, "test")?, complete)
}

/// Reads `complete` as a statement does.
fn read(context: &ExecutionContext, complete: QueryResponse) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
    let cancellation = Cancellation::new(context.runtime.clone(), context.state.clone(), "statement");
    let operation = cancellation.begin();
    let reader = reader_of(context, complete, &operation)?;
    Ok(operation_reader(reader, operation))
}

fn integers(reader: impl RecordBatchReader) -> Vec<i64> {
    reader
        .flat_map(|batch| batch.unwrap().column(0).as_primitive::<Int64Type>().values().to_vec())
        .collect()
}

fn assert_cancelled(failure: &ArrowError) {
    let ArrowError::ExternalError(source) = failure else {
        panic!("expected an external ADBC cancellation error, got {failure}");
    };
    let failure = source.downcast_ref::<adbc_core::error::Error>().unwrap();
    assert_eq!(failure.status, Status::Cancelled);
}

#[test]
fn a_resident_result_reports_an_invalid_cell_once() {
    let complete = answer(json!({"rows": rows(["private-invalid-integer"])}));

    let mut reader = read(&offline(), complete).expect("row conversion errors belong to the result stream");
    assert_eq!(reader.schema().field(0).data_type(), &DataType::Int64);
    let failure = reader.next().unwrap().unwrap_err().to_string();
    assert!(failure.contains("result row 0, column \"value\""), "{failure}");
    assert!(!failure.contains("private-invalid-integer"), "{failure}");
    assert!(reader.next().is_none());
}

#[test]
fn the_resident_limit_loses_no_row() {
    for row_count in [1, 100, 300, 3_000] {
        let reader = read(&offline(), answer(json!({"rows": rows(0..row_count)}))).unwrap();
        assert_eq!(integers(reader), (0..row_count).collect::<Vec<_>>(), "{row_count}");
    }
}

#[test]
fn a_resident_result_reports_a_cancel_once() {
    let context = offline();
    for after_batch in [false, true] {
        let cancellation = Cancellation::new(context.runtime.clone(), context.state.clone(), "statement");
        let operation = cancellation.begin();
        let inner = reader_of(&context, answer(json!({})), &operation).unwrap();
        let mut reader = operation_reader(inner, operation);
        if after_batch {
            assert_eq!(reader.next().unwrap().unwrap().num_rows(), 1);
        }

        let handle = OperationCancelHandle(cancellation);
        handle.try_cancel().unwrap();

        assert_cancelled(&reader.next().unwrap().unwrap_err());
        assert!(reader.next().is_none());
        assert_eq!(handle.try_cancel().unwrap_err().status, Status::InvalidState);
    }
}

#[test]
fn a_wait_for_the_conversion_permit_can_be_cancelled() {
    use std::sync::mpsc;
    use std::time::Duration;

    let runtime = crate::runtime::single_conversion_runtime();
    let permit = runtime.result_conversion_permits.clone().try_acquire_owned().unwrap();
    let context = ExecutionContext { runtime, ..offline() };
    let cancellation = Cancellation::new(context.runtime.clone(), context.state.clone(), "statement");
    let operation = cancellation.begin();
    let inner = reader_of(&context, answer(json!({})), &operation)
        .expect("creating a resident reader must not wait for row conversion");
    let mut reader = operation_reader(inner, operation);
    let (finished, wait_for_finish) = mpsc::channel();
    let read = std::thread::spawn(move || {
        finished.send((reader.next(), reader.next().is_none())).unwrap();
    });
    let early = wait_for_finish.recv_timeout(Duration::from_millis(100));
    let cancelled = OperationCancelHandle(cancellation).try_cancel();
    let result = wait_for_finish.recv_timeout(Duration::from_secs(5));
    // Release before asserting so a broken cancellation wait cannot leave the test thread stuck.
    drop(permit);
    read.join().unwrap();

    assert!(early.is_err(), "row conversion bypassed the shared permit");
    cancelled.unwrap();
    let (first, exhausted) = result.expect("a cancel must end the wait for the permit");
    assert_cancelled(&first.unwrap().unwrap_err());
    assert!(exhausted);
}

/// BigQuery omits zero-valued statistics, so a missing cost is not worth a `jobs.get`: it is
/// reported as absent, not as zero. A result at hand then needs no request at all. A missing
/// statement type is, and one transient failure must not cost the query its job metadata.
#[test]
fn only_a_missing_statement_type_fetches_the_job() {
    let omitted = json!({"totalBytesBilled": null, "totalSlotMs": null});
    for (missing, cost, expected_requests) in [
        (json!({}), Some("0"), 0),
        (omitted, None, 0),
        (json!({"statementType": null}), Some("0"), 2),
    ] {
        let statistics = json!({"statementType": "SELECT", "totalBytesBilled": "0", "totalSlotMs": "0"});
        // One staged answer too many, so a further fetch is captured and fails the count below.
        let described = job(json!({"statistics": {"query": statistics}}));
        let (endpoint, server) = capture_requests(vec![
            (503, error_body("backendError", "unavailable")),
            described.clone(),
            described,
        ]);
        let context = ExecutionContext::for_test(&endpoint);
        let reader = read(&context, answer(with(statistics, missing.clone()))).unwrap();

        let schema = reader.schema();
        let reported = |key| schema.metadata().get(key).map(String::as_str);
        assert_eq!(reported(metadata::QUERY_ID), Some("job"), "{missing}");
        assert_eq!(reported(metadata::STATEMENT_TYPE), Some("SELECT"), "{missing}");
        assert_eq!(reported(metadata::TOTAL_BYTES_BILLED), cost, "{missing}");
        assert_eq!(reported(metadata::SLOT_MILLIS), cost, "{missing}");
        assert_eq!(integers(reader), [7]);
        assert_eq!(server.stop().len(), expected_requests, "{missing}");
    }
}

/// The job's schema, which the query's answer may lack, outranks it.
#[test]
fn a_select_takes_its_schema_from_either_response() {
    let query_schema = || schema_of("query_result", "INTEGER");
    let job_schema = || schema_of("job_result", "STRING");
    for (query, job_statistics, expected) in [
        (Value::Null, Value::Null, None),
        (query_schema(), Value::Null, Some(("query_result", DataType::Int64))),
        (Value::Null, job_schema(), Some(("job_result", DataType::Utf8))),
        (query_schema(), job_schema(), Some(("job_result", DataType::Utf8))),
    ] {
        let statistics = json!({"query": {"statementType": "SELECT", "schema": job_statistics}});
        let (endpoint, server) = capture_requests(vec![job(json!({"statistics": statistics}))]);
        let complete = answer(json!({"statementType": null, "schema": query, "rows": null}));
        let result = read(&ExecutionContext::for_test(&endpoint), complete);
        server.served(1);
        let Some((name, data_type)) = expected else {
            let failure = result.err().expect("SELECT requires a result schema");
            assert_failure(&failure, Status::InvalidData, &["completed without a result schema"]);
            continue;
        };
        let mut reader = result.unwrap();
        let schema = reader.schema();
        assert_eq!(schema.field(0).name(), name);
        assert_eq!(schema.field(0).data_type(), &data_type);
        assert_eq!(schema.metadata()[metadata::STATEMENT_TYPE], "SELECT");
        assert!(reader.next().is_none());
    }
}

/// Storage Read rereads the whole result, so a first page that already ends the result is served
/// as is, and only rows still to page through justify the job lookup a read session starts with.
#[test]
fn only_further_pages_justify_a_storage_read() {
    const ROWS: usize = INLINE_RESULT_BYTES;
    for page_token in ["", "next"] {
        let (endpoint, server) = capture_requests(vec![job(json!({}))]);
        let complete = answer(json!({"rows": rows([7; ROWS]), "pageToken": page_token}));
        let reader = read(&ExecutionContext::for_test(&endpoint), complete).unwrap();
        if page_token.is_empty() {
            assert_eq!(integers(reader).len(), ROWS);
        }
        let requests = server.stop();
        let lookup = "GET /bigquery/v2/projects/project/jobs/job?";
        let lookups = requests.iter().filter(|request| request.line.starts_with(lookup));
        assert_eq!(lookups.count(), usize::from(!page_token.is_empty()));
    }
}

/// Reads job `job_id`, whose first page is `first`, on over REST pages of `[8]` and `[9]`.
fn read_further_pages(job_id: &str, first: &Value) -> Vec<i64> {
    let page = |value: u32, token: &str| ok(json!({"jobComplete": true, "rows": rows([value]), "pageToken": token}));
    let (endpoint, server) = capture_requests(vec![page(8, "third"), page(9, "")]);
    let mut context = ExecutionContext::for_test(&endpoint);
    context.result_options.use_storage_read = false;
    let reference = json!({"projectId": "project", "jobId": job_id, "location": "US"});
    let complete = answer(json!({"jobReference": reference, "rows": first, "pageToken": "second"}));
    let values = integers(read(&context, complete).unwrap());
    server.served(2);
    values
}

/// `crate::diag`'s tests run this one for the event it writes.
#[test]
fn a_result_is_read_over_further_rest_pages() {
    assert_eq!(read_further_pages("paged-diag", &rows([7])), [7, 8, 9]);
}

#[test]
fn an_empty_page_follows_its_token() {
    assert_eq!(read_further_pages("job", &json!([])), [8, 9]);
}

/// A result with a row too large for any REST response is not an empty result: without
/// Storage Read it fails, saying how to read it.
#[test]
fn a_result_too_large_for_rest_needs_storage_read() {
    let mut context = offline();
    context.result_options.use_storage_read = false;
    let mut complete = answer(json!({"rows": null, "totalRows": "2"}));
    complete.rows_exceed_rest = true;

    let failure = read(&context, complete).err().unwrap();
    assert_eq!(failure.status, Status::InvalidArguments);
    assert_message(&failure, &["20 MiB", "bigquery.query.use_storage_api_disabled_client"]);
}

/// The status and details are how a caller recognizes a refusal that is worth a retry, such as the
/// read-session rate limit.
#[test]
fn a_result_too_large_for_rest_keeps_the_refusal() {
    let mut reason = error("BigQuery refused a Storage Read session", Status::IO);
    reason.vendor_code = 429;
    reason.sqlstate = [72, 89, 48, 48, 48];
    reason.details = Some(vec![("reason".to_owned(), b"rateLimitExceeded".to_vec())]);
    let failure = rows_exceed_rest_error(Some(reason.clone()));
    assert_failure(&failure, Status::IO, &["20 MiB", &reason.message]);
    assert_eq!(failure.vendor_code, reason.vendor_code);
    assert_eq!(failure.sqlstate, reason.sqlstate);
    assert_eq!(failure.details, reason.details);
}

/// Reads a paginated result, whose first page has one row, through a read session that serves
/// three, after a job lookup that answers with `statistics`.
fn read_through_storage_read(statistics: &Value) -> StorageMock {
    let runtime: SharedRuntime = crate::runtime::new_runtime().unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("value", DataType::Int64, true)]));
    let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![1, 2, 3]))]).unwrap();
    let (read_schema, messages) = ipc_messages(&schema, &[batch]);
    let plan = MockPlan {
        read_schema,
        read_responses: messages.into_iter().map(|message| (3, message)).collect(),
        ..MockPlan::default()
    };
    let storage = StorageMock::start(&runtime, plan);
    let reference = json!({"projectId": "project", "jobId": "storage-diag", "location": "US"});
    // The job lookup names the destination table the read session reads.
    let table = json!({"projectId": "project", "datasetId": "_anon", "tableId": "results"});
    let (endpoint, server) = capture_requests(vec![job(json!({
        "jobReference": reference,
        "statistics": statistics,
        "configuration": {"query": {"destinationTable": table}}
    }))]);
    let mut config = crate::clients::test_config();
    config.endpoints.bigquery = Some(endpoint.as_str().into());
    config.endpoints.storage = Some(storage.endpoint().into());
    let context = ExecutionContext {
        runtime,
        state: ClientState::for_test_with(&config),
        ..ExecutionContext::for_test(&endpoint)
    };
    let complete = answer(json!({"jobReference": reference, "rows": rows([1]), "pageToken": "next"}));
    // A later row can be too wide for REST, so the first page's row must not be emitted before the
    // session's.
    assert_eq!(integers(read(&context, complete).unwrap()), [1, 2, 3]);
    server.served(1);
    storage
}

/// `jobs.getQueryResults` returns a destination table as its job left it, even after a later job
/// appends to it or truncates it (verified live), so the read session reads the table as of the
/// job's end. A job reporting no end reads the table as it is. `crate::diag`'s tests run this one
/// for the event it writes.
#[test]
fn a_storage_read_reads_the_table_as_the_job_left_it() {
    for (statistics, snapshot) in [
        (json!({"endTime": "1794392829005"}), Some((1_794_392_829, 5_000_000))),
        (json!({}), None),
    ] {
        let storage = read_through_storage_read(&statistics);
        assert_eq!(storage.session_snapshot_times(), [snapshot]);
        // A second stream would lose the order of the rows.
        assert_eq!(storage.session_stream_limits(), [1]);
    }
}
