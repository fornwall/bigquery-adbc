use std::ffi::CStr;
use std::sync::Arc;

use adbc_core::constants::{
    ADBC_STATUS_INVALID_ARGUMENT, ADBC_STATUS_INVALID_DATA, ADBC_STATUS_INVALID_STATE, ADBC_STATUS_NOT_IMPLEMENTED,
    ADBC_STATUS_OK,
};
use adbc_core::error::AdbcStatusCode;
use arrow_array::ffi::to_ffi;
use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, RecordBatchIterator, StructArray};
use arrow_schema::{DataType, Field, Schema};
use serde_json::json;

use super::*;
use crate::ffi::options::{
    cancel_handle, get_option, get_option_bytes, get_option_double, get_option_int, release_handle, set_option,
    set_option_bytes, set_option_double, set_option_int,
};
use crate::ffi::test_support::{assert_refused, call, edit_stream, get, null, release, set};
use crate::test_support::driver::{test_statement, test_statement_at};
use crate::test_support::http::{capture_requests, completed_job};

const TARGET_TABLE: &str = "adbc.ingest.target_table";
const PROGRESS: &CStr = c"adbc.statement.exec.progress";
const MAX_PROGRESS: &CStr = c"adbc.statement.exec.max_progress";

fn live_handle() -> FFI_AdbcStatement {
    handle_for(test_statement())
}

/// A handle as `statement_new` fills it.
fn handle_for(statement: BigQueryStatement) -> FFI_AdbcStatement {
    let mut handle = FFI_AdbcStatement::default();
    // SAFETY: The handle is a live, empty local.
    unsafe { install(&raw mut handle, export_statement(statement)) }.unwrap();
    handle
}

/// `AdbcStatementCancel` on an idle statement, which must reach the statement's own cancel handle
/// and get its refusal, not the export layer's for a handle without one.
fn assert_nothing_to_cancel(handle: &mut FFI_AdbcStatement) {
    let (status, message) = call(|error| {
        // SAFETY: The handle is a live local; the error output is fresh.
        unsafe { cancel_handle(handle, error) }
    });
    assert_eq!(status, ADBC_STATUS_INVALID_STATE);
    assert_eq!(
        message.as_deref(),
        Some("no active BigQuery statement operation to cancel")
    );
}

/// Read a progress key through the exported double getter, which must succeed.
fn progress_through_the_abi(handle: &mut FFI_AdbcStatement, key: &CStr) -> f64 {
    let mut value = -1.0_f64;
    // SAFETY: The handle is exclusively borrowed, and the key and scalar output are live.
    let status = unsafe { get_option_double(handle, key.as_ptr(), &raw mut value, null()) };
    assert_eq!(status, ADBC_STATUS_OK, "{key:?}");
    value
}

fn set_sql(handle: &mut FFI_AdbcStatement, query: &CStr) -> AdbcStatusCode {
    // SAFETY: The handle is exclusively borrowed and the query outlives the call.
    unsafe { statement_set_sql_query(handle, query.as_ptr(), null()) }
}

fn prepare(handle: &mut FFI_AdbcStatement) -> (AdbcStatusCode, Option<String>) {
    // SAFETY: The handle is exclusively borrowed; the error output is fresh.
    call(|error| unsafe { statement_prepare(handle, error) })
}

/// `AdbcStatementBind`, which must consume both structs whatever it returns (adbc.h:2100-2102):
/// callers free neither, so a struct left populated would leak once per bind.
#[track_caller]
fn bind(
    handle: &mut FFI_AdbcStatement,
    values: &mut FFI_ArrowArray,
    schema: &mut FFI_ArrowSchema,
) -> (AdbcStatusCode, Option<String>) {
    let outcome = call(|error| {
        // SAFETY: The handle is exclusively borrowed, and each struct is released or a live Arrow
        // export whose ownership the call takes. A caller that edited an export's metadata makes
        // sure the driver refuses it before reading memory the edit misdescribes.
        unsafe { statement_bind(handle, values, schema, error) }
    });
    assert!(
        values.release().is_none() && schema.release().is_none(),
        "Bind must consume both structs: {outcome:?}"
    );
    outcome
}

/// `AdbcStatementBindStream`, which must consume the stream whatever it returns
/// (adbc.h:2114-2116).
#[track_caller]
fn bind_stream(handle: &mut FFI_AdbcStatement, stream: &mut FFI_ArrowArrayStream) -> (AdbcStatusCode, Option<String>) {
    let outcome = call(|error| {
        // SAFETY: The handle is exclusively borrowed and the stream is live, with callbacks that
        // match its private data or that the driver rejects before calling them.
        unsafe { statement_bind_stream(handle, stream, error) }
    });
    assert!(
        stream.release().is_none(),
        "BindStream must consume the stream: {outcome:?}"
    );
    outcome
}

/// A well-formed bind on `handle`, which a statement that was not poisoned accepts.
fn bind_fresh(handle: &mut FFI_AdbcStatement) -> AdbcStatusCode {
    let (mut values, mut schema) = fresh_bind_arguments();
    bind(handle, &mut values, &mut schema).0
}

/// Check that a refused bind left `handle` usable, then release it: a poisoned statement refuses
/// a well-formed bind.
#[track_caller]
fn finish_usable(mut handle: FFI_AdbcStatement) {
    assert_eq!(bind_fresh(&mut handle), ADBC_STATUS_OK);
    release(&mut handle);
}

/// One row of one column, rebuilt per use because a bind consumes what it is handed.
fn fresh_bind_batch() -> RecordBatch {
    RecordBatch::try_from_iter([("value", Arc::new(Int64Array::from(vec![1_i64])) as ArrayRef)])
        .expect("one Int64 column is a valid record batch")
}

/// [`fresh_bind_batch`] exported over the C data interface: the smallest well-formed pair of
/// `Bind` arguments.
fn fresh_bind_arguments() -> (FFI_ArrowArray, FFI_ArrowSchema) {
    to_ffi(&StructArray::from(fresh_bind_batch()).to_data())
        .expect("a one-column struct array exports over the C data interface")
}

/// A schema that does not describe [`fresh_bind_batch`].
fn list_schema() -> Schema {
    let item = Field::new_list_field(DataType::Int64, true);
    Schema::new(vec![Field::new_list("value", item, false)])
}

/// A fresh one-batch stream, rebuilt per use because a bind consumes it.
fn bindable_stream() -> FFI_ArrowArrayStream {
    let batch = fresh_bind_batch();
    let schema = batch.schema();
    FFI_ArrowArrayStream::new(Box::new(RecordBatchIterator::new(std::iter::once(Ok(batch)), schema)))
}

#[test]
fn rejects_a_null_statement_handle() {
    // SAFETY: Every entry point explicitly checks its null handle; the error output is optional.
    let statuses = unsafe {
        [
            statement_new(null(), null(), null()),
            release_handle::<FFI_AdbcStatement>(null(), null()),
            statement_prepare(null(), null()),
            cancel_handle::<FFI_AdbcStatement>(null(), null()),
        ]
    };
    assert_eq!(statuses, [ADBC_STATUS_INVALID_ARGUMENT; 4]);
}

#[test]
fn every_entry_point_refuses_a_released_handle() {
    let mut handle = FFI_AdbcStatement::default();
    let s = &raw mut handle;
    let name = c"adbc.ingest.target_table".as_ptr();
    let progress = PROGRESS.as_ptr();
    let (mut length, mut integer, mut double) = (0_usize, 0_i64, 0.0_f64);
    let (mut schema, mut partitions) = (FFI_ArrowSchema::empty(), FFI_AdbcPartitions::default());

    // SAFETY: `s` points to a live, empty handle. The other arguments are live locals, static
    // strings or literals covering their stated lengths, or nulls the entry points accept.
    let statuses = unsafe {
        [
            statement_prepare(s, null()),
            cancel_handle(s, null()),
            statement_set_sql_query(s, name, null()),
            set_option(s, name, name, null()),
            set_option_int(s, name, 1, null()),
            set_option_double(s, name, 1.0, null()),
            set_option_bytes(s, name, b"x".as_ptr(), 1, null()),
            statement_set_substrait_plan(s, b"x".as_ptr(), 1, null()),
            get_option(s, name, null(), &raw mut length, null()),
            get_option_bytes(s, name, null(), &raw mut length, null()),
            get_option_int(s, name, &raw mut integer, null()),
            get_option_double(s, name, &raw mut double, null()),
            // The progress keys answer without the state lock, so their refusal is its own path.
            get_option_double(s, progress, &raw mut double, null()),
            statement_execute_query(s, null(), null(), null()),
            statement_execute_schema(s, &raw mut schema, null()),
            statement_execute_partitions(s, &raw mut schema, &raw mut partitions, null(), null()),
            statement_get_parameter_schema(s, &raw mut schema, null()),
        ]
    };
    assert_eq!(statuses, [ADBC_STATUS_INVALID_STATE; 17]);
}

#[test]
fn round_trips_a_string_option_through_the_c_abi() {
    let mut handle = live_handle();
    assert_eq!(set(&mut handle, TARGET_TABLE, "events").0, ADBC_STATUS_OK);
    assert_eq!(get(&mut handle, TARGET_TABLE).unwrap(), "events");
    release(&mut handle);
}

#[test]
fn rejects_null_arguments_and_substrait_plans() {
    let mut handle = live_handle();
    let s = &raw mut handle;
    let name = c"adbc.ingest.target_table".as_ptr();
    // SAFETY: The handle and static strings are live; each null argument is explicitly rejected,
    // and the plan literal holds the four bytes passed.
    let statuses = unsafe {
        [
            set_option(s, null(), name, null()),
            set_option(s, name, null(), null()),
            // A non-empty plan may not be described by a null pointer.
            statement_set_substrait_plan(s, null(), 4, null()),
            statement_set_sql_query(s, null(), null()),
            // A well-formed plan is refused too: Substrait is not implemented.
            statement_set_substrait_plan(s, b"plan".as_ptr(), 4, null()),
        ]
    };
    assert_eq!(
        statuses,
        [
            ADBC_STATUS_INVALID_ARGUMENT,
            ADBC_STATUS_INVALID_ARGUMENT,
            ADBC_STATUS_INVALID_ARGUMENT,
            ADBC_STATUS_INVALID_ARGUMENT,
            ADBC_STATUS_NOT_IMPLEMENTED
        ]
    );
    release(&mut handle);
}

#[test]
fn prepare_requires_a_query_and_accepts_one() {
    let mut handle = live_handle();
    let (status, message) = prepare(&mut handle);
    assert_eq!(status, ADBC_STATUS_INVALID_STATE);
    // Prepare runs no query, so the refusal names its own verb, not "execute".
    let message = message.unwrap();
    assert!(
        message.starts_with("cannot prepare a BigQuery statement without a SQL query"),
        "{message}"
    );

    // Through `get_cancel_handle`, an idle statement reports nothing to cancel rather than the
    // trait default's "not implemented".
    assert_nothing_to_cancel(&mut handle);

    assert_eq!(set_sql(&mut handle, c"SELECT 1;"), ADBC_STATUS_OK);
    assert_eq!(prepare(&mut handle).0, ADBC_STATUS_OK);
    release(&mut handle);
}

/// Hosts poll progress and cancel from another thread while an execution holds the statement.
#[test]
fn progress_and_cancel_do_not_wait_for_an_execution() {
    let state = test_statement();
    state.progress.publish_current(Some(42));
    let mut handle = handle_for(state);
    // SAFETY: The handle is a live local.
    let executing = unsafe { acquire(&raw mut handle) }.unwrap();
    let turn = executing.lock().unwrap();
    assert_eq!(progress_through_the_abi(&mut handle, PROGRESS), 42.0);
    assert_eq!(progress_through_the_abi(&mut handle, MAX_PROGRESS), 0.0);
    assert_nothing_to_cancel(&mut handle);
    drop(turn);
    release(&mut handle);
}

/// The getter reads the progress object the statement writes, so an execute that clears it is
/// visible through the ABI. `execute_schema` clears it before finding there is no query.
#[test]
fn the_getter_reads_the_cell_the_statement_publishes_into() {
    let state = test_statement();
    state.progress.complete(Some(42));
    let mut handle = handle_for(state);
    for key in [PROGRESS, MAX_PROGRESS] {
        assert_eq!(progress_through_the_abi(&mut handle, key), 42.0);
    }

    let mut schema = FFI_ArrowSchema::empty();
    // SAFETY: The handle remains live; the empty Arrow schema is an exclusively writable
    // destination.
    let status = unsafe { statement_execute_schema(&raw mut handle, &raw mut schema, null()) };
    assert_eq!(status, ADBC_STATUS_INVALID_STATE);
    assert_eq!(progress_through_the_abi(&mut handle, PROGRESS), 0.0);
    release(&mut handle);
}

#[test]
fn binds_a_struct_array_and_rejects_anything_else() {
    let mut handle = live_handle();
    let batch =
        RecordBatch::try_from_iter([("value", Arc::new(Int64Array::from(vec![1_i64, 2])) as ArrayRef)]).unwrap();
    let (mut values, mut schema) = to_ffi(&StructArray::from(batch).to_data()).unwrap();
    assert_eq!(bind(&mut handle, &mut values, &mut schema).0, ADBC_STATUS_OK);

    // A bare array is not a set of parameter rows; it is refused, not wrapped in a struct.
    let (mut values, mut schema) = to_ffi(&Int64Array::from(vec![7_i64]).to_data()).unwrap();
    let refusal = bind(&mut handle, &mut values, &mut schema);
    assert_refused(refusal, ADBC_STATUS_INVALID_ARGUMENT, "its format is \"l\"");
    release(&mut handle);
}

/// A null or released input is refused by name and the other input still consumed, since
/// adbc.h:2100-2102 makes no exception for refused calls. The statement stays usable rather than
/// poisoned by a panic inside the Arrow importer.
#[test]
fn a_bind_missing_an_input_is_refused_and_consumes_the_other() {
    let mut handle = live_handle();
    for (absent, reason) in [(true, "must not be null"), (false, "has already been released")] {
        let (mut values, mut schema) = fresh_bind_arguments();
        let (mut released_values, mut released_schema) = (FFI_ArrowArray::empty(), FFI_ArrowSchema::empty());
        let (no_values, no_schema) = if absent {
            (null(), null())
        } else {
            (&raw mut released_values, &raw mut released_schema)
        };
        let refusals = [
            // SAFETY: The handle and live export are valid; bind refuses the null or released
            // schema before reading it.
            call(|error| unsafe { statement_bind(&raw mut handle, &raw mut values, no_schema, error) }),
            // SAFETY: As above, for the array and a live schema.
            call(|error| unsafe { statement_bind(&raw mut handle, no_values, &raw mut schema, error) }),
        ];
        for ((status, message), missing) in refusals.into_iter().zip(["schema", "values"]) {
            assert_eq!(status, ADBC_STATUS_INVALID_ARGUMENT);
            assert_eq!(message, Some(format!("{missing} {reason}")));
        }
        assert!(values.release().is_none() && schema.release().is_none());
    }
    assert_eq!(set_sql(&mut handle, c"SELECT 1;"), ADBC_STATUS_OK);
    assert_eq!(prepare(&mut handle).0, ADBC_STATUS_OK);
    finish_usable(handle);
}

/// The same holds when the handle, not an argument, is refused. The input is imported before the
/// statement is locked, so a malformed one is reported even then.
#[test]
fn binding_to_a_released_handle_releases_the_input() {
    let mut handle = FFI_AdbcStatement::default();
    let (mut values, mut schema) = fresh_bind_arguments();
    let (status, _) = bind(&mut handle, &mut values, &mut schema);
    assert_eq!(status, ADBC_STATUS_INVALID_STATE);
    let (mut values, _) = fresh_bind_arguments();
    let mut schema = FFI_ArrowSchema::try_from(&list_schema()).unwrap();
    let refusal = bind(&mut handle, &mut values, &mut schema);
    assert_refused(refusal, ADBC_STATUS_INVALID_ARGUMENT, "bind values are invalid");
    let (status, _) = bind_stream(&mut handle, &mut bindable_stream());
    assert_eq!(status, ADBC_STATUS_INVALID_STATE);
}

#[test]
fn binds_a_stream_and_leaves_the_callers_struct_released() {
    let mut handle = live_handle();
    let mut stream = bindable_stream();
    assert_eq!(bind_stream(&mut handle, &mut stream).0, ADBC_STATUS_OK);

    // SAFETY: The statement remains live; a null stream input is explicitly rejected.
    let status = unsafe { statement_bind_stream(&raw mut handle, null(), null()) };
    assert_eq!(status, ADBC_STATUS_INVALID_ARGUMENT);
    release(&mut handle);
}

/// Execution reads a bound stream while the statement is locked.
#[test]
fn a_bound_stream_that_fails_does_not_poison_the_statement() {
    extern "C" fn fails(_: *mut FFI_ArrowArrayStream, _: *mut FFI_ArrowArray) -> std::ffi::c_int {
        libc::EIO
    }
    /// # Safety
    /// `out` must point to exclusively writable, aligned storage for an Arrow array.
    unsafe extern "C" fn mismatched(_: *mut FFI_ArrowArrayStream, out: *mut FFI_ArrowArray) -> std::ffi::c_int {
        // SAFETY: The reader passes writable, empty storage, which takes ownership of the export.
        unsafe { out.write(fresh_bind_arguments().0) };
        0
    }

    let mut handle = live_handle();
    assert_eq!(set_sql(&mut handle, c"SELECT 1"), ADBC_STATUS_OK);
    for (get_next, expected) in [
        (
            fails as unsafe extern "C" fn(_, _) -> _,
            "get_next failed with error code 5",
        ),
        (mismatched, "has 0 children, but its type has 1"),
    ] {
        let mut stream = FFI_ArrowArrayStream::new(Box::new(RecordBatchIterator::new(
            std::iter::empty(),
            Arc::new(list_schema()),
        )));
        // SAFETY: The replacements use no private data, and the release callback is the producer's.
        unsafe { edit_stream(&mut stream, |parts| parts.get_next = Some(get_next)) };
        assert_eq!(bind_stream(&mut handle, &mut stream).0, ADBC_STATUS_OK);
        let refusal = call(|error| {
            // SAFETY: The handle and error are live; the result stream and row count are optional.
            unsafe { statement_execute_query(&raw mut handle, null(), null(), error) }
        });
        assert_refused(refusal, ADBC_STATUS_INVALID_DATA, expected);
    }

    let mut empty = FFI_ArrowArrayStream::new(Box::new(RecordBatchIterator::new(
        std::iter::empty(),
        Arc::new(Schema::empty()),
    )));
    assert_eq!(bind_stream(&mut handle, &mut empty).0, ADBC_STATUS_OK);
    let mut affected = -1;
    // SAFETY: The live handle and writable row count remain valid; a null stream requests
    // execution without a returned reader.
    let status = unsafe { statement_execute_query(&raw mut handle, null(), &raw mut affected, null()) };
    assert_eq!(status, ADBC_STATUS_OK);
    assert_eq!(affected, 0);
    release(&mut handle);
}

/// A malformed callback table is refused, named, and consumed: adbc.h:2114-2116 has the driver
/// release the stream with no exception for failures. A stream with no release callback is left
/// alone, since there is nothing to call.
#[test]
fn malformed_bind_streams_leave_the_statement_usable() {
    let mut handle = live_handle();
    for missing in ["get_schema", "get_next", "get_last_error", "release"] {
        let mut stream = bindable_stream();
        // Without a release callback the driver cannot consume the stream, so the test saves it
        // to release the producer's allocation afterwards.
        let mut owned = None;
        // SAFETY: Retained callbacks still match the original producer data. The driver rejects
        // omitted callbacks before invoking them; when release is removed, `owned` retains its
        // cleanup responsibility and invokes it below.
        unsafe {
            edit_stream(&mut stream, |parts| match missing {
                "get_schema" => parts.get_schema = None,
                "get_next" => parts.get_next = None,
                "get_last_error" => parts.get_last_error = None,
                _ => owned = parts.release.take(),
            });
        }
        let refusal = bind_stream(&mut handle, &mut stream);
        assert_refused(refusal, ADBC_STATUS_INVALID_ARGUMENT, missing);
        match owned {
            // Nothing was taken, so the caller still owns the stream.
            // SAFETY: This is the producer callback saved before removal; bind left its private
            // data owned by this stream, and the test invokes the callback exactly once.
            Some(release) => unsafe { release(&raw mut stream) },
            // Taken and released: the caller is left an empty struct.
            None => assert!(
                stream.release().is_none() && stream.private_data().is_null(),
                "a refused bind must still consume the stream it was handed"
            ),
        }
    }

    finish_usable(handle);
}

#[test]
fn null_schema_outputs_leave_statement_progress_unchanged() {
    let state = test_statement();
    state.progress.complete(Some(3));
    let mut handle = handle_for(state);
    for callback in [statement_execute_schema, statement_get_parameter_schema] {
        let (status, message) = call(|error| {
            // SAFETY: The handle and error are live; both callbacks explicitly reject a null
            // schema output.
            unsafe { callback(&raw mut handle, null(), error) }
        });
        assert_eq!(status, ADBC_STATUS_INVALID_ARGUMENT);
        assert_eq!(message.as_deref(), Some("schema must not be null"));
        assert_eq!(progress_through_the_abi(&mut handle, PROGRESS), 3.0);
        assert_eq!(progress_through_the_abi(&mut handle, MAX_PROGRESS), 3.0);
    }
    assert_eq!(set_sql(&mut handle, c"SELECT 1"), ADBC_STATUS_OK);
    assert_eq!(prepare(&mut handle).0, ADBC_STATUS_OK);
    release(&mut handle);
}

/// The mock answers one query, so the call without an output must not run any.
#[test]
#[cfg_attr(miri, ignore = "socket mocks can hang under Miri")]
fn partitions_are_written_to_an_output_checked_first() {
    let answer = completed_job(
        "select-job",
        json!({
            "statementType": "SELECT",
            "schema": {"fields": [{"name": "answer", "type": "INTEGER"}]},
        }),
    );
    let (endpoint, requests) = capture_requests(vec![answer]);
    let mut handle = handle_for(test_statement_at(&endpoint));
    assert_eq!(set_sql(&mut handle, c"SELECT 1"), ADBC_STATUS_OK);

    let mut schema = FFI_ArrowSchema::empty();
    let mut partitions = FFI_AdbcPartitions::default();
    let (statement, schema_out) = (&raw mut handle, &raw mut schema);
    let execute = |partitions| {
        // SAFETY: The handle and outputs are live; null partitions are explicitly rejected.
        call(|error| unsafe { statement_execute_partitions(statement, schema_out, partitions, null(), error) })
    };
    let refusal = execute(null());
    assert_refused(refusal, ADBC_STATUS_INVALID_ARGUMENT, "partitions must not be null");
    assert_eq!(execute(&raw mut partitions), (ADBC_STATUS_OK, None));
    requests.served(1);
    assert_eq!(partitions.num_partitions, 1);
    // SAFETY: The call reported one partition, whose bytes and length it wrote.
    let partition = unsafe { std::slice::from_raw_parts(*partitions.partitions, *partitions.partition_lengths) };
    let partition = String::from_utf8_lossy(partition);
    assert!(partition.contains("select-job"), "{partition}");
    assert_eq!(Schema::try_from(&schema).unwrap().field(0).name(), "answer");
    release(&mut handle);
}

/// The import tests cover what is malformed. Arrow's importer panics on the second of these schemas.
#[test]
fn a_malformed_bind_leaves_the_statement_usable() {
    /// A struct schema whose one column is a list without an item.
    fn childless_list() -> FFI_ArrowSchema {
        let list = FFI_ArrowSchema::try_new("+l", vec![], None).unwrap();
        FFI_ArrowSchema::try_new("+s", vec![list], None).unwrap()
    }
    /// # Safety
    /// `out` must point to exclusively writable, aligned storage for an Arrow schema.
    unsafe extern "C" fn get_schema(_: *mut FFI_ArrowArrayStream, out: *mut FFI_ArrowSchema) -> std::ffi::c_int {
        // SAFETY: The driver passes writable, empty storage, which takes ownership of the schema.
        unsafe { out.write(childless_list()) };
        0
    }

    let mut handle = live_handle();
    for (mut schema, expected) in [
        (
            FFI_ArrowSchema::try_from(&list_schema()).unwrap(),
            "bind values are invalid: the List(Int64) array has 0 children",
        ),
        (childless_list(), "bind schema is invalid: malformed schema"),
    ] {
        let (mut values, _) = fresh_bind_arguments();
        let refusal = bind(&mut handle, &mut values, &mut schema);
        assert_refused(refusal, ADBC_STATUS_INVALID_ARGUMENT, expected);
    }

    let mut stream = bindable_stream();
    // SAFETY: The replacement uses no private data, and the release callback is the producer's.
    unsafe { edit_stream(&mut stream, |parts| parts.get_schema = Some(get_schema)) };
    assert_refused(
        bind_stream(&mut handle, &mut stream),
        ADBC_STATUS_INVALID_ARGUMENT,
        "bound stream returned an invalid schema: malformed schema",
    );
    finish_usable(handle);
}
