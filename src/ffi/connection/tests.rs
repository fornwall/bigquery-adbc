use std::ffi::CString;
use std::sync::atomic::{AtomicPtr, Ordering};
use std::sync::mpsc::channel;

use adbc_core::constants::{
    ADBC_STATUS_INVALID_ARGUMENT, ADBC_STATUS_INVALID_STATE, ADBC_STATUS_NOT_FOUND, ADBC_STATUS_NOT_IMPLEMENTED,
    ADBC_STATUS_OK,
};
use adbc_core::error::AdbcStatusCode;
use adbc_core::options::OptionValue;
use adbc_ffi::FFI_AdbcStatement;

use super::*;
use crate::ffi::options::{
    cancel_handle, get_option, get_option_int, new_handle, release_handle, set_option, set_option_bytes, set_option_int,
};
use crate::ffi::test_support::{
    allocated, assert_refused, call, database_at, get, initialized_database, null, release, set,
};
use crate::options::CONNECTION;
use crate::test_support::http::capture_requests_gated;

/// A handle as `AdbcConnectionNew` leaves it: allocated and not yet initialized. Argument
/// validation and the initialization check run first, so tests need no network.
fn pending() -> FFI_AdbcConnection {
    allocated()
}

fn set_int(connection: &mut FFI_AdbcConnection, key: &str, value: i64) -> AdbcStatusCode {
    let key = CString::new(key).unwrap();
    // SAFETY: The handle is exclusively borrowed and the key outlives the call.
    unsafe { set_option_int(connection, key.as_ptr(), value, null()) }
}

fn init(connection: &mut FFI_AdbcConnection, database: *mut FFI_AdbcDatabase) -> AdbcStatusCode {
    // SAFETY: The connection is exclusively borrowed; the database is null or a live handle the
    // test keeps for the connection's lifetime.
    unsafe { connection_init(connection, database, null()) }
}

/// The options a pending connection has buffered.
fn buffered(connection: &mut FFI_AdbcConnection) -> Vec<(adbc_core::options::OptionConnection, OptionValue)> {
    // SAFETY: The handle is exclusively borrowed.
    let exported = unsafe { acquire(connection) }.unwrap();
    exported.lock().unwrap().pending().unwrap().clone()
}

/// Values and their types are checked by `Init`, which keeps the options when it fails, so that the
/// caller can correct one and retry.
#[test]
fn a_failed_init_keeps_the_options_for_a_retry() {
    let mut database = initialized_database();
    let mut connection = pending();
    let (unordered, autocommit) = ("bigquery.query.unordered_read", "adbc.connection.autocommit");
    assert_eq!(set(&mut connection, unordered, "true").0, ADBC_STATUS_OK);
    assert_eq!(set(&mut connection, autocommit, "banana").0, ADBC_STATUS_OK);
    assert_eq!(init(&mut connection, &raw mut database), ADBC_STATUS_INVALID_ARGUMENT);
    assert_eq!(set_int(&mut connection, autocommit, 1), ADBC_STATUS_OK);
    assert_eq!(init(&mut connection, &raw mut database), ADBC_STATUS_INVALID_ARGUMENT);

    assert_eq!(set(&mut connection, autocommit, "true").0, ADBC_STATUS_OK);
    assert_eq!(init(&mut connection, &raw mut database), ADBC_STATUS_OK);
    assert_eq!(get(&mut connection, unordered).unwrap(), "true");
    assert_eq!(init(&mut connection, &raw mut database), ADBC_STATUS_INVALID_STATE);
    release(&mut connection);
    release(&mut database);
}

#[test]
fn setters_reject_a_null_or_non_utf8_key_or_value() {
    let mut connection = pending();
    let c = &raw mut connection;
    let key = c"adbc.connection.autocommit".as_ptr();
    let value = c"true".as_ptr();
    // 0xFF cannot start a UTF-8 sequence, so this is a NUL-terminated non-UTF-8 string.
    let invalid = [0xFF_u8, 0x00];
    let invalid = invalid.as_ptr().cast::<c_char>();
    // SAFETY: The handle and every non-null string are live and NUL-terminated; each call's null
    // or non-UTF-8 argument, or null byte buffer with a nonzero length, is rejected.
    let statuses = unsafe {
        [
            set_option(c, null(), value, null()),
            set_option(c, key, null(), null()),
            set_option(c, invalid, value, null()),
            set_option_int(c, invalid, 1, null()),
            set_option_bytes(c, key, null(), 3, null()),
        ]
    };
    assert_eq!(statuses, [ADBC_STATUS_INVALID_ARGUMENT; 5]);
    assert!(
        buffered(&mut connection).is_empty(),
        "a rejected setter must not record anything"
    );
    release(&mut connection);
}

/// adbc.h documents only `ADBC_STATUS_NOT_FOUND` for the option getters, so a connection with
/// only buffered options reports the key as absent. A bad key is refused first.
#[test]
fn getters_before_init_report_not_found() {
    let mut connection = pending();
    let mut value = 0;
    for (key, expected) in [
        (c"adbc.connection.autocommit".as_ptr(), ADBC_STATUS_NOT_FOUND),
        (null(), ADBC_STATUS_INVALID_ARGUMENT),
    ] {
        // SAFETY: The handle and output are live, and the key is static or null, which is rejected.
        let status = unsafe { get_option_int(&raw mut connection, key, &raw mut value, null()) };
        assert_eq!(status, expected);
    }
    release(&mut connection);
}

/// A handle that is empty, as after `Release`, or still pending.
#[test]
fn entry_points_need_an_initialized_connection() {
    for mut connection in [FFI_AdbcConnection::default(), pending()] {
        let c = &raw mut connection;
        let (mut out, mut schema) = (FFI_ArrowArrayStream::empty(), FFI_ArrowSchema::empty());
        let (out, schema) = (&raw mut out, &raw mut schema);
        let mut statement = FFI_AdbcStatement::default();
        // SAFETY: The handles and outputs are live, filters and info codes may be null, and the
        // partition literal covers its stated four bytes.
        let statuses = unsafe {
            [
                cancel_handle(c, null()),
                connection_commit(c, null()),
                connection_rollback(c, null()),
                connection_get_info(c, null(), 0, out, null()),
                connection_get_objects(c, 0, null(), null(), null(), null(), null(), out, null()),
                connection_get_table_schema(c, null(), null(), c"t".as_ptr(), schema, null()),
                connection_get_table_types(c, out, null()),
                connection_get_statistics(c, null(), null(), null(), 1, out, null()),
                connection_get_statistic_names(c, out, null()),
                connection_read_partition(c, b"plan".as_ptr(), 4, out, null()),
                crate::ffi::statement::statement_new(c, &raw mut statement, null()),
            ]
        };
        assert_eq!(statuses, [ADBC_STATUS_INVALID_STATE; 11]);
        assert!(statement.private_data.is_null(), "nothing was allocated");
        // SAFETY: As above; the null partition with a length is refused whatever the state.
        let status = unsafe { connection_read_partition(c, null(), 7, out, null()) };
        assert_eq!(status, ADBC_STATUS_INVALID_ARGUMENT);
        if !connection.private_data.is_null() {
            release(&mut connection);
        }
    }
}

/// The connection is not initialized, so a call that started before checking its output would say so.
#[test]
fn a_null_output_is_refused_before_anything_runs() {
    let mut connection = pending();
    let c = &raw mut connection;
    let table = c"orders".as_ptr();
    // SAFETY: Each call gets the live connection and a writable error; optional filters may be
    // null, and the null output is rejected.
    let refusals = unsafe {
        [
            call(|e| connection_get_info(c, null(), 0, null(), e)),
            call(|e| connection_get_objects(c, 0, null(), null(), null(), null(), null(), null(), e)),
            call(|e| connection_get_table_schema(c, null(), null(), table, null(), e)),
            call(|e| connection_get_table_types(c, null(), e)),
            call(|e| connection_get_statistics(c, null(), null(), null(), 1, null(), e)),
            call(|e| connection_get_statistic_names(c, null(), e)),
            call(|e| connection_read_partition(c, null(), 0, null(), e)),
        ]
    };
    for refusal in refusals {
        assert_refused(refusal, ADBC_STATUS_INVALID_ARGUMENT, " must not be null");
    }
    release(&mut connection);
}

#[test]
fn get_objects_accepts_only_documented_depths() {
    let mut connection = pending();
    let mut out = FFI_ArrowArrayStream::empty();
    let type_list = [c"TABLE".as_ptr(), c"VIEW".as_ptr(), null()];
    let mut get_objects = |depth: c_int| {
        call(|error| {
            // SAFETY: The handle and output are live, and the type list is null-terminated.
            unsafe {
                connection_get_objects(
                    &raw mut connection,
                    depth,
                    null(),
                    null(),
                    null(),
                    type_list.as_ptr(),
                    null(),
                    &raw mut out,
                    error,
                )
            }
        })
    };

    // 0..=3 are ADBC_OBJECT_DEPTH_{ALL,CATALOGS,DB_SCHEMAS,TABLES}; COLUMNS is an alias of ALL,
    // so 4 is not a depth. Valid depths reach the state check.
    for depth in 0..=3 {
        assert_eq!(get_objects(depth).0, ADBC_STATUS_INVALID_STATE);
    }
    for depth in [-1, 4, 99] {
        assert_eq!(get_objects(depth).0, ADBC_STATUS_INVALID_ARGUMENT);
    }
    release(&mut connection);
}

#[test]
fn get_table_schema_requires_a_table_name() {
    let mut connection = pending();
    let mut schema = FFI_ArrowSchema::empty();
    let table = c"orders".as_ptr();
    let invalid = [0xFF_u8, 0x00];
    let mut get_table_schema = |db_schema: *const c_char, table_name: *const c_char| {
        // SAFETY: The handle and output are live; each name is null or a live NUL-terminated
        // string, and invalid UTF-8 still resides in readable storage.
        unsafe {
            connection_get_table_schema(
                &raw mut connection,
                null(),
                db_schema,
                table_name,
                &raw mut schema,
                null(),
            )
        }
    };

    assert_eq!(get_table_schema(null(), null()), ADBC_STATUS_INVALID_ARGUMENT);
    assert_eq!(
        get_table_schema(invalid.as_ptr().cast(), table),
        ADBC_STATUS_INVALID_ARGUMENT,
        "a non-UTF-8 db_schema is still a bad argument even though the field is optional"
    );
    // With every argument acceptable, the uninitialized connection is what stops the call.
    assert_eq!(get_table_schema(null(), table), ADBC_STATUS_INVALID_STATE);
    release(&mut connection);
}

/// `SetOption` buffers every option a connection takes, and refuses any other key itself rather than
/// leaving it to `Init`.
#[test]
#[cfg_attr(miri, ignore = "unknown keys are slow in Miri")]
fn unknown_keys_are_refused_before_init() {
    let mut connection = pending();
    let options = CONNECTION.standard.iter().chain(CONNECTION.own);
    let count = options.clone().count();
    for option in options {
        assert_eq!(set(&mut connection, option.name(), "true").0, ADBC_STATUS_OK);
    }
    for (name, hint) in [
        ("adbc.connection.no_such_option", "unknown"),
        ("bigquery.project_id", "adbc.connection.catalog"),
        ("adbc.bigquery.sql.dataset_id", "adbc.connection.db_schema"),
    ] {
        assert_refused(set(&mut connection, name, "true"), ADBC_STATUS_NOT_IMPLEMENTED, hint);
    }
    assert_eq!(buffered(&mut connection).len(), count);
    release(&mut connection);
}

#[test]
fn init_needs_an_initialized_database() {
    let mut connection = pending();
    let (mut released, mut uninitialized) = (FFI_AdbcDatabase::default(), allocated::<FFI_AdbcDatabase>());
    for (database, status) in [
        (null(), ADBC_STATUS_INVALID_ARGUMENT),
        (&raw mut released, ADBC_STATUS_INVALID_STATE),
        (&raw mut uninitialized, ADBC_STATUS_INVALID_STATE),
    ] {
        // SAFETY: The connection is live, and the database is null or a live struct.
        let refusal = call(|error| unsafe { connection_init(&raw mut connection, database, error) });
        assert_refused(refusal, status, "database");
    }
    release(&mut uninitialized);
    release(&mut connection);
}

#[test]
fn an_initialized_connection_can_be_cancelled() {
    let mut database = initialized_database();
    let mut connection = pending();
    assert_eq!(init(&mut connection, &raw mut database), ADBC_STATUS_OK);
    // SAFETY: The handle is a live local.
    let cancel = call(|error| unsafe { cancel_handle(&raw mut connection, error) });
    // The connection's own answer while it is idle.
    let idle = "no active BigQuery connection operation to cancel";
    assert_refused(cancel, ADBC_STATUS_INVALID_STATE, idle);
    release(&mut connection);
    release(&mut database);
}

/// Building a connection can call BigQuery, here to validate a catalog set before `Init`. The
/// database's getters, and other connections being opened, stay available meanwhile. A `Release` and
/// `New` on the same struct put another object in it, which must not receive the cancel handle of the
/// first and so become uncancellable.
#[test]
#[cfg_attr(miri, ignore = "socket mocks can hang under Miri")]
fn init_holds_nothing_while_it_waits_for_bigquery() {
    let (entered, wait_for_request) = channel::<()>();
    let (resume, wait_for_resume) = channel::<()>();
    let (endpoint, requests) = capture_requests_gated(vec![(200, serde_json::json!({"datasets": []}))], move || {
        entered.send(()).unwrap();
        wait_for_resume.recv().unwrap();
        true
    });
    let mut database = database_at(&endpoint);
    let mut connection = pending();
    let catalog = set(&mut connection, "adbc.connection.catalog", "other-project");
    assert_eq!(catalog.0, ADBC_STATUS_OK);
    let shared = (AtomicPtr::new(&raw mut connection), AtomicPtr::new(&raw mut database));
    let handles = || (shared.0.load(Ordering::Relaxed), shared.1.load(Ordering::Relaxed));
    std::thread::scope(|scope| {
        let opening = scope.spawn(|| {
            let (connection, database) = handles();
            // SAFETY: Both structs outlive this scope, and calls on them may overlap.
            unsafe { connection_init(connection, database, null()) }
        });
        wait_for_request.recv().unwrap();
        let (sender, read) = channel();
        scope.spawn(move || {
            let mut length = 0;
            let key = c"adbc.bigquery.sql.api_endpoint".as_ptr();
            // SAFETY: As above; a null buffer with a zero length is a size query.
            let status = unsafe { get_option(handles().1, key, null(), &raw mut length, null()) };
            sender.send(status).unwrap();
        });
        let read = read.recv_timeout(std::time::Duration::from_secs(30));
        // SAFETY: As above; `Init` keeps its own reference to the object it is initializing.
        let replaced = unsafe { [release_handle(handles().0, null()), new_handle(handles().0, null())] };
        resume.send(()).unwrap();
        assert_eq!(opening.join().unwrap(), ADBC_STATUS_OK);
        assert_eq!(replaced, [ADBC_STATUS_OK; 2]);
        assert_eq!(read, Ok(ADBC_STATUS_OK), "the getter waited for Init's request");
    });
    requests.served(1);
    // SAFETY: The struct holds the pending object `New` installed.
    let cancel = call(|error| unsafe { cancel_handle(&raw mut connection, error) });
    assert_refused(cancel, ADBC_STATUS_INVALID_STATE, "uninitialized");
    release(&mut connection);
    release(&mut database);
}
