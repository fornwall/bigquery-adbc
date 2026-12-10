use std::ffi::CString;
use std::sync::mpsc::channel;

use adbc_core::constants::{
    ADBC_STATUS_INVALID_ARGUMENT, ADBC_STATUS_INVALID_STATE, ADBC_STATUS_NOT_FOUND, ADBC_STATUS_NOT_IMPLEMENTED,
    ADBC_STATUS_OK,
};
use adbc_core::options::OptionValue;
use adbc_ffi::FFI_AdbcStatement;

use super::*;
use crate::ffi::options::{
    cancel_handle, get_option, get_option_bytes, get_option_double, get_option_int, new_handle, release_handle,
    set_option, set_option_bytes, set_option_double, set_option_int,
};
use crate::ffi::test_support::{
    allocated, assert_refused, call, database_at, get, initialized_database, null, release, set,
};
use crate::options::{BigQueryConnectionOption, StringEnum as _};
use crate::test_support::http::{CapturedRequest, CapturedServer, capture_requests_gated};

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
fn buffered(connection: &mut FFI_AdbcConnection) -> Vec<(OptionConnection, OptionValue)> {
    // SAFETY: The handle is exclusively borrowed.
    let exported = unsafe { acquire(connection) }.unwrap();
    exported.lock().unwrap().pending().unwrap().clone()
}

#[test]
fn a_null_handle_is_a_bad_argument_not_a_crash() {
    // SAFETY: Both entry points explicitly reject a null handle; the error output is optional.
    let statuses = unsafe {
        [
            new_handle::<FFI_AdbcConnection>(null(), null()),
            release_handle::<FFI_AdbcConnection>(null(), null()),
            connection_commit(null(), null()),
        ]
    };
    assert_eq!(statuses, [ADBC_STATUS_INVALID_ARGUMENT; 3]);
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
/// only buffered options reports the key as absent.
#[test]
fn getters_before_init_report_not_found() {
    let mut connection = pending();
    let c = &raw mut connection;
    let key = c"adbc.connection.autocommit".as_ptr();
    let (mut length, mut integer, mut double) = (0_usize, 0_i64, 0.0_f64);
    // SAFETY: The handle and key are live; the scalar outputs are writable, and a null buffer
    // with a zero length is a size query.
    let statuses = unsafe {
        [
            get_option(c, key, null(), &raw mut length, null()),
            get_option_bytes(c, key, null(), &raw mut length, null()),
            get_option_int(c, key, &raw mut integer, null()),
            get_option_double(c, key, &raw mut double, null()),
        ]
    };
    assert_eq!(statuses, [ADBC_STATUS_NOT_FOUND; 4]);
    // A bad key is rejected before the state is consulted, so it wins over the missing option.
    // SAFETY: The handle and scalar output are live; the null key is explicitly rejected.
    let status = unsafe { get_option_int(c, null(), &raw mut integer, null()) };
    assert_eq!(status, ADBC_STATUS_INVALID_ARGUMENT);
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

#[test]
fn a_null_output_is_refused_before_anything_runs() {
    let mut connection = pending();
    let c = &raw mut connection;
    let table = c"orders".as_ptr();
    // SAFETY: Each call gets the live connection and a writable error; optional filters may be
    // null, and the null output is rejected.
    let stream_refusals = unsafe {
        [
            call(|e| connection_get_info(c, null(), 0, null(), e)),
            call(|e| connection_get_objects(c, 0, null(), null(), null(), null(), null(), null(), e)),
            call(|e| connection_get_table_types(c, null(), e)),
            call(|e| connection_get_statistics(c, null(), null(), null(), 1, null(), e)),
            call(|e| connection_get_statistic_names(c, null(), e)),
            call(|e| connection_read_partition(c, null(), 0, null(), e)),
        ]
    };
    for refusal in stream_refusals {
        assert_refused(refusal, ADBC_STATUS_INVALID_ARGUMENT, "out must not be null");
    }
    // SAFETY: As above.
    let refusal = call(|e| unsafe { connection_get_table_schema(c, null(), null(), table, null(), e) });
    assert_refused(refusal, ADBC_STATUS_INVALID_ARGUMENT, "schema must not be null");
    // The rejected calls preserve the connection's pre-init state and option buffer.
    assert!(buffered(&mut connection).is_empty());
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
    // The message must not suggest 4, which is rejected above.
    let message = get_objects(4).1.expect("the rejection carries a message");
    assert!(!message.contains("4 (columns)"), "{message}");
    assert!(message.contains("0 (all, including columns)"), "{message}");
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

/// Before `Init`, the live connection classifier decides the result for standard, vendor and
/// unknown keys, and unknown keys fail at `SetOption`, not at `Init`.
#[test]
#[cfg_attr(miri, ignore = "compares classifiers; unknown keys are slow in Miri")]
fn unknown_keys_are_refused_before_init() {
    let mut connection = pending();
    let keys = [
        OptionConnection::AutoCommit,
        OptionConnection::CurrentCatalog,
        OptionConnection::CurrentSchema,
        OptionConnection::ReadOnly,
        OptionConnection::IsolationLevel,
        OptionConnection::Other("adbc.connection.no_such_option".to_owned()),
        OptionConnection::Other("bigquery.query.prefetc".to_owned()),
    ]
    .into_iter()
    .chain(
        BigQueryConnectionOption::ALL
            .iter()
            .map(|option| OptionConnection::from(option.as_str())),
    );
    let mut accepted = 0;
    for key in keys {
        let expected = connection_option_kind(&key).is_some();
        let (status, _) = set(&mut connection, key.as_ref(), "true");
        assert_eq!(status == ADBC_STATUS_OK, expected, "{key:?}: {status}");
        accepted += usize::from(expected);
    }
    assert_eq!(buffered(&mut connection).len(), accepted);
    release(&mut connection);
}

/// `bigquery.project_id` and `bigquery.dataset_id` are readable names of the standard namespace
/// options, so a set is refused before `Init` as after it.
#[test]
fn the_namespace_aliases_are_read_only_before_init() {
    let mut connection = pending();
    for (name, standard) in [
        ("bigquery.project_id", "adbc.connection.catalog"),
        ("bigquery.dataset_id", "adbc.connection.db_schema"),
        ("adbc.bigquery.sql.project_id", "adbc.connection.catalog"),
        ("adbc.bigquery.sql.dataset_id", "adbc.connection.db_schema"),
    ] {
        let refusal = set(&mut connection, name, "changed");
        assert_refused(refusal, ADBC_STATUS_NOT_IMPLEMENTED, standard);
    }
    assert!(buffered(&mut connection).is_empty());
    release(&mut connection);
}

/// The option entry points are shared by every handle type.
#[test]
fn option_entry_points_refuse_a_released_handle() {
    let mut handle = FFI_AdbcConnection::default();
    let c = &raw mut handle;
    let name = c"adbc.connection.autocommit".as_ptr();
    let (mut length, mut integer, mut double) = (0_usize, 0_i64, 0.0_f64);
    // SAFETY: `c` points to a live, empty handle. The other arguments are live locals, static
    // strings, a literal covering its stated length, or a null buffer of length 0.
    let statuses = unsafe {
        [
            set_option(c, name, name, null()),
            set_option_int(c, name, 1, null()),
            set_option_double(c, name, 1.0, null()),
            set_option_bytes(c, name, b"x".as_ptr(), 1, null()),
            get_option(c, name, null(), &raw mut length, null()),
            get_option_bytes(c, name, null(), &raw mut length, null()),
            get_option_int(c, name, &raw mut integer, null()),
            get_option_double(c, name, &raw mut double, null()),
            release_handle(c, null()),
        ]
    };
    assert_eq!(statuses, [ADBC_STATUS_INVALID_STATE; 9]);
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

/// `ConnectionInit` on a worker, parked inside the catalog validation request it sends to a mock.
/// The handles are boxed so the addresses the worker uses survive moving this struct.
struct ParkedInit {
    database: Box<FFI_AdbcDatabase>,
    connection: Box<FFI_AdbcConnection>,
    database_address: usize,
    connection_address: usize,
    opening: std::thread::JoinHandle<AdbcStatusCode>,
    resume: std::sync::mpsc::Sender<()>,
    requests: CapturedServer,
}

impl ParkedInit {
    fn start() -> Self {
        let (entered_sender, entered_receiver) = channel::<()>();
        let (resume, resume_receiver) = channel::<()>();
        let (endpoint, requests) =
            capture_requests_gated(vec![(200, serde_json::json!({"datasets": []}))], move || {
                entered_sender.send(()).expect("test channel");
                resume_receiver.recv().expect("test channel");
                true
            });
        let mut database = Box::new(database_at(&endpoint));
        let mut connection = Box::new(pending());
        let catalog = set(&mut *connection, "adbc.connection.catalog", "other-project");
        assert_eq!(catalog.0, ADBC_STATUS_OK);
        let database_address = (&raw mut *database).expose_provenance();
        let connection_address = (&raw mut *connection).expose_provenance();
        // SAFETY: `finish` joins this thread before the boxed handles are freed.
        let opening = std::thread::spawn(move || unsafe {
            connection_init(
                std::ptr::with_exposed_provenance_mut(connection_address),
                std::ptr::with_exposed_provenance_mut(database_address),
                null(),
            )
        });
        entered_receiver.recv().expect("the catalog validation request");
        Self {
            database,
            connection,
            database_address,
            connection_address,
            opening,
            resume,
            requests,
        }
    }

    /// Let the request finish and check that `Init` succeeded.
    fn finish(self) -> (Box<FFI_AdbcDatabase>, Box<FFI_AdbcConnection>, Vec<CapturedRequest>) {
        self.resume.send(()).expect("test channel");
        assert_eq!(self.opening.join().unwrap(), ADBC_STATUS_OK);
        (self.database, self.connection, self.requests.served(1))
    }
}

/// `Init` installs the cancellation handle on the object it initialized. A `Release` and `New`
/// on the same struct while `Init` waits on BigQuery put another object in the slot, and that one
/// must not receive the first connection's handle, which would leave it uncancellable.
#[test]
#[cfg_attr(miri, ignore = "socket mocks can hang under Miri")]
fn init_makes_its_own_object_cancellable() {
    let parked = ParkedInit::start();
    let connection = std::ptr::with_exposed_provenance_mut::<FFI_AdbcConnection>(parked.connection_address);
    // SAFETY: The struct stays allocated; the slot functions order these calls with the `Init`
    // in flight, which keeps its own reference to the object it is initializing.
    unsafe {
        assert_eq!(release_handle(connection, null()), ADBC_STATUS_OK);
        assert_eq!(new_handle(connection, null()), ADBC_STATUS_OK);
    }
    let (mut database, mut connection, _) = parked.finish();
    let cancel = call(|error| {
        // SAFETY: The struct holds the pending object `New` installed.
        unsafe { cancel_handle(&raw mut *connection, error) }
    });
    assert_refused(cancel, ADBC_STATUS_INVALID_STATE, "uninitialized");
    release(&mut *connection);
    release(&mut *database);
}

/// Building a connection can call BigQuery, here to validate a catalog set before `Init`, so it
/// must not hold the database lock: the database's getters, and other connections being opened,
/// stay available meanwhile.
#[test]
#[cfg_attr(miri, ignore = "socket mocks can hang under Miri")]
fn init_does_not_hold_the_database() {
    let parked = ParkedInit::start();
    let database = parked.database_address;
    let (read_sender, read_receiver) = channel();
    let reader = std::thread::spawn(move || {
        let mut length = 0_usize;
        // SAFETY: The parent keeps the database alive until this thread joins; a null buffer with
        // a zero length is a size query.
        let status = unsafe {
            get_option::<FFI_AdbcDatabase>(
                std::ptr::with_exposed_provenance_mut(database),
                c"adbc.bigquery.sql.api_endpoint".as_ptr(),
                null(),
                &raw mut length,
                null(),
            )
        };
        read_sender.send(status).expect("test channel");
    });
    let read = read_receiver.recv_timeout(std::time::Duration::from_secs(30));
    let (mut database, mut connection, requests) = parked.finish();
    assert_eq!(
        read,
        Ok(ADBC_STATUS_OK),
        "DatabaseGetOption waited for ConnectionInit's BigQuery request"
    );
    reader.join().unwrap();
    assert!(requests[0].path().contains("/datasets"), "{}", requests[0].path());
    release(&mut *connection);
    release(&mut *database);
}
