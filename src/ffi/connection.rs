//! `AdbcConnection*` entry points.

use std::collections::HashSet;
use std::ffi::{c_char, c_int};

use adbc_core::error::{AdbcStatusCode, Result};
use adbc_core::options::{InfoCode, ObjectDepth, OptionConnection};
use adbc_core::{Connection, Database};
use adbc_ffi::{FFI_AdbcConnection, FFI_AdbcDatabase, FFI_AdbcError};
use arrow_array::RecordBatchReader;
use arrow_array::ffi::FFI_ArrowSchema;
use arrow_array::ffi_stream::FFI_ArrowArrayStream;

use super::guard::{byte_slice, entry, optional_str, optional_str_list, required_output, required_str};
use super::handle::{Handle, State, acquire};
use super::stream::{export_reader, write_schema};
use crate::connection::{BigQueryConnection, connection_option_kind, connection_set_refusal};
use crate::error::{invalid_argument, option_set_refusal};

// SAFETY: `FFI_AdbcConnection` is repr(C) with `private_data` first.
unsafe impl Handle for FFI_AdbcConnection {
    type Object = BigQueryConnection;
    const KIND: &'static str = "connection";

    fn check_pending_key(key: &OptionConnection) -> Result<()> {
        if let Some(read_only) = connection_set_refusal(key) {
            return Err(read_only);
        }
        match connection_option_kind(key) {
            Some(_) => Ok(()),
            None => Err(option_set_refusal(Self::KIND, key.as_ref())),
        }
    }
}

/// [`entry`] for a call that answers with a result stream. A null `out` is refused before `call`
/// runs, so that no query is billed for rows nobody can read.
///
/// # Safety
/// `out` must be null or point to writable storage for a stream, and `error` must satisfy
/// [`entry`]'s contract.
unsafe fn stream_entry(
    out: *mut FFI_ArrowArrayStream,
    error: *mut FFI_AdbcError,
    call: &mut dyn FnMut() -> Result<Box<dyn RecordBatchReader + Send>>,
) -> AdbcStatusCode {
    // SAFETY: The caller upholds this function's contract for both outputs.
    unsafe {
        entry(error, &mut || {
            required_output(out, "out")?;
            out.write_unaligned(export_reader(call()?));
            Ok(())
        })
    }
}

/// # Safety
/// The [shared FFI safety contracts](super) apply.
pub(super) unsafe extern "C" fn connection_init(
    connection: *mut FFI_AdbcConnection,
    database: *mut FFI_AdbcDatabase,
    error: *mut FFI_AdbcError,
) -> AdbcStatusCode {
    // SAFETY: The caller upholds the shared contracts for every argument.
    unsafe {
        entry(error, &mut || {
            let exported = acquire(connection)?;
            let mut state = exported.lock()?;
            let options = state.pending()?.clone();
            // Building the connection can call BigQuery, so it uses a snapshot rather than hold
            // the database's lock, which other connections being opened need.
            let database = acquire(database)?.lock()?.ready()?.snapshot();
            let ready = database.new_connection_with_opts(options)?;
            // Set under the state lock, so before any operation can start. The cell is empty, as
            // `Init` succeeds at most once.
            let _ = exported.cancel.set(ready.get_cancel_handle());
            *state = State::Ready(ready);
            Ok(())
        })
    }
}

/// # Safety
/// The [shared FFI safety contracts](super) apply.
pub(super) unsafe extern "C" fn connection_commit(
    connection: *mut FFI_AdbcConnection,
    error: *mut FFI_AdbcError,
) -> AdbcStatusCode {
    // SAFETY: The caller upholds the shared contracts for every argument.
    unsafe { entry(error, &mut || acquire(connection)?.lock()?.ready()?.commit()) }
}

/// # Safety
/// The [shared FFI safety contracts](super) apply.
pub(super) unsafe extern "C" fn connection_rollback(
    connection: *mut FFI_AdbcConnection,
    error: *mut FFI_AdbcError,
) -> AdbcStatusCode {
    // SAFETY: The caller upholds the shared contracts for every argument.
    unsafe { entry(error, &mut || acquire(connection)?.lock()?.ready()?.rollback()) }
}

/// # Safety
/// The [shared FFI safety contracts](super) apply.
pub(super) unsafe extern "C" fn connection_get_info(
    connection: *mut FFI_AdbcConnection,
    info_codes: *const u32,
    info_codes_length: usize,
    out: *mut FFI_ArrowArrayStream,
    error: *mut FFI_AdbcError,
) -> AdbcStatusCode {
    // SAFETY: The caller upholds the shared contracts for every argument.
    unsafe {
        stream_entry(out, error, &mut || {
            // A null array requests every code; an empty non-null array requests none.
            let codes = if info_codes.is_null() {
                None
            } else {
                Some(
                    std::slice::from_raw_parts(info_codes, info_codes_length)
                        .iter()
                        .copied()
                        .map(InfoCode::from)
                        .collect::<HashSet<_>>(),
                )
            };
            acquire(connection)?.lock()?.ready()?.get_info(codes)
        })
    }
}

/// # Safety
/// The [shared FFI safety contracts](super) apply.
/// `table_type` must be null or a NULL-terminated array of C strings.
pub(super) unsafe extern "C" fn connection_get_objects(
    connection: *mut FFI_AdbcConnection,
    depth: c_int,
    catalog: *const c_char,
    db_schema: *const c_char,
    table_name: *const c_char,
    table_type: *const *const c_char,
    column_name: *const c_char,
    out: *mut FFI_ArrowArrayStream,
    error: *mut FFI_AdbcError,
) -> AdbcStatusCode {
    // SAFETY: The caller upholds the shared contracts for every argument.
    unsafe {
        stream_entry(out, error, &mut || {
            // `ObjectDepth::try_from` reports `InvalidData` and names no valid depths, but this
            // is a bad argument. adbc.h defines ADBC_OBJECT_DEPTH_COLUMNS as ALL, hence no 4.
            let depth = ObjectDepth::try_from(depth).map_err(|_| {
                invalid_argument(format!(
                    "AdbcConnectionGetObjects depth {depth} is not a valid ADBC object depth; \
                     use 0 (all, including columns), 1 (catalogs), 2 (db_schemas), or 3 (tables)"
                ))
            })?;
            let catalog = optional_str(catalog, "catalog")?;
            let db_schema = optional_str(db_schema, "db_schema")?;
            let table_name = optional_str(table_name, "table_name")?;
            let table_type = optional_str_list(table_type, "table_type")?;
            let column_name = optional_str(column_name, "column_name")?;

            acquire(connection)?.lock()?.ready()?.get_objects(
                depth,
                catalog,
                db_schema,
                table_name,
                table_type,
                column_name,
            )
        })
    }
}

/// # Safety
/// The [shared FFI safety contracts](super) apply.
pub(super) unsafe extern "C" fn connection_get_table_schema(
    connection: *mut FFI_AdbcConnection,
    catalog: *const c_char,
    db_schema: *const c_char,
    table_name: *const c_char,
    schema: *mut FFI_ArrowSchema,
    error: *mut FFI_AdbcError,
) -> AdbcStatusCode {
    // SAFETY: The caller upholds the shared contracts for every argument.
    unsafe {
        entry(error, &mut || {
            required_output(schema, "schema")?;
            let catalog = optional_str(catalog, "catalog")?;
            let db_schema = optional_str(db_schema, "db_schema")?;
            // Unlike in GetObjects, the table name is a lookup key, not a filter: it is required.
            let table_name = required_str(table_name, "table_name")?;

            let found = acquire(connection)?
                .lock()?
                .ready()?
                .get_table_schema(catalog, db_schema, table_name)?;
            write_schema(schema, &found)
        })
    }
}

/// # Safety
/// The [shared FFI safety contracts](super) apply.
pub(super) unsafe extern "C" fn connection_get_table_types(
    connection: *mut FFI_AdbcConnection,
    out: *mut FFI_ArrowArrayStream,
    error: *mut FFI_AdbcError,
) -> AdbcStatusCode {
    // SAFETY: The caller upholds the shared contracts for every argument.
    unsafe {
        stream_entry(out, error, &mut || {
            acquire(connection)?.lock()?.ready()?.get_table_types()
        })
    }
}

/// # Safety
/// The [shared FFI safety contracts](super) apply.
pub(super) unsafe extern "C" fn connection_get_statistics(
    connection: *mut FFI_AdbcConnection,
    catalog: *const c_char,
    db_schema: *const c_char,
    table_name: *const c_char,
    approximate: c_char,
    out: *mut FFI_ArrowArrayStream,
    error: *mut FFI_AdbcError,
) -> AdbcStatusCode {
    // SAFETY: The caller upholds the shared contracts for every argument.
    unsafe {
        stream_entry(out, error, &mut || {
            let catalog = optional_str(catalog, "catalog")?;
            let db_schema = optional_str(db_schema, "db_schema")?;
            let table_name = optional_str(table_name, "table_name")?;

            acquire(connection)?.lock()?.ready()?.get_statistics(
                catalog,
                db_schema,
                table_name,
                // The header declares a C boolean as `char`; anything non-zero is true.
                approximate != 0,
            )
        })
    }
}

/// # Safety
/// The [shared FFI safety contracts](super) apply.
pub(super) unsafe extern "C" fn connection_get_statistic_names(
    connection: *mut FFI_AdbcConnection,
    out: *mut FFI_ArrowArrayStream,
    error: *mut FFI_AdbcError,
) -> AdbcStatusCode {
    // SAFETY: The caller upholds the shared contracts for every argument.
    unsafe {
        stream_entry(out, error, &mut || {
            acquire(connection)?.lock()?.ready()?.get_statistic_names()
        })
    }
}

/// # Safety
/// The [shared FFI safety contracts](super) apply.
pub(super) unsafe extern "C" fn connection_read_partition(
    connection: *mut FFI_AdbcConnection,
    serialized_partition: *const u8,
    serialized_length: usize,
    out: *mut FFI_ArrowArrayStream,
    error: *mut FFI_AdbcError,
) -> AdbcStatusCode {
    // SAFETY: The caller upholds the shared contracts for every argument.
    unsafe {
        stream_entry(out, error, &mut || {
            let partition = byte_slice(serialized_partition, serialized_length, "serialized_partition")?;
            acquire(connection)?.lock()?.ready()?.read_partition(partition)
        })
    }
}

#[cfg(test)]
mod tests;
