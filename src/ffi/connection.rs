//! `AdbcConnection*` entry points.

use std::ffi::{c_char, c_int};

use adbc_core::options::{InfoCode, ObjectDepth};
use adbc_core::{Connection, Database};
use adbc_ffi::{FFI_AdbcConnection, FFI_AdbcDatabase};
use arrow_array::ffi::FFI_ArrowSchema;
use arrow_array::ffi_stream::FFI_ArrowArrayStream;

use super::guard::{byte_slice, entry_points, optional_str, optional_str_list, required_str, write_out};
use super::handle::{Handle, State, acquire};
use super::stream::{export_reader, export_schema};
use crate::connection::BigQueryConnection;
use crate::error::invalid_argument;
use crate::options::{CONNECTION, Scope};

// SAFETY: `FFI_AdbcConnection` is repr(C) with `private_data` first.
unsafe impl Handle for FFI_AdbcConnection {
    type Object = BigQueryConnection;
    const SCOPE: &'static Scope = &CONNECTION;
}

entry_points! {
    pub(super) unsafe fn connection_init(connection: *mut FFI_AdbcConnection, database: *mut FFI_AdbcDatabase) {
        let exported = acquire(connection)?;
        let mut state = exported.lock()?;
        let options = state.pending()?.clone();
        // Building the connection can call BigQuery, so it uses a snapshot rather than hold the
        // database's lock, which other connections being opened need.
        let database = acquire(database)?.lock()?.ready()?.snapshot();
        let ready = database.new_connection_with_opts(options)?;
        // Set under the state lock, so before any operation can start. The cell is empty, as `Init`
        // succeeds at most once.
        let _ = exported.cancel.set(ready.get_cancel_handle());
        *state = State::Ready(ready);
        Ok(())
    }

    pub(super) unsafe fn connection_commit(connection: *mut FFI_AdbcConnection) {
        acquire(connection)?.lock()?.ready()?.commit()
    }

    pub(super) unsafe fn connection_rollback(connection: *mut FFI_AdbcConnection) {
        acquire(connection)?.lock()?.ready()?.rollback()
    }

    /// A null `info_codes` requests every code, and an empty array none.
    pub(super) unsafe fn connection_get_info(
        connection: *mut FFI_AdbcConnection,
        info_codes: *const u32,
        info_codes_length: usize,
        out: *mut FFI_ArrowArrayStream,
    ) {
        write_out(out, "out", || {
            let codes = (!info_codes.is_null()).then(|| {
                let codes = std::slice::from_raw_parts(info_codes, info_codes_length);
                codes.iter().copied().map(InfoCode::from).collect()
            });
            acquire(connection)?.lock()?.ready()?.get_info(codes).map(export_reader)
        })
    }

    /// `table_type` is null or a NULL-terminated array of C strings.
    pub(super) unsafe fn connection_get_objects(
        connection: *mut FFI_AdbcConnection,
        depth: c_int,
        catalog: *const c_char,
        db_schema: *const c_char,
        table_name: *const c_char,
        table_type: *const *const c_char,
        column_name: *const c_char,
        out: *mut FFI_ArrowArrayStream,
    ) {
        write_out(out, "out", || {
            // `ObjectDepth::try_from` reports `InvalidData` and names no valid depths, but this is a
            // bad argument. adbc.h defines ADBC_OBJECT_DEPTH_COLUMNS as ALL, hence no 4.
            let depth = ObjectDepth::try_from(depth).map_err(|_| {
                invalid_argument(format!(
                    "AdbcConnectionGetObjects depth {depth} is not a valid ADBC object depth; use 0 \
                     (all, including columns), 1 (catalogs), 2 (db_schemas), or 3 (tables)"
                ))
            })?;
            let catalog = optional_str(catalog, "catalog")?;
            let db_schema = optional_str(db_schema, "db_schema")?;
            let table_name = optional_str(table_name, "table_name")?;
            let table_type = optional_str_list(table_type, "table_type")?;
            let column_name = optional_str(column_name, "column_name")?;
            acquire(connection)?
                .lock()?
                .ready()?
                .get_objects(depth, catalog, db_schema, table_name, table_type, column_name)
                .map(export_reader)
        })
    }

    /// Unlike in `GetObjects`, the table name is a lookup key, not a filter, so it is required.
    pub(super) unsafe fn connection_get_table_schema(
        connection: *mut FFI_AdbcConnection,
        catalog: *const c_char,
        db_schema: *const c_char,
        table_name: *const c_char,
        schema: *mut FFI_ArrowSchema,
    ) {
        write_out(schema, "schema", || {
            let catalog = optional_str(catalog, "catalog")?;
            let db_schema = optional_str(db_schema, "db_schema")?;
            let table_name = required_str(table_name, "table_name")?;
            export_schema(&acquire(connection)?.lock()?.ready()?.get_table_schema(catalog, db_schema, table_name)?)
        })
    }

    pub(super) unsafe fn connection_get_table_types(
        connection: *mut FFI_AdbcConnection,
        out: *mut FFI_ArrowArrayStream,
    ) {
        write_out(out, "out", || acquire(connection)?.lock()?.ready()?.get_table_types().map(export_reader))
    }

    /// adbc.h declares the boolean `approximate` as a `char`.
    pub(super) unsafe fn connection_get_statistics(
        connection: *mut FFI_AdbcConnection,
        catalog: *const c_char,
        db_schema: *const c_char,
        table_name: *const c_char,
        approximate: c_char,
        out: *mut FFI_ArrowArrayStream,
    ) {
        write_out(out, "out", || {
            let catalog = optional_str(catalog, "catalog")?;
            let db_schema = optional_str(db_schema, "db_schema")?;
            let table_name = optional_str(table_name, "table_name")?;
            acquire(connection)?
                .lock()?
                .ready()?
                .get_statistics(catalog, db_schema, table_name, approximate != 0)
                .map(export_reader)
        })
    }

    pub(super) unsafe fn connection_get_statistic_names(
        connection: *mut FFI_AdbcConnection,
        out: *mut FFI_ArrowArrayStream,
    ) {
        write_out(out, "out", || acquire(connection)?.lock()?.ready()?.get_statistic_names().map(export_reader))
    }

    pub(super) unsafe fn connection_read_partition(
        connection: *mut FFI_AdbcConnection,
        serialized_partition: *const u8,
        serialized_length: usize,
        out: *mut FFI_ArrowArrayStream,
    ) {
        write_out(out, "out", || {
            let partition = byte_slice(serialized_partition, serialized_length, "serialized_partition")?;
            acquire(connection)?.lock()?.ready()?.read_partition(partition).map(export_reader)
        })
    }
}

#[cfg(test)]
mod tests;
