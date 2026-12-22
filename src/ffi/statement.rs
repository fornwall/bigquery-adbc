//! `AdbcStatement*` entry points.

use std::ffi::c_char;

use adbc_core::{Connection, Statement};
use adbc_ffi::{FFI_AdbcConnection, FFI_AdbcPartitions, FFI_AdbcStatement};
use arrow_array::ffi::{FFI_ArrowArray, FFI_ArrowSchema};
use arrow_array::ffi_stream::FFI_ArrowArrayStream;

use super::guard::{byte_slice, entry_points, missing_argument, required_str, write_out};
use super::handle::{Exported, Handle, State, acquire, install};
use super::import::{BoundStreamReader, import_batch, import_schema, take};
use super::stream::{export_reader, export_schema};
use crate::error::invalid_argument;
use crate::options::{STATEMENT, Scope};
use crate::statement::BigQueryStatement;

// SAFETY: `FFI_AdbcStatement` is repr(C) with `private_data` first.
unsafe impl Handle for FFI_AdbcStatement {
    type Object = BigQueryStatement;
    const SCOPE: &'static Scope = &STATEMENT;
}

entry_points! {
    pub(super) unsafe fn statement_new(connection: *mut FFI_AdbcConnection, statement: *mut FFI_AdbcStatement) {
        let new = acquire(connection)?.lock()?.ready()?.new_statement()?;
        install(statement, export_statement(new))
    }

    pub(super) unsafe fn statement_set_sql_query(statement: *mut FFI_AdbcStatement, query: *const c_char) {
        let query = required_str(query, "query")?;
        acquire(statement)?.lock()?.ready()?.set_sql_query(query)
    }

    pub(super) unsafe fn statement_set_substrait_plan(
        statement: *mut FFI_AdbcStatement,
        plan: *const u8,
        length: usize,
    ) {
        let plan = byte_slice(plan, length, "plan")?;
        acquire(statement)?.lock()?.ready()?.set_substrait_plan(plan)
    }

    pub(super) unsafe fn statement_prepare(statement: *mut FFI_AdbcStatement) {
        acquire(statement)?.lock()?.ready()?.prepare()
    }

    /// The caller transfers both inputs, whose buffers match the schema. They are taken before
    /// anything else, as [`take`] explains.
    pub(super) unsafe fn statement_bind(
        statement: *mut FFI_AdbcStatement,
        values: *mut FFI_ArrowArray,
        schema: *mut FFI_ArrowSchema,
    ) {
        let values = take(values, "values", FFI_ArrowArray::release, FFI_ArrowArray::from_raw);
        let schema = take(schema, "schema", FFI_ArrowSchema::release, FFI_ArrowSchema::from_raw);
        let (values, schema) = (values?, schema?);
        let schema = import_schema(&schema)
            .map_err(|failure| invalid_argument(format!("bind schema is invalid: {failure}")))?;
        let batch = import_batch(values, schema)
            .map_err(|failure| invalid_argument(format!("bind values are invalid: {failure}")))?;
        acquire(statement)?.lock()?.ready()?.bind(batch)
    }

    /// The caller transfers the stream, whose batches match its schema.
    pub(super) unsafe fn statement_bind_stream(statement: *mut FFI_AdbcStatement, stream: *mut FFI_ArrowArrayStream) {
        let stream = take(stream, "stream", FFI_ArrowArrayStream::release, FFI_ArrowArrayStream::from_raw)?;
        let reader = Box::new(BoundStreamReader::new(stream)?);
        acquire(statement)?.lock()?.ready()?.bind_stream(reader)
    }

    /// A null `out` requests execution without a result stream.
    pub(super) unsafe fn statement_execute_query(
        statement: *mut FFI_AdbcStatement,
        out: *mut FFI_ArrowArrayStream,
        rows_affected: *mut i64,
    ) {
        let exported = acquire(statement)?;
        let mut state = exported.lock()?;
        let affected = if out.is_null() {
            state.ready()?.execute_update()?.unwrap_or(-1)
        } else {
            let (reader, affected) = state.ready()?.execute_with_rows_affected()?;
            out.write_unaligned(export_reader(reader));
            affected
        };
        write_rows_affected(rows_affected, affected);
        Ok(())
    }

    pub(super) unsafe fn statement_execute_schema(statement: *mut FFI_AdbcStatement, schema: *mut FFI_ArrowSchema) {
        write_out(schema, "schema", || export_schema(&acquire(statement)?.lock()?.ready()?.execute_schema()?))
    }

    pub(super) unsafe fn statement_get_parameter_schema(
        statement: *mut FFI_AdbcStatement,
        schema: *mut FFI_ArrowSchema,
    ) {
        write_out(schema, "schema", || export_schema(&acquire(statement)?.lock()?.ready()?.get_parameter_schema()?))
    }

    pub(super) unsafe fn statement_execute_partitions(
        statement: *mut FFI_AdbcStatement,
        schema: *mut FFI_ArrowSchema,
        partitions: *mut FFI_AdbcPartitions,
        rows_affected: *mut i64,
    ) {
        // Checked before executing, as `write_out` checks the schema.
        if partitions.is_null() {
            return Err(missing_argument("partitions"));
        }
        write_out(schema, "schema", || {
            let result = acquire(statement)?.lock()?.ready()?.execute_partitions()?;
            // The last step that can fail, so a failed call leaves the caller nothing to release.
            let schema = export_schema(&result.schema)?;
            partitions.write_unaligned(result.partitions.into());
            write_rows_affected(rows_affected, result.rows_affected);
            Ok(schema)
        })
    }
}

/// Share the statement's cancel handle and progress with calls that do not wait for its lock.
fn export_statement(statement: BigQueryStatement) -> Exported<FFI_AdbcStatement> {
    let (cancel, progress) = (statement.get_cancel_handle(), statement.progress.clone());
    let mut exported = Exported::new(State::Ready(statement));
    exported.cancel = cancel.into();
    exported.progress = Some(progress);
    exported
}

/// Write the optional row count.
///
/// # Safety
/// `dst` must be null or point to a writable `i64`.
unsafe fn write_rows_affected(dst: *mut i64, value: i64) {
    if !dst.is_null() {
        // SAFETY: Null was excluded and the caller grants writable storage for one i64.
        unsafe { dst.write_unaligned(value) };
    }
}

#[cfg(test)]
mod tests;
