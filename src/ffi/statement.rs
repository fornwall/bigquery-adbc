//! `AdbcStatement*` entry points.

use std::ffi::c_char;

use adbc_core::error::AdbcStatusCode;
use adbc_core::{Connection, Statement};
use adbc_ffi::{FFI_AdbcConnection, FFI_AdbcError, FFI_AdbcPartitions, FFI_AdbcStatement};
use arrow_array::RecordBatch;
use arrow_array::ffi::{FFI_ArrowArray, FFI_ArrowSchema};
use arrow_array::ffi_stream::FFI_ArrowArrayStream;
use arrow_schema::DataType;

use super::guard::{byte_slice, entry, required_output, required_str};
use super::handle::{Exported, Handle, State, acquire, install};
use super::import::{BoundStreamReader, check_schema, import_struct, take};
use super::stream::{export_reader, write_schema};
use crate::error::invalid_argument;
use crate::statement::BigQueryStatement;

// SAFETY: `FFI_AdbcStatement` is repr(C) with `private_data` first.
unsafe impl Handle for FFI_AdbcStatement {
    type Object = BigQueryStatement;
    const KIND: &'static str = "statement";
}

/// # Safety
/// The [shared FFI safety contracts](super) apply.
pub(super) unsafe extern "C" fn statement_new(
    connection: *mut FFI_AdbcConnection,
    statement: *mut FFI_AdbcStatement,
    error: *mut FFI_AdbcError,
) -> AdbcStatusCode {
    // SAFETY: The caller upholds the shared contracts for every argument.
    unsafe {
        entry(error, &mut || {
            let new = acquire(connection)?.lock()?.ready()?.new_statement()?;
            install(statement, export_statement(new))
        })
    }
}

/// Share the statement's cancel handle and progress with calls that do not wait for its lock.
fn export_statement(statement: BigQueryStatement) -> Exported<FFI_AdbcStatement> {
    let cancel = statement.get_cancel_handle();
    let progress = statement.progress.clone();
    let mut exported = Exported::new(State::Ready(statement));
    exported.cancel = cancel.into();
    exported.progress = Some(progress);
    exported
}

/// # Safety
/// The [shared FFI safety contracts](super) apply.
pub(super) unsafe extern "C" fn statement_set_sql_query(
    statement: *mut FFI_AdbcStatement,
    query: *const c_char,
    error: *mut FFI_AdbcError,
) -> AdbcStatusCode {
    // SAFETY: The caller upholds the shared contracts for every argument.
    unsafe {
        entry(error, &mut || {
            let query = required_str(query, "query")?;
            acquire(statement)?.lock()?.ready()?.set_sql_query(query)
        })
    }
}

/// # Safety
/// The [shared FFI safety contracts](super) apply.
pub(super) unsafe extern "C" fn statement_set_substrait_plan(
    statement: *mut FFI_AdbcStatement,
    plan: *const u8,
    length: usize,
    error: *mut FFI_AdbcError,
) -> AdbcStatusCode {
    // SAFETY: The caller upholds the shared contracts for every argument.
    unsafe {
        entry(error, &mut || {
            let plan = byte_slice(plan, length, "plan")?;
            acquire(statement)?.lock()?.ready()?.set_substrait_plan(plan)
        })
    }
}

/// # Safety
/// The [shared FFI safety contracts](super) apply.
pub(super) unsafe extern "C" fn statement_prepare(
    statement: *mut FFI_AdbcStatement,
    error: *mut FFI_AdbcError,
) -> AdbcStatusCode {
    // SAFETY: The caller upholds the shared contracts for every argument.
    unsafe { entry(error, &mut || acquire(statement)?.lock()?.ready()?.prepare()) }
}

/// `AdbcStatementBind`, which takes both inputs before anything else, as [`take`] explains.
///
/// # Safety
/// The [shared FFI safety contracts](super) apply.
pub(super) unsafe extern "C" fn statement_bind(
    statement: *mut FFI_AdbcStatement,
    values: *mut FFI_ArrowArray,
    schema: *mut FFI_ArrowSchema,
    error: *mut FFI_AdbcError,
) -> AdbcStatusCode {
    // SAFETY: The caller upholds the shared contracts for every argument and transfers both inputs,
    // whose buffers match the schema.
    unsafe {
        entry(error, &mut || {
            let values = take(values, "values", FFI_ArrowArray::release, FFI_ArrowArray::from_raw);
            let schema = take(schema, "schema", FFI_ArrowSchema::release, FFI_ArrowSchema::from_raw);
            let (values, schema) = (values?, schema?);
            let data_type = check_schema(&schema)
                .and_then(|()| DataType::try_from(&schema).map_err(|failure| failure.to_string()))
                .map_err(|failure| invalid_argument(format!("bind schema is not a valid Arrow schema: {failure}")))?;
            let DataType::Struct(fields) = data_type else {
                return Err(invalid_argument(format!(
                    "bind values must be a struct array, not {data_type}"
                )));
            };
            let columns = import_struct(values, &fields, "bind values").map_err(invalid_argument)?;
            acquire(statement)?.lock()?.ready()?.bind(RecordBatch::from(columns))
        })
    }
}

/// # Safety
/// The [shared FFI safety contracts](super) apply.
pub(super) unsafe extern "C" fn statement_bind_stream(
    statement: *mut FFI_AdbcStatement,
    stream: *mut FFI_ArrowArrayStream,
    error: *mut FFI_AdbcError,
) -> AdbcStatusCode {
    // SAFETY: The caller upholds the shared contracts for every argument and transfers the stream,
    // whose batches match its schema.
    unsafe {
        entry(error, &mut || {
            let stream = take(
                stream,
                "stream",
                FFI_ArrowArrayStream::release,
                FFI_ArrowArrayStream::from_raw,
            )?;
            let reader = Box::new(BoundStreamReader::new(stream)?);
            acquire(statement)?.lock()?.ready()?.bind_stream(reader)
        })
    }
}

/// # Safety
/// The [shared FFI safety contracts](super) apply.
pub(super) unsafe extern "C" fn statement_execute_query(
    statement: *mut FFI_AdbcStatement,
    out: *mut FFI_ArrowArrayStream,
    rows_affected: *mut i64,
    error: *mut FFI_AdbcError,
) -> AdbcStatusCode {
    // SAFETY: The caller upholds the shared contracts for every argument.
    unsafe {
        entry(error, &mut || {
            let exported = acquire(statement)?;
            let mut state = exported.lock()?;
            // A null output requests execution without a result stream.
            let affected = if out.is_null() {
                state.ready()?.execute_update()?.unwrap_or(-1)
            } else {
                let (reader, affected) = state.ready()?.execute_with_rows_affected()?;
                out.write_unaligned(export_reader(reader));
                affected
            };
            write_rows_affected(rows_affected, affected);
            Ok(())
        })
    }
}

/// # Safety
/// The [shared FFI safety contracts](super) apply.
pub(super) unsafe extern "C" fn statement_execute_schema(
    statement: *mut FFI_AdbcStatement,
    schema: *mut FFI_ArrowSchema,
    error: *mut FFI_AdbcError,
) -> AdbcStatusCode {
    // SAFETY: The caller upholds the shared contracts for every argument.
    unsafe {
        entry(error, &mut || {
            required_output(schema, "schema")?;
            let found = acquire(statement)?.lock()?.ready()?.execute_schema()?;
            write_schema(schema, &found)
        })
    }
}

/// # Safety
/// The [shared FFI safety contracts](super) apply.
pub(super) unsafe extern "C" fn statement_get_parameter_schema(
    statement: *mut FFI_AdbcStatement,
    schema: *mut FFI_ArrowSchema,
    error: *mut FFI_AdbcError,
) -> AdbcStatusCode {
    // SAFETY: The caller upholds the shared contracts for every argument.
    unsafe {
        entry(error, &mut || {
            required_output(schema, "schema")?;
            let found = acquire(statement)?.lock()?.ready()?.get_parameter_schema()?;
            write_schema(schema, &found)
        })
    }
}

/// # Safety
/// The [shared FFI safety contracts](super) apply.
pub(super) unsafe extern "C" fn statement_execute_partitions(
    statement: *mut FFI_AdbcStatement,
    schema: *mut FFI_ArrowSchema,
    partitions: *mut FFI_AdbcPartitions,
    rows_affected: *mut i64,
    error: *mut FFI_AdbcError,
) -> AdbcStatusCode {
    // SAFETY: The caller upholds the shared contracts for every argument.
    unsafe {
        entry(error, &mut || {
            // Checked before executing, so a missing output never bills a query.
            required_output(schema, "schema")?;
            required_output(partitions, "partitions")?;

            let result = acquire(statement)?.lock()?.ready()?.execute_partitions()?;
            // Export the schema first: it is the last fallible step, and failing after writing
            // the partitions would leave the caller a struct to release from a failed call.
            write_schema(schema, &result.schema)?;
            partitions.write_unaligned(FFI_AdbcPartitions::from(result.partitions));
            write_rows_affected(rows_affected, result.rows_affected);
            Ok(())
        })
    }
}

/// Write the optional row count.
///
/// # Safety
/// `dst` must be null or point to a writable `i64`.
unsafe fn write_rows_affected(dst: *mut i64, value: i64) {
    if !dst.is_null() {
        // SAFETY: Null was excluded and the caller grants writable storage for one i64.
        unsafe { std::ptr::write_unaligned(dst, value) };
    }
}

#[cfg(test)]
mod tests;
