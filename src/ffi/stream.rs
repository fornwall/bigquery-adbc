//! Arrow C streams of driver results.
//!
//! Arrow's own exporter aborts the host when a reader panics, and reports a failure only as an errno
//! and a message. These streams contain panics and keep the whole ADBC error, which
//! `AdbcErrorFromArrayStream` returns.

use std::ffi::{c_char, c_int, c_void};

use adbc_core::constants::ADBC_STATUS_OK;
use adbc_core::error::{AdbcStatusCode, Error, Result, Status};
use adbc_ffi::FFI_AdbcError;
use arrow_array::ffi::{FFI_ArrowArray, FFI_ArrowSchema};
use arrow_array::ffi_stream::FFI_ArrowArrayStream;
use arrow_array::{Array, RecordBatchReader, StructArray};
use arrow_schema::{ArrowError, Schema};
use libc::{EACCES, ECANCELED, EEXIST, EINVAL, EIO, ENOENT, ENOMEM, ENOSYS, ENOTSUP, ETIMEDOUT};

use super::error::export_error;
use super::guard::{catch, required_output, write_out};
use crate::error::{chain, driver_defect};

/// Move a driver-produced schema into the caller's out parameter.
///
/// A schema the driver itself produced but cannot export is a driver-side failure, not a caller
/// mistake, so the `ArrowError` becomes `Status::Internal`.
///
/// # Safety
/// `out` must be null or point to writable storage for an `FFI_ArrowSchema`.
pub(super) unsafe fn write_schema(out: *mut FFI_ArrowSchema, schema: &Schema) -> Result<()> {
    let exported = FFI_ArrowSchema::try_from(schema).map_err(|failure| {
        driver_defect(format_args!(
            "failed to export the schema over the C data interface: {failure}"
        ))
    })?;
    // SAFETY: The caller grants writable schema output storage; ownership moves to it on success.
    unsafe { write_out(out, exported, "schema") }
}

struct PrivateData {
    reader: Box<dyn RecordBatchReader + Send>,
    /// The failure of the last `get_next`, or of a later `get_schema`; empty if there is none.
    ///
    /// [`error_from_array_stream`] lends this error until the stream is released, and the C driver
    /// manager and Python write through that pointer. It is therefore boxed and only reached through
    /// this pointer: as a field, it would share the callbacks' mutable borrow of this struct.
    error: *mut FFI_AdbcError,
    /// The status of `error`.
    status: AdbcStatusCode,
    /// Whether the reader is running or has panicked, after which it is not called again.
    unusable: bool,
    /// The process that exported the stream. A `fork` child leaks the reader on release, as
    /// [`super::handle`] does an inherited object.
    process: u32,
}

impl Drop for PrivateData {
    fn drop(&mut self) {
        // SAFETY: export_reader boxed this error, and only this drop frees it. Its own drop releases
        // the payload.
        drop(unsafe { Box::from_raw(self.error) });
    }
}

impl PrivateData {
    /// Run one callback on the reader, recording its failure.
    fn call(&mut self, callback: impl FnOnce(&mut dyn RecordBatchReader) -> Result<()>) -> c_int {
        if self.unusable {
            return EINVAL;
        }
        self.unusable = true;
        let outcome = catch(|| {
            let outcome = callback(self.reader.as_mut());
            self.unusable = false;
            outcome
        });
        let Err(failure) = outcome else {
            return 0;
        };
        let code = errno(failure.status);
        self.status = failure.status.into();
        // SAFETY: The stream owns this full 1.1.0 error. Callers may use what they were lent only
        // until the stream's next call.
        unsafe { export_error(self.error, failure) };
        code
    }

    fn clear_error(&mut self) {
        self.status = ADBC_STATUS_OK;
        // SAFETY: As in `call`. A release callback in the error is this driver's own.
        unsafe {
            if let Some(release) = (*self.error).release {
                release(self.error);
            }
        }
    }
}

/// The release callback of this module's streams, by which [`error_from_array_stream`] recognizes
/// them. Installing and comparing this one value, rather than reifying [`release`] at each site,
/// keeps the comparison exact where function addresses are not unique, as under Miri.
static RELEASE: unsafe extern "C" fn(*mut FFI_ArrowArrayStream) = release;

/// Hand a driver-produced reader over as an Arrow C stream.
pub(super) fn export_reader(reader: Box<dyn RecordBatchReader + Send>) -> FFI_ArrowArrayStream {
    let private_data = Box::new(PrivateData {
        reader,
        error: Box::into_raw(Box::new(FFI_AdbcError::default())),
        status: ADBC_STATUS_OK,
        unusable: false,
        process: std::process::id(),
    });
    // SAFETY: each callback reads `private_data` as the `PrivateData` boxed here, which only
    // `release` frees, once, after marking the stream released.
    unsafe {
        FFI_ArrowArrayStream::new_unchecked(
            Some(get_schema),
            Some(get_next),
            Some(get_last_error),
            Some(RELEASE),
            Box::into_raw(private_data).cast::<c_void>(),
        )
    }
}

/// The [`PrivateData`] behind one of this module's streams, or `None` for a null or released one.
///
/// # Safety
/// `stream` must be null, released, or a live stream from [`export_reader`] to which the caller
/// grants exclusive access for `'a`.
unsafe fn private_data<'a>(stream: *mut FFI_ArrowArrayStream) -> Option<&'a mut PrivateData> {
    // SAFETY: The caller supplies null or an initialized stream, whose private data is null once it
    // is released and export_reader's box until then.
    unsafe { stream.as_ref()?.private_data().cast::<PrivateData>().as_mut() }
}

/// # Safety
/// `stream` must satisfy [`private_data`]'s contract. `out` must be null or writable schema storage.
unsafe extern "C" fn get_schema(stream: *mut FFI_ArrowArrayStream, out: *mut FFI_ArrowSchema) -> c_int {
    // SAFETY: The caller grants exclusive access to the stream, and write_schema rejects a null out.
    unsafe {
        private_data(stream).map_or(EINVAL, |private| {
            private.call(|reader| write_schema(out, &reader.schema()))
        })
    }
}

/// # Safety
/// `stream` must satisfy [`private_data`]'s contract. `out` must be null or writable array storage.
unsafe extern "C" fn get_next(stream: *mut FFI_ArrowArrayStream, out: *mut FFI_ArrowArray) -> c_int {
    // SAFETY: The caller grants exclusive access to the stream.
    let Some(private) = (unsafe { private_data(stream) }) else {
        return EINVAL;
    };
    if !private.unusable {
        // Not in `get_schema`: it may follow a failed `get_next`, and says nothing about the read.
        private.clear_error();
    }
    let mut arrow_errno = None;
    let code = private.call(|reader| {
        required_output(out, "array")?;
        let next = reader.next().transpose().map_err(|error| {
            // Plain Arrow errors with a code of their own, more precise than their ADBC status.
            arrow_errno = match error {
                ArrowError::MemoryError(_) => Some(ENOMEM),
                ArrowError::NotYetImplemented(_) => Some(ENOSYS),
                _ => None,
            };
            adbc_error(&error)
        });
        let array = match next? {
            Some(batch) => FFI_ArrowArray::new(&StructArray::from(batch).into_data()),
            None => FFI_ArrowArray::empty(),
        };
        // SAFETY: Null was rejected, and the caller supplies writable storage.
        unsafe { out.write_unaligned(array) };
        Ok(())
    });
    arrow_errno.unwrap_or(code)
}

/// # Safety
/// `stream` must satisfy [`private_data`]'s contract. The message may be read until the next call
/// on the stream.
// Guard-exempt: null checks and field reads, none of which can panic.
unsafe extern "C" fn get_last_error(stream: *mut FFI_ArrowArrayStream) -> *const c_char {
    // SAFETY: The caller grants exclusive access to the stream, which owns the error.
    unsafe { private_data(stream).map_or(std::ptr::null(), |private| (*private.error).message) }
}

/// `AdbcErrorFromArrayStream`: the ADBC error behind the last failed `get_next`, or an empty one
/// with `ADBC_STATUS_OK`. A stream that is not this driver's, or is released, returns null and
/// leaves `status` alone.
///
/// Identical code folding (`--icf=all` in `.cargo/config.toml`) could merge [`release`] with
/// another stream release callback in this artifact, whose private data would then be read as
/// [`PrivateData`]. None exists; re-check `--print-icf-sections` if one is added.
///
/// # Safety
/// `stream` must be null or point to an initialized stream, whose private data belongs to its
/// release callback and to which the caller grants exclusive access. `status` must be null or
/// writable.
// Guard-exempt: comparisons, field reads and one scalar write, none of which can panic.
pub(super) unsafe extern "C" fn error_from_array_stream(
    stream: *mut FFI_ArrowArrayStream,
    status: *mut AdbcStatusCode,
) -> *const FFI_AdbcError {
    // SAFETY: The caller supplies null or an initialized stream, and null or writable status
    // storage. The release callback identifies our streams before their private data is read.
    unsafe {
        let release = stream.as_ref().and_then(FFI_ArrowArrayStream::release);
        if !release.is_some_and(|release| std::ptr::fn_addr_eq(release, RELEASE)) {
            return std::ptr::null();
        }
        let Some(private) = private_data(stream) else {
            return std::ptr::null();
        };
        if !status.is_null() {
            status.write_unaligned(private.status);
        }
        private.error
    }
}

/// # Safety
/// `stream` must satisfy [`private_data`]'s contract.
unsafe extern "C" fn release(stream: *mut FFI_ArrowArrayStream) {
    // SAFETY: The caller grants exclusive access to the stream.
    let Some(private) = (unsafe { private_data(stream) }) else {
        return;
    };
    // Marks the stream released. An assignment would drop the old value, which calls this again.
    // SAFETY: `stream` is not null, as it has private data, and the caller grants exclusive access.
    unsafe { stream.write(FFI_ArrowArrayStream::empty()) };
    if private.process != std::process::id() {
        return;
    }
    // A reference captured by the closure would have to outlive the call that frees its target.
    let private: *mut PrivateData = private;
    // A reader's destructor must not unwind into the host either.
    let _ = catch(|| {
        // SAFETY: This is the box export_reader leaked, which the emptied stream no longer reaches.
        drop(unsafe { Box::from_raw(private) });
        Ok(())
    });
}

/// The ADBC error inside a reader's error, or the closest one to a plain Arrow error.
fn adbc_error(error: &ArrowError) -> Error {
    if let Some(embedded) = chain(error).find_map(|source| source.downcast_ref::<Error>()) {
        return embedded.clone();
    }
    // Only these variants say what failed: the driver also raises `ComputeError` for cancellation
    // and `SchemaError` for unsupported types.
    let status = match error {
        ArrowError::NotYetImplemented(_) => Status::NotImplemented,
        ArrowError::MemoryError(_) => Status::Internal,
        ArrowError::IoError(_, _) => Status::IO,
        ArrowError::ParseError(_)
        | ArrowError::CastError(_)
        | ArrowError::IpcError(_)
        | ArrowError::DivideByZero
        | ArrowError::ArithmeticOverflow(_)
        | ArrowError::DictionaryKeyOverflowError
        | ArrowError::RunEndIndexOverflowError
        | ArrowError::OffsetOverflowError(_) => Status::InvalidData,
        _ => Status::Unknown,
    };
    Error::with_message_and_status(error.to_string(), status)
}

fn errno(status: Status) -> c_int {
    match status {
        Status::Ok | Status::Unknown => EIO,
        Status::NotImplemented => ENOTSUP,
        Status::NotFound => ENOENT,
        Status::AlreadyExists => EEXIST,
        Status::InvalidArguments | Status::InvalidState => EINVAL,
        Status::InvalidData | Status::Integrity | Status::Internal | Status::IO => EIO,
        Status::Cancelled => ECANCELED,
        Status::Timeout => ETIMEDOUT,
        Status::Unauthenticated | Status::Unauthorized => EACCES,
    }
}

#[cfg(test)]
mod tests;
