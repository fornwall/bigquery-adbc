//! Helpers shared by the test modules across this export layer.

use std::ffi::{CStr, CString, c_char, c_void};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use adbc_core::CancelHandle;
use adbc_core::constants::ADBC_STATUS_OK;
use adbc_core::error::{AdbcStatusCode, Result};
use adbc_ffi::{FFI_AdbcDatabase, FFI_AdbcError};
use arrow_array::ffi::FFI_ArrowSchema;
use arrow_array::ffi_stream::FFI_ArrowArrayStream;

use super::database::database_init;
use super::handle::Handle;
use super::import::BoundStreamReader;
use super::options::{get_option, new_handle, release_handle, set_option};

/// The message the driver exported into an out parameter, or `None` when it set none.
pub(super) fn error_message(error: &FFI_AdbcError) -> Option<String> {
    // SAFETY: Test callers retain the unreleased driver error, which owns any message it holds.
    unsafe { c_string(error.message) }
}

/// A database or connection as `New` leaves it: allocated and not yet initialized.
pub(super) fn allocated<H: Default + Handle>() -> H {
    let mut handle = H::default();
    // SAFETY: The handle is a writable local whose ownership slot starts empty.
    let status = unsafe { new_handle(&raw mut handle, std::ptr::null_mut()) };
    assert_eq!(status, ADBC_STATUS_OK);
    handle
}

/// A database authenticating anonymously against an endpoint nothing listens on: initialized
/// without credentials or network access.
pub(super) fn initialized_database() -> FFI_AdbcDatabase {
    database_at(crate::test_support::UNREACHABLE_ENDPOINT)
}

/// An initialized database authenticating anonymously against `endpoint`, such as a mock.
pub(super) fn database_at(endpoint: &str) -> FFI_AdbcDatabase {
    let mut database = allocated();
    for (key, value) in [
        ("uri", "bigquery:///a-project"),
        ("adbc.bigquery.sql.auth_type", "anonymous"),
        ("adbc.bigquery.sql.api_endpoint", endpoint),
    ] {
        assert_eq!(set(&mut database, key, value).0, ADBC_STATUS_OK);
    }
    // SAFETY: The handle is exclusively borrowed; the error output is optional.
    let status = unsafe { database_init(&raw mut database, std::ptr::null_mut()) };
    assert_eq!(status, ADBC_STATUS_OK);
    database
}

/// Call an entry point with a fresh 1.1.0 error, returning its status and the message it exported.
pub(super) fn call(entry_point: impl FnOnce(*mut FFI_AdbcError) -> AdbcStatusCode) -> (AdbcStatusCode, Option<String>) {
    let mut error = FFI_AdbcError::default();
    let status = entry_point(&raw mut error);
    (status, error_message(&error))
}

/// Assert that a [`call`] failed with `status` and a message containing `fragment`.
#[track_caller]
pub(super) fn assert_refused(
    (actual, message): (AdbcStatusCode, Option<String>),
    status: AdbcStatusCode,
    fragment: &str,
) {
    assert_eq!(actual, status, "{message:?}");
    let message = message.expect("the refusal must say why");
    assert!(message.contains(fragment), "{message}");
}

/// `Adbc*SetOption` with a string value.
pub(super) fn set<H: Handle>(handle: &mut H, key: &str, value: &str) -> (AdbcStatusCode, Option<String>) {
    let (key, value) = (CString::new(key).unwrap(), CString::new(value).unwrap());
    call(|error| {
        // SAFETY: The handle is exclusively borrowed, and both C strings outlive the call.
        unsafe { set_option(handle, key.as_ptr(), value.as_ptr(), error) }
    })
}

/// `Adbc*GetOption`, first asking for the size as a caller does, or the failing call's status and
/// message.
pub(super) fn get<H: Handle>(
    handle: &mut H,
    key: &str,
) -> std::result::Result<String, (AdbcStatusCode, Option<String>)> {
    let key = CString::new(key).unwrap();
    let mut buffer: Vec<c_char> = Vec::new();
    let mut length = 0;
    loop {
        let (status, message) = call(|error| {
            // SAFETY: The handle is exclusively borrowed, the key outlives the call, and the
            // buffer holds `length` bytes; an empty one is null and asks only for the size.
            unsafe {
                let value = if buffer.is_empty() {
                    std::ptr::null_mut()
                } else {
                    buffer.as_mut_ptr()
                };
                get_option(handle, key.as_ptr(), value, &raw mut length, error)
            }
        });
        if status != ADBC_STATUS_OK {
            return Err((status, message));
        }
        if length <= buffer.len() {
            // SAFETY: A value that fits was written with its NUL terminator.
            return Ok(unsafe { c_string(buffer.as_ptr()) }.unwrap());
        }
        buffer.resize(length, 0);
    }
}

/// `Adbc*Release`, which must succeed.
pub(super) fn release<H: Handle>(handle: &mut H) {
    let (status, message) = call(|error| {
        // SAFETY: The handle is exclusively borrowed, so no other call on it is in flight.
        unsafe { release_handle(handle, error) }
    });
    assert_eq!(status, ADBC_STATUS_OK, "{message:?}");
}

/// Copy a C string the driver returned, or `None` for null.
///
/// # Safety
/// `ptr` must be null or point to a NUL-terminated string that stays live for the call.
pub(super) unsafe fn c_string(ptr: *const c_char) -> Option<String> {
    if ptr.is_null() {
        return None;
    }
    // SAFETY: Null was excluded; the caller guarantees a live NUL-terminated string.
    Some(unsafe { CStr::from_ptr(ptr) }.to_string_lossy().into_owned())
}

/// A cancel handle that records whether the export layer reached it.
pub(super) struct RecordingCancel(pub(super) Arc<AtomicBool>);

impl CancelHandle for RecordingCancel {
    fn try_cancel(&self) -> Result<()> {
        self.0.store(true, Ordering::SeqCst);
        Ok(())
    }
}

/// A typed null for whichever pointer parameter a call leaves unset.
///
/// `*mut T` coerces to `*const T` at a call site, so this spells both.
pub(super) fn null<T>() -> *mut T {
    std::ptr::null_mut()
}

/// Take `stream` as a bind does, and validate it into a reader.
pub(super) fn bound_reader(stream: &mut FFI_ArrowArrayStream) -> Result<BoundStreamReader> {
    let taken = std::mem::replace(stream, FFI_ArrowArrayStream::empty());
    // SAFETY: Test streams keep their producer's ownership and valid callback outputs, whose
    // declared shape the reader checks before using a batch.
    unsafe { BoundStreamReader::new(taken) }
}

/// An Arrow C stream's callback table and private data, for [`edit_stream`].
#[repr(C)]
pub(super) struct StreamParts {
    pub(super) get_schema:
        Option<unsafe extern "C" fn(*mut FFI_ArrowArrayStream, *mut FFI_ArrowSchema) -> std::ffi::c_int>,
    pub(super) get_next: Option<
        unsafe extern "C" fn(*mut FFI_ArrowArrayStream, *mut arrow_array::ffi::FFI_ArrowArray) -> std::ffi::c_int,
    >,
    pub(super) get_last_error: Option<unsafe extern "C" fn(*mut FFI_ArrowArrayStream) -> *const c_char>,
    pub(super) release: Option<unsafe extern "C" fn(*mut FFI_ArrowArrayStream)>,
    pub(super) private_data: *mut c_void,
}

const _: () = {
    assert!(size_of::<StreamParts>() == size_of::<FFI_ArrowArrayStream>());
    assert!(align_of::<StreamParts>() == align_of::<FFI_ArrowArrayStream>());
};

/// Edits a producer's C callback table to exercise validation of malformed streams.
///
/// # Safety
/// Retained callbacks must match the private data and be memory-safe for every invocation the
/// test makes. Callback outputs must retain readable backing allocations until released, even
/// when their metadata is deliberately invalid. If `edit` removes the release callback or
/// changes private data, the caller must retain and eventually release the original ownership.
pub(super) unsafe fn edit_stream(stream: &mut FFI_ArrowArrayStream, edit: impl FnOnce(&mut StreamParts)) {
    // SAFETY: Both repr(C) structs have the Arrow C stream field order and identical field types;
    // size/alignment are checked above. The mutable borrow excludes concurrent callback access. The
    // caller preserves ownership and callback memory safety despite deliberate protocol errors.
    edit(unsafe { &mut *std::ptr::from_mut(stream).cast::<StreamParts>() });
}
