//! What every entry point does around its driver call: contain panics, report errors, and convert
//! C arguments and outputs.

use std::any::Any;
use std::ffi::{CStr, CString, c_char};
use std::panic::AssertUnwindSafe;

use adbc_core::constants::ADBC_STATUS_OK;
use adbc_core::error::{AdbcStatusCode, Error, Result};
use adbc_ffi::FFI_AdbcError;

use super::error::export_error;
use crate::error::{driver_defect, invalid_argument};

/// Defines C entry points. Each runs its block, which is in an unsafe context, through [`entry`],
/// and has a last parameter that is not listed: the `AdbcError` to report to.
macro_rules! entry_points {
    ($(
        $(#[$attribute:meta])*
        $visibility:vis unsafe fn $name:ident $(<$handle:ident>)? ($($argument:ident: $type:ty),* $(,)?) $call:block
    )*) => {$(
        $(#[$attribute])*
        ///
        /// # Safety
        /// The [shared FFI safety contracts](crate::ffi) apply.
        $visibility unsafe extern "C" fn $name $(<$handle: $crate::ffi::handle::Handle>)? (
            $($argument: $type,)*
            error: *mut adbc_ffi::FFI_AdbcError,
        ) -> adbc_core::error::AdbcStatusCode {
            // SAFETY: The caller upholds the shared contracts for every argument.
            unsafe { $crate::ffi::guard::entry(error, &mut || $call) }
        }
    )*};
}

pub(super) use entry_points;

/// Run `call` with its panics contained, and report its error through `error`.
///
/// `call` is a borrowed trait object so that all entry points share this code.
///
/// # Safety
/// `error` must satisfy [`export_error`]'s contract.
pub(super) unsafe fn entry(error: *mut FFI_AdbcError, call: &mut dyn FnMut() -> Result<()>) -> AdbcStatusCode {
    let Err(failure) = catch(call) else {
        return ADBC_STATUS_OK;
    };
    let status = failure.status.into();
    // SAFETY: The caller upholds export_error's contract.
    unsafe { export_error(error, failure) };
    status
}

/// Run `f`, converting a panic into an `Internal` error rather than letting it cross the ABI.
pub(super) fn catch<T>(f: impl FnOnce() -> Result<T>) -> Result<T> {
    std::panic::catch_unwind(AssertUnwindSafe(f)).unwrap_or_else(|cause| Err(caught_panic(cause.as_ref())))
}

#[cold]
fn caught_panic(cause: &(dyn Any + Send)) -> Error {
    driver_defect(format_args!(
        "uncaught panic in the BigQuery driver: {}",
        panic_message(cause)
    ))
}

pub(super) fn panic_message(cause: &(dyn Any + Send)) -> &str {
    cause
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| cause.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("unknown panic payload")
}

/// Replace interior NULs with `?` so a vendor diagnostic survives C string conversion.
pub(super) fn sanitized_cstring(text: &str) -> CString {
    CString::new(text.replace('\0', "?")).unwrap_or_default()
}

/// Borrow a required C string argument.
///
/// # Safety
/// `ptr` must be null or point to a NUL-terminated string. Its bytes through the terminator must
/// be readable within one allocation, span at most `isize::MAX` bytes, and stay unmodified for `'a`.
pub(super) unsafe fn required_str<'a>(ptr: *const c_char, name: &str) -> Result<&'a str> {
    if ptr.is_null() {
        return Err(missing_argument(name));
    }
    // SAFETY: null was rejected; the caller guarantees a readable NUL-terminated string for 'a.
    unsafe { CStr::from_ptr(ptr) }
        .to_str()
        .map_err(|error| invalid_argument(format!("{name} must be valid UTF-8: {error}")))
}

/// Borrow an optional C string argument, where null means "not specified".
///
/// # Safety
/// `ptr` must satisfy [`required_str`]'s allocation and borrowing contract for `'a`.
pub(super) unsafe fn optional_str<'a>(ptr: *const c_char, name: &str) -> Result<Option<&'a str>> {
    if ptr.is_null() {
        return Ok(None);
    }
    // SAFETY: the caller supplies the same string allocation and lifetime required by required_str.
    unsafe { required_str(ptr, name) }.map(Some)
}

/// Borrow a NULL-terminated array of C strings, as `AdbcConnectionGetObjects` takes for
/// `table_types`.
///
/// # Safety
/// `ptr` must be null or point to an aligned, NULL-terminated pointer array in one allocation,
/// readable and unmodified for this call. Each non-null entry must satisfy [`required_str`]'s
/// allocation and borrowing contract for `'a`.
pub(super) unsafe fn optional_str_list<'a>(ptr: *const *const c_char, name: &str) -> Result<Option<Vec<&'a str>>> {
    if ptr.is_null() {
        return Ok(None);
    }
    let mut items = Vec::new();
    for index in 0.. {
        // SAFETY: the caller supplies a readable pointer array through its null terminator, which
        // no earlier index reached.
        let entry = unsafe { ptr.add(index).read() };
        if entry.is_null() {
            break;
        }
        // SAFETY: each non-null entry is a NUL-terminated string that outlives 'a.
        items.push(unsafe { required_str(entry, name) }?);
    }
    Ok(Some(items))
}

/// Borrow a pointer/length byte argument, treating a null pointer as empty only when the length
/// agrees.
///
/// # Safety
/// `ptr` must be null or point to `len` initialized bytes in one allocation that outlive `'a`.
/// The size must not exceed `isize::MAX`, and the bytes must not be mutated during the borrow.
pub(super) unsafe fn byte_slice<'a>(ptr: *const u8, len: usize, name: &str) -> Result<&'a [u8]> {
    if ptr.is_null() {
        if len == 0 {
            return Ok(&[]);
        }
        return Err(invalid_argument(format!(
            "{name} must not be null for a length of {len}"
        )));
    }
    // SAFETY: null was handled above; the caller guarantees the readable allocation and lifetime.
    Ok(unsafe { std::slice::from_raw_parts(ptr, len) })
}

/// Return a string from `GetOption`: [`write_bytes`] with the NUL terminator included.
///
/// # Safety
/// As for [`write_bytes`].
pub(super) unsafe fn write_string(value: String, dst: *mut c_char, length: *mut usize) -> Result<()> {
    let value = CString::new(value).map_err(|_| {
        driver_defect(format_args!(
            "an option value contains a NUL, which a C string cannot return"
        ))
    })?;
    // SAFETY: The caller upholds write_bytes's contract; c_char and u8 have one layout.
    unsafe { write_bytes(value.as_bytes_with_nul(), dst.cast(), length) }
}

/// Return bytes from `GetOption`. `length` holds the buffer's size and receives the value's. The
/// value is written only if it fits, so a null buffer of length 0 asks for the size.
///
/// # Safety
/// `length` must be null or an exclusively accessible, initialized `usize`. `dst` must be null
/// or point to at least `*length` writable bytes disjoint from `value` and `length`.
pub(super) unsafe fn write_bytes(value: &[u8], dst: *mut u8, length: *mut usize) -> Result<()> {
    if length.is_null() {
        return Err(missing_argument("length"));
    }
    // SAFETY: Null was rejected, and the caller supplies an initialized usize.
    let available = unsafe { length.read() };
    if dst.is_null() && available > 0 {
        return Err(invalid_argument(format!(
            "value must not be null for a buffer length of {available}; pass a length of 0 to ask \
             only for the size required"
        )));
    }
    // SAFETY: The caller supplies `available` writable bytes behind a non-null dst, disjoint from
    // value, and exclusive access to length.
    unsafe {
        if !dst.is_null() && value.len() <= available {
            std::ptr::copy_nonoverlapping(value.as_ptr(), dst, value.len());
        }
        length.write(value.len());
    }
    Ok(())
}

/// The error for a required pointer argument that is null.
#[cold]
pub(super) fn missing_argument(name: &str) -> Error {
    invalid_argument(format!("{name} must not be null"))
}

/// Write what `produce` returns to `dst`. A null `dst` is refused first, so that no query is billed
/// for a result that the caller cannot collect.
///
/// # Safety
/// `dst` must be null or point to writable storage for a `T`, which need not be aligned.
pub(super) unsafe fn write_out<T>(dst: *mut T, name: &str, produce: impl FnOnce() -> Result<T>) -> Result<()> {
    if dst.is_null() {
        return Err(missing_argument(name));
    }
    let value = produce()?;
    // SAFETY: Null was rejected, and the caller guarantees writable storage for T.
    unsafe { dst.write_unaligned(value) };
    Ok(())
}

#[cfg(test)]
mod tests;
