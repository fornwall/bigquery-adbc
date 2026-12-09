//! Writing a driver [`Error`] back through a caller-owned `AdbcError`.
//!
//! The caller allocates the struct, so its size depends on the caller's ADBC revision. A 1.1.0
//! caller presets [`ADBC_ERROR_VENDOR_CODE_PRIVATE_DATA`] in `vendor_code`; any other value means
//! the 1.0.0 layout, which ends before `private_data`. Fields are therefore reached one at a time
//! through the raw pointer, never through a reference to the whole struct.

use std::ffi::{CString, c_int};

use adbc_core::constants::ADBC_ERROR_VENDOR_CODE_PRIVATE_DATA;
use adbc_core::error::Error;
use adbc_ffi::{FFI_AdbcError, FFI_AdbcErrorDetail};

use super::guard::sanitized_cstring;

/// What `private_data` points to in a populated 1.1.0 error: the pairs [`error_get_detail`] lends
/// out.
type ErrorDetails = Vec<(CString, Vec<u8>)>;

/// Whether the caller allocated the 1.1.0 fields.
///
/// # Safety
/// `error` must point to an initialized `AdbcError` of either revision.
unsafe fn has_private_data(error: *const FFI_AdbcError) -> bool {
    // SAFETY: Both revisions contain vendor_code.
    unsafe { (*error).vendor_code == ADBC_ERROR_VENDOR_CODE_PRIVATE_DATA }
}

/// The release callback of every error this driver exports. Callers test `release` to see whether
/// an error still needs releasing, so it is cleared.
///
/// # Safety
/// `error` must be null or point to an error [`export_error`] populated, possibly released since,
/// to which the caller grants exclusive access.
// Guard-exempt: freeing strings and byte vectors cannot panic; the rest is pointer writes.
unsafe extern "C" fn release_error(error: *mut FFI_AdbcError) {
    if error.is_null() {
        return;
    }
    // SAFETY: export_error stored CString::into_raw and, in a 1.1.0 struct, Box::into_raw in these
    // fields; replacing them with null ensures that each is freed once.
    unsafe {
        let message = (&raw mut (*error).message).replace(std::ptr::null_mut());
        if !message.is_null() {
            drop(CString::from_raw(message));
        }
        if has_private_data(error) {
            let details = (&raw mut (*error).private_data).replace(std::ptr::null_mut());
            if !details.is_null() {
                drop(Box::from_raw(details.cast::<ErrorDetails>()));
            }
        }
        (*error).sqlstate = [0; 5];
        (*error).release = None;
    }
}

/// Write `error` into the caller's out parameter, at the revision it allocated.
///
/// # Safety
/// `out` must be null or point to an exclusively accessible `AdbcError`, empty or populated, whose
/// size matches the revision its `vendor_code` advertises. A release callback in it must own its
/// payload.
pub(super) unsafe fn export_error(out: *mut FFI_AdbcError, error: Error) {
    if out.is_null() {
        return;
    }
    // SAFETY: The caller supplies an initialized struct, whose 1.1.0 fields are only accessed when
    // its sentinel says they exist.
    unsafe {
        // Another driver's release callback may zero the whole struct, so save what must survive
        // it: the sentinel, and the vtable the driver manager routes AdbcErrorGetDetail by.
        let extended = has_private_data(out);
        let private_driver = if extended {
            (*out).private_driver
        } else {
            std::ptr::null()
        };
        if let Some(release) = (*out).release {
            release(out);
        }

        (*out).message = sanitized_cstring(&error.message).into_raw();
        (*out).sqlstate = error.sqlstate;
        (*out).release = Some(release_error);
        if extended {
            // ADBC requires non-null private_data in a populated error, even without details.
            let details: ErrorDetails = error
                .details
                .unwrap_or_default()
                .into_iter()
                .map(|(key, value)| (sanitized_cstring(&key), value))
                .collect();
            // The sentinel takes the vendor code's place; HTTP and RPC codes are error details.
            (*out).vendor_code = ADBC_ERROR_VENDOR_CODE_PRIVATE_DATA;
            (*out).private_data = Box::into_raw(Box::new(details)).cast();
            (*out).private_driver = private_driver;
        } else if error.vendor_code == ADBC_ERROR_VENDOR_CODE_PRIVATE_DATA {
            // Stored as a vendor code, the sentinel would make the next export write past the struct.
            (*out).vendor_code = 0;
        } else {
            (*out).vendor_code = error.vendor_code;
        }
    }
}

/// Borrow the details behind `error`, if it has any.
///
/// # Safety
/// `error` must be null or point to an error that is empty or that this driver populated, and that
/// is not released or modified during `'a`.
unsafe fn details<'a>(error: *const FFI_AdbcError) -> &'a [(CString, Vec<u8>)] {
    // SAFETY: Null is excluded first.
    if error.is_null() || !unsafe { has_private_data(error) } {
        return &[];
    }
    // SAFETY: The sentinel guarantees that private_data exists. It is null or the box export_error
    // stored, which the caller keeps alive for 'a.
    unsafe { (*error).private_data.cast::<ErrorDetails>().as_ref() }.map_or(&[], Vec::as_slice)
}

/// # Safety
/// `error` must satisfy [`details`]'s contract for this call.
// Guard-exempt: reads of driver-owned allocations, none of which can panic.
pub(super) unsafe extern "C" fn error_get_detail_count(error: *const FFI_AdbcError) -> c_int {
    // SAFETY: The caller upholds the contract of `details`.
    c_int::try_from(unsafe { details(error) }.len()).unwrap_or(c_int::MAX)
}

/// # Safety
/// `error` must satisfy [`details`]'s contract for as long as the caller uses the returned pointers.
// Guard-exempt: as `error_get_detail_count`.
pub(super) unsafe extern "C" fn error_get_detail(error: *const FFI_AdbcError, index: c_int) -> FFI_AdbcErrorDetail {
    // SAFETY: The caller upholds the contract of `details`.
    let details = unsafe { details(error) };
    let detail = usize::try_from(index).ok().and_then(|index| details.get(index));
    detail.map_or_else(FFI_AdbcErrorDetail::default, |(key, value)| FFI_AdbcErrorDetail {
        key: key.as_ptr(),
        value: value.as_ptr(),
        value_length: value.len(),
    })
}

#[cfg(test)]
mod tests;
