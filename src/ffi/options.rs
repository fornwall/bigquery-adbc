//! The lifecycle and option entry points that every object shares, generic over its [`Handle`].
//!
//! The vtable instantiates them from each slot's signature, so a slot cannot hold another object's
//! entry point or one for another value type.

use std::ffi::c_char;

use adbc_core::Optionable;
use adbc_core::constants::{ADBC_STATEMENT_OPTION_MAX_PROGRESS, ADBC_STATEMENT_OPTION_PROGRESS};
use adbc_core::error::{AdbcStatusCode, Result};
use adbc_core::options::OptionValue;
use adbc_ffi::FFI_AdbcError;

use super::guard::{byte_slice, entry, required_str, write_bytes, write_out, write_string};
use super::handle::{Exported, Handle, State, acquire, install, release};

/// `AdbcDatabaseNew` and `AdbcConnectionNew`.
///
/// # Safety
/// The [shared FFI safety contracts](super) apply.
pub(super) unsafe extern "C" fn new_handle<H: Handle>(handle: *mut H, error: *mut FFI_AdbcError) -> AdbcStatusCode {
    // SAFETY: The caller upholds the shared contracts for every argument.
    unsafe {
        entry(error, &mut || {
            install(handle, Exported::new(State::Pending(Vec::new())))
        })
    }
}

/// `Adbc*Release`.
///
/// # Safety
/// The [shared FFI safety contracts](super) apply.
pub(super) unsafe extern "C" fn release_handle<H: Handle>(handle: *mut H, error: *mut FFI_AdbcError) -> AdbcStatusCode {
    // SAFETY: The caller upholds the shared contracts for every argument.
    unsafe { entry(error, &mut || release(handle)) }
}

/// `AdbcConnectionCancel` and `AdbcStatementCancel`.
///
/// # Safety
/// The [shared FFI safety contracts](super) apply.
pub(super) unsafe extern "C" fn cancel_handle<H: Handle>(handle: *mut H, error: *mut FFI_AdbcError) -> AdbcStatusCode {
    // SAFETY: The caller upholds the shared contracts for every argument.
    unsafe { entry(error, &mut || acquire(handle)?.cancel()) }
}

/// # Safety
/// The [shared FFI safety contracts](super) apply.
unsafe fn set<H: Handle>(handle: *mut H, key: *const c_char, value: OptionValue) -> Result<()> {
    // SAFETY: The caller upholds the shared contracts for every argument.
    unsafe {
        let key = required_str(key, "key")?;
        acquire(handle)?.lock()?.set_option(key.into(), value)
    }
}

/// `Adbc*SetOption`.
///
/// # Safety
/// The [shared FFI safety contracts](super) apply.
pub(super) unsafe extern "C" fn set_option<H: Handle>(
    handle: *mut H,
    key: *const c_char,
    value: *const c_char,
    error: *mut FFI_AdbcError,
) -> AdbcStatusCode {
    // SAFETY: The caller upholds the shared contracts for every argument.
    unsafe { entry(error, &mut || set(handle, key, required_str(value, "value")?.into())) }
}

/// `Adbc*SetOptionBytes`.
///
/// # Safety
/// The [shared FFI safety contracts](super) apply.
pub(super) unsafe extern "C" fn set_option_bytes<H: Handle>(
    handle: *mut H,
    key: *const c_char,
    value: *const u8,
    length: usize,
    error: *mut FFI_AdbcError,
) -> AdbcStatusCode {
    // SAFETY: The caller upholds the shared contracts for every argument.
    unsafe {
        entry(error, &mut || {
            set(handle, key, byte_slice(value, length, "value")?.into())
        })
    }
}

/// `Adbc*SetOptionInt`.
///
/// # Safety
/// The [shared FFI safety contracts](super) apply.
pub(super) unsafe extern "C" fn set_option_int<H: Handle>(
    handle: *mut H,
    key: *const c_char,
    value: i64,
    error: *mut FFI_AdbcError,
) -> AdbcStatusCode {
    // SAFETY: The caller upholds the shared contracts for every argument.
    unsafe { entry(error, &mut || set(handle, key, value.into())) }
}

/// `Adbc*SetOptionDouble`.
///
/// # Safety
/// The [shared FFI safety contracts](super) apply.
pub(super) unsafe extern "C" fn set_option_double<H: Handle>(
    handle: *mut H,
    key: *const c_char,
    value: f64,
    error: *mut FFI_AdbcError,
) -> AdbcStatusCode {
    // SAFETY: The caller upholds the shared contracts for every argument.
    unsafe { entry(error, &mut || set(handle, key, value.into())) }
}

/// `Adbc*GetOption`.
///
/// # Safety
/// The [shared FFI safety contracts](super) apply.
pub(super) unsafe extern "C" fn get_option<H: Handle>(
    handle: *mut H,
    key: *const c_char,
    value: *mut c_char,
    length: *mut usize,
    error: *mut FFI_AdbcError,
) -> AdbcStatusCode {
    // SAFETY: The caller upholds the shared contracts for every argument.
    unsafe {
        entry(error, &mut || {
            let key = required_str(key, "key")?;
            let found = acquire(handle)?.lock()?.options()?.get_option_string(key.into())?;
            write_string(&found, value, length)
        })
    }
}

/// `Adbc*GetOptionBytes`.
///
/// # Safety
/// The [shared FFI safety contracts](super) apply.
pub(super) unsafe extern "C" fn get_option_bytes<H: Handle>(
    handle: *mut H,
    key: *const c_char,
    value: *mut u8,
    length: *mut usize,
    error: *mut FFI_AdbcError,
) -> AdbcStatusCode {
    // SAFETY: The caller upholds the shared contracts for every argument.
    unsafe {
        entry(error, &mut || {
            let key = required_str(key, "key")?;
            let found = acquire(handle)?.lock()?.options()?.get_option_bytes(key.into())?;
            write_bytes(&found, value, length)
        })
    }
}

/// `Adbc*GetOptionInt`.
///
/// # Safety
/// The [shared FFI safety contracts](super) apply.
pub(super) unsafe extern "C" fn get_option_int<H: Handle>(
    handle: *mut H,
    key: *const c_char,
    value: *mut i64,
    error: *mut FFI_AdbcError,
) -> AdbcStatusCode {
    // SAFETY: The caller upholds the shared contracts for every argument.
    unsafe {
        entry(error, &mut || {
            let key = required_str(key, "key")?;
            let found = acquire(handle)?.lock()?.options()?.get_option_int(key.into())?;
            write_out(value, found, "value")
        })
    }
}

/// `Adbc*GetOptionDouble`. Hosts poll a statement's progress from another thread during an
/// execution, so it is read without waiting for the call that holds the statement.
///
/// # Safety
/// The [shared FFI safety contracts](super) apply.
pub(super) unsafe extern "C" fn get_option_double<H: Handle>(
    handle: *mut H,
    key: *const c_char,
    value: *mut f64,
    error: *mut FFI_AdbcError,
) -> AdbcStatusCode {
    // SAFETY: The caller upholds the shared contracts for every argument.
    unsafe {
        entry(error, &mut || {
            let key = required_str(key, "key")?;
            let exported = acquire(handle)?;
            let found = match (&exported.progress, key) {
                (Some(progress), ADBC_STATEMENT_OPTION_PROGRESS) => progress.current(),
                (Some(progress), ADBC_STATEMENT_OPTION_MAX_PROGRESS) => progress.maximum(),
                _ => exported.lock()?.options()?.get_option_double(key.into())?,
            };
            write_out(value, found, "value")
        })
    }
}
