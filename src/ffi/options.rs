//! The lifecycle and option entry points that every object shares, generic over its [`Handle`].
//!
//! The vtable instantiates them from each slot's signature, so a slot cannot hold another object's
//! entry point or one for another value type.

use std::ffi::c_char;

use adbc_core::Optionable;
use adbc_core::constants::{ADBC_STATEMENT_OPTION_MAX_PROGRESS, ADBC_STATEMENT_OPTION_PROGRESS};
use adbc_core::error::Result;
use adbc_core::options::OptionValue;

use super::guard::{byte_slice, entry_points, required_str, write_bytes, write_out, write_string};
use super::handle::{Exported, Handle, State, acquire, install, release};

/// # Safety
/// The [shared FFI safety contracts](super) apply.
unsafe fn set<H: Handle>(handle: *mut H, key: *const c_char, value: OptionValue) -> Result<()> {
    // SAFETY: The caller upholds the shared contracts for every argument.
    unsafe {
        let key = required_str(key, "key")?;
        acquire(handle)?.lock()?.set_option(key.into(), value)
    }
}

entry_points! {
    /// `AdbcDatabaseNew` and `AdbcConnectionNew`.
    pub(super) unsafe fn new_handle<H>(handle: *mut H) {
        install(handle, Exported::new(State::Pending(Vec::new())))
    }

    /// `Adbc*Release`.
    pub(super) unsafe fn release_handle<H>(handle: *mut H) {
        release(handle)
    }

    /// `AdbcConnectionCancel` and `AdbcStatementCancel`.
    pub(super) unsafe fn cancel_handle<H>(handle: *mut H) {
        acquire(handle)?.cancel()
    }

    /// `Adbc*SetOption`.
    pub(super) unsafe fn set_option<H>(handle: *mut H, key: *const c_char, value: *const c_char) {
        set(handle, key, required_str(value, "value")?.into())
    }

    /// `Adbc*SetOptionBytes`.
    pub(super) unsafe fn set_option_bytes<H>(handle: *mut H, key: *const c_char, value: *const u8, length: usize) {
        set(handle, key, byte_slice(value, length, "value")?.into())
    }

    /// `Adbc*SetOptionInt`.
    pub(super) unsafe fn set_option_int<H>(handle: *mut H, key: *const c_char, value: i64) {
        set(handle, key, value.into())
    }

    /// `Adbc*SetOptionDouble`.
    pub(super) unsafe fn set_option_double<H>(handle: *mut H, key: *const c_char, value: f64) {
        set(handle, key, value.into())
    }

    /// `Adbc*GetOption`.
    pub(super) unsafe fn get_option<H>(
        handle: *mut H,
        key: *const c_char,
        value: *mut c_char,
        length: *mut usize,
    ) {
        let key = required_str(key, "key")?;
        let found = acquire(handle)?.lock()?.options()?.get_option_string(key.into())?;
        write_string(found, value, length)
    }

    /// `Adbc*GetOptionBytes`.
    pub(super) unsafe fn get_option_bytes<H>(
        handle: *mut H,
        key: *const c_char,
        value: *mut u8,
        length: *mut usize,
    ) {
        let key = required_str(key, "key")?;
        let found = acquire(handle)?.lock()?.options()?.get_option_bytes(key.into())?;
        write_bytes(&found, value, length)
    }

    /// `Adbc*GetOptionInt`.
    pub(super) unsafe fn get_option_int<H>(handle: *mut H, key: *const c_char, value: *mut i64) {
        write_out(value, "value", || {
            let key = required_str(key, "key")?;
            acquire(handle)?.lock()?.options()?.get_option_int(key.into())
        })
    }

    /// `Adbc*GetOptionDouble`. Hosts poll a statement's progress from another thread during an
    /// execution, so it is read without waiting for the call that holds the statement.
    pub(super) unsafe fn get_option_double<H>(handle: *mut H, key: *const c_char, value: *mut f64) {
        write_out(value, "value", || {
            let key = required_str(key, "key")?;
            let exported = acquire(handle)?;
            match (&exported.progress, key) {
                (Some(progress), ADBC_STATEMENT_OPTION_PROGRESS) => Ok(progress.current()),
                (Some(progress), ADBC_STATEMENT_OPTION_MAX_PROGRESS) => Ok(progress.maximum()),
                _ => exported.lock()?.options()?.get_option_double(key.into()),
            }
        })
    }
}
