//! `AdbcDatabase*` entry points.

use std::sync::OnceLock;

use adbc_core::Driver;
use adbc_core::error::{AdbcStatusCode, Result};
use adbc_core::options::OptionDatabase;
use adbc_ffi::{FFI_AdbcDatabase, FFI_AdbcError};

use super::guard::entry;
use super::handle::{Handle, State, acquire};
use crate::driver::{BigQueryDatabase, BigQueryDriver, database_option_kind};
use crate::error::option_set_refusal;

// SAFETY: `FFI_AdbcDatabase` is repr(C) with `private_data` first.
unsafe impl Handle for FFI_AdbcDatabase {
    type Object = BigQueryDatabase;
    const KIND: &'static str = "database";

    fn check_pending_key(key: &OptionDatabase) -> Result<()> {
        match database_option_kind(key) {
            Some(_) => Ok(()),
            None => Err(option_set_refusal(Self::KIND, key.as_ref())),
        }
    }
}

/// One driver, and so one Tokio runtime, shared by every database in the process, except that
/// each database a `fork` child opens starts a runtime of its own, the inherited one having no
/// workers. Runtime build failure is reported as `ADBC_STATUS_INTERNAL`.
///
/// The runtime lives for the process, so the shared object must not be unloaded; see
/// [`super::AdbcDriverBigqueryInit`]. `AdbcDriver.release` cannot tear it down, since nothing
/// tracks the handles and exported streams still using it.
fn shared_driver() -> Result<&'static BigQueryDriver> {
    static DRIVER: OnceLock<BigQueryDriver> = OnceLock::new();

    if let Some(driver) = DRIVER.get() {
        return Ok(driver);
    }
    // `get_or_init` cannot report failure, so build first; a lost race drops an idle runtime.
    let driver = BigQueryDriver::try_new()?;
    Ok(DRIVER.get_or_init(|| driver))
}

/// # Safety
/// The [shared FFI safety contracts](super) apply.
pub(super) unsafe extern "C" fn database_init(
    database: *mut FFI_AdbcDatabase,
    error: *mut FFI_AdbcError,
) -> AdbcStatusCode {
    // SAFETY: The caller upholds the shared contracts for every argument.
    unsafe {
        entry(error, &mut || {
            let exported = acquire(database)?;
            let mut state = exported.lock()?;
            let options = state.pending()?.clone();
            // `new_database_with_opts` takes `&mut self`, hence the clone of the shared driver.
            *state = State::Ready(shared_driver()?.clone().new_database_with_opts(options)?);
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests;
