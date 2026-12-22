//! The driver object behind a handle's `private_data`, and how calls reach it.
//!
//! The field owns one reference to an [`Exported`], and each call takes another through
//! [`acquire`], so `Release` may race any call on the handle: the call either finds the field null
//! and reports `INVALID_STATE`, or keeps the object alive until it returns. Hosts need this because
//! ADBC lets `Cancel` and the option getters run during any other call, and Python's
//! `adbc_driver_manager` does not order `cancel()` with `close()`.
//!
//! Calls on one object serialize on its state lock, and a panic under the lock poisons that object
//! only. Cancellation and statement progress are read without the lock, so they work during an
//! execution and after a panic.

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};

use adbc_core::error::{Error, Result, Status};
use adbc_core::options::OptionValue;
use adbc_core::{CancelHandle, Optionable};

use super::guard::missing_argument;
use crate::error::{invalid_state, not_found, option_set_refusal};
use crate::options::Scope;
use crate::query::ExecutionProgress;
use crate::runtime::INHERITED_ACROSS_FORK;

/// An ABI struct through which the host reaches a driver object.
///
/// # Safety
/// `Self` must be `repr(C)` with `private_data` as its first field.
pub(super) unsafe trait Handle: Sized {
    type Object: Optionable<Option: for<'a> From<&'a str> + Clone + PartialEq + Send> + Send;

    /// The options the object takes, and its name in diagnostics.
    const SCOPE: &'static Scope;
}

pub(super) type OptionKey<H> = <<H as Handle>::Object as Optionable>::Option;

/// A driver object before or after `Init`. Statements have no `Init` and are always ready.
pub(super) enum State<H: Handle> {
    /// The options set so far, in order. Their values are checked by `Init`, which keeps them when
    /// it fails so that the caller can correct one and retry.
    Pending(Vec<(OptionKey<H>, OptionValue)>),
    Ready(H::Object),
}

impl<H: Handle> State<H> {
    /// The initialized object.
    pub(super) fn ready(&mut self) -> Result<&mut H::Object> {
        match self {
            Self::Ready(object) => Ok(object),
            Self::Pending(_) => Err(uninitialized(H::SCOPE.name)),
        }
    }

    /// The options `Init` applies.
    pub(super) fn pending(&mut self) -> Result<&mut Vec<(OptionKey<H>, OptionValue)>> {
        match self {
            Self::Pending(options) => Ok(options),
            Self::Ready(_) => Err(invalid_state(format!(
                "{} is already initialized; call Init only once, since options set after it take \
                 effect immediately",
                H::SCOPE.name
            ))),
        }
    }

    pub(super) fn set_option(&mut self, key: OptionKey<H>, value: OptionValue) -> Result<()> {
        match self {
            Self::Ready(object) => object.set_option(key, value),
            Self::Pending(options) => {
                // adbc.h has `SetOption`, not `Init`, report an unrecognized key.
                if H::SCOPE.option_kind(key.as_ref()).is_none() {
                    return Err(option_set_refusal(H::SCOPE, key.as_ref()));
                }
                options.retain(|(existing, _)| *existing != key);
                options.push((key, value));
                Ok(())
            }
        }
    }

    /// The object to read an option from. Before `Init` no option has a value, which adbc.h's
    /// getters report as `NOT_FOUND`.
    pub(super) fn options(&mut self) -> Result<&mut H::Object> {
        match self {
            Self::Ready(object) => Ok(object),
            Self::Pending(_) => Err(not_found(format!(
                "BigQuery {kind} options cannot be read before the {kind} is initialized",
                kind = H::SCOPE.name
            ))),
        }
    }
}

/// What `private_data` points to.
pub(super) struct Exported<H: Handle> {
    /// The process that created the object. A `fork` child inherits it without the runtime's
    /// threads, and with any lock one of them held, so [`acquire`] refuses it before locking and
    /// [`release`] leaks it.
    process: u32,
    /// Set by `ConnectionInit` or `StatementNew`.
    pub(super) cancel: OnceLock<Box<dyn CancelHandle>>,
    /// Set for statements.
    pub(super) progress: Option<Arc<ExecutionProgress>>,
    state: Mutex<State<H>>,
}

// Raw FFI pointers bypass auto-trait checks at call sites, so assert `Send + Sync` here.
fn _exported_is_shareable<H: Handle>(exported: &Exported<H>) -> &(dyn Send + Sync) {
    exported
}

impl<H: Handle> Exported<H> {
    pub(super) fn new(state: State<H>) -> Self {
        Self {
            process: std::process::id(),
            cancel: OnceLock::new(),
            progress: None,
            state: Mutex::new(state),
        }
    }

    /// Wait for this call's turn on the object.
    pub(super) fn lock(&self) -> Result<MutexGuard<'_, State<H>>> {
        self.state.lock().map_err(|_| poisoned(H::SCOPE.name))
    }

    /// Cancel whatever runs on the object.
    pub(super) fn cancel(&self) -> Result<()> {
        self.cancel
            .get()
            .ok_or_else(|| uninitialized(H::SCOPE.name))?
            .try_cancel()
    }
}

// The generic code above and below is instantiated per handle type; its messages are not.

#[cold]
fn uninitialized(kind: &str) -> Error {
    invalid_state(format!(
        "{kind} is uninitialized or already released; create it with its New function, call its \
         Init if it has one, and do not use it after Release"
    ))
}

#[cold]
fn poisoned(kind: &str) -> Error {
    Error::with_message_and_status(
        format!(
            "{kind} is unusable after an earlier panic in the driver; release it, create a new one, \
             and report the panic"
        ),
        Status::Internal,
    )
}

/// Orders every access to a `private_data` field, so that `Release` cannot free the object between
/// another call loading the pointer and counting its reference.
static SLOTS: SlotLock = SlotLock(AtomicU32::new(0));

/// A spin lock that a `fork` child can take from a parent thread it did not inherit: the word holds
/// the ID of the process whose thread has the lock, or 0.
///
/// Holders only move a pointer and increment a reference count. The child sees such an abandoned
/// section either done or not, and both leave a handle that it refuses to use and leaks on release.
struct SlotLock(AtomicU32);

impl SlotLock {
    /// Run `f`, which must not panic, as the only holder in `process`, the current process.
    fn with<R>(&self, process: u32, f: impl FnOnce() -> R) -> R {
        let mut attempts = 0_u32;
        loop {
            let holder = self.0.load(Ordering::Relaxed);
            if holder != process
                && self
                    .0
                    .compare_exchange_weak(holder, process, Ordering::Acquire, Ordering::Relaxed)
                    .is_ok()
            {
                break;
            }
            // A holder leaves within a few instructions unless it is descheduled.
            if attempts < 64 {
                attempts += 1;
                std::hint::spin_loop();
            } else {
                std::thread::yield_now();
            }
        }
        let result = f();
        self.0.store(0, Ordering::Release);
        result
    }
}

/// Put `exported` behind an empty handle.
///
/// # Safety
/// The [shared FFI safety contracts](super) apply.
pub(super) unsafe fn install<H: Handle>(handle: *mut H, exported: Exported<H>) -> Result<()> {
    if handle.is_null() {
        return Err(missing_argument(H::SCOPE.name));
    }
    let slot = handle.cast::<*const Exported<H>>();
    let object = Arc::into_raw(Arc::new(exported));
    let installed = SLOTS.with(std::process::id(), || {
        // SAFETY: `Handle` puts a live, aligned pointer field at this address, and SLOTS excludes
        // the driver's other accesses to it.
        unsafe {
            let empty = slot.read().is_null();
            if empty {
                slot.write(object);
            }
            empty
        }
    });
    if installed {
        return Ok(());
    }
    // SAFETY: The handle did not take this reference.
    drop(unsafe { Arc::from_raw(object) });
    Err(invalid_state(format!(
        "{} already holds a driver object; release it first, or pass a zero-initialized struct",
        H::SCOPE.name
    )))
}

/// Take a reference to the object behind `handle`, which a concurrent `Release` cannot free.
///
/// # Safety
/// The [shared FFI safety contracts](super) apply.
pub(super) unsafe fn acquire<H: Handle>(handle: *mut H) -> Result<Arc<Exported<H>>> {
    if handle.is_null() {
        return Err(missing_argument(H::SCOPE.name));
    }
    let slot = handle.cast::<*const Exported<H>>();
    let process = std::process::id();
    let object = SLOTS.with(process, || {
        // SAFETY: As in `install`. A non-null field owns a reference, which `release` takes only
        // under SLOTS, so the object is alive to be counted.
        unsafe {
            let object = slot.read();
            if !object.is_null() {
                Arc::increment_strong_count(object);
            }
            object
        }
    });
    if object.is_null() {
        return Err(uninitialized(H::SCOPE.name));
    }
    // SAFETY: This is the reference counted above.
    let exported = unsafe { Arc::from_raw(object) };
    if exported.process != process {
        return Err(invalid_state(INHERITED_ACROSS_FORK));
    }
    Ok(exported)
}

/// Empty `handle` and drop its reference. The last call still using the object frees it.
///
/// # Safety
/// The [shared FFI safety contracts](super) apply.
pub(super) unsafe fn release<H: Handle>(handle: *mut H) -> Result<()> {
    if handle.is_null() {
        return Err(missing_argument(H::SCOPE.name));
    }
    let slot = handle.cast::<*const Exported<H>>();
    let process = std::process::id();
    // SAFETY: As in `install`.
    let object = SLOTS.with(process, || unsafe { slot.replace(std::ptr::null()) });
    if object.is_null() {
        return Err(uninitialized(H::SCOPE.name));
    }
    // SAFETY: A non-null field owned this reference, which emptying it transferred here.
    unsafe {
        // The object's destructors can wait for a thread that a `fork` child does not have.
        if (*object).process == process {
            drop(Arc::from_raw(object));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
