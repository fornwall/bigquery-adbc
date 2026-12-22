use std::cell::UnsafeCell;
use std::sync::atomic::{AtomicBool, AtomicPtr};

use adbc_core::constants::{ADBC_STATUS_INTERNAL, ADBC_STATUS_INVALID_STATE, ADBC_STATUS_OK};
use adbc_ffi::{FFI_AdbcConnection, FFI_AdbcDatabase};

use super::*;
use crate::ffi::guard::entry;
use crate::ffi::options::{cancel_handle, release_handle};
use crate::ffi::test_support::{allocated, assert_refused, call, null, release as release_ok, set};

const AUTOCOMMIT: &str = "adbc.connection.autocommit";

/// A cancel handle that records whether the export layer reached it.
struct RecordingCancel(Arc<AtomicBool>);

impl CancelHandle for RecordingCancel {
    fn try_cancel(&self) -> Result<()> {
        self.0.store(true, Ordering::SeqCst);
        Ok(())
    }
}

/// A pending connection that can be cancelled, which sets the flag. The connection holds a
/// reference to the flag, so the count tells whether it was freed.
fn cancellable(process: u32) -> (FFI_AdbcConnection, Arc<AtomicBool>) {
    let cancelled = Arc::new(AtomicBool::new(false));
    let exported = Exported {
        process,
        cancel: OnceLock::from(Box::new(RecordingCancel(cancelled.clone())) as Box<dyn CancelHandle>),
        ..Exported::new(State::Pending(Vec::new()))
    };
    let mut handle = FFI_AdbcConnection::default();
    // SAFETY: The handle is a live, empty local.
    unsafe { install(&raw mut handle, exported) }.unwrap();
    (handle, cancelled)
}

/// Why `Cargo.toml` keeps `panic = "unwind"`: a panic in the driver reaches the caller as an error.
/// It leaves the objects the call had locked unusable, and no others.
#[test]
fn a_panic_poisons_only_the_objects_it_locked() {
    let (mut connection, cancelled) = cancellable(std::process::id());
    let mut database: FFI_AdbcDatabase = allocated();
    let mut other: FFI_AdbcDatabase = allocated();
    let panicked = call(|error| {
        // SAFETY: Both handles are live locals and the error is fresh.
        unsafe {
            entry(error, &mut || {
                let (connection, database) = (acquire(&raw mut connection)?, acquire(&raw mut database)?);
                let _locked = (connection.lock()?, database.lock()?);
                panic!("the driver exploded")
            })
        }
    });
    assert_refused(panicked, ADBC_STATUS_INTERNAL, "the driver exploded");

    let unusable = "unusable after an earlier panic";
    assert_refused(set(&mut connection, AUTOCOMMIT, "true"), ADBC_STATUS_INTERNAL, unusable);
    assert_refused(set(&mut database, "uri", "x"), ADBC_STATUS_INTERNAL, unusable);
    assert_eq!(set(&mut other, "uri", "x").0, ADBC_STATUS_OK);

    // Cancelling can still stop work that the panicked call left running.
    // SAFETY: The handle is a live local.
    assert_eq!(unsafe { cancel_handle(&raw mut connection, null()) }, ADBC_STATUS_OK);
    assert!(cancelled.load(Ordering::SeqCst));
    release_ok(&mut connection);
    release_ok(&mut database);
    release_ok(&mut other);
    assert_eq!(Arc::strong_count(&cancelled), 1, "Release frees a poisoned object");
}

#[test]
fn a_release_leaves_the_object_to_calls_in_flight() {
    let (mut handle, cancelled) = cancellable(std::process::id());
    // SAFETY: The handle is a live local, here and below.
    let in_flight = unsafe { acquire(&raw mut handle) }.unwrap();
    release_ok(&mut handle);
    assert!(handle.private_data.is_null());
    // SAFETY: As above.
    let status = unsafe { cancel_handle(&raw mut handle, null()) };
    assert_eq!(status, ADBC_STATUS_INVALID_STATE);

    in_flight.cancel().unwrap();
    assert!(cancelled.load(Ordering::SeqCst));
    drop(in_flight);
    assert_eq!(Arc::strong_count(&cancelled), 1, "the last call frees the object");
}

/// Under Miri this checks that no access to `private_data` races.
#[test]
fn a_release_racing_other_calls_is_ordered_with_them() {
    let (mut handle, cancelled) = cancellable(std::process::id());
    let shared = AtomicPtr::new(&raw mut handle);
    std::thread::scope(|scope| {
        for _ in 0..2 {
            scope.spawn(|| {
                for _ in 0..3 {
                    // SAFETY: The handle outlives this scope, and calls on it may overlap.
                    let status = unsafe { cancel_handle(shared.load(Ordering::Relaxed), null()) };
                    assert!([ADBC_STATUS_OK, ADBC_STATUS_INVALID_STATE].contains(&status));
                }
            });
        }
        // SAFETY: As above.
        let status = unsafe { release_handle(shared.load(Ordering::Relaxed), null()) };
        assert_eq!(status, ADBC_STATUS_OK);
    });
    assert_eq!(Arc::strong_count(&cancelled), 1);
}

/// A `fork` child has none of the threads an inherited object relies on, and one of them may have
/// held a lock that using or dropping the object would wait for.
#[test]
fn an_object_inherited_across_fork_is_refused_and_leaked() {
    // No process has ID 0.
    let (mut handle, cancelled) = cancellable(0);
    assert_refused(
        set(&mut handle, AUTOCOMMIT, "true"),
        ADBC_STATUS_INVALID_STATE,
        INHERITED_ACROSS_FORK,
    );
    // SAFETY: The handle is a live local.
    let cancel = call(|error| unsafe { cancel_handle(&raw mut handle, error) });
    assert_refused(cancel, ADBC_STATUS_INVALID_STATE, INHERITED_ACROSS_FORK);
    assert!(!cancelled.load(Ordering::SeqCst));

    release_ok(&mut handle);
    assert!(handle.private_data.is_null());
    assert_eq!(Arc::strong_count(&cancelled), 2, "the object was dropped");
}

/// The parent forks while it holds the slot lock, which the child must take over, not wait for.
#[test]
#[cfg(unix)]
#[cfg_attr(miri, ignore = "Miri cannot fork")]
fn a_fork_child_takes_over_a_held_slot_lock() {
    let (mut handle, cancelled) = cancellable(std::process::id());
    let child = SLOTS.with(std::process::id(), || {
        // SAFETY: The child of this multithreaded process makes only async-signal-safe calls:
        // releasing an inherited handle neither allocates nor frees.
        unsafe {
            let child = libc::fork();
            if child == 0 {
                // Ends a child that waits for the lock.
                libc::alarm(10);
                let leaked = release(&raw mut handle).is_ok() && Arc::strong_count(&cancelled) == 2;
                libc::_exit(i32::from(!leaked));
            }
            child
        }
    });
    assert!(child > 0, "fork failed");
    let mut status = 0;
    // SAFETY: `child` is this process's own unreaped child, and `status` a writable local.
    assert_eq!(unsafe { libc::waitpid(child, &raw mut status, 0) }, child);
    assert_eq!(status, 0, "the child waited for the lock or dropped the object");
    release_ok(&mut handle);
}

/// The lock is hand-written, so Miri's race detector checks its exclusion here. It starts out held
/// by a process that is gone, as a `fork` child can find it.
#[test]
fn the_slot_lock_excludes_threads_but_not_a_parent_process() {
    struct Counter(UnsafeCell<u32>);
    // SAFETY: Every shared access below holds `lock`.
    unsafe impl Sync for Counter {}
    impl Counter {
        /// # Safety
        /// No other access may overlap.
        unsafe fn increment(&self) {
            // SAFETY: The caller excludes other accesses.
            unsafe { *self.0.get() += 1 };
        }
    }

    let (parent, child) = (1, 2);
    let rounds = if cfg!(miri) { 20 } else { 10_000 };
    let lock = SlotLock(AtomicU32::new(parent));
    let counter = Counter(UnsafeCell::new(0));
    std::thread::scope(|scope| {
        for _ in 0..3 {
            scope.spawn(|| {
                for _ in 0..rounds {
                    // SAFETY: The lock excludes the other threads.
                    lock.with(child, || unsafe { counter.increment() });
                }
            });
        }
    });
    assert_eq!(counter.0.into_inner(), 3 * rounds);
    assert_eq!(lock.0.into_inner(), 0);
}
