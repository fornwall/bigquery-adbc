use adbc_core::constants::{
    ADBC_STATUS_INVALID_ARGUMENT, ADBC_STATUS_INVALID_STATE, ADBC_STATUS_NOT_IMPLEMENTED, ADBC_STATUS_OK,
};

use super::*;
use crate::ffi::test_support::{call, get, null};

/// Every function slot in the vtable, in header order: the words after `private_data`,
/// `private_manager` and `release`. A null slot is a null pointer the host will call, so the
/// whole table is swept.
fn slots(table: &FFI_AdbcDriver) -> &[*const c_void] {
    // SAFETY: Every field is pointer-sized, so the repr(C) table is an array of pointers, and a
    // `None` function pointer reads as null.
    let words = unsafe {
        std::slice::from_raw_parts(
            std::ptr::from_ref(table).cast::<*const c_void>(),
            size_of::<FFI_AdbcDriver>() / size_of::<*const c_void>(),
        )
    };
    &words[3..]
}

/// How many of [`slots`] a 1.0.0 caller's allocation covers.
const PREFIX_SLOTS: usize = DRIVER_1_0_0_SIZE / size_of::<*const c_void>() - 3;

/// Initialize a zeroed, full-size vtable at `version`, returning the status, the table and the
/// message of any error exported.
fn init_zeroed(version: c_int) -> (AdbcStatusCode, FFI_AdbcDriver, Option<String>) {
    let mut table = std::mem::MaybeUninit::<FFI_AdbcDriver>::zeroed();
    let (status, message) = call(|error| {
        // SAFETY: The table allocation covers every ABI version, and `error` is fresh.
        unsafe { AdbcDriverBigqueryInit(version, table.as_mut_ptr().cast(), error) }
    });
    // SAFETY: Zero is valid for every field, and init writes only valid function pointers.
    (status, unsafe { table.assume_init() }, message)
}

#[test]
fn populates_a_1_1_0_vtable() {
    let (status, table, _) = init_zeroed(ADBC_VERSION_1_1_0);
    assert_eq!(status, ADBC_STATUS_OK);
    for (index, slot) in slots(&table).iter().enumerate() {
        assert!(!slot.is_null(), "slot {index} is a null the host would call");
    }
}

/// A 1.0.0 caller gets every slot it knows about, and the tail is left alone.
#[test]
fn populates_every_slot_a_1_0_0_caller_can_see() {
    let (status, table, _) = init_zeroed(ADBC_VERSION_1_0_0);
    assert_eq!(status, ADBC_STATUS_OK);
    for (index, slot) in slots(&table).iter().enumerate() {
        assert_eq!(!slot.is_null(), index < PREFIX_SLOTS, "slot {index}");
    }
}

/// The vtable is a struct literal, and the generic option entry points take their handle and value
/// types from each slot's signature, so only slots sharing a signature can be transposed
/// unnoticed. Check the database's `(handle, error)` lifecycle slots by their effect.
/// `ConnectionCommit`, `ConnectionRollback` and `ConnectionCancel` answer a pre-init connection
/// alike, so this cannot tell them apart.
#[test]
fn the_lifecycle_slots_do_what_their_names_say() {
    let (_, table, _) = init_zeroed(ADBC_VERSION_1_1_0);
    let mut database = FFI_AdbcDatabase::default();
    // SAFETY: The callback comes from the initialized table and receives a writable, empty
    // database handle.
    let status = unsafe { table.DatabaseNew.unwrap()(&raw mut database, null()) };
    assert_eq!(status, ADBC_STATUS_OK);
    assert!(!database.private_data.is_null(), "New allocates");

    for (key, value) in [
        (c"uri", c"bigquery:///a-project"),
        (c"adbc.bigquery.sql.auth_type", c"anonymous"),
    ] {
        assert_eq!(
            // SAFETY: The allocated handle and both static C strings remain live for the call.
            unsafe { table.DatabaseSetOption.unwrap()(&raw mut database, key.as_ptr(), value.as_ptr(), null(),) },
            ADBC_STATUS_OK
        );
    }
    // SAFETY: The handle owns its allocation; the optional error output may be null.
    let status = unsafe { table.DatabaseInit.unwrap()(&raw mut database, null()) };
    assert_eq!(status, ADBC_STATUS_OK);
    assert_eq!(
        get(&mut database, "uri").unwrap(),
        "bigquery:///a-project",
        "Init initializes"
    );

    // SAFETY: The handle owns its driver allocation and no state guard survives this release.
    let status = unsafe { table.DatabaseRelease.unwrap()(&raw mut database, null()) };
    assert_eq!(status, ADBC_STATUS_OK);
    assert!(database.private_data.is_null(), "Release frees");
}

/// A 1.0.0 caller allocates only the prefix, so Miri reports any access by `init` or the driver's
/// `release` that assumes the 1.1.0 tail exists.
#[test]
fn a_1_0_0_vtable_needs_only_its_prefix() {
    let layout = std::alloc::Layout::from_size_align(DRIVER_1_0_0_SIZE, align_of::<FFI_AdbcDriver>()).unwrap();
    // SAFETY: The nonzero layout describes the exact size and alignment required for the ABI
    // prefix.
    let driver = unsafe { std::alloc::alloc_zeroed(layout) }.cast::<FFI_AdbcDriver>();
    assert!(!driver.is_null());
    // SAFETY: `driver` is non-null, aligned, and writable for the entire requested 1.0 prefix.
    let status = unsafe { AdbcDriverBigqueryInit(ADBC_VERSION_1_0_0, driver.cast(), null()) };
    assert_eq!(status, ADBC_STATUS_OK);

    // SAFETY: Successful init initialized release within the allocated prefix; field access creates
    // no full-table reference.
    let release = unsafe { (*driver).release }.unwrap();
    // SAFETY: The initialized callback accesses only the allocated prefix, and no driver handles
    // were created.
    assert_eq!(unsafe { release(driver, null()) }, ADBC_STATUS_OK);
    // SAFETY: Release leaves this prefix field initialized; the allocation remains live.
    assert!(unsafe { (*driver).release }.is_none());
    // SAFETY: This pointer was allocated with exactly `layout` and is no longer used after
    // deallocation.
    unsafe { std::alloc::dealloc(driver.cast(), layout) };
}

/// adbc.h tells a caller to retry at another revision on `NOT_IMPLEMENTED`, so an unknown version
/// must not be reported as a bad argument.
#[test]
fn rejects_an_unknown_version_as_not_implemented() {
    let (status, _, message) = init_zeroed(999);
    assert_eq!(status, ADBC_STATUS_NOT_IMPLEMENTED);
    let message = message.unwrap();
    assert!(message.contains("unsupported ADBC version 999"), "{message}");
}

#[test]
fn rejects_a_null_vtable() {
    let refusal = call(|error| {
        // SAFETY: Init explicitly rejects a null table; the error destination is fresh.
        unsafe { AdbcDriverBigqueryInit(ADBC_VERSION_1_1_0, null(), error) }
    });
    let expected = Some("driver must not be null".to_owned());
    assert_eq!(refusal, (ADBC_STATUS_INVALID_ARGUMENT, expected));
}

#[test]
fn releasing_the_driver_twice_reports_invalid_state() {
    let (_, mut table, _) = init_zeroed(ADBC_VERSION_1_1_0);
    let release = table.release.unwrap();
    // SAFETY: The table owns the initialized callback and no database/connection handles were
    // created.
    assert_eq!(unsafe { release(&raw mut table, null()) }, ADBC_STATUS_OK);
    // SAFETY: The table remains allocated with its release field cleared; this callback checks
    // the released state. The error destination is fresh.
    let refusal = call(|error| unsafe { release(&raw mut table, error) });
    let expected = Some("driver is already released".to_owned());
    assert_eq!(refusal, (ADBC_STATUS_INVALID_STATE, expected));
}

/// Set by the child of [`a_worker_may_need_tls_during_exit`] once its worker waits for the exit.
#[cfg(all(target_os = "linux", not(miri)))]
static WORKER_WAITING: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
#[cfg(all(target_os = "linux", not(miri)))]
static EXITING: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Runs after the destructors of default priority, AWS-LC's among them, as C's
/// `__attribute__((destructor(101)))` would.
// SAFETY: The section holds the pointers of functions without arguments that the C runtime calls
// at exit, and this is one.
#[cfg(all(target_os = "linux", not(miri)))]
#[used]
#[unsafe(link_section = ".fini_array.00101")]
static LATE_DESTRUCTOR: extern "C" fn() = {
    extern "C" fn late() {
        if WORKER_WAITING.load(std::sync::atomic::Ordering::SeqCst) {
            EXITING.store(true, std::sync::atomic::Ordering::SeqCst);
            std::thread::sleep(std::time::Duration::from_millis(500));
        }
    }
    late
};

/// A host can exit without releasing the driver, while a worker opens a TLS connection. Here the
/// worker first draws randomness after AWS-LC's destructors have run, which must not abort the
/// process.
#[cfg(all(target_os = "linux", not(miri)))]
#[test]
fn a_worker_may_need_tls_during_exit() {
    use std::sync::atomic::Ordering::SeqCst;
    use std::time::Duration;

    const CHILD: &str = "BIGQUERY_ADBC_TEST_EXIT_CHILD";
    if std::env::var_os(CHILD).is_some() {
        let runtime = crate::runtime::new_runtime().unwrap();
        runtime.spawn(async {
            WORKER_WAITING.store(true, SeqCst);
            while !EXITING.load(SeqCst) {
                std::thread::sleep(Duration::from_millis(1));
            }
            let provider = rustls::crypto::CryptoProvider::get_default().unwrap();
            provider.secure_random.fill(&mut [0; 16]).unwrap();
        });
        while !WORKER_WAITING.load(SeqCst) {
            std::thread::sleep(Duration::from_millis(1));
        }
        #[expect(clippy::mem_forget, reason = "the host exits without releasing the driver")]
        std::mem::forget(runtime);
        return;
    }
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "ffi::tests::a_worker_may_need_tls_during_exit"])
        .env(CHILD, "1")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "{}: {stdout}{}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
}
