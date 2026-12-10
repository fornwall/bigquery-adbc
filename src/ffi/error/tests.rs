use std::cell::Cell;
use std::mem::ManuallyDrop;

use adbc_core::error::Status;

use super::*;
use crate::ffi::test_support::{c_string, error_message, null};

fn export(out: &mut FFI_AdbcError, error: Error) {
    // SAFETY: `out` is initialized, exclusively borrowed and sized for the revision its vendor
    // code advertises; any previous payload is owned by its release callback.
    unsafe { export_error(out, error) };
}

fn io_error(message: &str) -> Error {
    Error::with_message_and_status(message, Status::IO)
}

/// The details `error_get_detail_count` and `error_get_detail` report, copied out.
fn details_of(error: &FFI_AdbcError) -> Vec<(String, Vec<u8>)> {
    // SAFETY: Test callers pass an error this driver populated or left empty.
    let count = unsafe { error_get_detail_count(error) };
    (0..count)
        .map(|index| {
            // SAFETY: As above. The unreleased error owns the NUL-terminated key and the
            // `value_length` bytes of the value.
            unsafe {
                let detail = error_get_detail(error, index);
                (
                    c_string(detail.key).unwrap(),
                    std::slice::from_raw_parts(detail.value, detail.value_length).to_vec(),
                )
            }
        })
        .collect()
}

#[test]
fn exports_a_message_and_releases_idempotently() {
    let mut out = FFI_AdbcError::default();
    export(&mut out, io_error("first"));
    // Reusing the struct releases the first error. A NUL must not truncate the message.
    export(&mut out, io_error("before\0after"));
    assert_eq!(error_message(&out).as_deref(), Some("before?after"));
    // adbc.h: private_data "is NULLPTR iff the error is uninitialized/freed".
    assert!(!out.private_data.is_null());
    assert!(details_of(&out).is_empty());

    let release = out.release.unwrap();
    for _ in 0..2 {
        // SAFETY: The callback belongs to `out`, and accepts an error it already released.
        unsafe { release(&raw mut out) };
        assert!(out.message.is_null() && out.private_data.is_null() && out.release.is_none());
    }
}

#[test]
fn round_trips_error_details() {
    let mut error = io_error("detailed");
    error.vendor_code = 404;
    error.details = Some(vec![("k1".to_owned(), b"v1".to_vec()), ("k2".to_owned(), Vec::new())]);
    let mut out = FFI_AdbcError::default();
    export(&mut out, error);
    // The driver manager looks for this sentinel before it asks for details.
    assert_eq!(out.vendor_code, ADBC_ERROR_VENDOR_CODE_PRIVATE_DATA);
    assert_eq!(
        details_of(&out),
        [("k1".to_owned(), b"v1".to_vec()), ("k2".to_owned(), Vec::new())]
    );
    for index in [2, -1] {
        // SAFETY: `out` is live, and an out-of-range index is allowed.
        let detail = unsafe { error_get_detail(&raw const out, index) };
        assert!(detail.key.is_null() && detail.value.is_null() && detail.value_length == 0);
    }
}

/// A 1.0.0 caller's struct ends before `private_data`, so nothing may read or write from there on,
/// even when the driver's vendor code happens to equal the 1.1.0 sentinel.
#[test]
fn a_1_0_0_error_keeps_its_trailing_bytes() {
    let tail = (
        std::ptr::without_provenance_mut(0xf00d),
        std::ptr::without_provenance(0x5eed),
    );
    let mut out = ManuallyDrop::new(FFI_AdbcError::default());
    (out.vendor_code, out.private_data, out.private_driver) = (0, tail.0, tail.1);
    for (vendor_code, expected) in [(42, 42), (ADBC_ERROR_VENDOR_CODE_PRIVATE_DATA, 0), (7, 7)] {
        let mut error = io_error("legacy");
        error.vendor_code = vendor_code;
        error.details = Some(vec![("k1".to_owned(), b"v1".to_vec())]);
        export(&mut out, error);
        assert_eq!(error_message(&out).as_deref(), Some("legacy"));
        assert_eq!(out.vendor_code, expected);
        assert!(details_of(&out).is_empty());
        assert_eq!((out.private_data, out.private_driver), tail);
    }
    // SAFETY: The callback belongs to `out`.
    unsafe { out.release.unwrap()(&raw mut *out) };
    assert!(out.message.is_null() && out.release.is_none());
    assert_eq!((out.private_data, out.private_driver), tail);
}

#[test]
fn null_errors_are_ignored() {
    // SAFETY: Export, release and both detail getters accept null.
    unsafe {
        export_error(null(), io_error("dropped"));
        release_error(null());
        assert_eq!(error_get_detail_count(null()), 0);
        assert!(error_get_detail(null(), 0).key.is_null());
    }
}

/// The driver manager sets `private_driver` before a call and reads it afterwards, so it must
/// survive a previous error's release, even by a callback that zeroes the struct, as the C++ driver
/// framework's does.
#[test]
fn reuse_releases_the_error_and_keeps_private_driver() {
    /// # Safety
    /// `error` must point to exclusively writable storage for a full 1.1.0 error, whose private data
    /// is a live `Cell<u32>`.
    unsafe extern "C" fn clearing_release(error: *mut FFI_AdbcError) {
        // SAFETY: The caller grants the whole struct and the counter; zero is valid for every field.
        unsafe {
            let releases = &*(*error).private_data.cast::<Cell<u32>>();
            releases.set(releases.get() + 1);
            error.write_bytes(0, 1);
        }
    }

    let releases = Cell::new(0);
    let driver = std::ptr::without_provenance(0x5eed);
    let mut out = FFI_AdbcError {
        release: Some(clearing_release),
        private_data: (&raw const releases).cast_mut().cast(),
        private_driver: driver,
        ..FFI_AdbcError::default()
    };
    export(&mut out, io_error("boom"));
    assert_eq!(releases.get(), 1);
    assert_eq!(out.private_driver, driver);
    assert_eq!(out.vendor_code, ADBC_ERROR_VENDOR_CODE_PRIVATE_DATA);
}
