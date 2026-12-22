use std::sync::Arc;

use adbc_core::constants::ADBC_STATUS_IO;
use arrow_array::ffi_stream::RecordBatchStreamReader;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, RecordBatchIterator};
use arrow_schema::{Schema, SchemaRef};

use super::*;
use crate::error::stream_error;
use crate::ffi::test_support::{c_string, details_of, error_message, null};

type Item = std::result::Result<RecordBatch, ArrowError>;

fn stream_of(items: impl IntoIterator<Item = Item, IntoIter: Send> + 'static) -> FFI_ArrowArrayStream {
    export_reader(Box::new(RecordBatchIterator::new(items, one_row_batch().schema())))
}

fn one_row_batch() -> RecordBatch {
    RecordBatch::try_from_iter([("value", Arc::new(Int64Array::from(vec![7])) as ArrayRef)]).unwrap()
}

fn failure(message: &str, status: Status) -> ArrowError {
    stream_error(Error::with_message_and_status(message, status))
}

/// Call `get_next` on one of this module's live streams, releasing any array it returns.
fn next(stream: &mut FFI_ArrowArrayStream) -> c_int {
    let mut out = FFI_ArrowArray::empty();
    // SAFETY: The callback belongs to this live stream and receives an empty, writable array
    // destination, which owns whatever the call returns.
    unsafe { stream.get_next().unwrap()(stream, &raw mut out) }
}

/// Call `get_schema` on one of this module's live streams, releasing any schema it returns.
fn schema_of(stream: &mut FFI_ArrowArrayStream) -> c_int {
    let mut out = FFI_ArrowSchema::empty();
    // SAFETY: As in `next`, for a schema.
    unsafe { stream.get_schema().unwrap()(stream, &raw mut out) }
}

/// What `get_last_error` reports for one of this module's live streams.
fn last_error(stream: &mut FFI_ArrowArrayStream) -> Option<String> {
    // SAFETY: The callback belongs to this live stream, and returns null or a NUL-terminated
    // message the stream keeps until its next call.
    unsafe { c_string(stream.get_last_error().unwrap()(stream)) }
}

/// `AdbcErrorFromArrayStream`'s error and status, which it must leave alone for a null error.
fn error_from(stream: &mut FFI_ArrowArrayStream) -> (AdbcStatusCode, *const FFI_AdbcError) {
    let mut status = 0xEE;
    // SAFETY: The stream struct is live and exclusively borrowed; `status` is a writable local.
    let error = unsafe { error_from_array_stream(stream, &raw mut status) };
    assert_eq!(error.is_null(), status == 0xEE);
    (status, error)
}

fn release(stream: &mut FFI_ArrowArrayStream) {
    // SAFETY: This live stream owns its callback and private data; exclusive access lets release
    // clear ownership.
    unsafe { stream.release().unwrap()(stream) };
    assert!(stream.release().is_none() && stream.private_data().is_null());
}

#[test]
fn exports_an_ordinary_reader() {
    let mut stream = stream_of([Ok(one_row_batch())]);
    // SAFETY: The stream is a valid Arrow export. `from_raw` moves its ownership into the reader
    // and clears the source, which remains allocated throughout the move.
    let mut reader = unsafe { RecordBatchStreamReader::from_raw(&raw mut stream) }.unwrap();
    assert_eq!(reader.next().unwrap().unwrap(), one_row_batch());
    assert!(reader.next().is_none());
}

/// Consumers that know only Arrow get an errno and the message, others the ADBC status too.
#[test]
fn a_failed_read_keeps_its_status_and_message() {
    let io = || std::io::Error::other("connection reset");
    let x = || "x".to_owned();
    let nested = || ArrowError::ExternalError(Box::new(failure("boom", Status::Cancelled)));
    for (error, message, status, errno) in [
        // The driver's own message, without the Arrow `External error: ...` wrapping.
        (
            failure("boom", Status::Timeout),
            Some("boom"),
            Status::Timeout,
            ETIMEDOUT,
        ),
        (nested(), Some("boom"), Status::Cancelled, ECANCELED),
        (
            ArrowError::NotYetImplemented(x()),
            None,
            Status::NotImplemented,
            ENOTSUP,
        ),
        (ArrowError::IoError(x(), io()), None, Status::IO, EIO),
        (ArrowError::ParseError(x()), None, Status::InvalidData, EIO),
        (ArrowError::ComputeError(x()), None, Status::Unknown, EIO),
        (ArrowError::ExternalError(Box::new(io())), None, Status::Unknown, EIO),
    ] {
        let message = message.map_or_else(|| error.to_string(), str::to_owned);
        let mut stream = stream_of([Err(error)]);
        assert_eq!(next(&mut stream), errno, "{message}");
        assert_eq!(error_from(&mut stream).0, AdbcStatusCode::from(status), "{message}");
        assert_eq!(last_error(&mut stream), Some(message));
        release(&mut stream);
    }
}

/// The error stays valid until the stream is released, though `get_schema`, which says nothing about
/// the read, may be called in between. Miri checks the pointer's provenance across that call.
#[test]
fn a_failed_read_lends_its_adbc_error() {
    let mut error = Error::with_message_and_status("stream blew up", Status::Cancelled);
    error.details = Some(vec![("grpc-status".to_owned(), b"1".to_vec())]);
    let mut stream = stream_of([Err(stream_error(error))]);
    assert_eq!(next(&mut stream), ECANCELED);
    let (_, lent) = error_from(&mut stream);

    assert_eq!(schema_of(&mut stream), 0, "the schema stays readable");
    // SAFETY: The stream is live, so the error it owns is too; the C driver manager writes this
    // field through the pointer it was returned.
    let error = unsafe {
        (*lent.cast_mut()).private_driver = std::ptr::null();
        &*lent
    };
    assert_eq!(error_message(error).as_deref(), Some("stream blew up"));
    assert_eq!(details_of(error), [("grpc-status".to_owned(), b"1".to_vec())]);

    assert_eq!(error_from(&mut stream), (Status::Cancelled.into(), lent));
    // SAFETY: The stream is live and exclusively accessed; a null status output is accepted.
    assert_eq!(unsafe { error_from_array_stream(&raw mut stream, null()) }, lent);
    release(&mut stream);
    assert!(error_from(&mut stream).1.is_null());
}

/// adbc.h says the caller must not release the error `AdbcErrorFromArrayStream` returns, but
/// Python's `adbc_driver_manager` does (`convert_error` in `_lib.pyx`). The stream must not free it a
/// second time, and still reports the status and later failures.
#[test]
fn a_caller_may_release_the_lent_error() {
    let mut stream = stream_of([0, 1].map(|_| Err(failure("the read failed", Status::IO))));
    for _ in 0..2 {
        assert_eq!(next(&mut stream), EIO);
        assert_eq!(last_error(&mut stream).as_deref(), Some("the read failed"));
        let (_, lent) = error_from(&mut stream);
        // SAFETY: The stream-owned error is live and was populated with this driver's callback.
        unsafe { (*lent).release.unwrap()(lent.cast_mut()) };
        assert!(last_error(&mut stream).is_none());
        assert_eq!(error_from(&mut stream).0, ADBC_STATUS_IO);
    }
    release(&mut stream);
}

#[test]
fn foreign_and_null_streams_have_no_adbc_error() {
    /// # Safety
    /// `stream` must point to an exclusively writable, aligned stream struct.
    unsafe extern "C" fn foreign_release(stream: *mut FFI_ArrowArrayStream) {
        // SAFETY: This callback is used only by the live fixture below. It owns no payload;
        // overwriting its exclusively writable descriptor clears release without recursive Drop.
        unsafe { std::ptr::write(stream, FFI_ArrowArrayStream::empty()) };
    }

    // SAFETY: A null stream is explicitly accepted.
    assert!(unsafe { error_from_array_stream(null(), null()) }.is_null());

    // A stream some other library produced: valid pointers, but not this driver's release.
    let mut payload = 0_u8;
    // SAFETY: The only callback clears this stream without dereferencing its borrowed private
    // pointer. No payload needs freeing, and the absent data callbacks are never invoked.
    let mut foreign = unsafe {
        FFI_ArrowArrayStream::new_unchecked(None, None, None, Some(foreign_release), (&raw mut payload).cast())
    };
    assert!(error_from(&mut foreign).1.is_null());
}

struct PanickingReader {
    panic_in_schema: bool,
    panic_in_drop: bool,
}

impl Drop for PanickingReader {
    fn drop(&mut self) {
        assert!(!self.panic_in_drop, "drop failed");
    }
}

impl Iterator for PanickingReader {
    type Item = Item;

    fn next(&mut self) -> Option<Self::Item> {
        panic!("next contains a NUL: \0")
    }
}

impl RecordBatchReader for PanickingReader {
    fn schema(&self) -> SchemaRef {
        assert!(!self.panic_in_schema, "schema failed");
        Arc::new(Schema::empty())
    }
}

#[test]
fn contains_reader_panics_in_every_callback() {
    let reader = |panic_in_schema, panic_in_drop| {
        export_reader(Box::new(PanickingReader {
            panic_in_schema,
            panic_in_drop,
        }))
    };

    let mut stream = reader(false, false);
    assert_eq!(next(&mut stream), EIO);
    let message = last_error(&mut stream).unwrap();
    assert!(message.contains("next contains a NUL: ?"), "{message}");
    // A panicked reader is not called again, and keeps its failure.
    assert_eq!(next(&mut stream), EINVAL);
    assert_eq!(last_error(&mut stream), Some(message));

    let mut stream = reader(true, false);
    assert_eq!(schema_of(&mut stream), EIO);
    let message = last_error(&mut stream).unwrap();
    assert!(message.contains("schema failed"), "{message}");

    release(&mut reader(false, true));
}

/// A `fork` child releasing an inherited stream empties it without dropping its reader, whose
/// destructors could wait on a lock held by a thread the child lacks. In the process that
/// exported it, release drops the reader.
#[test]
fn releasing_an_inherited_stream_does_not_drop_its_reader() {
    for inherited in [false, true] {
        let reader = Arc::new(());
        let held = Arc::clone(&reader);
        let mut stream = stream_of(std::iter::from_fn(move || {
            let _ = &held;
            None
        }));
        if inherited {
            // SAFETY: The live stream's private data is the `PrivateData` export_reader boxed,
            // and nothing else accesses it here. No process has ID 0.
            unsafe { (*stream.private_data().cast::<PrivateData>()).process = 0 };
        }
        release(&mut stream);
        assert_eq!(Arc::strong_count(&reader), 1 + usize::from(inherited));
    }
}

/// A nonconforming host may release a stream twice, or call callback pointers it copied before
/// the release, when `private_data` is already null. The driver must survive both.
#[test]
fn a_released_stream_survives_stale_callbacks() {
    let mut stream = stream_of([Ok(one_row_batch())]);
    let (get_next, get_schema) = (stream.get_next().unwrap(), stream.get_schema().unwrap());
    let (get_last_error, release_again) = (stream.get_last_error().unwrap(), stream.release().unwrap());
    release(&mut stream);

    let mut array = FFI_ArrowArray::empty();
    let mut schema = FFI_ArrowSchema::empty();
    for stream in [&raw mut stream, null()] {
        // SAFETY: The stream struct and outputs are writable locals; the driver callbacks check for a
        // null or released stream before touching an output.
        unsafe {
            release_again(stream);
            assert_eq!(get_next(stream, &raw mut array), EINVAL);
            assert_eq!(get_schema(stream, &raw mut schema), EINVAL);
            assert!(get_last_error(stream).is_null());
        }
    }
}

/// `AdbcErrorFromArrayStream` reports "the ADBC status code, or ADBC_STATUS_OK if there is no error".
#[test]
fn only_a_successful_read_clears_a_failure() {
    let mut error = Error::with_message_and_status("the read failed", Status::InvalidData);
    error.sqlstate = [0x32, 0x32, 0x30, 0x30, 0x30];
    let mut stream = stream_of([Err(stream_error(error.clone())), Ok(one_row_batch())]);
    let state = |stream: &mut _| {
        let (status, lent) = error_from(stream);
        // SAFETY: The stream is this driver's and live, and so is the error it lends.
        (status, unsafe { ((*lent).sqlstate, error_message(&*lent)) })
    };
    let ok = (ADBC_STATUS_OK, ([0; 5], None));

    assert_eq!(state(&mut stream), ok);
    assert_eq!(next(&mut stream), EIO);
    let failed = (error.status.into(), (error.sqlstate, Some(error.message)));
    assert_eq!(state(&mut stream), failed);

    // SAFETY: The stream is live; its callback refuses a null output before writing.
    let refused = unsafe { stream.get_next().unwrap()(&raw mut stream, null()) };
    assert_eq!(refused, EINVAL);
    assert_eq!(last_error(&mut stream).as_deref(), Some("array must not be null"));

    assert_eq!(next(&mut stream), 0, "the read returns the batch");
    // adbc.h requires an unset SQLSTATE to be all-NUL, so the failed read's is cleared too.
    assert_eq!(state(&mut stream), ok);
    release(&mut stream);
}
