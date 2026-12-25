use std::ptr::null;

use adbc_core::error::Status;

use super::*;

/// Both payload types that `panic!` produces are reported; `panic_any` can carry others.
#[test]
fn a_panic_is_an_internal_error() {
    for (outcome, message) in [
        (catch::<()>(|| panic!("borrowed")), "borrowed"),
        (catch(|| panic!("owned {}", 1)), "owned 1"),
        (catch(|| std::panic::panic_any(7_u8)), "unknown panic payload"),
    ] {
        let error = outcome.unwrap_err();
        assert_eq!(error.status, Status::Internal);
        assert!(error.message.contains(message), "{}", error.message);
    }
}

/// Tokio panics then, in a call or in one of the driver's tasks. No system has room for this stack.
#[test]
#[cfg_attr(miri, ignore = "Miri starts threads with any stack")]
fn a_thread_that_the_system_refuses_is_no_driver_defect() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .thread_stack_size(1 << 60)
        .build()
        .unwrap();
    let work = || async { drop(tokio::task::spawn_blocking(|| ())) };
    let in_call = catch(|| {
        runtime.block_on(work());
        Ok(())
    })
    .unwrap_err();
    let in_task = runtime.block_on(runtime.spawn(work())).unwrap_err();
    let in_task = crate::pipeline::task_failure("result producer", &in_task);
    for message in [in_call.message, in_task.to_string()] {
        assert!(message.contains("the system refused to start a thread"), "{message}");
        assert!(!message.contains(crate::error::DRIVER_DEFECT), "{message}");
    }
}

/// adbc.h lets a caller offer any buffer, and learn the size it needs from `length`.
#[test]
fn an_option_value_is_written_whole_or_only_measured() {
    const UNTOUCHED: c_char = 120;
    let write = |value: &str, buffer: &mut [c_char; 16], mut length: usize| {
        assert!(length <= buffer.len());
        // SAFETY: The buffer holds at least the advertised bytes and is disjoint from the live length
        // and input.
        unsafe { write_string(value.to_owned(), buffer.as_mut_ptr(), &raw mut length) }.map(|()| length)
    };
    let mut buffer = [UNTOUCHED; 16];
    for value in ["", "smörgås"] {
        let size = value.len() + 1;
        buffer.fill(UNTOUCHED);
        assert_eq!(write(value, &mut buffer, size - 1).unwrap(), size);
        assert_eq!(buffer, [UNTOUCHED; 16]);
        assert_eq!(write(value, &mut buffer, size).unwrap(), size);
        // SAFETY: The successful write fit its local buffer and included the trailing NUL.
        assert_eq!(unsafe { CStr::from_ptr(buffer.as_ptr()) }.to_str(), Ok(value));
        assert_eq!(buffer[size], UNTOUCHED);
    }
    buffer.fill(UNTOUCHED);
    let error = write("left\0right", &mut buffer, 16).unwrap_err();
    assert_eq!(error.status, Status::Internal);
    assert_eq!(buffer, [UNTOUCHED; 16]);
}

/// adbc.h treats a reported length within the passed one as "written", so a null buffer that
/// claims room is refused.
#[test]
fn a_null_buffer_must_have_length_zero() {
    for (mut length, refused) in [(0, false), (64, true)] {
        let offered = length;
        // SAFETY: Null destinations are handled explicitly; length is a live, exclusively writable
        // local.
        let outcome = unsafe { write_bytes(b"abc", std::ptr::null_mut(), &raw mut length) };
        assert_eq!(outcome.is_err(), refused);
        assert_eq!(length, if refused { offered } else { 3 });
    }
}

#[test]
fn null_arguments_are_absent_empty_or_refused() {
    let names = [c"TABLE".as_ptr(), c"VIEW".as_ptr(), null()];
    let bytes = [1_u8, 2, 3];
    // SAFETY: Null is handled explicitly, and the others are static strings, an array of them that ends
    // in null, and an array of the stated length.
    unsafe {
        assert_eq!(optional_str(null(), "catalog").unwrap(), None);
        assert_eq!(optional_str(names[0], "catalog").unwrap(), Some("TABLE"));
        let refusal = required_str(null(), "table_name").unwrap_err();
        assert_eq!(refusal.status, Status::InvalidArguments);
        assert_eq!(refusal.message, "table_name must not be null");

        assert_eq!(optional_str_list(null(), "table_type").unwrap(), None);
        let list = optional_str_list(names.as_ptr(), "table_type").unwrap();
        assert_eq!(list, Some(vec!["TABLE", "VIEW"]));

        assert_eq!(byte_slice(null(), 0, "plan").unwrap(), b"");
        assert!(byte_slice(null(), 1, "plan").is_err());
        assert_eq!(byte_slice(bytes.as_ptr(), 3, "plan").unwrap(), bytes);
    }
}
