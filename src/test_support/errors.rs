//! Asserting on the text of a driver error.
//!
//! A failed `message.contains(..)` prints only `false`. These report the whole message and the
//! fragment that was missing or leaked.

use adbc_core::error::{Error, Status};

/// Asserts `error`'s status, and that its message contains every fragment.
#[track_caller]
pub(crate) fn assert_failure(error: &Error, status: Status, fragments: &[&str]) {
    assert_eq!(error.status, status, "{}", error.message);
    assert_message(error, fragments);
}

/// Asserts that `error`'s message contains every fragment, naming the missing one.
#[track_caller]
pub(crate) fn assert_message(error: &Error, fragments: &[&str]) {
    for fragment in fragments {
        assert!(
            error.message.contains(fragment),
            "expected {fragment:?} in: {}",
            error.message
        );
    }
}

/// Asserts that `error` carries the detail `key` with `value`.
#[track_caller]
pub(crate) fn assert_detail(error: &Error, key: &str, value: &[u8]) {
    let details = error.details.as_deref().unwrap_or_default();
    assert!(
        details.iter().any(|(name, set)| name == key && set == value),
        "expected {key}={:?} in: {details:?}",
        String::from_utf8_lossy(value)
    );
}

/// The value of `error`'s detail `key`, which must not repeat.
#[track_caller]
pub(crate) fn unique_detail<'a>(error: &'a Error, key: &str) -> Option<&'a [u8]> {
    let mut matching = error.details.iter().flatten().filter(|(name, _)| name == key);
    let value = matching.next().map(|(_, value)| value.as_slice());
    assert!(matching.next().is_none(), "duplicate {key}: {error:?}");
    value
}

/// Asserts that `error`'s message contains none of `fragments` (secrets or caller payloads it must
/// not echo), naming the one that leaked.
#[track_caller]
pub(crate) fn assert_message_omits(error: &Error, fragments: &[&str]) {
    for fragment in fragments {
        assert!(
            !error.message.contains(fragment),
            "{fragment:?} leaked into: {}",
            error.message
        );
    }
}
