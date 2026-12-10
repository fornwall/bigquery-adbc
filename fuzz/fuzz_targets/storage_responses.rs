//! A gRPC response body of the Storage APIs, whose messages are decoded as every known response.
//!
//! Exercises message framing and length limits, and the rendering of status details as JSON.
#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let payload = adbc_driver_bigquery::internals::storage_decode_responses(data);
    assert!(payload <= data.len(), "a payload is a slice of its message");
});
