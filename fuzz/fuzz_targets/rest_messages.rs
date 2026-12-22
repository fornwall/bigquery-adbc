//! An answer of the REST API about a table, a listing, a query or a job, or its refusal.
//!
//! Exercises the decoder of every REST message, and the recursion over a schema that relies on it to
//! limit nesting. Whatever it takes for an answer must be JSON.
#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if adbc_driver_bigquery::internals::rest_decode_messages(data) {
        serde_json::from_slice::<serde::de::IgnoredAny>(data).expect("an answer is JSON");
    }
});
