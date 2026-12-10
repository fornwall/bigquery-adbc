//! Decode an Arrow IPC schema followed by a record batch, as in a Storage Read session.
//!
//! Schema decoding accepts types the batch decoder rejects, such as `Int32`, `Utf8View`, and
//! `Decimal64` for CSV seeds. Unlike `ipc_batch`, this target exercises that boundary.
//!
//! Input: a two-byte little-endian schema length, the schema message, then the record-batch
//! message. Invalid schemas return before batch decoding.
#![no_main]

use adbc_driver_bigquery::internals::{ipc_decode_batch, ipc_decode_schema};
use arrow_buffer::Buffer;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let Some((length, rest)) = data.split_first_chunk::<2>() else {
        return;
    };
    let head = usize::from(u16::from_le_bytes(*length));
    let Some((schema, batch)) = rest.split_at_checked(head) else {
        return;
    };
    let Ok(schema) = ipc_decode_schema(schema) else {
        return;
    };
    let _ = ipc_decode_batch(&Buffer::from(batch), schema);
});
