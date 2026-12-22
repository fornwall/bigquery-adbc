//! The Arrow IPC messages of a Storage Read session: its schema, and then a record batch.
//!
//! Input: the length of the schema message in two little-endian bytes, that message, and the record
//! batch message.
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
