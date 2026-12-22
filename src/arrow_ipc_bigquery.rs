//! The part of Arrow IPC that BigQuery uses: the schemas and record batches of Storage Read, with
//! or without LZ4 compression, and those of Storage Write. dbt's CSV seeds have schemas too.
//!
//! The `arrow-ipc` crate would add about 1.3 MB to the shipped library (`docs/BINARY-SIZE.md`). It
//! is a dev-dependency that the tests compare this module with. The reader checks everything it
//! reads, and there is no `unsafe` here.

use arrow_schema::ArrowError;

mod compression;
mod flatbuffer;
pub(crate) mod reader;
#[cfg(test)]
mod tests;
pub(crate) mod writer;

#[cfg(feature = "internals")]
pub(crate) use compression::decompress_buffer;

/// What precedes the length of a message's metadata.
const CONTINUATION_MARKER: [u8; 4] = [0xff; 4];

/// The types of the messages of a stream.
const SCHEMA: u8 = 1;
const RECORD_BATCH: u8 = 3;

/// Where the vtable of each FlatBuffers table has the offsets of the table's fields.
mod slot {
    pub(super) const MESSAGE_VERSION: u16 = 4;
    pub(super) const MESSAGE_HEADER_TYPE: u16 = 6;
    pub(super) const MESSAGE_HEADER: u16 = 8;
    pub(super) const MESSAGE_BODY_LENGTH: u16 = 10;

    pub(super) const SCHEMA_ENDIANNESS: u16 = 4;
    pub(super) const SCHEMA_FIELDS: u16 = 6;
    pub(super) const SCHEMA_METADATA: u16 = 8;

    pub(super) const FIELD_NAME: u16 = 4;
    pub(super) const FIELD_NULLABLE: u16 = 6;
    pub(super) const FIELD_TYPE_TYPE: u16 = 8;
    pub(super) const FIELD_TYPE: u16 = 10;
    pub(super) const FIELD_DICTIONARY: u16 = 12;
    pub(super) const FIELD_CHILDREN: u16 = 14;
    pub(super) const FIELD_METADATA: u16 = 16;

    pub(super) const KEY_VALUE_KEY: u16 = 4;
    pub(super) const KEY_VALUE_VALUE: u16 = 6;

    pub(super) const RECORD_LENGTH: u16 = 4;
    pub(super) const RECORD_NODES: u16 = 6;
    pub(super) const RECORD_BUFFERS: u16 = 8;
    pub(super) const RECORD_COMPRESSION: u16 = 10;

    pub(super) const COMPRESSION_CODEC: u16 = 4;
    pub(super) const COMPRESSION_METHOD: u16 = 6;

    /// The parameters of a type, such as the precision and the scale of a decimal.
    pub(super) const TYPE_VALUE_0: u16 = 4;
    pub(super) const TYPE_VALUE_1: u16 = 6;
    pub(super) const TYPE_VALUE_2: u16 = 8;
}

#[cold]
fn ipc_error(message: impl Into<String>) -> ArrowError {
    ArrowError::IpcError(message.into())
}
