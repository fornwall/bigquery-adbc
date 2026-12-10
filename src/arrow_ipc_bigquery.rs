//! BigQuery-scoped Arrow IPC stream encoding and decoding.
//!
//! This in-tree codec replaces `arrow-ipc`, whose reader it adapts, because linking the
//! general-purpose crate adds about 1.3 MB to the shipped library (`docs/BINARY-SIZE.md`). It
//! covers only what BigQuery puts on the wire: Storage Read schemas and record batches, with or
//! without LZ4 frame compression, and Storage Write's canonical layouts. Standalone schemas also
//! accept dbt 2.0's CSV seed types. Dictionaries, ZSTD and the rest of Arrow IPC are refused.
//!
//! `arrow-ipc` stays a dev-dependency as an independent test oracle: `oracle` exchanges bytes with
//! it in both directions, and a captured BigQuery stream must decode identically under both. The
//! `ipc_*` targets in `fuzz/` exercise the decoders. The codec contains no `unsafe`, which the
//! crate's `deny(unsafe_code)` enforces; FlatBuffers are read with checked byte access.

use arrow_schema::ArrowError;

mod compression;
mod format;
#[cfg(test)]
mod oracle;
pub(crate) mod reader;
pub(crate) mod writer;

#[cfg(feature = "fuzz-shim")]
pub(crate) use compression::decompress_buffer;

/// The four `0xff` bytes that introduce every framed IPC message, and the stream's end marker.
const CONTINUATION_MARKER: [u8; 4] = [0xff; 4];

#[cold]
fn ipc_error(message: impl Into<String>) -> ArrowError {
    ArrowError::IpcError(message.into())
}
