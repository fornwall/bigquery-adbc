//! Decompression of the buffers of a record batch: each is its uncompressed length and one
//! [LZ4 frame](https://github.com/lz4/lz4/blob/dev/doc/lz4_Frame_format.md).
//!
//! Blocks are decoded directly into their place in the Arrow buffer. `lz4_flex::frame` would copy
//! every block through two buffers that it allocates for each frame.

use arrow_buffer::{Buffer, MutableBuffer};
use arrow_schema::ArrowError;
use lz4_flex::block::DecompressError;
use twox_hash::XxHash32;

use super::ipc_error;

const FRAME_MAGIC: [u8; 4] = 0x184D_2204_u32.to_le_bytes();
/// The version and the reserved bit, which have one valid value, and the flag for a dictionary,
/// which Arrow does not use.
const FIXED_FLAGS: u8 = 0b1100_0011;
const VERSION_1: u8 = 0b0100_0000;
const INDEPENDENT_BLOCKS: u8 = 0b0010_0000;
const BLOCK_CHECKSUMS: u8 = 0b0001_0000;
const CONTENT_SIZE: u8 = 0b0000_1000;
const CONTENT_CHECKSUM: u8 = 0b0000_0100;
/// In a block's length, that the block is not compressed.
const STORED_BLOCK: u32 = 1 << 31;
/// How far a match in a linked block can reach into the blocks before it.
const WINDOW_SIZE: usize = 64 * 1024;
/// The most bytes that a compressed byte can stand for: one more byte of a match's length.
const MAX_EXPANSION: usize = 255;

pub(crate) fn decompress_buffer(encoded: Buffer) -> Result<Buffer, ArrowError> {
    if encoded.is_empty() {
        return Ok(encoded);
    }
    let mut input = encoded.as_slice();
    let length = i64::from_le_bytes(take(&mut input)?);
    if length == -1 {
        return Ok(encoded.slice(size_of::<i64>()));
    }
    // An impossible length must not reserve gigabytes for a few hundred bytes.
    let length = usize::try_from(length)
        .ok()
        .filter(|length| *length <= input.len().saturating_mul(MAX_EXPANSION))
        .ok_or_else(|| invalid("impossible uncompressed length"))?;
    if length == 0 {
        return Ok(Buffer::default());
    }
    let mut output = MutableBuffer::try_with_capacity(length)
        .map_err(|_| ArrowError::MemoryError(format!("failed to allocate {length} bytes for an Arrow buffer")))?;
    decode_frame(input, &mut output, length)?;
    Ok(output.into())
}

/// Decodes the frame that `input` consists of into `output`, which has the capacity for the
/// `length` bytes that this has to result in.
fn decode_frame(mut input: &[u8], output: &mut MutableBuffer, length: usize) -> Result<(), ArrowError> {
    if take(&mut input)? != FRAME_MAGIC {
        return Err(invalid("not an LZ4 frame"));
    }
    let descriptor = input;
    let [flags, block_size] = take(&mut input)?;
    if flags & FIXED_FLAGS != VERSION_1 {
        return Err(invalid("unsupported frame flags"));
    }
    let max_block_length = match block_size {
        0x40 => 64 << 10,
        0x50 => 256 << 10,
        0x60 => 1 << 20,
        0x70 => 4 << 20,
        _ => return Err(invalid("unsupported block size")),
    };
    if flags & CONTENT_SIZE != 0 && u64::from_le_bytes(take(&mut input)?) != length as u64 {
        return Err(invalid("two different uncompressed lengths"));
    }
    let descriptor = descriptor.split_at(descriptor.len() - input.len()).0;
    let [_, expected, ..] = XxHash32::oneshot(0, descriptor).to_le_bytes();
    if take(&mut input)? != [expected] {
        return Err(invalid("wrong header checksum"));
    }

    let mut written = 0;
    loop {
        let header = u32::from_le_bytes(take(&mut input)?);
        if header == 0 {
            break;
        }
        let (block, rest) = input
            .split_at_checked((header & !STORED_BLOCK) as usize)
            .ok_or_else(|| invalid("truncated"))?;
        input = rest;
        if block.len() > max_block_length {
            return Err(invalid("too long a block"));
        }
        if flags & BLOCK_CHECKSUMS != 0 && take(&mut input)? != XxHash32::oneshot(0, block).to_le_bytes() {
            return Err(invalid("wrong block checksum"));
        }
        // Zeroed only now, so that a wrong length does not commit more memory than a block. What a
        // block left unused is not zeroed again.
        output.resize(written + max_block_length.min(length - written), 0);
        let (before, target) = output.split_at_mut(written);
        written += if header & STORED_BLOCK != 0 {
            let target = target.get_mut(..block.len()).ok_or_else(|| invalid("too much data"))?;
            target.copy_from_slice(block);
            block.len()
        } else {
            let window = if flags & INDEPENDENT_BLOCKS == 0 {
                before.split_at(before.len().saturating_sub(WINDOW_SIZE)).1
            } else {
                &[]
            };
            decompress_block(block, target, window).map_err(|error| invalid(&error.to_string()))?
        };
    }
    if flags & CONTENT_CHECKSUM != 0
        && take(&mut input)? != XxHash32::oneshot(0, output.split_at(written).0).to_le_bytes()
    {
        return Err(invalid("wrong content checksum"));
    }
    if written != length || !input.is_empty() {
        return Err(invalid("not the declared length"));
    }
    Ok(())
}

/// Decodes a compressed block, whose matches may reach into the `window` before it.
// `lz4_flex` is inlined here, and would be compiled for size in the caller.
#[inline(never)]
#[optimize(speed)]
fn decompress_block(block: &[u8], target: &mut [u8], window: &[u8]) -> Result<usize, DecompressError> {
    if window.is_empty() {
        lz4_flex::block::decompress_into(block, target)
    } else {
        lz4_flex::block::decompress_into_with_dict(block, target, window)
    }
}

fn take<const N: usize>(input: &mut &[u8]) -> Result<[u8; N], ArrowError> {
    let (head, rest) = input.split_first_chunk().ok_or_else(|| invalid("truncated"))?;
    *input = rest;
    Ok(*head)
}

#[cold]
fn invalid(what: &str) -> ArrowError {
    ipc_error(format!("invalid LZ4 buffer: {what}"))
}

#[cfg(test)]
mod tests;
