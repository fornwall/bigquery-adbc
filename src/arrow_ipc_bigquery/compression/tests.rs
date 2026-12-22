#![allow(clippy::cast_possible_truncation, reason = "the payloads only have to be bytes")]

use std::io::Write;

use lz4_flex::frame::{BlockMode, BlockSize, FrameEncoder, FrameInfo};

use super::*;

const PREFIX_LENGTH: usize = size_of::<i64>();

/// The length of `payload`, then its frame.
fn compressed(info: FrameInfo, payload: &[u8]) -> Vec<u8> {
    let mut encoder = FrameEncoder::with_frame_info(info, Vec::new());
    encoder.write_all(payload).unwrap();
    declaring(payload.len(), &encoder.finish().unwrap())
}

fn declaring(length: usize, frame: &[u8]) -> Vec<u8> {
    [&(length as u64).to_le_bytes(), frame].concat()
}

/// Several blocks of 64 KiB, where the later ones repeat the first.
fn compressible() -> Vec<u8> {
    let bytes = (0..200_000_u32).map(|index| b"Storage Read"[index as usize % 12] ^ (index / 70_000) as u8);
    bytes.collect()
}

/// Pseudo-random bytes, which LZ4 stores as they are.
fn incompressible() -> Vec<u8> {
    let mut state = 0x2545_f491_u32;
    let bytes = (0..100_000).map(|_| {
        state ^= state << 13;
        state ^= state >> 17;
        state ^= state << 5;
        state as u8
    });
    bytes.collect()
}

/// BigQuery sends independent blocks of 64 KiB without checksums, which is not documented.
#[test]
fn every_frame_layout_decodes() {
    // The first is a block that decodes to less than was zeroed for it, and then a stored one.
    let mixed = [vec![b'a'; 60_000], incompressible()].concat();
    for payload in [compressible(), incompressible(), mixed, vec![0; 1 << 20]] {
        for block_mode in [BlockMode::Independent, BlockMode::Linked] {
            for block_size in [
                BlockSize::Max64KB,
                BlockSize::Max256KB,
                BlockSize::Max1MB,
                BlockSize::Max4MB,
            ] {
                for checksums in [false, true] {
                    let info = FrameInfo::new()
                        .block_mode(block_mode)
                        .block_size(block_size)
                        .block_checksums(checksums)
                        .content_checksum(checksums)
                        .content_size(checksums.then_some(payload.len() as u64));
                    let decoded = decompress_buffer(compressed(info.clone(), &payload).into()).unwrap();
                    assert_eq!(decoded.as_slice(), payload, "{info:?}");
                }
            }
        }
    }
}

#[test]
fn uncompressed_and_empty_buffers_decode() {
    let stored = Buffer::from([&(-1_i64).to_le_bytes(), b"payload".as_slice()].concat());
    let decoded = decompress_buffer(stored.clone()).unwrap();
    assert_eq!(decoded.as_slice(), b"payload");
    assert_eq!(decoded.as_ptr(), stored[PREFIX_LENGTH..].as_ptr());
    for empty in [Vec::new(), declaring(0, b"")] {
        assert!(decompress_buffer(empty.into()).unwrap().is_empty());
    }
}

#[test]
fn malformed_buffers_are_refused() {
    let payload = compressible();
    let info = FrameInfo::new()
        .block_checksums(true)
        .content_checksum(true)
        .content_size(Some(payload.len() as u64));
    let valid = compressed(info, &payload);
    let plain = compressed(FrameInfo::new(), b"small")[PREFIX_LENGTH..].to_vec();
    // After the length: the magic number at 8, flags at 12, block size at 13, content size at 14,
    // header checksum at 22, and the length of the first block at 23.
    let block_length = u32::from_le_bytes(*valid[23..].first_chunk().unwrap()) as usize;
    let changed = |at: usize, bits: u8| {
        let mut changed = valid.clone();
        changed[at] ^= bits;
        changed
    };
    for (encoded, expected) in [
        (vec![1, 2, 3], "truncated"),
        (changed(8, 1), "not an LZ4 frame"),
        (changed(12, 0b1000_0000), "unsupported frame flags"),
        (changed(12, 0b0000_0010), "unsupported frame flags"),
        (changed(12, 0b0000_0001), "unsupported frame flags"),
        (changed(13, 0b0111_0000), "unsupported block size"),
        (changed(13, 0b1000_0000), "unsupported block size"),
        (changed(14, 1), "two different uncompressed lengths"),
        (changed(22, 1), "wrong header checksum"),
        (changed(26, 1), "truncated"),
        (changed(27 + block_length, 1), "wrong block checksum"),
        (changed(valid.len() - 1, 1), "wrong content checksum"),
        (valid[..valid.len() - 1].to_vec(), "truncated"),
        ([&valid[..], &[0]].concat(), "not the declared length"),
        (declaring(usize::MAX - 1, &plain), "impossible uncompressed length"),
        (
            declaring(255 * plain.len() + 1, &plain),
            "impossible uncompressed length",
        ),
        (declaring(6, &plain), "not the declared length"),
        (declaring(4, &plain), "too much data"),
        (declaring(5, &[&plain[..], &plain].concat()), "not the declared length"),
    ] {
        let error = decompress_buffer(encoded.into()).unwrap_err().to_string();
        assert_eq!(error, format!("Ipc error: invalid LZ4 buffer: {expected}"));
    }
    let mut long_block = compressed(FrameInfo::new().block_size(BlockSize::Max256KB), &incompressible());
    long_block[13] = 0x40;
    long_block[14] = XxHash32::oneshot(0, &long_block[12..14]).to_le_bytes()[1];
    let error = decompress_buffer(long_block.into()).unwrap_err().to_string();
    assert!(error.ends_with("too long a block"), "{error}");
    // A compressed block that has too much data, and one that is not LZ4.
    let zeros = compressed(FrameInfo::new(), &[0; 1000])[PREFIX_LENGTH..].to_vec();
    let mut garbage = zeros.clone();
    garbage[11..].fill(0xff);
    for encoded in [declaring(999, &zeros), declaring(1000, &garbage)] {
        assert!(decompress_buffer(encoded.into()).is_err());
    }
}

/// A declared length may be 255 times too large, so only a block more than what has been decoded is
/// written to.
#[test]
fn a_wrong_length_does_not_commit_memory() {
    for payload in [compressible(), incompressible()] {
        let encoded = compressed(FrameInfo::new().block_size(BlockSize::Max64KB), &payload);
        let mut output = MutableBuffer::new(0);
        decode_frame(&encoded[PREFIX_LENGTH..], &mut output, usize::MAX).unwrap_err();
        assert_eq!(&output[..payload.len()], payload);
        assert!(output.len() < payload.len() + (64 << 10));
    }
}
