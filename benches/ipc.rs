//! Microbenchmark for Storage API IPC metadata and body work, including nested arrays.

mod support;

use std::cell::RefCell;
use std::io::Write;
use std::sync::Arc;

use adbc_driver_bigquery::internals::{ipc_batch_encoder, ipc_decode_batch};
use arrow_array::{Array, ArrayRef, BooleanArray, Int64Array, ListArray, RecordBatch, StringArray, StructArray};
use arrow_buffer::{Buffer, OffsetBuffer};
use arrow_ipc::{
    BodyCompressionBuilder, CompressionType, MessageBuilder, MessageHeader, MetadataVersion, RecordBatchBuilder,
};
use arrow_schema::Field;
use flatbuffers::FlatBufferBuilder;
use lz4_flex::frame::FrameEncoder;

use support::{print_header, run_case};

const SHAPES: [(&str, u32); 3] = [("scalar", 0), ("nested", 1), ("deep", 3)];

fn main() {
    print_header();
    for rows in [1, 1024] {
        for (name, depth) in SHAPES {
            let batch = nested_batch(rows, depth);
            let message = encode(&batch);
            run_decode(&format!("{name}/decode"), &batch, &message.clone().into());
            run_decode(&format!("{name}/decode-misaligned"), &batch, &misaligned(&message));
            run_decode(&format!("{name}/decode-lz4"), &batch, &bigquery_lz4(&message).into());
            run_encode(&format!("{name}/encode"), &batch);
        }
    }
    // Ingest encodes windows of its input, whose offsets are not zero.
    for rows in [1024, 65_536] {
        for (name, depth) in SHAPES {
            run_encode(
                &format!("{name}/encode-sliced"),
                &nested_batch(rows + 1, depth).slice(1, rows),
            );
        }
    }
    for rows in [1024, 65_536, 1_048_576] {
        run_encode("boolean/encode-sliced", &boolean_batch(rows + 1).slice(1, rows));
    }
}

fn run_decode(name: &str, batch: &RecordBatch, message: &Buffer) {
    let decode = || ipc_decode_batch(message, batch.schema()).expect("the benchmark message decodes");
    assert_eq!(&decode(), batch);
    run_case(name, batch.num_rows(), || (), |()| decode());
}

fn run_encode(name: &str, batch: &RecordBatch) {
    let encoder = RefCell::new(ipc_batch_encoder());
    let encode = || encoder.borrow_mut()(batch).expect("the benchmark batch encodes");
    run_case(name, batch.num_rows(), || (), |()| encode());
}

fn encode(batch: &RecordBatch) -> Vec<u8> {
    ipc_batch_encoder()(batch).expect("the benchmark batch encodes")
}

/// `rows` rows with two scalar leaves below `depth` layers of `LIST<STRUCT>`, each list with two
/// elements. One leaf is nullable.
fn nested_batch(rows: usize, depth: u32) -> RecordBatch {
    let leaf_rows = rows * 2_usize.pow(depth);
    let numbers = Int64Array::from_iter((0..leaf_rows).map(|index| (!index.is_multiple_of(7)).then_some(42)));
    let text = StringArray::from_iter_values(std::iter::repeat_n("IPC value", leaf_rows));
    let mut batch = batch([("number", Arc::new(numbers) as ArrayRef), ("text", Arc::new(text))]);
    for _ in 0..depth {
        let values = Arc::new(StructArray::from(batch));
        let item = Arc::new(Field::new("item", values.data_type().clone(), false));
        let offsets = OffsetBuffer::from_lengths(std::iter::repeat_n(2, values.len() / 2));
        batch = self::batch([(
            "items",
            Arc::new(ListArray::new(item, offsets, values, None)) as ArrayRef,
        )]);
    }
    batch
}

/// A nullable column whose values and validity are both bitmaps.
fn boolean_batch(rows: usize) -> RecordBatch {
    let values =
        BooleanArray::from_iter((0..rows).map(|index| (!index.is_multiple_of(7)).then_some(index.is_multiple_of(3))));
    batch([("flag", Arc::new(values) as ArrayRef)])
}

fn batch<const N: usize>(columns: [(&str, ArrayRef); N]) -> RecordBatch {
    RecordBatch::try_from_iter(columns).expect("the benchmark columns agree")
}

/// `message` at an odd address. Storage Read's messages are slices of protobuf frames, so the
/// buffers within are rarely aligned, while a vector's allocation is.
fn misaligned(message: &[u8]) -> Buffer {
    let message = Buffer::from([&[0], message].concat()).slice(1);
    assert_ne!(message.as_ptr().align_offset(8), 0);
    message
}

/// `message`, an uncompressed record-batch message, with its buffers compressed as BigQuery
/// compresses them: each nonempty buffer becomes its length and one LZ4 frame of independent
/// 64 KiB blocks without checksums, with a block LZ4 cannot shrink stored verbatim. Unlike
/// `arrow-ipc`, BigQuery never falls back to the uncompressed sentinel.
fn bigquery_lz4(message: &[u8]) -> Vec<u8> {
    let (prefix, rest) = message
        .split_first_chunk::<8>()
        .expect("a framed message starts with its eight-byte prefix");
    let [_, _, _, _, a, b, c, d] = *prefix;
    let metadata_length = usize::try_from(u32::from_le_bytes([a, b, c, d])).expect("a u32 fits");
    let (metadata, body) = rest
        .split_at_checked(metadata_length)
        .expect("the writer wrote the metadata its prefix declares");
    let batch = arrow_ipc::root_as_message(metadata)
        .expect("the writer wrote a valid message")
        .header_as_record_batch()
        .expect("the message is a record batch");

    let mut compressed = Vec::new();
    let mut buffers = Vec::new();
    for buffer in batch.buffers().expect("a record batch lists its buffers") {
        let start = usize::try_from(buffer.offset()).expect("a valid buffer offset");
        let length = usize::try_from(buffer.length()).expect("a valid buffer length");
        let raw = body.get(start..start + length).expect("the buffer lies in the body");
        let offset = compressed.len();
        if !raw.is_empty() {
            compressed.extend_from_slice(&i64::try_from(length).expect("fits").to_le_bytes());
            let mut encoder = FrameEncoder::new(&mut compressed);
            encoder.write_all(raw).expect("writing to a vector cannot fail");
            encoder.finish().expect("writing to a vector cannot fail");
        }
        let written = compressed.len() - offset;
        compressed.resize(compressed.len().next_multiple_of(8), 0);
        buffers.push(arrow_ipc::Buffer::new(
            i64::try_from(offset).expect("fits"),
            i64::try_from(written).expect("fits"),
        ));
    }

    let mut builder = FlatBufferBuilder::new();
    let nodes: Vec<_> = batch
        .nodes()
        .expect("a record batch lists its nodes")
        .iter()
        .copied()
        .collect();
    let nodes = builder.create_vector(&nodes);
    let buffers = builder.create_vector(&buffers);
    let mut compression = BodyCompressionBuilder::new(&mut builder);
    compression.add_codec(CompressionType::LZ4_FRAME);
    let compression = compression.finish();
    let mut header = RecordBatchBuilder::new(&mut builder);
    header.add_length(batch.length());
    header.add_nodes(nodes);
    header.add_buffers(buffers);
    header.add_compression(compression);
    let header = header.finish();
    let mut envelope = MessageBuilder::new(&mut builder);
    envelope.add_version(MetadataVersion::V5);
    envelope.add_header_type(MessageHeader::RecordBatch);
    envelope.add_header(header.as_union_value());
    envelope.add_bodyLength(i64::try_from(compressed.len()).expect("fits"));
    let envelope = envelope.finish();
    builder.finish(envelope, None);

    let metadata = builder.finished_data();
    let padded = metadata.len().next_multiple_of(8);
    let mut framed = vec![0xff; 4];
    framed.extend_from_slice(&u32::try_from(padded).expect("fits").to_le_bytes());
    framed.extend_from_slice(metadata);
    framed.resize(8 + padded, 0);
    framed.extend_from_slice(&compressed);
    framed
}
