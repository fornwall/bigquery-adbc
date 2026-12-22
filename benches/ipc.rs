//! Microbenchmark for Storage API IPC metadata and body work, including nested arrays.

mod support;

use std::sync::Arc;

use adbc_driver_bigquery::internals::{ipc_decode_batch, ipc_encode_batch};
use arrow_array::{Array, ArrayRef, BooleanArray, Int64Array, ListArray, RecordBatch, StringArray, StructArray};
use arrow_buffer::{Buffer, OffsetBuffer};
use arrow_ipc::CompressionType;
use arrow_ipc::writer::{IpcWriteOptions, StreamWriter};
use arrow_schema::Field;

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
            run_decode(&format!("{name}/decode-lz4"), &batch, &encode_lz4(&batch).into());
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
    run_case(name, batch.num_rows(), || (), |()| encode(batch));
}

fn encode(batch: &RecordBatch) -> Vec<u8> {
    ipc_encode_batch(batch).expect("the benchmark batch encodes")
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

/// The message for `batch` with its buffers compressed by LZ4, as BigQuery sends them.
fn encode_lz4(batch: &RecordBatch) -> Vec<u8> {
    let options = IpcWriteOptions::default().try_with_compression(Some(CompressionType::LZ4_FRAME));
    let options = options.expect("LZ4 is a compression of the current format");
    let mut writer =
        StreamWriter::try_new_with_options(Vec::new(), &batch.schema(), options).expect("the benchmark schema encodes");
    // Drops the schema message.
    writer.get_mut().clear();
    writer.write(batch).expect("the benchmark batch encodes");
    std::mem::take(writer.get_mut())
}
