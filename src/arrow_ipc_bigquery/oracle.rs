//! Cross-checks of the in-tree Arrow IPC codec against `arrow-ipc`, an independent implementation.
//!
//! The Storage mocks use this crate's own [`writer`](super::writer) and [`reader`](super::reader),
//! so matching bugs in both could pass their round-trip tests. These tests exchange bytes with
//! `arrow-ipc` in both directions for every Arrow type used by BigQuery Storage Read and Storage
//! Write. `arrow-ipc` is a dev-dependency and is excluded from the shipped driver.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::builder::{Int64Builder, ListBuilder};
use arrow_array::types::IntervalDayTimeType;
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Decimal256Array, Float64Array,
    Int64Array, IntervalDayTimeArray, IntervalMonthDayNanoArray, IntervalYearMonthArray, ListArray, RecordBatch,
    StringArray, StructArray, Time64MicrosecondArray, TimestampMicrosecondArray,
};
use arrow_buffer::{Buffer, IntervalDayTime, IntervalMonthDayNano, NullBuffer, OffsetBuffer, i256};
use arrow_ipc::CompressionType;
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::{IpcWriteOptions, StreamWriter};
use arrow_schema::{DataType, Field, Fields, IntervalUnit, Schema, SchemaRef, TimeUnit};
use arrow_select::concat::concat_batches;

use super::reader::{decode_record_batch_message, decode_schema};
use crate::test_support::arrow::decimal_array;
use crate::test_support::grpc::ipc_messages;

/// Every Arrow type a BigQuery Storage Read result can carry, once, with one nesting layer.
pub(super) fn canonical_schema() -> SchemaRef {
    let nested = Fields::from(vec![
        Field::new("number", DataType::Int64, false),
        Field::new("text", DataType::Utf8, true),
    ]);
    let fields = vec![
        Field::new("bool", DataType::Boolean, true),
        Field::new("int64", DataType::Int64, true),
        Field::new("float64", DataType::Float64, true),
        Field::new("bytes", DataType::Binary, true),
        Field::new("string", DataType::Utf8, true).with_metadata(HashMap::from([(
            "ARROW:extension:name".to_owned(),
            "google:sqlType:json".to_owned(),
        )])),
        Field::new("date", DataType::Date32, true),
        Field::new("time", DataType::Time64(TimeUnit::Microsecond), true),
        Field::new(
            "timestamp",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
        Field::new("numeric", DataType::Decimal128(38, 9), true),
        Field::new("bignumeric", DataType::Decimal256(76, 38), true),
        Field::new("interval", DataType::Interval(IntervalUnit::MonthDayNano), true),
        Field::new("array", DataType::List(item_field()), true),
        Field::new("struct", DataType::Struct(nested), true),
    ];
    Arc::new(Schema::new_with_metadata(
        fields,
        HashMap::from([("schema-key".to_owned(), "schema-value".to_owned())]),
    ))
}

/// A populated three-row batch of [`canonical_schema`], one null in every column.
///
/// Values rather than an empty batch: an empty column has no value bytes, so a writer that
/// emitted a type's buffers in the wrong order would still match. Every column also carries a
/// null, because the validity buffer is the one buffer whose descriptor is emitted even when it
/// is empty, and a reader that mispaired it with the values would read the values as validity.
fn canonical_batch() -> RecordBatch {
    let schema = canonical_schema();
    let nested = match schema.field_with_name("struct").unwrap().data_type() {
        DataType::Struct(fields) => fields.clone(),
        other => unreachable!("the canonical struct column is a struct, got {other}"),
    };
    let columns: Vec<ArrayRef> = vec![
        Arc::new(BooleanArray::from(vec![Some(true), None, Some(false)])),
        Arc::new(Int64Array::from(vec![Some(i64::MIN), None, Some(7)])),
        Arc::new(Float64Array::from(vec![Some(-1.5), None, Some(2.25)])),
        Arc::new(BinaryArray::from_opt_vec(vec![
            Some(b"ab".as_slice()),
            None,
            Some(b"".as_slice()),
        ])),
        Arc::new(StringArray::from(vec![Some(r#"{"a":1}"#), None, Some("\u{1f600}")])),
        Arc::new(Date32Array::from(vec![Some(-1), None, Some(19_000)])),
        Arc::new(Time64MicrosecondArray::from(vec![Some(0), None, Some(86_399_999_999)])),
        Arc::new(
            TimestampMicrosecondArray::from(vec![Some(-1), None, Some(1_700_000_000_000_000)]).with_timezone("UTC"),
        ),
        decimal_array(Decimal128Array::from(vec![Some(-1_i128), None, Some(i128::MAX)]), 38, 9),
        decimal_array(
            Decimal256Array::from(vec![Some(i256::MINUS_ONE), None, Some(i256::MAX)]),
            76,
            38,
        ),
        Arc::new(IntervalMonthDayNanoArray::from(vec![
            Some(IntervalMonthDayNano::new(1, -2, 3)),
            None,
            Some(IntervalMonthDayNano::new(0, 0, i64::MIN)),
        ])),
        Arc::new(int64_list()),
        Arc::new(StructArray::new(
            nested,
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec![Some("a"), None, Some("ccc")])),
            ],
            Some(NullBuffer::from(vec![true, false, true])),
        )),
    ];
    RecordBatch::try_new(schema, columns).expect("the canonical fixture matches its schema")
}

/// The canonical `array` column: a nullable list whose items are themselves nullable.
fn int64_list() -> ListArray {
    let mut builder = ListBuilder::new(Int64Builder::new());
    builder.values().append_value(10);
    builder.values().append_null();
    builder.append(true);
    builder.append(false);
    builder.values().append_value(-30);
    builder.append(true);
    let list = builder.finish();
    // The builder names the item field `item` and marks it nullable, which is the canonical
    // shape; assert it rather than rebuilding the array, so a builder change is caught here.
    assert_eq!(list.data_type(), &DataType::List(item_field()));
    list
}

fn item_field() -> Arc<Field> {
    Arc::new(Field::new("item", DataType::Int64, true))
}

/// `LIST<STRUCT<..>>` and `STRUCT<LIST<..>>`, the two nesting shapes ingest can put on the wire.
///
/// The flat fixture above covers `LIST` and `STRUCT` one level deep. These are the combinations
/// where a buffer-order mistake is easiest to make and hardest to see, because the child's
/// buffers sit between the parent's in the body.
fn nested_batch() -> RecordBatch {
    let members = Fields::from(vec![
        Field::new("number", DataType::Int64, true),
        Field::new("text", DataType::Utf8, true),
    ]);
    let values = StructArray::new(
        members.clone(),
        vec![
            Arc::new(Int64Array::from(vec![Some(1), None, Some(3), Some(4)])),
            Arc::new(StringArray::from(vec![None, Some("b"), Some(""), Some("d")])),
        ],
        Some(NullBuffer::from(vec![true, true, false, true])),
    );
    let item = Arc::new(Field::new("item", DataType::Struct(members), true));
    let list_of_struct = ListArray::new(
        Arc::clone(&item),
        OffsetBuffer::new(vec![0, 2, 2, 4].into()),
        Arc::new(values),
        Some(NullBuffer::from(vec![true, false, true])),
    );

    let inner = ListArray::new(
        item_field(),
        OffsetBuffer::new(vec![0, 1, 1, 3].into()),
        Arc::new(Int64Array::from(vec![Some(9), None, Some(-9)])),
        Some(NullBuffer::from(vec![true, true, false])),
    );
    let struct_of_list = StructArray::new(
        Fields::from(vec![Field::new("items", DataType::List(item_field()), true)]),
        vec![Arc::new(inner) as ArrayRef],
        Some(NullBuffer::from(vec![false, true, true])),
    );

    RecordBatch::try_from_iter_with_nullable([
        ("list_of_struct", Arc::new(list_of_struct) as ArrayRef, true),
        ("struct_of_list", Arc::new(struct_of_list) as ArrayRef, true),
    ])
    .expect("the nested fixture is a valid batch")
}

/// Asserts that `arrow-ipc` reads what the in-tree writer makes of `batches`.
fn assert_arrow_ipc_decodes(schema: &SchemaRef, batches: &[RecordBatch]) {
    let (schema_message, batch_messages) = ipc_messages(schema, batches);
    let stream = [schema_message, batch_messages.concat()].concat();
    let reader = StreamReader::try_new(stream.as_slice(), None).expect("arrow-ipc parses the schema");
    assert_eq!(&reader.schema(), schema);
    let decoded: Result<Vec<_>, _> = reader.collect();
    assert_eq!(decoded.expect("arrow-ipc parses every batch"), batches);
}

/// Asserts that the in-tree reader reads what `arrow-ipc` makes of `batches`.
fn assert_decodes_arrow_ipc(schema: &SchemaRef, batches: &[RecordBatch], options: IpcWriteOptions) {
    let mut writer =
        StreamWriter::try_new_with_options(Vec::new(), schema, options).expect("arrow-ipc writes a schema");
    let decoded_schema = decode_schema(&std::mem::take(writer.get_mut())).expect("the schema message decodes");
    assert_eq!(&decoded_schema, schema);
    for batch in batches {
        writer.write(batch).expect("arrow-ipc writes the batch");
        let message = Buffer::from(std::mem::take(writer.get_mut()));
        let decoded = decode_record_batch_message(&message, Arc::clone(schema)).expect("the record batch decodes");
        assert_eq!(&decoded, batch);
    }
}

fn assert_both_directions_agree(schema: &SchemaRef, batches: &[RecordBatch]) {
    assert_arrow_ipc_decodes(schema, batches);
    assert_decodes_arrow_ipc(schema, batches, IpcWriteOptions::default());
}

/// Every Arrow type BigQuery Storage Read and Storage Write carry, checked against `arrow-ipc`.
///
/// The canonical stream runs through one reused [`Writer`](super::writer::Writer), whose scratch
/// must not carry over between batches. Its sliced batch has offsets rebased and unaligned bitmaps
/// repacked by the writer alone, so only `arrow-ipc` can say the result is Arrow IPC; its empty
/// batch must still declare every buffer the schema calls for. The nested fixture puts child
/// buffers between the parent's, where a traversal-order mistake is invisible to a
/// self-consistent round trip.
#[test]
fn every_canonical_layout_agrees_with_arrow_ipc() {
    let batch = canonical_batch();
    let canonical = [batch.clone(), batch.slice(1, 2), batch.slice(0, 0), batch.slice(2, 1)];
    for batches in [&canonical[..], &[nested_batch()], &[ingest_only_batch()]] {
        assert_both_directions_agree(&batches[0].schema(), batches);
    }
}

/// The same, one column at a time: a whole-batch comparison can be satisfied by two columns whose
/// mistakes cancel in the body, and per-column messages cannot.
#[test]
fn each_canonical_column_agrees_with_arrow_ipc() {
    let batch = canonical_batch();
    for (index, field) in batch.schema().fields().iter().enumerate() {
        let schema: SchemaRef = Arc::new(Schema::new(vec![field.as_ref().clone()]));
        let column = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::clone(batch.column(index))])
            .expect("one canonical column is a batch");
        assert_both_directions_agree(&schema, std::slice::from_ref(&column));
    }
}

/// The two canonical ingest types [`canonical_schema`] has no column for.
///
/// `canonical_schema` is a Storage Read result shape (`TIMESTAMP` with a zone, `INTERVAL` as
/// `MonthDayNano`). Ingest also accepts a zoneless `DATETIME` and the four-byte `YearMonth`
/// interval, whose width (4 bytes against 16) is where a length-per-element mistake would hide.
fn ingest_only_batch() -> RecordBatch {
    let year_month = IntervalYearMonthArray::from(vec![Some(14), None, Some(-25)]);
    let datetime = TimestampMicrosecondArray::from(vec![Some(i64::MIN + 1), None, Some(0)]);
    RecordBatch::try_from_iter_with_nullable([
        ("year_month", Arc::new(year_month) as ArrayRef, true),
        ("datetime", Arc::new(datetime) as ArrayRef, true),
    ])
    .expect("the ingest-only fixture is a valid batch")
}

/// Storage Read documents `INTERVAL` as any of the three Arrow units. Ingest sends the other two,
/// so only the reader takes `DayTime`.
#[test]
fn day_time_intervals_decode() {
    let interval = |days, milliseconds| Some(IntervalDayTime::new(days, milliseconds));
    let nested = ListArray::from_iter_primitive::<IntervalDayTimeType, _, _>([
        Some(vec![interval(7, 8), interval(-9, -10)]),
        None,
        Some(vec![None, interval(11, 12)]),
    ]);
    let flat = IntervalDayTimeArray::from(vec![interval(2, 3), None, interval(-4, -5)]);
    let batch = RecordBatch::try_from_iter([
        ("flat", Arc::new(flat) as ArrayRef),
        ("nested", Arc::new(nested) as ArrayRef),
    ])
    .expect("the interval fixture is a valid batch");
    assert_decodes_arrow_ipc(&batch.schema(), &[batch], IpcWriteOptions::default());
}

/// The compressed direction, which is the one Storage Read takes: every read session asks
/// BigQuery for `LZ4_FRAME` buffers. `arrow-ipc` stores a buffer behind the uncompressed sentinel
/// where LZ4 would grow it, as it does for every buffer of the three-row fixtures, so each fixture
/// is also repeated until its buffers compress.
#[test]
fn lz4_compressed_batches_decode() {
    for batch in [canonical_batch(), nested_batch()] {
        let schema = batch.schema();
        let repeated =
            concat_batches(&schema, std::iter::repeat_n(&batch, 1000)).expect("repeating a batch keeps its schema");
        let batches = [batch, repeated];
        let options = IpcWriteOptions::default()
            .try_with_compression(Some(CompressionType::LZ4_FRAME))
            .expect("arrow-ipc is built with LZ4");
        assert_decodes_arrow_ipc(&schema, &batches, options);
    }
}
