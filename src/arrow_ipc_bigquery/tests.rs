//! `arrow-ipc` is the independent implementation that these tests compare with. The Storage mocks
//! use the driver's own reader and writer, which could have matching errors.

#![allow(
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    reason = "the lengths of the tests' messages are small"
)]

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::builder::{Int64Builder, ListBuilder};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Decimal256Array, DictionaryArray,
    Float64Array, Int64Array, IntervalDayTimeArray, IntervalMonthDayNanoArray, IntervalYearMonthArray, ListArray,
    RecordBatch, StringArray, StructArray, Time64MicrosecondArray, TimestampMicrosecondArray, new_empty_array,
    new_null_array,
};
use arrow_buffer::{Buffer, IntervalDayTime, IntervalMonthDayNano, NullBuffer, OffsetBuffer, i256};
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::{IpcWriteOptions, StreamWriter};
use arrow_ipc::{CompressionType, FieldArgs, FieldNode, MessageHeader, SchemaArgs, Type};
use arrow_schema::{ArrowError, DataType, Field, Fields, IntervalUnit, Schema, SchemaRef, TimeUnit};
use arrow_select::concat::concat_batches;
use flatbuffers_arrow_ipc::{FlatBufferBuilder, UnionWIPOffset, WIPOffset};

use super::reader::{decode_record_batch_message, decode_schema};
use super::writer::{PlannedBatch, encode_schema};
use crate::test_support::arrow::{decimal_array, ipc_schema};
use crate::test_support::grpc::ipc_messages;
use crate::types::MAX_SCHEMA_NESTING_DEPTH;

/// The end of a stream.
const END_MARKER: [u8; 8] = [0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0];

// The schema of a read session and a response of it, for a table with three rows and every
// GoogleSQL type, nulls, empty and nested arrays, and a STRING column that compresses.
const BIGQUERY_SCHEMA: &[u8] = include_bytes!("testdata/all_types_lz4_schema.arrow");
const BIGQUERY_BATCH: &[u8] = include_bytes!("testdata/all_types_lz4_batch.arrow");

/// BigQuery compresses even what LZ4 cannot shrink, unlike `arrow-ipc`.
#[test]
fn what_bigquery_sends_decodes() {
    let schema = decode_schema(BIGQUERY_SCHEMA).unwrap();
    let batch = decode_record_batch_message(&BIGQUERY_BATCH.into(), schema.clone()).unwrap();

    let stream = [BIGQUERY_SCHEMA, BIGQUERY_BATCH].concat();
    let mut expected = StreamReader::try_new(stream.as_slice(), None).unwrap();
    assert_eq!(expected.schema(), schema);
    assert_eq!(expected.next().unwrap().unwrap(), batch);

    let labels = StringArray::from(vec![Some("\u{e9}\u{1f600}"), Some("first"), None]);
    let texts = StringArray::from(vec!["compressible ".repeat(40); 3]);
    for (name, expected) in [("label", labels), ("text", texts)] {
        assert_eq!(batch.column_by_name(name).unwrap().as_ref(), &expected as &dyn Array);
    }
}

fn batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
    RecordBatch::try_from_iter_with_nullable(columns.into_iter().map(|(name, array)| (name, array, true))).unwrap()
}

fn int64_lists() -> ArrayRef {
    let mut lists = ListBuilder::new(Int64Builder::new());
    lists.append_value([Some(10), None]);
    lists.append_null();
    lists.append_value([Some(-30)]);
    Arc::new(lists.finish())
}

/// Every type that both Storage Read and Storage Write use, with a null in each.
fn canonical_batch() -> RecordBatch {
    let members = Fields::from(vec![
        Field::new("number", DataType::Int64, false),
        Field::new("text", DataType::Utf8, true),
    ]);
    let records = StructArray::new(
        members,
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec![Some("a"), None, Some("ccc")])),
        ],
        Some(NullBuffer::from(vec![true, false, true])),
    );
    let intervals = [
        IntervalMonthDayNano::new(1, -2, 3),
        IntervalMonthDayNano::new(0, 0, i64::MIN),
    ];
    let timestamps = TimestampMicrosecondArray::from(vec![Some(-1), None, Some(1_700_000_000_000_000)]);
    let numeric = Decimal128Array::from(vec![Some(-1), None, Some(i128::MAX)]);
    let bignumeric = Decimal256Array::from(vec![Some(i256::MINUS_ONE), None, Some(i256::MAX)]);
    let batch = batch(vec![
        (
            "bool",
            Arc::new(BooleanArray::from(vec![Some(true), None, Some(false)])),
        ),
        ("int64", Arc::new(Int64Array::from(vec![Some(i64::MIN), None, Some(7)]))),
        (
            "float64",
            Arc::new(Float64Array::from(vec![Some(-1.5), None, Some(2.25)])),
        ),
        (
            "bytes",
            Arc::new(BinaryArray::from(vec![Some(b"ab".as_slice()), None, Some(b"")])),
        ),
        (
            "string",
            Arc::new(StringArray::from(vec![Some("{}"), None, Some("\u{1f600}")])),
        ),
        ("date", Arc::new(Date32Array::from(vec![Some(-1), None, Some(19_000)]))),
        (
            "time",
            Arc::new(Time64MicrosecondArray::from(vec![Some(0), None, Some(86_399_999_999)])),
        ),
        ("datetime", Arc::new(timestamps.clone())),
        ("timestamp", Arc::new(timestamps.with_timezone("UTC"))),
        ("numeric", decimal_array(numeric, 38, 9)),
        ("bignumeric", decimal_array(bignumeric, 76, 38)),
        (
            "interval",
            Arc::new(IntervalMonthDayNanoArray::from(vec![
                Some(intervals[0]),
                None,
                Some(intervals[1]),
            ])),
        ),
        (
            "months",
            Arc::new(IntervalYearMonthArray::from(vec![Some(14), None, Some(-25)])),
        ),
        ("array", int64_lists()),
        ("struct", Arc::new(records)),
    ]);
    let (schema, columns, _) = batch.into_parts();
    let mut fields: Vec<_> = schema.fields().iter().map(|field| field.as_ref().clone()).collect();
    let extension = HashMap::from([("ARROW:extension:name".to_owned(), "google:sqlType:json".to_owned())]);
    fields[4] = fields[4].clone().with_metadata(extension);
    let metadata = HashMap::from([
        ("key".to_owned(), "value".to_owned()),
        ("empty".to_owned(), String::new()),
    ]);
    RecordBatch::try_new(Arc::new(Schema::new_with_metadata(fields, metadata)), columns).unwrap()
}

/// Lists of records and records with lists, whose buffers are between those of their parents.
fn nested_batch() -> RecordBatch {
    let records = StructArray::try_from(vec![
        (
            "number",
            Arc::new(Int64Array::from(vec![Some(1), None, Some(3), Some(4)])) as ArrayRef,
        ),
        (
            "text",
            Arc::new(StringArray::from(vec![None, Some("b"), Some(""), Some("d")])),
        ),
    ]);
    let records = records.unwrap();
    let item = Arc::new(Field::new("item", records.data_type().clone(), true));
    let nulls = Some(NullBuffer::from(vec![true, false, true]));
    let lists = ListArray::new(
        item,
        OffsetBuffer::from_lengths([2, 0, 2]),
        Arc::new(records),
        nulls.clone(),
    );
    let items = Arc::new(Field::new("items", int64_lists().data_type().clone(), true));
    let records = StructArray::new(vec![items].into(), vec![int64_lists()], nulls);
    batch(vec![("lists", Arc::new(lists)), ("records", Arc::new(records))])
}

fn repeated(batch: &RecordBatch, count: usize) -> RecordBatch {
    concat_batches(batch.schema_ref(), std::iter::repeat_n(batch, count)).unwrap()
}

/// The lengths of the buffers of a message, which have to follow each other in its body.
fn buffer_lengths(message: &[u8]) -> Vec<i64> {
    let metadata_length = u32::from_le_bytes(message[4..8].try_into().unwrap()) as usize;
    let (metadata, body) = message[8..].split_at(metadata_length);
    assert_eq!((message.len() - body.len()) % 64, 0);
    let metadata = arrow_ipc::root_as_message(metadata).unwrap();
    let buffers = metadata.header_as_record_batch().unwrap().buffers().unwrap();
    let mut end = 0;
    for buffer in buffers {
        assert_eq!(buffer.offset(), end);
        end += buffer.length().cast_unsigned().next_multiple_of(64) as i64;
    }
    assert_eq!(body.len() as i64, end);
    buffers.iter().map(|buffer| buffer.length()).collect()
}

fn assert_arrow_ipc_decodes(batches: &[RecordBatch]) {
    let schema = batches[0].schema();
    let (mut stream, messages) = ipc_messages(&schema, batches);
    for (batch, message) in batches.iter().zip(&messages) {
        assert_eq!(PlannedBatch::new(batch).unwrap().framed_size(), message.len());
        buffer_lengths(message);
    }
    stream.extend(messages.concat());
    let reader = StreamReader::try_new(stream.as_slice(), None).unwrap();
    assert_eq!(reader.schema(), schema);
    assert_eq!(reader.collect::<Result<Vec<_>, _>>().unwrap(), batches);
}

fn assert_decodes_arrow_ipc(batches: &[RecordBatch], compression: Option<CompressionType>) {
    let schema = batches[0].schema();
    let options = IpcWriteOptions::default().try_with_compression(compression).unwrap();
    let mut writer = StreamWriter::try_new_with_options(Vec::new(), &schema, options).unwrap();
    assert_eq!(decode_schema(&std::mem::take(writer.get_mut())).unwrap(), schema);
    for batch in batches {
        writer.write(batch).unwrap();
        let message = Buffer::from(std::mem::take(writer.get_mut()));
        assert_eq!(&decode_record_batch_message(&message, schema.clone()).unwrap(), batch);
    }
}

/// Slices have offsets that do not start at 0, and bitmaps that do not start at a byte.
#[test]
fn every_layout_agrees_with_arrow_ipc() {
    for batch in [canonical_batch(), nested_batch()] {
        let large = repeated(&batch, 500);
        let mut batches = vec![batch.clone(), batch.slice(0, 0), batch.slice(2, 1), large.clone()];
        for first in 1..9 {
            batches.extend([0, 1, 7, 8, 9, 1023, 1024, 1025].map(|length| large.slice(first, length)));
        }
        assert_arrow_ipc_decodes(&batches);
        assert_decodes_arrow_ipc(&batches, None);
        assert_decodes_arrow_ipc(&batches, Some(CompressionType::LZ4_FRAME));
    }
}

/// Storage Read is documented to have this unit too, which Storage Write does not use.
#[test]
fn day_time_intervals_decode() {
    let intervals = vec![
        Some(IntervalDayTime::new(2, 3)),
        None,
        Some(IntervalDayTime::new(-4, -5)),
    ];
    let batch = batch(vec![("interval", Arc::new(IntervalDayTimeArray::from(intervals)))]);
    assert_decodes_arrow_ipc(&[batch], None);
}

/// A response is a slice of an HTTP body, so its buffers are at any address.
#[test]
fn a_message_at_an_odd_address_decodes() {
    for batch in [canonical_batch(), nested_batch()] {
        let (_, messages) = ipc_messages(batch.schema_ref(), std::slice::from_ref(&batch));
        let message = Buffer::from([&[0], messages[0].as_slice()].concat()).slice(1);
        assert_ne!(message.as_ptr().align_offset(8), 0);
        assert_eq!(decode_record_batch_message(&message, batch.schema()).unwrap(), batch);
    }
}

/// Arrow requires an offset even for no values, and lets the bitmap of an array without nulls be
/// empty.
#[test]
fn empty_and_null_free_arrays_have_the_required_buffers() {
    let lengths = |array: ArrayRef| buffer_lengths(&PlannedBatch::new(&batch(vec![("a", array)])).unwrap().write());
    let lists = nested_batch().column(0).clone();
    assert_eq!(lengths(new_empty_array(lists.data_type())), [0, 4, 0, 0, 0, 0, 4, 0]);
    let flags = BooleanArray::new(vec![true; 9].into(), Some(NullBuffer::new_valid(9)));
    assert_eq!(lengths(Arc::new(flags.slice(1, 8))), [0, 1]);
}

fn list_of(data_type: DataType) -> DataType {
    DataType::List(Arc::new(Field::new("item", data_type, true)))
}

fn struct_of(data_type: DataType) -> DataType {
    DataType::Struct(vec![Field::new("member", data_type, true)].into())
}

fn one_column(data_type: DataType) -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("column", data_type, true)]))
}

#[test]
fn types_that_ingest_does_not_result_in_are_not_encoded() {
    for data_type in [
        DataType::Int32,
        DataType::Time64(TimeUnit::Nanosecond),
        DataType::Timestamp(TimeUnit::Nanosecond, None),
        DataType::Interval(IntervalUnit::DayTime),
        DataType::Utf8View,
        DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
    ] {
        for column in [data_type.clone(), struct_of(list_of(data_type.clone()))] {
            let schema = one_column(column.clone());
            let batch = RecordBatch::try_new(schema.clone(), vec![new_null_array(&column, 3)]).unwrap();
            for error in [
                encode_schema(&schema).unwrap_err(),
                PlannedBatch::new(&batch).err().unwrap(),
            ] {
                assert_eq!(
                    error.to_string(),
                    format!("Not yet implemented: Arrow IPC encoding of noncanonical BigQuery ingest type {data_type}")
                );
            }
        }
    }
}

/// CSV seeds have types that read sessions do not have, and that no batch can be decoded with.
#[test]
fn types_of_csv_seeds_decode_in_schemas_only() {
    for data_type in [
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::UInt8,
        DataType::UInt16,
        DataType::UInt32,
        DataType::UInt64,
        DataType::Float16,
        DataType::Float32,
        DataType::LargeBinary,
        DataType::BinaryView,
        DataType::FixedSizeBinary(4),
        DataType::LargeUtf8,
        DataType::Utf8View,
        DataType::Date64,
        DataType::Time32(TimeUnit::Second),
        DataType::Time32(TimeUnit::Millisecond),
        DataType::Time64(TimeUnit::Nanosecond),
        DataType::Timestamp(TimeUnit::Second, None),
        DataType::Timestamp(TimeUnit::Millisecond, None),
        DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
        DataType::Decimal32(7, 2),
        DataType::Decimal64(16, 4),
    ] {
        let schema = one_column(data_type.clone());
        assert_eq!(decode_schema(&ipc_schema(&schema)).unwrap(), schema);
        let error = decode_arrays(&schema, 0, &[(0, 0)], &[b""]).unwrap_err();
        assert_eq!(
            error.to_string(),
            format!("Not yet implemented: unsupported Arrow IPC array type {data_type}")
        );
    }
}

/// A read session with such a schema has to fall back to REST, which this error results in.
#[test]
fn other_types_are_not_implemented() {
    let dictionary = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
    let large_list = DataType::LargeList(Arc::new(Field::new("item", DataType::Int64, true)));
    for (data_type, expected) in [
        (DataType::Null, "has an unsupported Arrow IPC type 1"),
        (
            DataType::Duration(TimeUnit::Second),
            "has an unsupported Arrow IPC type 18",
        ),
        (large_list, "has an unsupported Arrow IPC type 21"),
        (dictionary, "is dictionary-encoded"),
    ] {
        let error = decode_schema(&ipc_schema(&one_column(data_type))).unwrap_err();
        assert_eq!(
            error.to_string(),
            format!("Not yet implemented: field \"column\" {expected}")
        );
    }

    // A 16-bit time unit is the start of a 32-bit parameter.
    for (type_type, parameters, expected) in [
        (Type::Int, &[7][..], "integer width 7"),
        (Type::Time, &[2, 32], "width for its time unit 32"),
        (Type::Decimal, &[256, 0, 128], "decimal precision 256"),
        (Type::Decimal, &[38, 128, 128], "decimal scale 128"),
        (Type::Decimal, &[38, 0, 96], "decimal width 96"),
    ] {
        let message = schema_message(|builder| {
            let type_ = Some(type_table(builder, parameters));
            let field = FieldArgs {
                type_type,
                type_,
                ..Default::default()
            };
            vec![arrow_ipc::Field::create(builder, &field)]
        });
        assert_eq!(
            decode_schema(&message).unwrap_err().to_string(),
            format!("Not yet implemented: field \"\" has an unsupported Arrow IPC {expected}")
        );
    }
}

fn type_table(builder: &mut FlatBufferBuilder<'_>, parameters: &[i32]) -> WIPOffset<UnionWIPOffset> {
    let start = builder.start_table();
    for (slot, parameter) in (4..).step_by(2).zip(parameters) {
        builder.push_slot_always(slot, *parameter);
    }
    builder.end_table(start).as_union_value()
}

/// A message that `arrow-ipc` has the bindings for, but would not write.
fn message(
    mut builder: FlatBufferBuilder<'_>,
    header_type: MessageHeader,
    header: WIPOffset<UnionWIPOffset>,
    body: &[u8],
) -> Vec<u8> {
    let message = arrow_ipc::MessageArgs {
        version: arrow_ipc::MetadataVersion::V5,
        header_type,
        header: Some(header),
        bodyLength: body.len() as i64,
        custom_metadata: None,
    };
    let message = arrow_ipc::Message::create(&mut builder, &message);
    builder.finish(message, None);
    let metadata = builder.finished_data();
    [&[0xff; 4], &(metadata.len() as u32).to_le_bytes(), metadata, body].concat()
}

type FieldOffset = WIPOffset<arrow_ipc::Field<'static>>;

fn schema_message(fields: impl FnOnce(&mut FlatBufferBuilder<'static>) -> Vec<FieldOffset>) -> Vec<u8> {
    let mut builder = FlatBufferBuilder::new();
    let fields = fields(&mut builder);
    let fields = Some(builder.create_vector(&fields));
    let schema = SchemaArgs {
        fields,
        ..Default::default()
    };
    let schema = arrow_ipc::Schema::create(&mut builder, &schema).as_union_value();
    message(builder, MessageHeader::Schema, schema, b"")
}

fn batch_message(
    rows: i64,
    nodes: &[(i64, i64)],
    regions: &[(i64, i64)],
    codec: Option<CompressionType>,
    body: &[u8],
) -> Buffer {
    let mut builder = FlatBufferBuilder::new();
    let nodes: Vec<_> = nodes.iter().map(|node| FieldNode::new(node.0, node.1)).collect();
    let regions: Vec<_> = regions
        .iter()
        .map(|region| arrow_ipc::Buffer::new(region.0, region.1))
        .collect();
    let compression = codec.map(|codec| {
        let compression = arrow_ipc::BodyCompressionArgs {
            codec,
            ..Default::default()
        };
        arrow_ipc::BodyCompression::create(&mut builder, &compression)
    });
    let batch = arrow_ipc::RecordBatchArgs {
        length: rows,
        nodes: Some(builder.create_vector(&nodes)),
        buffers: Some(builder.create_vector(&regions)),
        compression,
        ..Default::default()
    };
    let batch = arrow_ipc::RecordBatch::create(&mut builder, &batch).as_union_value();
    message(builder, MessageHeader::RecordBatch, batch, body).into()
}

fn decode_arrays(
    schema: &SchemaRef,
    rows: i64,
    nodes: &[(i64, i64)],
    buffers: &[&[u8]],
) -> Result<RecordBatch, ArrowError> {
    let mut body = Vec::new();
    let regions = buffers.iter().map(|buffer| {
        body.resize(body.len().next_multiple_of(8), 0);
        body.extend_from_slice(buffer);
        ((body.len() - buffer.len()) as i64, buffer.len() as i64)
    });
    let regions: Vec<_> = regions.collect();
    decode_record_batch_message(&batch_message(rows, nodes, &regions, None, &body), schema.clone())
}

#[test]
fn malformed_arrays_are_refused() {
    let int32s = |values: &[i32]| values.iter().flat_map(|value| value.to_le_bytes()).collect::<Vec<_>>();
    let text = |offsets: &[u8], values: &[u8]| {
        decode_arrays(&one_column(DataType::Utf8), 2, &[(2, 0)], &[b"", offsets, values])
    };
    let ragged = [int32s(&[0, 2, 3]), vec![1]].concat();
    let decoded = text(&ragged, "\u{e9}a".as_bytes()).unwrap();
    assert_eq!(
        decoded.column(0).as_ref(),
        &StringArray::from(vec!["\u{e9}", "a"]) as &dyn Array
    );
    for (offsets, values, expected) in [
        (vec![], "", "missing offsets"),
        (int32s(&[0, 1, 1])[..11].to_vec(), "a", "missing offsets"),
        (int32s(&[-1, 0, 1]), "a", "decreasing or negative offsets"),
        (int32s(&[0, 1, 0]), "a", "decreasing or negative offsets"),
        (int32s(&[0, 1, 2]), "a", "exceeds length of values"),
        (int32s(&[0, 1, 2]), "\u{e9}", "Split UTF-8 codepoint"),
    ] {
        let error = text(&offsets, values.as_bytes()).unwrap_err().to_string();
        assert!(error.starts_with("Ipc error: column \"column\": "), "{error}");
        assert!(error.contains(expected), "{error}");
    }
    assert!(
        text(&int32s(&[0, 1, 1]), b"\xff")
            .unwrap_err()
            .to_string()
            .contains("non UTF-8")
    );

    let list = |offsets: &[i32], items| {
        let schema = one_column(list_of(DataType::Int64));
        decode_arrays(
            &schema,
            2,
            &[(2, 0), (items, 0)],
            &[b"", &int32s(offsets), b"", &[0; 16]],
        )
    };
    assert!(list(&[0, 1, 2], 2).is_ok());
    for (offsets, items) in [
        ([0, 1, 3], 2),
        ([0, 1, 2], 1),
        ([0, 1, 2], 3),
        ([0, 1, 2], i64::MAX),
        ([0, 2, 1], 2),
    ] {
        assert!(list(&offsets, items).is_err());
    }

    let numbers =
        |rows, node, validity: &[u8]| decode_arrays(&one_column(DataType::Int64), rows, &[node], &[validity, &[0; 72]]);
    for (rows, node, validity, expected) in [
        (9, (9, 0), &b""[..], None),
        (9, (9, 1), b"\xff\x00", None),
        (9, (9, 1), b"\xff", Some("truncated validity")),
        (9, (9, 1), b"\xff\x01", Some("wrong null count")),
        (9, (9, -1), b"\xff\x01", Some("an invalid length or no array")),
        (-1, (9, 0), b"", Some("a negative number of rows")),
        (8, (9, 0), b"", Some("row count")),
    ] {
        match (numbers(rows, node, validity), expected) {
            (Ok(decoded), None) => assert_eq!(decoded.column(0).null_count() as i64, node.1),
            (decoded, expected) => {
                let error = decoded.unwrap_err().to_string();
                assert!(error.contains(expected.unwrap()), "{error}");
            }
        }
    }

    // A record with children of another length, or with nulls where there must not be any.
    let member = Field::new("member", DataType::Boolean, false);
    let schema = one_column(DataType::Struct(vec![member].into()));
    let record = |child, validity: &[u8]| decode_arrays(&schema, 2, &[(2, 0), child], &[b"", validity, b"\0"]);
    assert!(record((2, 0), b"").is_ok());
    assert!(record((1, 0), b"").is_err());
    assert!(record((2, 1), b"\x01").is_err());
}

/// Were buffers to overlap, a small message could have any number of large ones.
#[test]
fn buffers_have_to_follow_each_other() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, true),
        Field::new("b", DataType::Int64, true),
    ]));
    let decode = |regions: &[_], nodes| {
        let message = batch_message(1, &vec![(1, 0); nodes], regions, None, &[0; 64]);
        decode_record_batch_message(&message, schema.clone()).map_err(|error| error.to_string())
    };
    for regions in [[(0, 0), (0, 8), (0, 0), (8, 8)], [(0, 0), (4, 8), (64, 0), (16, 8)]] {
        decode(&regions, 2).unwrap();
    }
    let no_buffer = "Ipc error: column \"b\": Ipc error: malformed Arrow IPC message: an invalid length or no buffer";
    for (regions, nodes, expected) in [
        (vec![(0, 0), (0, 8), (0, 0), (0, 8)], 2, "overlapping buffers"),
        (vec![(0, 0), (0, 16), (0, 0), (8, 8)], 2, "overlapping buffers"),
        (vec![(0, 0), (8, 8), (0, 0), (0, 8)], 2, "overlapping buffers"),
        (vec![(0, 0), (0, 8), (0, 0), (57, 8)], 2, "buffer outside the body"),
        (
            vec![(0, 0), (0, 8), (0, 0), (8, i64::MAX)],
            2,
            "buffer outside the body",
        ),
        (vec![(0, 0), (0, 8), (0, 0), (-1, 8)], 2, no_buffer),
        (vec![(0, 0), (0, 8), (0, 0)], 2, no_buffer),
        (
            vec![(0, 0), (0, 8), (0, 0), (8, 8), (16, 8)],
            2,
            "more arrays than the schema has",
        ),
        (
            vec![(0, 0), (0, 8), (0, 0), (8, 8)],
            3,
            "more arrays than the schema has",
        ),
        (vec![(0, 0), (0, 8), (0, 0), (8, 8)], 1, "an invalid length or no array"),
    ] {
        let error = decode(&regions, nodes).unwrap_err();
        assert!(error.contains(expected), "{error}");
    }
}

#[test]
fn only_lz4_is_decompressed() {
    let decode = |codec| {
        let message = batch_message(0, &[], &[], codec, b"");
        decode_record_batch_message(&message, Arc::new(Schema::empty()))
    };
    for codec in [None, Some(CompressionType::LZ4_FRAME)] {
        assert_eq!(decode(codec).unwrap().num_rows(), 0);
    }
    for codec in [CompressionType::ZSTD, CompressionType(-2)] {
        let error = decode(Some(codec)).unwrap_err();
        assert!(matches!(error, ArrowError::NotYetImplemented(_)), "{error}");
    }
}

#[test]
fn a_message_has_to_be_complete_and_alone() {
    let expected = canonical_batch();
    let schema = expected.schema();
    let stream = ipc_schema(&schema);
    let schema_message = stream.strip_suffix(&END_MARKER).unwrap();
    let (_, messages) = ipc_messages(&schema, std::slice::from_ref(&expected));
    let batch_message = messages[0].as_slice();
    let decode_batch = |message: &[u8]| decode_record_batch_message(&message.into(), schema.clone());

    // Arrow before 0.15 left out the first four bytes of a message and of the end marker.
    let old = &schema_message[4..];
    for message in [&stream, schema_message, old, &[old, &[0; 4]].concat()] {
        assert_eq!(decode_schema(message).unwrap(), schema);
    }
    for message in [batch_message, &batch_message[4..]] {
        assert_eq!(decode_batch(message).unwrap(), expected);
    }

    for message in [
        &stream[..stream.len() - 6],
        &schema_message[..schema_message.len() - 1],
        &schema_message[..3],
        &END_MARKER,
        &[0xff; 8],
        b"",
        batch_message,
        &[schema_message, batch_message].concat(),
        &[&stream, &END_MARKER[..]].concat(),
    ] {
        assert!(decode_schema(message).is_err());
    }
    for message in [
        &batch_message[..batch_message.len() - 1],
        &[batch_message, &[0]].concat(),
        &END_MARKER,
        schema_message,
    ] {
        assert!(decode_batch(message).is_err());
    }

    let dictionary: DictionaryArray<arrow_array::types::Int32Type> = ["value"].into_iter().collect();
    let batch = batch(vec![("column", Arc::new(dictionary))]);
    let mut writer = StreamWriter::try_new(Vec::new(), batch.schema_ref()).unwrap();
    writer.get_mut().clear();
    writer.write(&batch).unwrap();
    let error = decode_batch(writer.get_ref()).unwrap_err();
    assert!(matches!(error, ArrowError::NotYetImplemented(_)), "{error}");
}

/// A stack overflow would end the process. The REST counterpart is
/// `connection::tests::table_schema::a_schema_nested_too_deeply_is_an_error`.
#[test]
fn schemas_nested_too_deeply_are_refused() {
    let nested = |depth| one_column((1..depth).fold(DataType::Utf8, |data_type, _| struct_of(data_type)));
    let deepest = nested(MAX_SCHEMA_NESTING_DEPTH);
    assert_eq!(decode_schema(&ipc_schema(&deepest)).unwrap(), deepest);
    let error = decode_schema(&ipc_schema(&nested(MAX_SCHEMA_NESTING_DEPTH + 1))).unwrap_err();
    assert!(error.to_string().contains("nested too deeply"), "{error}");
}

#[test]
fn a_type_has_to_have_its_children() {
    for (type_type, children, valid) in [
        (Type::List, 0, false),
        (Type::List, 1, true),
        (Type::List, 2, false),
        (Type::Struct_, 0, true),
        (Type::Struct_, 2, true),
        (Type::Bool, 0, true),
        (Type::Bool, 1, false),
    ] {
        let message = schema_message(|builder| {
            let mut field = FieldArgs {
                type_type: Type::Bool,
                type_: Some(type_table(builder, &[])),
                ..Default::default()
            };
            let child = arrow_ipc::Field::create(builder, &field);
            field.type_type = type_type;
            field.children = Some(builder.create_vector(&vec![child; children]));
            vec![arrow_ipc::Field::create(builder, &field)]
        });
        assert_eq!(decode_schema(&message).is_ok(), valid, "{type_type:?} with {children}");
    }
}

/// Offsets may point to the same table or string any number of times, so that a kilobyte could
/// describe billions of fields, or 80 KiB hundreds of megabytes of names.
#[test]
fn aliased_offsets_cannot_expand_a_schema() {
    let nested = schema_message(|builder| {
        let mut field = FieldArgs {
            type_type: Type::Struct_,
            type_: Some(type_table(builder, &[])),
            ..Default::default()
        };
        for _ in 0..20 {
            let child = arrow_ipc::Field::create(builder, &field);
            field.children = Some(builder.create_vector(&[child; 8]));
        }
        vec![arrow_ipc::Field::create(builder, &field)]
    });
    // One field `count` times, which has the same long string in one of the three places.
    let strings = |place, count| {
        schema_message(|builder| {
            let long = Some(builder.create_string(&"x".repeat(64 << 10)));
            let timezone = arrow_ipc::TimestampArgs {
                timezone: long.filter(|_| place == 0),
                ..Default::default()
            };
            let type_ = Some(arrow_ipc::Timestamp::create(builder, &timezone).as_union_value());
            let metadata = arrow_ipc::KeyValueArgs {
                key: long.filter(|_| place == 1),
                value: None,
            };
            let metadata = arrow_ipc::KeyValue::create(builder, &metadata);
            let field = FieldArgs {
                name: long.filter(|_| place == 2),
                type_type: Type::Timestamp,
                type_,
                custom_metadata: Some(builder.create_vector(&[metadata])),
                ..Default::default()
            };
            vec![arrow_ipc::Field::create(builder, &field); count]
        })
    };
    for message in [nested, strings(0, 4096), strings(1, 4096), strings(2, 4096)] {
        // Not `unwrap_err`, which would print everything.
        let error = decode_schema(&message).err().unwrap();
        assert!(error.to_string().contains("aliased offsets"), "{error}");
    }
    for place in 0..3 {
        assert!(decode_schema(&strings(place, 1)).is_ok());
    }
}

/// Some writers store equal strings once.
#[test]
fn a_schema_may_share_its_repeated_strings() {
    let message = schema_message(|builder| {
        let fields = (0..1000).map(|index| {
            let metadata = arrow_ipc::KeyValueArgs {
                key: Some(builder.create_shared_string("ARROW:extension:name")),
                value: Some(builder.create_shared_string("google:sqlType:json")),
            };
            let metadata = arrow_ipc::KeyValue::create(builder, &metadata);
            let field = FieldArgs {
                name: Some(builder.create_string(&format!("c{index}"))),
                type_type: Type::Utf8,
                type_: Some(type_table(builder, &[])),
                custom_metadata: Some(builder.create_vector(&[metadata])),
                ..Default::default()
            };
            arrow_ipc::Field::create(builder, &field)
        });
        fields.collect()
    });
    assert_eq!(decode_schema(&message).unwrap().fields().len(), 1000);
}

#[test]
fn offsets_outside_a_message_are_refused() {
    let schema = ipc_schema(&canonical_batch().schema());
    for metadata in [
        &[0xff; 4][..],
        &[4, 0, 0, 0, 0xff, 0xff, 0xff, 0x7f],
        &[4, 0, 0, 0, 0, 0, 0, 0x80],
        &[4, 0, 0, 0, 4, 0, 4, 0],
    ] {
        let message = [&(metadata.len() as u32).to_le_bytes(), metadata].concat();
        assert!(decode_schema(&message).is_err());
    }
    // No change of a single byte may cause a panic.
    for position in 8..schema.len() {
        for change in [1, 4, 0x80, 0xff] {
            let mut schema = schema.clone();
            schema[position] ^= change;
            let _ = decode_schema(&schema);
        }
    }
}
