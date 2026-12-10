use arrow_array::types::Int32Type;
use arrow_array::{ArrayRef, DictionaryArray, StringArray, new_null_array};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{UnionFields, UnionMode};
use flatbuffers::{FlatBufferBuilder, UnionWIPOffset, WIPOffset};

use super::*;
use crate::arrow_ipc_bigquery::CONTINUATION_MARKER;
use crate::arrow_ipc_bigquery::oracle::canonical_schema;
use crate::test_support::arrow::ipc_schema;
use crate::test_support::grpc::ipc_messages;

/// The eight bytes that end a stream: a continuation marker and a zero metadata length.
const END_OF_STREAM: [u8; 8] = [0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0];

// A `CreateReadSession` schema and the one `ReadRowsResponse` batch BigQuery sent for a
// three-row table holding every GoogleSQL type, nulls, empty and nested arrays, and a
// compressible STRING column, read with LZ4_FRAME buffer compression.
const BIGQUERY_SCHEMA: &[u8] = include_bytes!("../testdata/all_types_lz4_schema.arrow");
const BIGQUERY_BATCH: &[u8] = include_bytes!("../testdata/all_types_lz4_batch.arrow");

/// What BigQuery sends, rather than what an Arrow writer does: its LZ4 buffers are frames even
/// when LZ4 cannot shrink them (a stored block, where `arrow-ipc` writes the uncompressed
/// sentinel), and its schema carries extension metadata. `arrow-ipc` reading the same bytes is
/// the oracle.
#[test]
fn a_bigquery_capture_decodes_as_arrow_ipc_decodes_it() {
    let schema = decode_schema(BIGQUERY_SCHEMA).unwrap();
    let batch = decode_record_batch_message(&Buffer::from(BIGQUERY_BATCH), Arc::clone(&schema)).unwrap();

    let stream = [BIGQUERY_SCHEMA, BIGQUERY_BATCH].concat();
    let mut oracle = arrow_ipc::reader::StreamReader::try_new(stream.as_slice(), None).unwrap();
    assert_eq!(oracle.schema(), schema);
    assert_eq!(oracle.next().unwrap().unwrap(), batch);

    // Both readers agreeing on garbage would pass the above, so pin a stored-block column and
    // the one column whose buffer LZ4 actually compressed.
    let column = |name| batch.column_by_name(name).unwrap().as_ref();
    assert_eq!(
        column("label"),
        &StringArray::from(vec![Some("\u{e9}\u{1f600}"), Some("first"), None]) as &dyn arrow_array::Array
    );
    assert_eq!(
        column("text"),
        &StringArray::from(vec!["compressible ".repeat(40); 3]) as &dyn arrow_array::Array
    );
}

#[test]
fn the_end_marker_after_a_schema_is_optional() {
    let schema = canonical_schema();
    let stream = ipc_schema(&schema);
    let message = stream.strip_suffix(&END_OF_STREAM).unwrap();
    // Arrow before 0.15 framed a message, and the end, without the continuation marker.
    let legacy = &message[4..];
    for encoded in [&stream, message, legacy, &[legacy, &[0; 4]].concat()] {
        assert_eq!(decode_schema(encoded).unwrap(), schema);
    }
    assert!(decode_schema(&stream[..stream.len() - 6]).is_err());
}

#[test]
fn only_one_complete_batch_message_decodes() {
    let schema = canonical_schema();
    let batch = RecordBatch::new_empty(Arc::clone(&schema));
    let (encoded_schema, encoded_batches) = ipc_messages(&schema, std::slice::from_ref(&batch));
    let encoded = encoded_batches[0].as_slice();

    let decode = |bytes: &[u8]| decode_record_batch_message(&Buffer::from(bytes), Arc::clone(&schema));
    // The full continuation prefix, then the legacy four-byte one.
    assert_eq!(decode(encoded).unwrap(), batch);
    assert_eq!(decode(&encoded[4..]).unwrap(), batch);

    assert!(decode_schema(&encoded_schema[..3]).is_err());
    assert!(decode(&encoded[..encoded.len() - 1]).is_err());
    assert!(decode(&[encoded, &[0]].concat()).is_err());
}

#[test]
fn dictionary_batches_are_refused() {
    let dictionary: DictionaryArray<Int32Type> = ["value"].into_iter().collect();
    let batch = RecordBatch::try_from_iter([("column", Arc::new(dictionary) as ArrayRef)]).unwrap();
    let mut writer = StreamWriter::try_new(Vec::new(), batch.schema_ref()).unwrap();
    writer.get_mut().clear();
    writer.write(&batch).unwrap();
    let error = decode_record_batch_message(&Buffer::from(writer.into_inner().unwrap()), batch.schema()).unwrap_err();
    assert!(matches!(error, ArrowError::NotYetImplemented(_)));
    assert!(error.to_string().contains("dictionary batches"));
}

/// Well-formed Arrow outside the BigQuery subset is `NotYetImplemented`, naming the field and
/// the type, which is what lets a Storage Read session declaring it fall back to REST rather
/// than fail as malformed.
#[test]
fn schemas_outside_the_subset_are_not_yet_implemented() {
    let item = || Arc::new(Field::new("item", DataType::Int64, true));
    let entries = Field::new(
        "entries",
        DataType::Struct(Fields::from(vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("value", DataType::Int64, true),
        ])),
        false,
    );
    let union = UnionFields::try_new([0], [Field::new("a", DataType::Int64, true)]).unwrap();
    for (data_type, expected) in [
        (DataType::Null, "type Null"),
        (DataType::Union(union, UnionMode::Dense), "type Union"),
        (DataType::FixedSizeList(item(), 2), "type FixedSizeList"),
        (DataType::Map(Arc::new(entries), false), "type Map"),
        (DataType::Duration(TimeUnit::Second), "type Duration"),
        (DataType::LargeList(item()), "type LargeList"),
        (
            DataType::RunEndEncoded(Arc::new(Field::new("run_ends", DataType::Int32, false)), item()),
            "type RunEndEncoded",
        ),
        (DataType::ListView(item()), "type ListView"),
        (DataType::LargeListView(item()), "type LargeListView"),
    ] {
        let schema = Schema::new(vec![Field::new("column", data_type, true)]);
        let error = decode_schema(&ipc_schema(&schema)).unwrap_err();
        assert_eq!(
            error.to_string(),
            format!("Not yet implemented: field \"column\" has an unsupported Arrow IPC {expected}")
        );
    }

    let dictionary = Schema::new(vec![Field::new(
        "column",
        DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
        true,
    )]);
    assert_eq!(
        decode_schema(&ipc_schema(&dictionary)).unwrap_err().to_string(),
        "Not yet implemented: field \"column\" is dictionary-encoded, which BigQuery's \
         documented Arrow mappings never use"
    );
}

/// Neither Arrow's validation errors nor the LZ4 decoder's know which column they are in, so
/// the reader names the field: here for invalid UTF-8, and for a corrupted frame in the
/// BigQuery capture, whose first body buffer holds the `id` column's values.
#[test]
fn a_refused_buffer_names_its_field() {
    let schema = one_column("label", DataType::Utf8, false);
    let mut body = Vec::new();
    let offsets = [0_i32, 1].map(i32::to_le_bytes).concat();
    let buffers = [
        append_test_buffer(&mut body, b""),
        append_test_buffer(&mut body, &offsets),
        append_test_buffer(&mut body, b"\xff"),
    ];
    let error = decode_body(1, &[(1, 0)], &buffers, body, schema).unwrap_err();
    assert!(
        error
            .to_string()
            .starts_with("Ipc error: field \"label\" holds invalid Arrow data: "),
        "{error}"
    );

    let schema = decode_schema(BIGQUERY_SCHEMA).unwrap();
    let mut corrupted = BIGQUERY_BATCH.to_vec();
    let metadata_length = u32::from_le_bytes(corrupted[4..8].try_into().unwrap()) as usize;
    // The body, then the buffer's eight-byte length prefix, then the frame's magic number.
    corrupted[8 + metadata_length + 8] ^= 1;
    let error = decode_record_batch_message(&Buffer::from(corrupted), schema).unwrap_err();
    assert!(
        error
            .to_string()
            .starts_with("Ipc error: field \"id\": LZ4 Arrow IPC buffer holds magic number"),
        "{error}"
    );
}

/// Only the declared offsets are meaningful; trailing bytes need not fill a whole offset.
/// Short buffers must return a field-specific error.
#[test]
fn a_misdeclared_offsets_length_is_an_error() {
    let schema = one_column("value", DataType::Utf8, false);
    for (offsets_length, expected_error) in [
        (0_usize, Some("Need at least 4 bytes")),
        (7, Some("Expected 8 bytes got")),
        (8, None),
        // A ragged buffer with enough bytes for the declared offsets.
        (10, None),
        (12, None),
    ] {
        let mut body = Vec::new();
        let mut offsets = [0_i32, 5].map(i32::to_le_bytes).concat();
        offsets.resize(offsets_length, 0);
        let buffers = [
            append_test_buffer(&mut body, b""),
            append_test_buffer(&mut body, &offsets),
            append_test_buffer(&mut body, b"value"),
        ];
        let decoded = decode_body(1, &[(1, 0)], &buffers, body, schema.clone());
        match expected_error {
            Some(expected) => {
                let error = decoded.unwrap_err();
                assert!(error.to_string().contains(expected), "{error}");
                assert!(error.to_string().contains("field \"value\""), "{error}");
            }
            None => {
                let decoded = decoded.unwrap();
                assert_eq!(
                    decoded.column(0).as_ref(),
                    &StringArray::from(vec!["value"]) as &dyn arrow_array::Array
                );
            }
        }
    }
}

#[test]
fn malformed_buffer_region_is_an_error() {
    // The metadata declares a one-byte body, which its values buffer occupies, but the body
    // handed over is empty: the metadata parser cannot see that, so the reader must.
    let mut builder = FlatBufferBuilder::new();
    format::encode_record_batch(&mut builder, 1, &[(1, 0)], &[(0, 0), (0, 1)], 1);
    let (MessageHeader::RecordBatch(batch), _) = format::decode_message(builder.finished_data()).unwrap() else {
        panic!("expected record batch");
    };
    let schema = one_column("value", DataType::Int64, false);
    let error = decode_record_batch(&Buffer::from([]), &batch, schema).unwrap_err();
    assert!(error.to_string().contains("beyond the 0-byte message body"), "{error}");
}

#[test]
fn validity_bitmap_length_and_null_count_are_checked() {
    let schema = one_column("value", DataType::Int64, true);
    for (length, null_count, validity, expected_error) in [
        (9, 1, b"".as_slice(), Some("2 bytes")),
        (9, 1, b"\xff".as_slice(), Some("2 bytes")),
        (9, 1, b"\xff\x00".as_slice(), None),
        (9, 1, b"\xff\x01".as_slice(), Some("null_count")),
        (9, 0, b"".as_slice(), None),
        (0, 0, b"".as_slice(), None),
    ] {
        let mut body = Vec::new();
        let buffers = [
            append_test_buffer(&mut body, validity),
            append_test_buffer(&mut body, &vec![0; length * 8]),
        ];
        let rows = i64::try_from(length).unwrap();
        let decoded = decode_body(rows, &[(rows, null_count)], &buffers, body, schema.clone());
        if let Some(expected) = expected_error {
            let error = decoded.unwrap_err();
            assert!(error.to_string().contains(expected), "{error}");
        } else {
            let decoded = decoded.unwrap();
            assert_eq!(decoded.num_rows(), length);
            assert_eq!(decoded.column(0).null_count(), usize::try_from(null_count).unwrap());
        }
    }
}

/// Every framing refusal that a `ReadRowsResponse` or a `CreateReadSession` reply can reach,
/// by handing each decoder the other one's valid message, a bare end marker, and the two
/// malformed prefixes the wire allows.
#[test]
fn each_framing_refusal_names_the_message() {
    let schema = canonical_schema();
    let (schema_message, batch_messages) = ipc_messages(&schema, &[RecordBatch::new_empty(Arc::clone(&schema))]);
    let batch_message = batch_messages[0].as_slice();

    // A continuation marker where the metadata length belongs: the prefix repeats forever.
    assert_eq!(
        decode_schema(&[CONTINUATION_MARKER; 2].concat())
            .unwrap_err()
            .to_string(),
        "Ipc error: repeated Arrow IPC continuation marker"
    );

    assert_eq!(
        decode_schema(&END_OF_STREAM).unwrap_err().to_string(),
        "Ipc error: BigQuery read-session schema contained only an Arrow IPC end marker"
    );
    assert_eq!(
        decode_schema(batch_message).unwrap_err().to_string(),
        "Ipc error: BigQuery read-session schema contained a record batch"
    );

    // A schema message never has a body, so a declared one means the envelope and the header
    // disagree, and the body bytes would be read as the next message.
    let mut builder = FlatBufferBuilder::new();
    let empty = schema_header(&mut builder, None);
    let with_body = frame(builder, arrow_ipc::MessageHeader::Schema, empty, &[0; 64]);
    assert_eq!(
        decode_schema(&with_body).unwrap_err().to_string(),
        "Ipc error: Arrow IPC schema message unexpectedly has a body"
    );

    // Anything after the schema other than exactly one end marker: here the batch that a
    // caller handing over the whole stream would have left attached.
    assert_eq!(
        decode_schema(&[schema_message.as_slice(), batch_message].concat())
            .unwrap_err()
            .to_string(),
        "Ipc error: BigQuery read-session schema contains trailing bytes"
    );

    assert_eq!(
        decode_record_batch_message(&Buffer::from(&END_OF_STREAM), Arc::clone(&schema))
            .unwrap_err()
            .to_string(),
        "Ipc error: BigQuery Storage Read record batch contained an Arrow IPC end marker"
    );
    assert_eq!(
        decode_record_batch_message(&Buffer::from(schema_message), schema)
            .unwrap_err()
            .to_string(),
        "Ipc error: BigQuery Storage Read record batch contained an Arrow IPC schema message"
    );
}

/// `build_nullable` needs `align_buffers(true)`: an uncompressed buffer is a zero-copy slice of
/// the protobuf frame and may be misaligned, and `ScalarBuffer::from` panics on that. Other
/// reader tests decode 64-byte-aligned bodies, and `benches/ipc.rs` is built with
/// `test = false`, so only this test catches removing the call.
#[test]
fn a_message_at_a_misaligned_address_decodes() {
    let schema = canonical_schema();
    let columns = schema.fields().iter().map(|field| new_null_array(field.data_type(), 3));
    let batch = RecordBatch::try_new(Arc::clone(&schema), columns.collect()).unwrap();
    let (_, encoded) = ipc_messages(&schema, std::slice::from_ref(&batch));

    // One byte of lead-in, then a slice past it: the base address of every buffer the
    // decoder carves out of the body inherits that odd offset.
    let misaligned = Buffer::from([&[0], encoded[0].as_slice()].concat()).slice(1);
    assert_ne!(
        misaligned.as_ptr().align_offset(8),
        0,
        "the shifted message must actually be misaligned"
    );

    assert_eq!(&decode_record_batch_message(&misaligned, schema).unwrap(), &batch);
}

/// A standalone schema may declare a type that no record batch against it can decode.
///
/// The schema decoder accepts every physical type CSV seeds need, but a Storage Read batch
/// decodes only BigQuery's own mappings, so a read session declaring `INT32` parses and then
/// fails on every batch. The error names the type so the caller can find the column.
#[test]
fn a_type_no_batch_can_decode_is_refused_by_name() {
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
        let schema = one_column("value", data_type.clone(), true);
        let decoded = decode_schema(&ipc_schema(&schema)).unwrap();
        assert_eq!(decoded, schema);

        let error = decode_body(0, &[(0, 0)], &[(0, 0)], Vec::new(), decoded).unwrap_err();
        assert!(matches!(error, ArrowError::NotYetImplemented(_)), "{error}");
        assert_eq!(
            error.to_string(),
            format!(
                "Not yet implemented: Arrow array type {data_type} is outside the BigQuery \
                 Storage Read type mapping"
            )
        );
    }
}

/// LZ4 frames are the only compression a read session requests, and variadic buffers belong to the
/// view types, so `arrow-ipc`'s bindings build what its writer would not for BigQuery's types.
#[test]
fn other_codecs_and_variadic_buffers_are_refused() {
    let decode = |codec: Option<i8>, variadic_counts: &[i64]| {
        let mut builder = FlatBufferBuilder::new();
        let compression = codec.map(|codec| {
            let codec = arrow_ipc::CompressionType(codec);
            let method = arrow_ipc::BodyCompressionMethod::BUFFER;
            arrow_ipc::BodyCompression::create(&mut builder, &arrow_ipc::BodyCompressionArgs { codec, method })
        });
        let batch = arrow_ipc::RecordBatchArgs {
            length: 0,
            nodes: Some(builder.create_vector::<arrow_ipc::FieldNode>(&[])),
            buffers: Some(builder.create_vector::<arrow_ipc::Buffer>(&[])),
            compression,
            variadicBufferCounts: Some(builder.create_vector(variadic_counts)),
        };
        let batch = arrow_ipc::RecordBatch::create(&mut builder, &batch).as_union_value();
        let encoded = frame(builder, arrow_ipc::MessageHeader::RecordBatch, batch, &[]);
        decode_record_batch_message(&Buffer::from(encoded), Arc::new(Schema::empty()))
    };
    for codec in [None, Some(0)] {
        assert_eq!(decode(codec, &[]).unwrap().num_rows(), 0);
    }
    // 1 is ZSTD, and no Arrow release has assigned the others.
    for codec in [1, 2, 127, -2] {
        assert_eq!(
            decode(Some(codec), &[]).unwrap_err().to_string(),
            format!("Not yet implemented: unsupported Arrow IPC compression codec {codec}")
        );
    }
    let error = decode(None, &[1]).unwrap_err();
    assert!(matches!(error, ArrowError::NotYetImplemented(_)), "{error}");
    let error = decode(None, &[1, -1]).unwrap_err();
    assert!(matches!(error, ArrowError::ParseError(_)), "{error}");
}

/// Type parameters no Arrow type has are a schema error: neither malformed bytes nor a feature
/// BigQuery leaves out, so a Storage Read session declaring one fails rather than falls back.
#[test]
fn impossible_type_parameters_are_schema_errors() {
    use arrow_ipc::{Decimal, DecimalArgs, Int, IntArgs, Time, TimeArgs, Type};

    type TypeTable = fn(&mut FlatBufferBuilder<'static>) -> WIPOffset<UnionWIPOffset>;

    fn decimal(
        builder: &mut FlatBufferBuilder<'static>,
        precision: i32,
        scale: i32,
        bit_width: i32,
    ) -> WIPOffset<UnionWIPOffset> {
        let parameters = DecimalArgs {
            precision,
            scale,
            bitWidth: bit_width,
        };
        Decimal::create(builder, &parameters).as_union_value()
    }

    let cases: [(Type, TypeTable, &str); 5] = [
        (
            Type::Int,
            |builder| {
                let parameters = IntArgs {
                    bitWidth: 7,
                    is_signed: true,
                };
                Int::create(builder, &parameters).as_union_value()
            },
            "unsupported Arrow IPC integer bit width 7",
        ),
        (
            Type::Time,
            |builder| {
                let parameters = TimeArgs {
                    unit: arrow_ipc::TimeUnit::MICROSECOND,
                    bitWidth: 32,
                };
                Time::create(builder, &parameters).as_union_value()
            },
            "invalid Arrow IPC time unit Microsecond for bit width 32",
        ),
        (
            Type::Decimal,
            |builder| decimal(builder, 256, 0, 128),
            "Arrow IPC decimal precision 256 does not fit in u8",
        ),
        (
            Type::Decimal,
            |builder| decimal(builder, 38, 128, 128),
            "Arrow IPC decimal scale 128 does not fit in i8",
        ),
        (
            Type::Decimal,
            |builder| decimal(builder, 38, 0, 96),
            "unsupported Arrow IPC decimal bit width 96",
        ),
    ];
    for (type_type, type_table, expected) in cases {
        let mut builder = FlatBufferBuilder::new();
        let field = arrow_ipc::FieldArgs {
            type_type,
            type_: Some(type_table(&mut builder)),
            ..Default::default()
        };
        let schema = schema_header(&mut builder, Some(&field));
        let error = decode_schema(&frame(builder, arrow_ipc::MessageHeader::Schema, schema, &[])).unwrap_err();
        assert!(matches!(error, ArrowError::SchemaError(_)), "{error}");
        assert!(error.to_string().contains(expected), "{error}");
    }
}

fn one_column(name: &str, data_type: DataType, nullable: bool) -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(name, data_type, nullable)]))
}

/// Decodes `body` against `schema` under hand-built record-batch metadata.
fn decode_body(
    row_count: i64,
    nodes: &[(i64, i64)],
    buffers: &[(i64, i64)],
    body: Vec<u8>,
    schema: SchemaRef,
) -> Result<RecordBatch, ArrowError> {
    let body_length = i64::try_from(body.len()).unwrap();
    let mut builder = FlatBufferBuilder::new();
    format::encode_record_batch(&mut builder, row_count, nodes, buffers, body_length);
    let (MessageHeader::RecordBatch(batch), _) = format::decode_message(builder.finished_data()).unwrap() else {
        panic!("expected record batch");
    };
    decode_record_batch(&Buffer::from(body), &batch, schema)
}

/// Appends `bytes` as the next 64-byte-aligned buffer, returning its `(offset, length)`.
fn append_test_buffer(body: &mut Vec<u8>, bytes: &[u8]) -> (i64, i64) {
    let offset = i64::try_from(body.len()).unwrap();
    body.extend_from_slice(bytes);
    body.resize(body.len().next_multiple_of(64), 0);
    (offset, i64::try_from(bytes.len()).unwrap())
}

/// A schema of at most one field, built with `arrow-ipc`'s bindings.
fn schema_header(
    builder: &mut FlatBufferBuilder<'_>,
    field: Option<&arrow_ipc::FieldArgs<'_>>,
) -> WIPOffset<UnionWIPOffset> {
    let fields: Vec<_> = field
        .map(|field| arrow_ipc::Field::create(builder, field))
        .into_iter()
        .collect();
    let schema = arrow_ipc::SchemaArgs {
        fields: Some(builder.create_vector(&fields)),
        ..Default::default()
    };
    arrow_ipc::Schema::create(builder, &schema).as_union_value()
}

/// Frames `header` and `body` as one message.
fn frame(
    mut builder: FlatBufferBuilder<'_>,
    header_type: arrow_ipc::MessageHeader,
    header: WIPOffset<UnionWIPOffset>,
    body: &[u8],
) -> Vec<u8> {
    let message = arrow_ipc::MessageArgs {
        version: arrow_ipc::MetadataVersion::V5,
        header_type,
        header: Some(header),
        bodyLength: i64::try_from(body.len()).unwrap(),
        custom_metadata: None,
    };
    let message = arrow_ipc::Message::create(&mut builder, &message);
    builder.finish(message, None);
    let metadata = builder.finished_data();
    let length = u32::try_from(metadata.len()).unwrap().to_le_bytes();
    [&CONTINUATION_MARKER, &length, metadata, body].concat()
}
