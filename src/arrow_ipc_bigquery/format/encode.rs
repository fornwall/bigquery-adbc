//! Encoding of the Arrow IPC metadata this driver sends to Storage Write.
//!
//! Everything encoded here was built by `Writer` from an `ArrayData` the driver already checked,
//! so this half validates types rather than offsets: the accepted set is BigQuery's canonical
//! Arrow layouts.

use arrow_schema::{DataType, Field, FieldRef, IntervalUnit, Schema, TimeUnit};
use flatbuffers::{FlatBufferBuilder, TableFinishedWIPOffset, WIPOffset};

use crate::types::MAX_SCHEMA_NESTING_DEPTH;

use super::{FormatError, slot};

/// Encode an Arrow schema as one V5 `Message` FlatBuffer (without stream framing).
pub(crate) fn encode_schema(schema: &Schema) -> Result<Vec<u8>, FormatError> {
    let mut builder = FlatBufferBuilder::new();
    let fields = encode_fields(&mut builder, schema.fields(), 0)?;
    let metadata = encode_metadata(&mut builder, schema.metadata());

    let start = builder.start_table();
    builder.push_slot_always(slot::SCHEMA_FIELDS, fields);
    if let Some(metadata) = metadata {
        builder.push_slot_always(slot::SCHEMA_METADATA, metadata);
    }
    // Endianness Little is the zero/default value; no features are needed for an uncompressed,
    // dictionary-free Storage Write stream.
    let schema = builder.end_table(start);
    finish_message(&mut builder, 1, schema, 0);
    Ok(builder.finished_data().to_vec())
}

/// Encode one V5 record-batch `Message` FlatBuffer (without stream framing or body bytes) from
/// `(length, null_count)` field nodes and `(offset, length)` buffers.
///
/// The descriptors come from `Writer::push_source`, which makes them valid by construction.
pub(crate) fn encode_record_batch(
    builder: &mut FlatBufferBuilder<'static>,
    row_count: i64,
    nodes: &[(i64, i64)],
    buffers: &[(i64, i64)],
    body_length: i64,
) {
    builder.reset();
    let encoded_nodes = encode_i64_pairs(builder, nodes);
    let encoded_buffers = encode_i64_pairs(builder, buffers);
    let start = builder.start_table();
    builder.push_slot(slot::RECORD_LENGTH, row_count, 0_i64);
    builder.push_slot_always(slot::RECORD_NODES, encoded_nodes);
    builder.push_slot_always(slot::RECORD_BUFFERS, encoded_buffers);
    let batch = builder.end_table(start);
    finish_message(builder, 3, batch, body_length);
}

fn finish_message(
    builder: &mut FlatBufferBuilder<'_>,
    header_type: u8,
    header: WIPOffset<TableFinishedWIPOffset>,
    body_length: i64,
) {
    let start = builder.start_table();
    builder.push_slot(slot::MESSAGE_VERSION, 4_i16, 0_i16);
    builder.push_slot(slot::MESSAGE_HEADER_TYPE, header_type, 0_u8);
    builder.push_slot_always(slot::MESSAGE_HEADER, header.as_union_value());
    builder.push_slot(slot::MESSAGE_BODY_LENGTH, body_length, 0_i64);
    let message = builder.end_table(start);
    builder.finish_minimal(message);
}

/// `FieldNode` and `Buffer` are both FlatBuffer structs of two little-endian i64s aligned to eight
/// bytes. A vector of i64 pairs is precisely that layout, without an unsafe handwritten
/// `flatbuffers::Push` implementation.
fn encode_i64_pairs<'a>(
    builder: &mut FlatBufferBuilder<'a>,
    pairs: &[(i64, i64)],
) -> WIPOffset<flatbuffers::Vector<'a, i64>> {
    builder.start_vector::<i64>(pairs.len() * 2);
    for &(first, second) in pairs.iter().rev() {
        builder.push(second);
        builder.push(first);
    }
    // The wire vector's element is the 16-byte struct, even though the builder was told about
    // twice as many i64s to get the same byte width and alignment.
    builder.end_vector(pairs.len())
}

fn encode_fields<'a>(
    builder: &mut FlatBufferBuilder<'a>,
    fields: &[FieldRef],
    depth: usize,
) -> Result<WIPOffset<flatbuffers::Vector<'a, flatbuffers::ForwardsUOffset<TableFinishedWIPOffset>>>, FormatError> {
    let offsets = fields
        .iter()
        .map(|field| encode_field(builder, field, depth))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(builder.create_vector(&offsets))
}

fn encode_field<'a>(
    builder: &mut FlatBufferBuilder<'a>,
    field: &Field,
    depth: usize,
) -> Result<WIPOffset<TableFinishedWIPOffset>, FormatError> {
    if depth >= MAX_SCHEMA_NESTING_DEPTH {
        return Err(FormatError::invalid(format!(
            "Arrow schema nesting exceeds the driver limit of {MAX_SCHEMA_NESTING_DEPTH} levels"
        )));
    }
    let data_type = field.data_type();
    let (type_tag, type_table) = encode_type(builder, data_type)?;
    let children = match data_type {
        DataType::List(child) => std::slice::from_ref(child),
        DataType::Struct(children) => children,
        _ => &[],
    };
    let children = encode_fields(builder, children, depth + 1)?;
    let metadata = encode_metadata(builder, field.metadata());
    let name = builder.create_string(field.name());

    let start = builder.start_table();
    builder.push_slot_always(slot::FIELD_NAME, name);
    builder.push_slot(slot::FIELD_NULLABLE, field.is_nullable(), false);
    builder.push_slot(slot::FIELD_TYPE_TYPE, type_tag, 0_u8);
    builder.push_slot_always(slot::FIELD_TYPE, type_table.as_union_value());
    builder.push_slot_always(slot::FIELD_CHILDREN, children);
    if let Some(metadata) = metadata {
        builder.push_slot_always(slot::FIELD_METADATA, metadata);
    }
    Ok(builder.end_table(start))
}

fn encode_type(
    builder: &mut FlatBufferBuilder<'_>,
    data_type: &DataType,
) -> Result<(u8, WIPOffset<TableFinishedWIPOffset>), FormatError> {
    /// The wire's `TimeUnit.MICROSECOND`, the only precision BigQuery ingests.
    const MICROSECOND: i16 = 2;

    Ok(match data_type {
        DataType::Int64 => {
            let start = builder.start_table();
            builder.push_slot(slot::TYPE_VALUE_0, 64_i32, 0);
            builder.push_slot(slot::TYPE_VALUE_1, true, false);
            (2, builder.end_table(start))
        }
        DataType::Float64 => (3, one_i16_table(builder, 2)),
        DataType::Binary => (4, empty_table(builder)),
        DataType::Utf8 => (5, empty_table(builder)),
        DataType::Boolean => (6, empty_table(builder)),
        DataType::Decimal128(precision, scale) => (7, decimal_table(builder, *precision, *scale, 128)),
        DataType::Decimal256(precision, scale) => (7, decimal_table(builder, *precision, *scale, 256)),
        DataType::Date32 => (8, one_i16_table(builder, 0)),
        DataType::Time64(TimeUnit::Microsecond) => {
            let start = builder.start_table();
            builder.push_slot(slot::TYPE_VALUE_0, MICROSECOND, 1);
            builder.push_slot(slot::TYPE_VALUE_1, 64_i32, 32);
            (9, builder.end_table(start))
        }
        DataType::Timestamp(TimeUnit::Microsecond, timezone) => {
            let timezone = timezone.as_ref().map(|timezone| builder.create_string(timezone));
            let start = builder.start_table();
            builder.push_slot(slot::TYPE_VALUE_0, MICROSECOND, 0);
            if let Some(timezone) = timezone {
                builder.push_slot_always(slot::TYPE_VALUE_1, timezone);
            }
            (10, builder.end_table(start))
        }
        DataType::Interval(IntervalUnit::YearMonth) => (11, one_i16_table(builder, 0)),
        DataType::Interval(IntervalUnit::MonthDayNano) => (11, one_i16_table(builder, 2)),
        DataType::List(_) => (12, empty_table(builder)),
        DataType::Struct(_) => (13, empty_table(builder)),
        other => return Err(FormatError::Unsupported(noncanonical_type(other))),
    })
}

/// How both the schema encoder and the batch planner refuse a type outside BigQuery's canonical
/// ingest layouts, so the caller sees the same words whichever one notices first.
pub(crate) fn noncanonical_type(data_type: &DataType) -> String {
    format!("Arrow IPC encoding of noncanonical BigQuery ingest type {data_type}")
}

fn empty_table(builder: &mut FlatBufferBuilder<'_>) -> WIPOffset<TableFinishedWIPOffset> {
    let start = builder.start_table();
    builder.end_table(start)
}

fn decimal_table(
    builder: &mut FlatBufferBuilder<'_>,
    precision: u8,
    scale: i8,
    bit_width: i32,
) -> WIPOffset<TableFinishedWIPOffset> {
    let start = builder.start_table();
    builder.push_slot(slot::TYPE_VALUE_0, i32::from(precision), 0_i32);
    builder.push_slot(slot::TYPE_VALUE_1, i32::from(scale), 0_i32);
    builder.push_slot(slot::TYPE_VALUE_2, bit_width, 128_i32);
    builder.end_table(start)
}

fn one_i16_table(builder: &mut FlatBufferBuilder<'_>, value: i16) -> WIPOffset<TableFinishedWIPOffset> {
    let start = builder.start_table();
    // The slot defaults to 1 for a date and to 0 for the others, so it is always stored.
    builder.push_slot_always(slot::TYPE_VALUE_0, value);
    builder.end_table(start)
}

fn encode_metadata<'a>(
    builder: &mut FlatBufferBuilder<'a>,
    metadata: &arrow_schema::Metadata,
) -> Option<WIPOffset<flatbuffers::Vector<'a, flatbuffers::ForwardsUOffset<TableFinishedWIPOffset>>>> {
    if metadata.is_empty() {
        return None;
    }
    let mut offsets = Vec::with_capacity(metadata.len());
    for (key, value) in metadata {
        let key = builder.create_string(key);
        let value = builder.create_string(value);
        let start = builder.start_table();
        builder.push_slot_always(slot::KEY_VALUE_KEY, key);
        builder.push_slot_always(slot::KEY_VALUE_VALUE, value);
        offsets.push(builder.end_table(start));
    }
    Some(builder.create_vector(&offsets))
}
