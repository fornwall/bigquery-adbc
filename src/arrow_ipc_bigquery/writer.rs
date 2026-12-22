//! Encoding of the schema and record batch messages of Storage Write. Ingest normalizes every column
//! first, so there is only one layout for each BigQuery type.

use arrow_array::cast::AsArray;
use arrow_array::{Array, RecordBatch};
use arrow_buffer::{Buffer, OffsetBuffer};
use arrow_schema::{ArrowError, DataType, FieldRef, IntervalUnit, Schema, TimeUnit};
use flatbuffers::{FlatBufferBuilder, ForwardsUOffset, TableFinishedWIPOffset, Vector, WIPOffset};

use super::{CONTINUATION_MARKER, RECORD_BATCH, SCHEMA, slot};

/// The alignment of each buffer in a message.
const ALIGNMENT: usize = 64;

type Builder = FlatBufferBuilder<'static>;
type TableOffset = WIPOffset<TableFinishedWIPOffset>;
type Tables = WIPOffset<Vector<'static, ForwardsUOffset<TableFinishedWIPOffset>>>;

// Arrow's buffers are copied as they are into messages that are declared to be little-endian.
const _: () = assert!(cfg!(target_endian = "little"));

pub(crate) fn encode_schema(schema: &Schema) -> Result<Vec<u8>, ArrowError> {
    let mut builder = Builder::new();
    let fields = encode_fields(&mut builder, schema.fields())?;
    let metadata = encode_metadata(&mut builder, schema.metadata());
    let start = builder.start_table();
    builder.push_slot_always(slot::SCHEMA_FIELDS, fields);
    builder.push_slot_always(slot::SCHEMA_METADATA, metadata);
    let schema = builder.end_table(start);
    finish_message(&mut builder, SCHEMA, schema, 0);
    Ok(start_message(builder.finished_data(), 0))
}

fn encode_fields(builder: &mut Builder, fields: &[FieldRef]) -> Result<Tables, ArrowError> {
    let fields = fields.iter().map(|field| {
        let (tag, parameters) = encode_type(builder, field.data_type())?;
        let children = match field.data_type() {
            DataType::List(item) => std::slice::from_ref(item),
            DataType::Struct(fields) => fields,
            _ => &[],
        };
        let children = encode_fields(builder, children)?;
        let metadata = encode_metadata(builder, field.metadata());
        let name = builder.create_string(field.name());
        let start = builder.start_table();
        builder.push_slot_always(slot::FIELD_NAME, name);
        builder.push_slot_always(slot::FIELD_NULLABLE, field.is_nullable());
        builder.push_slot_always(slot::FIELD_TYPE_TYPE, tag);
        builder.push_slot_always(slot::FIELD_TYPE, parameters);
        builder.push_slot_always(slot::FIELD_CHILDREN, children);
        builder.push_slot_always(slot::FIELD_METADATA, metadata);
        Ok(builder.end_table(start))
    });
    let fields = fields.collect::<Result<Vec<_>, ArrowError>>()?;
    Ok(builder.create_vector(&fields))
}

/// The tag of a type and the table of its parameters.
fn encode_type(builder: &mut Builder, data_type: &DataType) -> Result<(u8, TableOffset), ArrowError> {
    const FIRST: u16 = slot::TYPE_VALUE_0;
    const SECOND: u16 = slot::TYPE_VALUE_1;
    const MICROSECOND: i16 = 2;

    let timezone = match data_type {
        DataType::Timestamp(_, Some(timezone)) => Some(builder.create_string(timezone)),
        _ => None,
    };
    let start = builder.start_table();
    let tag = match data_type {
        DataType::Int64 => {
            builder.push_slot_always(FIRST, 64_i32);
            builder.push_slot_always(SECOND, true);
            2
        }
        DataType::Float64 => {
            builder.push_slot_always(FIRST, 2_i16);
            3
        }
        DataType::Binary => 4,
        DataType::Utf8 => 5,
        DataType::Boolean => 6,
        DataType::Decimal128(precision, scale) | DataType::Decimal256(precision, scale) => {
            let width = if matches!(data_type, DataType::Decimal128(..)) {
                128
            } else {
                256
            };
            builder.push_slot_always(FIRST, i32::from(*precision));
            builder.push_slot_always(SECOND, i32::from(*scale));
            builder.push_slot_always(slot::TYPE_VALUE_2, width);
            7
        }
        DataType::Date32 => {
            builder.push_slot_always(FIRST, 0_i16);
            8
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            builder.push_slot_always(FIRST, MICROSECOND);
            builder.push_slot_always(SECOND, 64_i32);
            9
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            builder.push_slot_always(FIRST, MICROSECOND);
            if let Some(timezone) = timezone {
                builder.push_slot_always(SECOND, timezone);
            }
            10
        }
        DataType::Interval(IntervalUnit::YearMonth) => {
            builder.push_slot_always(FIRST, 0_i16);
            11
        }
        DataType::Interval(IntervalUnit::MonthDayNano) => {
            builder.push_slot_always(FIRST, 2_i16);
            11
        }
        DataType::List(_) => 12,
        DataType::Struct(_) => 13,
        other => return Err(noncanonical_type(other)),
    };
    Ok((tag, builder.end_table(start)))
}

#[cold]
fn noncanonical_type(data_type: &DataType) -> ArrowError {
    ArrowError::NotYetImplemented(format!(
        "Arrow IPC encoding of noncanonical BigQuery ingest type {data_type}"
    ))
}

fn encode_metadata(builder: &mut Builder, metadata: &arrow_schema::Metadata) -> Tables {
    let entries = metadata.iter().map(|(key, value)| {
        let key = builder.create_string(key);
        let value = builder.create_string(value);
        let start = builder.start_table();
        builder.push_slot_always(slot::KEY_VALUE_KEY, key);
        builder.push_slot_always(slot::KEY_VALUE_VALUE, value);
        builder.end_table(start)
    });
    let entries: Vec<_> = entries.collect();
    builder.create_vector(&entries)
}

fn finish_message(builder: &mut Builder, header_type: u8, header: TableOffset, body_length: i64) {
    let start = builder.start_table();
    builder.push_slot_always(slot::MESSAGE_VERSION, 4_i16);
    builder.push_slot_always(slot::MESSAGE_HEADER_TYPE, header_type);
    builder.push_slot_always(slot::MESSAGE_HEADER, header);
    builder.push_slot_always(slot::MESSAGE_BODY_LENGTH, body_length);
    let message = builder.end_table(start);
    builder.finish_minimal(message);
}

/// A message with its metadata, and room for the body that has to follow.
fn start_message(metadata: &[u8], body_length: usize) -> Vec<u8> {
    let length = body_start(metadata) - size_of::<[u32; 2]>();
    let length = u32::try_from(length).expect("a FlatBuffer has less than 2 GiB");
    let mut message = Vec::with_capacity(body_start(metadata) + body_length);
    message.extend_from_slice(&CONTINUATION_MARKER);
    message.extend_from_slice(&length.to_le_bytes());
    message.extend_from_slice(metadata);
    message.resize(body_start(metadata), 0);
    message
}

fn body_start(metadata: &[u8]) -> usize {
    (size_of::<[u32; 2]>() + metadata.len()).next_multiple_of(ALIGNMENT)
}

/// A record batch message whose body has not been copied yet, so that one that turns out to be too
/// large costs little.
pub(crate) struct PlannedBatch {
    /// The length and the null count of each array.
    nodes: Vec<[usize; 2]>,
    /// The position and the length of each buffer.
    regions: Vec<[usize; 2]>,
    buffers: Vec<Buffer>,
    body_length: usize,
    metadata: Builder,
}

impl PlannedBatch {
    pub(crate) fn new(batch: &RecordBatch) -> Result<Self, ArrowError> {
        let mut plan = Self {
            nodes: Vec::new(),
            regions: Vec::new(),
            buffers: Vec::new(),
            body_length: 0,
            metadata: Builder::new(),
        };
        for column in batch.columns() {
            plan.push_array(column.as_ref())?;
        }
        let builder = &mut plan.metadata;
        let nodes = encode_pairs(builder, &plan.nodes);
        let regions = encode_pairs(builder, &plan.regions);
        let start = builder.start_table();
        builder.push_slot_always(slot::RECORD_LENGTH, int64(batch.num_rows()));
        builder.push_slot_always(slot::RECORD_NODES, nodes);
        builder.push_slot_always(slot::RECORD_BUFFERS, regions);
        let batch = builder.end_table(start);
        finish_message(builder, RECORD_BATCH, batch, int64(plan.body_length));
        Ok(plan)
    }

    /// The length of the message that [`Self::write`] results in.
    pub(crate) fn framed_size(&self) -> usize {
        body_start(self.metadata.finished_data()) + self.body_length
    }

    pub(crate) fn write(&self) -> Vec<u8> {
        let mut message = start_message(self.metadata.finished_data(), self.body_length);
        for buffer in &self.buffers {
            message.extend_from_slice(buffer);
            message.resize(message.len().next_multiple_of(ALIGNMENT), 0);
        }
        message
    }

    fn push_array(&mut self, array: &dyn Array) -> Result<(), ArrowError> {
        self.nodes.push([array.len(), array.null_count()]);
        // Without nulls the buffer is empty, but it is still listed.
        let nulls = array.nulls().filter(|nulls| nulls.null_count() != 0);
        self.push_buffer(nulls.map_or_else(Buffer::default, |nulls| nulls.inner().sliced()));
        match array.data_type() {
            DataType::Boolean => self.push_buffer(array.as_boolean().values().sliced()),
            DataType::Binary => {
                let array = array.as_binary::<i32>();
                self.push_bytes(array.offsets(), array.values());
            }
            DataType::Utf8 => {
                let array = array.as_string::<i32>();
                self.push_bytes(array.offsets(), array.values());
            }
            DataType::List(_) => {
                let array = array.as_list::<i32>();
                let (start, length) = self.push_offsets(array.offsets());
                self.push_array(&array.values().slice(start, length))?;
            }
            DataType::Struct(_) => {
                for column in array.as_struct().columns() {
                    self.push_array(column)?;
                }
            }
            DataType::Int64
            | DataType::Float64
            | DataType::Date32
            | DataType::Time64(TimeUnit::Microsecond)
            | DataType::Timestamp(TimeUnit::Microsecond, _)
            | DataType::Decimal128(..)
            | DataType::Decimal256(..)
            | DataType::Interval(IntervalUnit::YearMonth | IntervalUnit::MonthDayNano) => {
                let data = array.to_data();
                let width = array.data_type().primitive_width().unwrap_or_default();
                for values in data.buffers() {
                    self.push_buffer(values.slice_with_length(data.offset() * width, data.len() * width));
                }
            }
            other => return Err(noncanonical_type(other)),
        }
        Ok(())
    }

    fn push_bytes(&mut self, offsets: &OffsetBuffer<i32>, values: &Buffer) {
        let (start, length) = self.push_offsets(offsets);
        self.push_buffer(values.slice_with_length(start, length));
    }

    /// Adds offsets that start at 0, and returns the range of the values that `offsets` are of.
    fn push_offsets(&mut self, offsets: &OffsetBuffer<i32>) -> (usize, usize) {
        let (first, last) = (offsets.first(), offsets.last());
        self.push_buffer(offsets.clone().subtract(first).into_inner().into_inner());
        let position = |offset| usize::try_from(offset).expect("an offset is not negative");
        (position(first), position(last) - position(first))
    }

    fn push_buffer(&mut self, buffer: Buffer) {
        self.regions.push([self.body_length, buffer.len()]);
        self.body_length += buffer.len().next_multiple_of(ALIGNMENT);
        self.buffers.push(buffer);
    }
}

/// Encodes nodes or regions, which are structs of two 64-bit integers.
fn encode_pairs(builder: &mut Builder, pairs: &[[usize; 2]]) -> WIPOffset<Vector<'static, i64>> {
    builder.start_vector::<i64>(2 * pairs.len());
    for value in pairs.as_flattened().iter().rev() {
        builder.push(int64(*value));
    }
    builder.end_vector(pairs.len())
}

fn int64(value: usize) -> i64 {
    i64::try_from(value).expect("a length in memory fits into 64 bits")
}
