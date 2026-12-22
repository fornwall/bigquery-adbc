// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

// Adapted from Apache Arrow Rust's IPC reader for BigQuery Storage Read.

//! Decoding of the schema and record batch messages of Storage Read, and of the schemas of dbt's
//! CSV seeds. Types that neither uses are refused.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryArray, ListArray, RecordBatch, RecordBatchOptions, StringArray, StructArray, make_array,
};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_data::ArrayData;
use arrow_schema::{ArrowError, DataType, Field, IntervalUnit, Schema, SchemaRef, TimeUnit};

use super::compression::decompress_buffer;
use super::flatbuffer::{Message, Table, malformed};
use super::{CONTINUATION_MARKER, RECORD_BATCH, SCHEMA, ipc_error, slot};
use crate::types::MAX_SCHEMA_NESTING_DEPTH;

/// Splits a message into its metadata, which an end marker has none of, and what follows it.
fn split_message(encoded: &[u8]) -> Result<(&[u8], &[u8]), ArrowError> {
    // Arrow before 0.15 left out the marker.
    let encoded = encoded.strip_prefix(&CONTINUATION_MARKER).unwrap_or(encoded);
    encoded
        .split_first_chunk()
        .and_then(|(length, rest)| rest.split_at_checked(u32::from_le_bytes(*length) as usize))
        .ok_or_else(|| malformed("truncated"))
}

/// The header of a message, which has to be of type `expected`, and the length of its body.
fn message_header<'a>(metadata: &'a Message<'a>, expected: u8) -> Result<(Table<'a>, usize), ArrowError> {
    let message = metadata.root()?;
    match message.scalar(slot::MESSAGE_VERSION)?.map_or(0, i16::from_le_bytes) {
        3 | 4 => {}
        version => return Err(unsupported("metadata version", version)),
    }
    let header_type = message.scalar(slot::MESSAGE_HEADER_TYPE)?.map_or(0, u8::from_le_bytes);
    if header_type != expected {
        return Err(unsupported("message type", header_type));
    }
    let header = message
        .table(slot::MESSAGE_HEADER)?
        .ok_or_else(|| malformed("no header"))?;
    let body_length = message.scalar(slot::MESSAGE_BODY_LENGTH)?.map_or(0, i64::from_le_bytes);
    let body_length = usize::try_from(body_length).map_err(|_| malformed("a negative body length"))?;
    Ok((header, body_length))
}

/// Something that BigQuery never sends. A read session with such a schema falls back to REST.
#[cold]
fn unsupported(what: &str, value: impl std::fmt::Display) -> ArrowError {
    ArrowError::NotYetImplemented(format!("unsupported Arrow IPC {what} {value}"))
}

/// Decodes a schema message, which an end marker may follow.
pub(crate) fn decode_schema(encoded: &[u8]) -> Result<SchemaRef, ArrowError> {
    let (metadata, rest) = split_message(encoded)?;
    let metadata = Message::new(metadata);
    let (schema, body_length) = message_header(&metadata, SCHEMA)?;
    if body_length != 0 || !(rest.is_empty() || matches!(split_message(rest)?, ([], []))) {
        return Err(malformed("a schema with something after it"));
    }
    if schema.scalar(slot::SCHEMA_ENDIANNESS)?.map_or(0, i16::from_le_bytes) != 0 {
        return Err(unsupported("endianness", "big"));
    }
    let fields = decode_fields(&schema, slot::SCHEMA_FIELDS, 0)?;
    let metadata = decode_metadata(&schema, slot::SCHEMA_METADATA)?;
    Ok(Arc::new(Schema::new_with_metadata(fields, metadata)))
}

fn decode_fields(table: &Table<'_>, slot: u16, depth: usize) -> Result<Vec<Field>, ArrowError> {
    let fields = table.tables(slot)?;
    // Writers give a leaf an empty list of children, which is not another level.
    if depth >= MAX_SCHEMA_NESTING_DEPTH && fields.len() != 0 {
        return Err(malformed("fields nested too deeply"));
    }
    fields.map(|field| decode_field(&field?, depth)).collect()
}

fn decode_field(field: &Table<'_>, depth: usize) -> Result<Field, ArrowError> {
    let name = field.string(slot::FIELD_NAME)?.unwrap_or_default();
    let nullable = field.scalar(slot::FIELD_NULLABLE)? == Some([1]);
    let tag = field.scalar(slot::FIELD_TYPE_TYPE)?.map_or(0, u8::from_le_bytes);
    let parameters = field.table(slot::FIELD_TYPE)?.ok_or_else(|| malformed("no type"))?;
    let mut children = decode_fields(field, slot::FIELD_CHILDREN, depth + 1)?.into_iter();
    let data_type = match tag {
        12 => DataType::List(Arc::new(
            children.next().ok_or_else(|| malformed("list without items"))?,
        )),
        13 => DataType::Struct(children.by_ref().collect()),
        _ => decode_leaf_type(tag, &parameters).map_err(|error| match error {
            ArrowError::NotYetImplemented(what) => {
                ArrowError::NotYetImplemented(format!("field {name:?} has an {what}"))
            }
            error => error,
        })?,
    };
    if children.next().is_some() {
        return Err(malformed("more children than the type can have"));
    }
    if field.table(slot::FIELD_DICTIONARY)?.is_some() {
        return Err(ArrowError::NotYetImplemented(format!(
            "field {name:?} is dictionary-encoded"
        )));
    }
    let metadata = decode_metadata(field, slot::FIELD_METADATA)?;
    Ok(Field::new(name, data_type, nullable).with_metadata(metadata))
}

fn decode_metadata(table: &Table<'_>, slot: u16) -> Result<HashMap<String, String>, ArrowError> {
    let entries = table.tables(slot)?.map(|entry| {
        let entry = entry?;
        let string = |slot| Ok::<_, ArrowError>(entry.string(slot)?.unwrap_or_default().to_owned());
        Ok((string(slot::KEY_VALUE_KEY)?, string(slot::KEY_VALUE_VALUE)?))
    });
    entries.collect()
}

fn decode_leaf_type(tag: u8, parameters: &Table<'_>) -> Result<DataType, ArrowError> {
    const FIRST: u16 = slot::TYPE_VALUE_0;
    const SECOND: u16 = slot::TYPE_VALUE_1;

    let int = |slot, default| Ok::<_, ArrowError>(parameters.scalar(slot)?.map_or(default, i32::from_le_bytes));
    let short = |default| Ok::<_, ArrowError>(parameters.scalar(FIRST)?.map_or(default, i16::from_le_bytes));
    let time_unit = |default| {
        Ok(match short(default)? {
            0 => TimeUnit::Second,
            1 => TimeUnit::Millisecond,
            2 => TimeUnit::Microsecond,
            3 => TimeUnit::Nanosecond,
            unit => return Err(unsupported("time unit", unit)),
        })
    };
    Ok(match tag {
        2 => match (int(FIRST, 0)?, parameters.scalar(SECOND)? == Some([1])) {
            (8, true) => DataType::Int8,
            (16, true) => DataType::Int16,
            (32, true) => DataType::Int32,
            (64, true) => DataType::Int64,
            (8, false) => DataType::UInt8,
            (16, false) => DataType::UInt16,
            (32, false) => DataType::UInt32,
            (64, false) => DataType::UInt64,
            (width, _) => return Err(unsupported("integer width", width)),
        },
        3 => match short(0)? {
            0 => DataType::Float16,
            1 => DataType::Float32,
            2 => DataType::Float64,
            precision => return Err(unsupported("floating-point precision", precision)),
        },
        4 => DataType::Binary,
        5 => DataType::Utf8,
        6 => DataType::Boolean,
        7 => {
            let (precision, scale) = (int(FIRST, 0)?, int(SECOND, 0)?);
            let precision = u8::try_from(precision).map_err(|_| unsupported("decimal precision", precision))?;
            let scale = i8::try_from(scale).map_err(|_| unsupported("decimal scale", scale))?;
            match int(slot::TYPE_VALUE_2, 128)? {
                32 => DataType::Decimal32(precision, scale),
                64 => DataType::Decimal64(precision, scale),
                128 => DataType::Decimal128(precision, scale),
                256 => DataType::Decimal256(precision, scale),
                width => return Err(unsupported("decimal width", width)),
            }
        }
        8 => match short(1)? {
            0 => DataType::Date32,
            1 => DataType::Date64,
            unit => return Err(unsupported("date unit", unit)),
        },
        9 => match (time_unit(1)?, int(SECOND, 32)?) {
            (unit @ (TimeUnit::Second | TimeUnit::Millisecond), 32) => DataType::Time32(unit),
            (unit @ (TimeUnit::Microsecond | TimeUnit::Nanosecond), 64) => DataType::Time64(unit),
            (_, width) => return Err(unsupported("width for its time unit", width)),
        },
        10 => DataType::Timestamp(time_unit(0)?, parameters.string(SECOND)?.map(Into::into)),
        11 => DataType::Interval(match short(0)? {
            0 => IntervalUnit::YearMonth,
            1 => IntervalUnit::DayTime,
            2 => IntervalUnit::MonthDayNano,
            unit => return Err(unsupported("interval unit", unit)),
        }),
        15 => DataType::FixedSizeBinary(int(FIRST, 0)?),
        19 => DataType::LargeBinary,
        20 => DataType::LargeUtf8,
        23 => DataType::BinaryView,
        24 => DataType::Utf8View,
        _ => return Err(unsupported("type", tag)),
    })
}

/// Decodes the record batch message of a `ReadRowsResponse`.
pub(crate) fn decode_record_batch_message(encoded: &Buffer, schema: SchemaRef) -> Result<RecordBatch, ArrowError> {
    let (metadata, body) = split_message(encoded)?;
    let metadata = Message::new(metadata);
    let (batch, body_length) = message_header(&metadata, RECORD_BATCH)?;
    if body.len() != body_length {
        return Err(malformed("a body that is not of the declared length"));
    }
    let rows = batch.scalar(slot::RECORD_LENGTH)?.map_or(0, i64::from_le_bytes);
    let rows = usize::try_from(rows).map_err(|_| malformed("a negative number of rows"))?;
    let lz4_compressed = match batch.table(slot::RECORD_COMPRESSION)? {
        None => false,
        // The codec, of which 0 is LZ4, and the method, of which 0 compresses each buffer.
        Some(compression) => match (
            compression.scalar(slot::COMPRESSION_CODEC)?.unwrap_or_default(),
            compression.scalar(slot::COMPRESSION_METHOD)?.unwrap_or_default(),
        ) {
            ([0], [0]) => true,
            ([codec], [method]) => return Err(unsupported("compression", format_args!("{codec}, {method}"))),
        },
    };
    let mut decoder = BatchDecoder {
        body: encoded.slice(encoded.len() - body_length),
        nodes: batch.vector(slot::RECORD_NODES)?.unwrap_or_default().iter(),
        buffers: batch.vector(slot::RECORD_BUFFERS)?.unwrap_or_default().iter(),
        end: 0,
        lz4_compressed,
    };
    let columns = schema.fields().iter().map(|field| {
        decoder.array(field.data_type()).map_err(|error| match error {
            ArrowError::MemoryError(_) | ArrowError::NotYetImplemented(_) => error,
            error => ipc_error(format!("column {:?}: {error}", field.name())),
        })
    });
    let columns = columns.collect::<Result<_, _>>()?;
    if decoder.nodes.len() != 0 || decoder.buffers.len() != 0 {
        return Err(malformed("more arrays than the schema has"));
    }
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    RecordBatch::try_new_with_options(schema, columns, &options)
}

/// Takes the arrays of a record batch from its body. Each has a node and then its buffers: validity,
/// offsets, values. The arrays of its children follow it.
struct BatchDecoder<'a> {
    body: Buffer,
    /// The length and the null count of each array.
    nodes: std::slice::Iter<'a, [u8; 16]>,
    /// The position and the length of each buffer.
    buffers: std::slice::Iter<'a, [u8; 16]>,
    /// Where the last buffer ended.
    end: usize,
    lz4_compressed: bool,
}

/// The two 64-bit integers of a node or a buffer, unless there is none or one is negative.
fn pair(bytes: Option<&[u8; 16]>) -> Option<(usize, usize)> {
    let [first, second] = bytes?.as_chunks().0 else {
        return None;
    };
    let size = |bytes: &[u8; 8]| usize::try_from(i64::from_le_bytes(*bytes)).ok();
    Some((size(first)?, size(second)?))
}

impl BatchDecoder<'_> {
    /// Strings and offsets take their own path because the validation of [`ArrayData`] is several
    /// times slower than that of the typed arrays.
    fn array(&mut self, data_type: &DataType) -> Result<ArrayRef, ArrowError> {
        let (length, null_count) = pair(self.nodes.next()).ok_or_else(|| malformed("an invalid length or no array"))?;
        let validity = self.buffer()?;
        let nulls = (null_count != 0)
            .then(|| nulls(validity, length, null_count))
            .transpose()?;
        Ok(match data_type {
            DataType::Utf8 => Arc::new(StringArray::try_new(self.offsets(length)?, self.buffer()?, nulls)?),
            DataType::Binary => Arc::new(BinaryArray::try_new(self.offsets(length)?, self.buffer()?, nulls)?),
            DataType::List(item) => {
                let offsets = self.offsets(length)?;
                let items = self.array(item.data_type())?;
                Arc::new(ListArray::try_new(item.clone(), offsets, items, nulls)?)
            }
            DataType::Struct(fields) => {
                let children = fields.iter().map(|field| self.array(field.data_type()));
                let children = children.collect::<Result<_, _>>()?;
                Arc::new(StructArray::try_new_with_length(
                    fields.clone(),
                    children,
                    nulls,
                    length,
                )?)
            }
            DataType::Boolean
            | DataType::Int64
            | DataType::Float64
            | DataType::Date32
            | DataType::Time64(TimeUnit::Microsecond)
            | DataType::Timestamp(TimeUnit::Microsecond, _)
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _)
            | DataType::Interval(_) => {
                let data = ArrayData::builder(data_type.clone())
                    .len(length)
                    .nulls(nulls)
                    .add_buffer(self.buffer()?)
                    .align_buffers(true);
                make_array(data.build()?)
            }
            _ => return Err(unsupported("array type", data_type)),
        })
    }

    /// The next buffer. Buffers have to follow each other in the body, or a small one could be
    /// decompressed and validated any number of times. Only empty ones may be anywhere.
    fn buffer(&mut self) -> Result<Buffer, ArrowError> {
        let (position, length) =
            pair(self.buffers.next()).ok_or_else(|| malformed("an invalid length or no buffer"))?;
        let buffer = self.body.try_slice_with_length(position, length);
        let buffer = buffer.map_err(|_| malformed("buffer outside the body"))?;
        if length != 0 {
            if position < self.end {
                return Err(malformed("overlapping buffers"));
            }
            self.end = position + length;
        }
        if self.lz4_compressed {
            decompress_buffer(buffer)
        } else {
            Ok(buffer)
        }
    }

    /// The next buffer as the offsets of `length` values. An empty array may leave them out.
    fn offsets(&mut self, length: usize) -> Result<OffsetBuffer<i32>, ArrowError> {
        let buffer = self.buffer()?;
        if length == 0 {
            return Ok(OffsetBuffer::new_empty());
        }
        if buffer.len() / size_of::<i32>() <= length {
            return Err(malformed("missing offsets"));
        }
        // An uncompressed buffer has the alignment that the message happens to have.
        let aligned = buffer.as_ptr().cast::<i32>().is_aligned();
        let buffer = if aligned {
            buffer
        } else {
            Buffer::from(buffer.as_slice())
        };
        let offsets = ScalarBuffer::<i32>::new(buffer, 0, length + 1);
        // Arrow only asserts this.
        if offsets.first().is_some_and(|first| *first < 0) || !offsets.is_sorted() {
            return Err(malformed("decreasing or negative offsets"));
        }
        Ok(OffsetBuffer::new(offsets))
    }
}

fn nulls(validity: Buffer, length: usize, null_count: usize) -> Result<NullBuffer, ArrowError> {
    if validity.len() < length.div_ceil(8) {
        return Err(malformed("truncated validity"));
    }
    let nulls = NullBuffer::new(BooleanBuffer::new(validity, 0, length));
    if nulls.null_count() != null_count {
        return Err(malformed("wrong null count"));
    }
    Ok(nulls)
}
