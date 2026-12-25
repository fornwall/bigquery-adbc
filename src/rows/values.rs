//! Result rows, converted into Arrow column by column.
//!
//! The Arrow schema that [`crate::types::schema`] converted decides how a value is read. The REST
//! schema is not consulted again.

use std::fmt::Display;
use std::sync::Arc;

use arrow_array::{
    Array as _, ArrayRef, ListArray, RecordBatch, RecordBatchOptions, StringArray, StructArray, make_array,
};
use arrow_buffer::{
    ArrowNativeType as _, BooleanBuffer, Buffer, MutableBuffer, NullBuffer, OffsetBuffer, ToByteSlice as _,
};
use arrow_data::ArrayData;
use arrow_schema::{ArrowError, DataType, Field, Fields, SchemaRef};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;

use super::rest::{Cell, RestRows, Span};
use super::scalars::{
    parse_bignumeric, parse_boolean, parse_date, parse_datetime, parse_float, parse_integer, parse_interval,
    parse_numeric, parse_time, parse_timestamp,
};
use crate::cancellation::CancelFlag;
use crate::types::{BigQueryType, range_metadata};

/// Converts rows into a batch of `schema`. A failure names its row in the result, in which `rows`
/// starts at `first_row`. A conversion that `cancellation` ends fails too.
pub(crate) fn rest_rows_to_record_batch(
    rows: &RestRows,
    first_row: usize,
    schema: SchemaRef,
    cancellation: &CancelFlag,
) -> Result<RecordBatch, ArrowError> {
    let converter = Converter { rows, cancellation };
    let fields = schema.fields();
    let columns = if rows.table.len() == rows.len() * fields.len() {
        converter.columns("column", fields, &rows.table, None)
    } else {
        Err(Failure::new(
            0,
            format!("expected an object of {} values", fields.len()),
        ))
    };
    match columns {
        Ok(columns) => {
            let options = RecordBatchOptions::new().with_row_count(Some(rows.len()));
            RecordBatch::try_new_with_options(schema, columns, &options)
        }
        // Nobody reads the result any more.
        Err(_) if cancellation.is_set() => Err(ArrowError::ComputeError(
            "BigQuery result conversion was cancelled".to_owned(),
        )),
        Err(Failure { row, path, reason }) => Err(ArrowError::ParseError(format!(
            "failed to decode BigQuery result row {}{path}: {reason}",
            first_row + row
        ))),
    }
}

/// The cells of one column: the one at `index` in each row of a table.
#[derive(Clone, Copy)]
struct Cells<'a> {
    table: &'a [Cell],
    /// How many cells a row has.
    width: usize,
    index: usize,
}

impl<'a> Cells<'a> {
    #[inline]
    fn iter(self) -> impl ExactSizeIterator<Item = &'a Cell> {
        let rows = self.table.chunks_exact(self.width);
        rows.map(move |row| row.get(self.index).unwrap_or(&Cell::Null))
    }
}

/// Why a value cannot be converted. `row` is its index in the column being converted, and `path`
/// leads from there to the value.
#[derive(Default)]
struct Failure {
    row: usize,
    path: String,
    reason: String,
}

impl Failure {
    #[cold]
    fn new(row: usize, reason: impl Into<String>) -> Self {
        Self {
            row,
            path: String::new(),
            reason: reason.into(),
        }
    }

    /// The failure of a nested value, seen from the column that contains it.
    #[cold]
    fn inside(mut self, row: usize, step: impl Display) -> Self {
        self.row = row;
        self.path = format!(", {step}{}", self.path);
        self
    }
}

struct Converter<'a> {
    rows: &'a RestRows,
    cancellation: &'a CancelFlag,
}

impl Converter<'_> {
    /// Converts a table of `cells`, one row after the other. A row that `parents` marks as NULL has
    /// only NULLs, which its fields need not allow.
    fn columns(
        &self,
        kind: &str,
        fields: &Fields,
        cells: &[Cell],
        parents: Option<&NullBuffer>,
    ) -> Result<Vec<ArrayRef>, Failure> {
        let convert = |(index, field): (usize, &Arc<Field>)| {
            let cells = Cells {
                table: cells,
                width: fields.len(),
                index,
            };
            let array = self.column(field, cells)?;
            if !field.is_nullable() && array.null_count() > parents.map_or(0, NullBuffer::null_count) {
                let is_missing = |(row, cell): (usize, &Cell)| {
                    matches!(cell, Cell::Null) && parents.is_none_or(|parents| parents.is_valid(row))
                };
                let row = cells.iter().enumerate().position(is_missing).unwrap_or_default();
                return Err(Failure::new(row, "BigQuery returned a NULL for a REQUIRED field"));
            }
            Ok(array)
        };
        fields
            .iter()
            .enumerate()
            .map(|(index, field)| {
                convert((index, field)).map_err(|failure| {
                    let row = failure.row;
                    failure.inside(row, format_args!("{kind} {:?}", field.name()))
                })
            })
            .collect()
    }

    fn column(&self, field: &Field, cells: Cells<'_>) -> Result<ArrayRef, Failure> {
        // A response is small enough that no single column needs further checks.
        if self.cancellation.is_set() {
            return Err(Failure::default());
        }
        let data_type = field.data_type();
        let length = cells.iter().len();
        match data_type {
            DataType::List(item) => return self.list(item, cells),
            DataType::Struct(fields) => {
                let (cells, nulls) = self.records(cells, fields.len(), range_metadata(field).is_some())?;
                let columns = self.columns("field", fields, &cells, nulls.as_ref())?;
                return StructArray::try_new_with_length(fields.clone(), columns, nulls, length)
                    .map(|array| Arc::new(array) as ArrayRef)
                    .map_err(|source| Failure::new(0, source.to_string()));
            }
            _ => {}
        }
        let Some(kind) = BigQueryType::of_canonical(data_type) else {
            return Err(Failure::new(0, format!("no REST decoder for Arrow type {data_type}")));
        };
        let (buffers, nulls) = match kind {
            BigQueryType::String => return self.strings(cells),
            BigQueryType::Bytes => {
                let (buffers, nulls) = self.bytes(kind, cells)?;
                (buffers.into(), nulls)
            }
            BigQueryType::Bool => {
                let (values, nulls) = self.fixed_width(kind, cells, 1)?;
                let bits = BooleanBuffer::collect_bool(length, |row| values.get(row) == Some(&1));
                (vec![bits.into_inner()], nulls)
            }
            _ => {
                let (values, nulls) = self.fixed_width(kind, cells, data_type.primitive_width().unwrap_or(1))?;
                (vec![values], nulls)
            }
        };
        ArrayData::builder(data_type.clone())
            .len(length)
            .buffers(buffers)
            .nulls(nulls)
            .build()
            .map(make_array)
            .map_err(|source| Failure::new(0, source.to_string()))
    }

    fn strings(&self, cells: Cells<'_>) -> Result<ArrayRef, Failure> {
        let ([offsets, data], nulls) = self.bytes(BigQueryType::String, cells)?;
        StringArray::try_new(OffsetBuffer::new(offsets.into()), data, nulls)
            .map(|array| Arc::new(array) as ArrayRef)
            .map_err(|_| {
                // What Arrow checks of these buffers, and nothing has yet, is a string's UTF-8.
                let is_invalid =
                    |cell: &Cell| matches!(cell, Cell::Text(span) if str::from_utf8(self.rows.text(*span)).is_err());
                Failure::new(
                    cells.iter().position(is_invalid).unwrap_or_default(),
                    "the value is not UTF-8",
                )
            })
    }

    /// Reads values of `width` bytes, which are zero for a NULL.
    // Inlined, it would be compiled for size like its caller, and so would the functions below.
    #[inline(never)]
    #[optimize(speed)]
    fn fixed_width(
        &self,
        kind: BigQueryType,
        cells: Cells<'_>,
        width: usize,
    ) -> Result<(Buffer, Option<NullBuffer>), Failure> {
        let mut values = MutableBuffer::from_len_zeroed(cells.iter().len() * width);
        let mut has_nulls = false;
        for (row, (cell, value)) in cells.iter().zip(values.chunks_exact_mut(width)).enumerate() {
            match self.text(kind, row, cell)? {
                None => has_nulls = true,
                Some(text) => parse(kind, text, value).ok_or_else(|| Failure::new(row, invalid(kind)))?,
            }
        }
        Ok((values.into(), has_nulls.then(|| validity(cells))))
    }

    /// Reads strings or bytes into the two buffers of an array, the offsets and the data.
    #[inline(never)]
    #[optimize(speed)]
    fn bytes(&self, kind: BigQueryType, cells: Cells<'_>) -> Result<([Buffer; 2], Option<NullBuffer>), Failure> {
        let text_length = |cell: &Cell| match cell {
            Cell::Text(span) => span.end - span.start,
            _ => 0,
        };
        let mut data = Vec::with_capacity(cells.iter().map(text_length).sum());
        let mut offsets = Vec::with_capacity(cells.iter().len() + 1);
        offsets.push(0_i32);
        let mut has_nulls = false;
        for (row, cell) in cells.iter().enumerate() {
            match self.text(kind, row, cell)? {
                None => has_nulls = true,
                Some(text) if kind == BigQueryType::Bytes => {
                    decode_base64(text, &mut data).ok_or_else(|| Failure::new(row, invalid(kind)))?;
                }
                Some(text) => data.extend_from_slice(text),
            }
            // It fits: the data is not longer than the response, of which the client takes 128 MiB.
            offsets.push(i32::usize_as(data.len()));
        }
        Ok(([offsets.into(), data.into()], has_nulls.then(|| validity(cells))))
    }

    /// The text of a cell, `None` for a NULL.
    #[inline]
    fn text(&self, kind: BigQueryType, row: usize, cell: &Cell) -> Result<Option<&[u8]>, Failure> {
        match cell {
            Cell::Null => Ok(None),
            Cell::Text(span) => Ok(Some(self.rows.text(*span))),
            Cell::Array(_) | Cell::Record(_) => {
                let reason = format!("expected the text of a {}, not an array or object", kind.sql());
                Err(Failure::new(row, reason))
            }
        }
    }

    fn list(&self, item: &Arc<Field>, cells: Cells<'_>) -> Result<ArrayRef, Failure> {
        let mut elements = Vec::new();
        let mut offsets = Vec::with_capacity(cells.iter().len() + 1);
        offsets.push(0_i32);
        for (row, cell) in cells.iter().enumerate() {
            match cell {
                // BigQuery has no NULL arrays and sends an empty one instead.
                Cell::Null => {}
                Cell::Array(span) => elements.extend_from_slice(self.rows.cells(*span)),
                Cell::Text(_) | Cell::Record(_) => return Err(Failure::new(row, "expected an array")),
            }
            offsets.push(i32::try_from(elements.len()).map_err(|_| Failure::new(row, "too many array elements"))?);
        }
        let cells = Cells {
            table: &elements,
            width: 1,
            index: 0,
        };
        let values = self.column(item, cells).map_err(|failure| {
            let row = offsets
                .partition_point(|offset| offset.as_usize() <= failure.row)
                .saturating_sub(1);
            let first = offsets.get(row).map_or(0, |offset| offset.as_usize());
            let element = failure.row - first;
            failure.inside(row, format_args!("element {element}"))
        })?;
        ListArray::try_new(item.clone(), OffsetBuffer::new(offsets.into()), values, None)
            .map(|array| Arc::new(array) as ArrayRef)
            .map_err(|source| Failure::new(0, source.to_string()))
    }

    /// The cells of RECORD or RANGE values of `width` fields, one value after the other, and which
    /// values are NULL.
    fn records(
        &self,
        values: Cells<'_>,
        width: usize,
        is_range: bool,
    ) -> Result<(Vec<Cell>, Option<NullBuffer>), Failure> {
        let mut cells = Vec::with_capacity(values.iter().len() * width);
        let mut has_nulls = false;
        for (row, value) in values.iter().enumerate() {
            let fits = match value {
                Cell::Null => {
                    cells.extend(std::iter::repeat_n(Cell::Null, width));
                    has_nulls = true;
                    true
                }
                Cell::Text(span) if is_range => {
                    let bounds = self.range_bounds(*span);
                    cells.extend(bounds.into_iter().flatten());
                    bounds.is_some() && width == 2
                }
                Cell::Record(span) if !is_range => {
                    let fields = self.rows.cells(*span);
                    cells.extend_from_slice(fields);
                    fields.len() == width
                }
                _ => false,
            };
            if !fits {
                let expected = if is_range { "a RANGE" } else { "an object" };
                return Err(Failure::new(row, format!("expected {expected} of {width} values")));
            }
        }
        Ok((cells, has_nulls.then(|| validity(values))))
    }

    /// The bounds of a `[start, end)` literal. One that is `UNBOUNDED` or empty is NULL.
    fn range_bounds(&self, literal: Span) -> Option<[Cell; 2]> {
        let text = self.rows.text(literal);
        let bounds = text.trim_ascii().strip_prefix(b"[")?.strip_suffix(b")")?;
        let comma = bounds.iter().position(|&byte| byte == b',')?;
        let bound = |bound: &[u8]| {
            let bound = bound.trim_ascii();
            if bound.is_empty() || bound == b"UNBOUNDED" {
                return Some(Cell::Null);
            }
            let range = text.subslice_range(bound)?;
            Some(Cell::Text(Span {
                start: literal.start + range.start,
                end: literal.start + range.end,
            }))
        };
        Some([bound(bounds.get(..comma)?)?, bound(bounds.get(comma + 1..)?)?])
    }
}

/// Which of the cells are not NULL.
#[inline(never)]
#[optimize(speed)]
fn validity(cells: Cells<'_>) -> NullBuffer {
    let mut cells = cells.iter();
    BooleanBuffer::collect_bool(cells.len(), |_| !matches!(cells.next(), Some(Cell::Null))).into()
}

/// Inlined, this would slow down the reading of strings.
#[inline(never)]
fn decode_base64(text: &[u8], data: &mut Vec<u8>) -> Option<()> {
    BASE64.decode_vec(text, data).ok()
}

/// Reads a text into the bytes of a value of `kind`. A BOOL takes one.
#[inline]
fn parse(kind: BigQueryType, text: &[u8], value: &mut [u8]) -> Option<()> {
    let mut store = |bytes: &[u8]| value.copy_from_slice(bytes);
    match kind {
        BigQueryType::Int64 => store(parse_integer(text)?.to_byte_slice()),
        BigQueryType::Float64 => store(parse_float(text)?.to_byte_slice()),
        BigQueryType::Bool => store(&[parse_boolean(text)?.into()]),
        BigQueryType::Date => store(parse_date(text)?.to_byte_slice()),
        BigQueryType::Time => store(parse_time(text)?.to_byte_slice()),
        BigQueryType::DateTime => store(parse_datetime(text)?.to_byte_slice()),
        BigQueryType::Timestamp => store(parse_timestamp(text)?.to_byte_slice()),
        BigQueryType::Numeric => store(parse_numeric(text)?.to_byte_slice()),
        BigQueryType::BigNumeric => store(parse_bignumeric(text)?.to_byte_slice()),
        BigQueryType::Interval => store(parse_interval(text)?.to_byte_slice()),
        _ => return None,
    }
    Some(())
}

#[cold]
fn invalid(kind: BigQueryType) -> String {
    match kind {
        // BigQuery's range is wider than Arrow's. Moving hours into the days would change what
        // EXTRACT returns.
        BigQueryType::Interval => "the value is not an INTERVAL that Arrow can hold, whose time part ends at \
                                   2562047:47:16.854775807; select it as CAST(x AS STRING) or as the EXTRACT parts \
                                   you need"
            .to_owned(),
        _ => format!("the value is not a valid {}", kind.sql()),
    }
}

#[cfg(test)]
mod tests;
