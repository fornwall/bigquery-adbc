//! How many input rows to normalize for the next AppendRows request.
//!
//! The density of the last chunk suggests a number, but says nothing about the rows still to come:
//! a column of empty strings followed by long ones would put every remaining row in one window.
//! Normalization copies a window whole, and its 32-bit offsets address at most 2 GiB, so a window
//! is also limited by the size of its normalized rows.

use std::ops::Range;

use arrow_array::cast::AsArray as _;
use arrow_array::{Array, ArrayRef, OffsetSizeTrait, RecordBatch, downcast_dictionary_array};
use arrow_schema::{DataType, Fields, Schema};

use crate::ingest::normalize::list::list_entries;

/// The bytes that a range of a column's rows takes once normalized.
type Size<'a> = Box<dyn Fn(Range<usize>) -> usize + 'a>;

/// The rows from `offset` that should take `target_size` in the next window of `input`, starting
/// from the number `suggested`.
pub(super) fn window_rows(
    input: &RecordBatch,
    schema: &Schema,
    offset: usize,
    suggested: usize,
    target_size: usize,
) -> usize {
    let limit = target_size.saturating_mul(2);
    let size = size_of_all(input.columns(), schema.fields(), limit);
    let mut rows = suggested.clamp(1, input.num_rows() - offset);
    while rows > 1 {
        let actual = size(offset..offset + rows);
        if actual <= limit {
            return scaled(rows, target_size, actual).clamp(1, rows);
        }
        // The size is only exact up to the limit, so it says nothing more.
        rows /= 2;
    }
    rows
}

/// `rows * target / actual`, rounded down.
pub(super) fn scaled(rows: usize, target: usize, actual: usize) -> usize {
    let scaled = (rows as u128) * (target as u128) / (actual.max(1) as u128);
    usize::try_from(scaled).unwrap_or(usize::MAX)
}

/// Adds up `sizes` until they exceed `limit`. Dictionaries and list views can refer to the same
/// value from many rows, and views of views would otherwise take forever to add up.
fn add_up(first: usize, sizes: impl Iterator<Item = usize>, limit: usize) -> usize {
    let mut total = first;
    for size in sizes {
        total = total.saturating_add(size);
        if total > limit {
            break;
        }
    }
    total
}

fn size_of_all<'a>(columns: &'a [ArrayRef], fields: &'a Fields, limit: usize) -> Size<'a> {
    let sizes: Vec<_> = columns
        .iter()
        .zip(fields)
        .map(|(column, field)| size_of(column, field.data_type(), limit))
        .collect();
    Box::new(move |rows| {
        add_up(
            rows.len().div_ceil(8),
            sizes.iter().map(|size| size(rows.clone())),
            limit,
        )
    })
}

/// Sizes the rows of `column` by the values they refer to, as `target`, the type it is normalized
/// to. The buffers of a slice would not do, since it shares them with the rows around it.
fn size_of<'a>(column: &'a dyn Array, target: &'a DataType, limit: usize) -> Size<'a> {
    fn spans<O: OffsetSizeTrait>(offsets: &[O]) -> Size<'_> {
        #[expect(clippy::indexing_slicing, reason = "an array has an offset more than rows")]
        Box::new(|rows| (offsets[rows.end] - offsets[rows.start]).as_usize() + OFFSET_BYTES * rows.len())
    }
    #[expect(
        clippy::cast_possible_truncation,
        reason = "the low 32 bits of an Arrow view are the value's length by definition"
    )]
    fn views(views: &[u128]) -> Size<'_> {
        let length = |view: &u128| *view as u32 as usize + OFFSET_BYTES;
        Box::new(move |rows| views.get(rows).unwrap_or_default().iter().map(length).sum())
    }
    match (column.data_type(), target) {
        (DataType::Utf8, _) => spans(column.as_string::<i32>().value_offsets()),
        (DataType::LargeUtf8, _) => spans(column.as_string::<i64>().value_offsets()),
        (DataType::Binary, _) => spans(column.as_binary::<i32>().value_offsets()),
        (DataType::LargeBinary, _) => spans(column.as_binary::<i64>().value_offsets()),
        (DataType::Utf8View, _) => views(column.as_string_view().views()),
        (DataType::BinaryView, _) => views(column.as_binary_view().views()),
        (&DataType::FixedSizeBinary(size), _) => {
            let width = usize::try_from(size).unwrap_or_default() + OFFSET_BYTES;
            Box::new(move |rows| rows.len().saturating_mul(width))
        }
        (DataType::Struct(_), DataType::Struct(fields)) => size_of_all(column.as_struct().columns(), fields, limit),
        (DataType::Dictionary(_, _), DataType::Utf8 | DataType::Binary | DataType::List(_) | DataType::Struct(_)) => {
            let null = null_bytes(target, 1);
            downcast_dictionary_array!(
                column => {
                    let value = size_of(column.values(), target, limit);
                    Box::new(move |rows| {
                        let sizes = rows.map(|row| column.key(row).map_or(null, |key| value(key..key + 1)));
                        add_up(0, sizes, limit)
                    })
                },
                _ => unreachable!("the column has a dictionary data type"),
            )
        }
        (source, DataType::List(item)) if let Some((values, entry)) = list_entries(column) => {
            let elements = size_of(values, item.data_type(), limit);
            let scattered = matches!(source, DataType::ListView(_) | DataType::LargeListView(_));
            Box::new(move |rows| {
                let offsets = OFFSET_BYTES.saturating_mul(rows.len());
                if scattered {
                    let valid = rows.filter(|&row| column.is_valid(row));
                    add_up(offsets, valid.map(|row| elements(entry(row))), limit)
                } else if rows.is_empty() {
                    0
                } else {
                    offsets.saturating_add(elements(entry(rows.start).start..entry(rows.end - 1).end))
                }
            })
        }
        _ => Box::new(|rows| null_bytes(target, rows.len())),
    }
}

/// Normalized strings, bytes and lists have 32-bit offsets.
const OFFSET_BYTES: usize = 4;

/// The size of `rows` NULLs, or of any values of a type of fixed width.
fn null_bytes(target: &DataType, rows: usize) -> usize {
    match target {
        DataType::Struct(fields) => fields
            .iter()
            .map(|field| null_bytes(field.data_type(), rows))
            .fold(rows.div_ceil(8), usize::saturating_add),
        DataType::Boolean => rows.div_ceil(8),
        _ => rows.saturating_mul(target.primitive_width().unwrap_or(OFFSET_BYTES)),
    }
}

#[cfg(test)]
mod tests;
