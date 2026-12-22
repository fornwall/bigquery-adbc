//! Rewrites every Arrow list layout as the one BigQuery takes: 32-bit offsets, without NULL lists.
//!
//! Offsets and sizes are trusted: safe code only builds arrays with valid ones, and the C data
//! interface validates every imported batch in full (`src/ffi/import.rs`).

use std::ops::Range;
use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::{Array, ArrayRef, ListArray, OffsetSizeTrait};
use arrow_buffer::{ArrowNativeType, NullBuffer, OffsetBuffer};
use arrow_data::transform::MutableArrayData;
use arrow_schema::{DataType, Field, FieldRef};

use super::{Normalized, normalize_column, refuse};

/// Where a list has its values: the range of them that belongs to each row.
type Entries<'a> = Box<dyn Fn(usize) -> Range<usize> + 'a>;

/// The values of a list `column` of any layout, and which of them each row has. A NULL list can
/// have values too.
pub(in crate::ingest) fn list_entries(column: &dyn Array) -> Option<(&ArrayRef, Entries<'_>)> {
    fn list<O: OffsetSizeTrait>(column: &dyn Array) -> (&ArrayRef, Entries<'_>) {
        let list = column.as_list::<O>();
        #[expect(clippy::indexing_slicing, reason = "a list has an offset more than rows")]
        let entry = move |row: usize| list.value_offsets()[row].as_usize()..list.value_offsets()[row + 1].as_usize();
        (list.values(), Box::new(entry))
    }
    fn view<O: OffsetSizeTrait>(column: &dyn Array) -> (&ArrayRef, Entries<'_>) {
        let list = column.as_list_view::<O>();
        let entry = move |row| {
            let start = list.value_offset(row).as_usize();
            start..start + list.value_size(row).as_usize()
        };
        (list.values(), Box::new(entry))
    }
    Some(match column.data_type() {
        DataType::List(_) => list::<i32>(column),
        DataType::LargeList(_) => list::<i64>(column),
        DataType::ListView(_) => view::<i32>(column),
        DataType::LargeListView(_) => view::<i64>(column),
        DataType::FixedSizeList(_, size) => {
            let size = size.as_usize();
            let values = column.as_fixed_size_list().values();
            (values, Box::new(move |row| row * size..(row + 1) * size))
        }
        _ => return None,
    })
}

pub(super) fn normalize_list(column: &ArrayRef, item: &FieldRef, hidden: Option<&NullBuffer>) -> Normalized {
    let nulls = NullBuffer::union(column.nulls(), hidden);
    let list = column
        .as_list_opt::<i32>()
        .filter(|list| !list.offsets().has_non_empty_nulls(nulls.as_ref()));
    let (offsets, elements) = match list {
        // A slice shares the elements of the whole list. Only its own belong to this batch.
        Some(list) => {
            let (start, end) = (list.offsets().first().as_usize(), list.offsets().last().as_usize());
            (list.offsets().clone(), list.values().slice(start, end - start))
        }
        None => gather(column, nulls.as_ref())?,
    };
    let values = normalize_elements(&elements, item).map_err(|mut refusal| {
        let first = offsets.first().as_usize();
        // Empty lists repeat an offset. The last one that is not past the element starts its list.
        let list_of = |element| offsets.partition_point(|offset| offset.as_usize() <= first + element) - 1;
        refusal.row = refusal.row.map(list_of);
        refusal
    })?;
    if let Some(list) = list
        && list.null_count() == 0
        && list.value_field() == item
        && Arc::ptr_eq(&elements, &values)
    {
        return Ok(column.clone());
    }
    let first = offsets.first();
    Ok(Arc::new(ListArray::try_new(
        item.clone(),
        offsets.clone().subtract(first),
        values,
        None,
    )?))
}

fn normalize_elements(elements: &ArrayRef, item: &Field) -> Normalized {
    let values = normalize_column(elements, item, None)?;
    // A dictionary can have NULLs among its values, so they are looked for once it is unpacked.
    if let Some(nulls) = values.nulls().filter(|nulls| nulls.null_count() > 0) {
        let element = nulls.iter().position(|valid| !valid);
        refuse(
            element,
            format_args!("with a NULL element, which a BigQuery array cannot hold"),
        )?;
    }
    Ok(values)
}

/// The elements of the lists that are not NULL, in the order of the rows, and their offsets.
fn gather(column: &ArrayRef, nulls: Option<&NullBuffer>) -> Normalized<(OffsetBuffer<i32>, ArrayRef)> {
    let (values, entry) = list_entries(column).ok_or_else(|| "it is not a list".to_owned())?;
    let mut offsets = Vec::with_capacity(column.len() + 1);
    let mut ranges: Vec<Range<usize>> = Vec::new();
    let mut length = 0;
    offsets.push(0);
    for row in 0..column.len() {
        if nulls.is_none_or(|nulls| nulls.is_valid(row)) {
            let entry = entry(row);
            length += entry.len();
            match ranges.last_mut() {
                Some(last) if last.end == entry.start => last.end = entry.end,
                _ if entry.is_empty() => {}
                _ => ranges.push(entry),
            }
        }
        offsets
            .push(i32::try_from(length).map_err(|_| "its lists have too many elements for 32-bit offsets".to_owned())?);
    }
    let elements = match ranges.as_slice() {
        [] => values.slice(0, 0),
        [range] => values.slice(range.start, range.len()),
        ranges => {
            // Copies ranges of any type, without the per-type kernels of `arrow_select::concat`.
            let data = values.to_data();
            let mut gathered = MutableArrayData::new(vec![&data], false, length);
            for range in ranges {
                gathered.try_extend(0, range.start, range.end)?;
            }
            arrow_array::make_array(gathered.freeze())
        }
    };
    Ok((OffsetBuffer::new(offsets.into()), elements))
}

#[cfg(test)]
mod tests;
