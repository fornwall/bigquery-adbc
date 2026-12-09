//! Rewriting any Arrow list-like layout as the one canonical list.
//!
//! Arrow has five array layouts (`List`, `LargeList`, `ListView`, `LargeListView`,
//! `FixedSizeList`), and a canonical `List` can still hide child values behind a NULL entry or
//! address only a window of its child. All are rewritten into one shape: i32 offsets, no null
//! buffer, and a child holding exactly the values the offsets address, in row order.
//!
//! The offset arithmetic lives in [`compact_list_ranges`]; every layout feeds it ranges. Offsets
//! and sizes are trusted: safe code only builds arrays with valid ones, and the C data interface
//! validates every imported batch in full (`src/ffi/import.rs`).

use std::sync::Arc;

use adbc_core::error::Result;
use arrow_array::{
    Array, ArrayRef, GenericListArray, GenericListViewArray, ListArray, OffsetSizeTrait, new_empty_array,
};
use arrow_buffer::{ArrowNativeType, OffsetBuffer};
use arrow_data::transform::MutableArrayData;
use arrow_schema::{DataType, Field};

use super::normalize_column;
use super::site::ValueSite;
use crate::error::{driver_defect, invalid_data};

pub(super) fn normalize_list_column(
    column: &ArrayRef,
    array: &ListArray,
    item: &Arc<Field>,
    site: &ValueSite<'_>,
) -> Result<ArrayRef> {
    // Gather before validation so NULL entries can hide invalid values. Use the original child
    // coordinates: compaction already builds fresh offsets and needs no intermediate window.
    if array.offsets().has_non_empty_nulls(array.nulls()) {
        return normalize_noncanonical_list_column(array.values(), array.len(), item, site, |index| {
            offset_value_range(array, index)
        });
    }
    let (start, child) = list_value_window(array);
    // The child holds every entry's values end to end, so a rejection below this point is
    // located by the offsets that address them rather than by an index into the child.
    let values = normalize_elements(&child, item, &site.list_elements(array.value_offsets(), start))?;
    // NULL lists become empty arrays. Reuse unchanged lists, but compare the item field too:
    // normalization may attach metadata without changing its physical values.
    if array.null_count() == 0 && Arc::ptr_eq(&child, &values) && array.value_field() == item {
        return Ok(column.clone());
    }
    let offsets = array.offsets().clone().subtract(array.offsets().first());
    list_of(item, offsets, values, site)
}

fn list_of(item: &Arc<Field>, offsets: OffsetBuffer<i32>, values: ArrayRef, site: &ValueSite<'_>) -> Result<ArrayRef> {
    ListArray::try_new(item.clone(), offsets, values, None)
        .map(|array| Arc::new(array) as ArrayRef)
        .map_err(|source| {
            invalid_data(format!(
                "BigQuery ingest list field {:?} is invalid: {source}",
                site.name()
            ))
        })
}

/// A sliced list retains its entire child. Only the addressed window belongs to this batch.
fn list_value_window(array: &ListArray) -> (usize, ArrayRef) {
    let offsets = array.offsets();
    let (start, end) = (offsets.first().as_usize(), offsets.last().as_usize());
    if start == 0 && end == array.values().len() {
        return (start, array.values().clone());
    }
    (start, array.values().slice(start, end - start))
}

/// Normalizes the elements of a list, refusing a NULL one, which a BigQuery array cannot hold. A
/// dictionary can hide NULLs among its values, so they are looked for once it is unpacked.
fn normalize_elements(values: &ArrayRef, item: &Field, site: &ValueSite<'_>) -> Result<ArrayRef> {
    let values = normalize_column(values, item, site)?;
    if let Some(element) = values
        .nulls()
        .and_then(|nulls| nulls.iter().position(|is_valid| !is_valid))
    {
        let (name, row) = (site.name(), site.row(element));
        return Err(invalid_data(format!(
            "BigQuery ingest list field {name:?} contains a NULL array element at row {row}; a \
             BigQuery array cannot contain NULL"
        )));
    }
    Ok(values)
}

/// The compacted i32 offsets of a normalized list plus the retained child value ranges.
type CompactedListLayout = (Vec<i32>, Vec<(usize, usize)>);

/// Rebuilds a list layout that hides no values behind null entries: `value_range` yields the
/// child value range of each non-null list, and the result is the compacted i32 offsets plus
/// the retained child ranges, coalesced when adjacent. Every list normalization shares this
/// offset arithmetic.
fn compact_list_ranges(
    length: usize,
    field_name: &str,
    mut value_range: impl FnMut(usize) -> Option<(usize, usize)>,
) -> Result<CompactedListLayout> {
    let mut normalized_offsets = Vec::with_capacity(length + 1);
    // Adjacent rows usually coalesce to one range; reserving one per row wastes 16 bytes per
    // list on 64-bit hosts, even when every list is empty.
    let mut retained_ranges: Vec<(usize, usize)> = Vec::new();
    let mut normalized_length = 0_i32;
    normalized_offsets.push(normalized_length);
    for index in 0..length {
        if let Some((start, end)) = value_range(index) {
            normalized_length = checked_list_length_add(normalized_length, end - start, field_name)?;
            if start != end {
                if let Some((_, retained_end)) = retained_ranges.last_mut()
                    && *retained_end == start
                {
                    *retained_end = end;
                } else {
                    retained_ranges.push((start, end));
                }
            }
        }
        normalized_offsets.push(normalized_length);
    }
    Ok((normalized_offsets, retained_ranges))
}

/// Gathers the retained child ranges of a compacted list into one contiguous values array.
///
/// This is `arrow_select::concat::concat` narrowed to the one gather the driver needs: slices of
/// a single source array. `MutableArrayData` copies ranges type-erased, so every value type stays
/// supported without linking arrow-select's per-type concat and interleave kernels.
fn gather_retained_values(
    values: &ArrayRef,
    ranges: &[(usize, usize)],
    item_type: &DataType,
    field_name: &str,
) -> Result<ArrayRef> {
    match ranges {
        [] => Ok(new_empty_array(item_type)),
        &[(0, end)] if end == values.len() => Ok(values.clone()),
        &[(start, end)] => Ok(values.slice(start, end - start)),
        ranges => {
            let data = values.to_data();
            let capacity = ranges.iter().map(|&(start, end)| end - start).sum();
            let mut gathered = MutableArrayData::new(vec![&data], false, capacity);
            for &(start, end) in ranges {
                gathered.try_extend(0, start, end).map_err(|source| {
                    driver_defect(format_args!(
                        "failed to gather BigQuery ingest list values in field \
                         {field_name:?}: {source}"
                    ))
                })?;
            }
            Ok(arrow_array::make_array(gathered.freeze()))
        }
    }
}

pub(super) fn normalize_noncanonical_list_column(
    values: &ArrayRef,
    length: usize,
    item: &Arc<Field>,
    site: &ValueSite<'_>,
    value_range: impl FnMut(usize) -> Option<(usize, usize)>,
) -> Result<ArrayRef> {
    let field_name = site.name();
    let (normalized_offsets, retained_ranges) = compact_list_ranges(length, field_name, value_range)?;
    let values = gather_retained_values(values, &retained_ranges, item.data_type(), field_name)?;
    let values = if retained_ranges.is_empty() {
        // An empty gather already carries the normalized item type.
        values
    } else {
        // The gathered child no longer addresses anything the caller handed over, so only the
        // offsets built alongside it can put an element back on its row.
        normalize_elements(&values, item, &site.list_elements(&normalized_offsets, 0))?
    };
    list_of(item, OffsetBuffer::new(normalized_offsets.into()), values, site)
}

/// Canonicalizes either Arrow list-view layout while preserving its row order and ranges.
///
/// List views may address their child values out of order or more than once. The range compactor
/// gathers each row's range in row order, so overlapping and non-monotonic views keep their
/// logical values in the canonical offset-encoded layout.
pub(super) fn normalize_list_view_column<O: OffsetSizeTrait>(
    array: &GenericListViewArray<O>,
    item: &Arc<Field>,
    site: &ValueSite<'_>,
) -> Result<ArrayRef> {
    normalize_noncanonical_list_column(array.values(), array.len(), item, site, |index| {
        array.is_valid(index).then(|| {
            let start = array.value_offset(index).as_usize();
            (start, start + array.value_size(index).as_usize())
        })
    })
}

fn checked_list_length_add(current: i32, additional: usize, field_name: &str) -> Result<i32> {
    let overflow = || {
        invalid_data(format!(
            "BigQuery ingest list field {field_name:?} exceeds Arrow i32 offsets"
        ))
    };
    let additional = i32::try_from(additional).map_err(|_| overflow())?;
    current.checked_add(additional).ok_or_else(overflow)
}

/// Returns the child value range of offset-encoded list entry `index`, `None` for a null entry.
pub(super) fn offset_value_range<O: OffsetSizeTrait>(
    array: &GenericListArray<O>,
    index: usize,
) -> Option<(usize, usize)> {
    let offsets = array.value_offsets();
    #[expect(
        clippy::indexing_slicing,
        reason = "a list array stores len + 1 offsets, and index < len"
    )]
    array
        .is_valid(index)
        .then(|| (offsets[index].as_usize(), offsets[index + 1].as_usize()))
}

#[cfg(test)]
mod tests;
