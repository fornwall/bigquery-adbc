//! Rewrites every Arrow list layout as the one BigQuery takes: 32-bit offsets, without NULL lists.
//!
//! Offsets and sizes are trusted: safe code only builds arrays with valid ones, and the C data
//! interface validates every imported batch in full (`src/ffi/import.rs`).

use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::{Array, ArrayRef, ListArray};
use arrow_buffer::{ArrowNativeType, NullBuffer};
use arrow_schema::{Field, FieldRef};

use super::gather::Rows;
use super::{Normalized, normalize_column, refuse};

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
        None => Rows::new(column.len(), nulls.as_ref(), |row| row).gather_lists(column)?,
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

#[cfg(test)]
mod tests;
