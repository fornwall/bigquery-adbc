//! Converts Arrow batches to the canonical ingest schema, sharing every column that is already in
//! it.
//!
//! [`list`] rewrites the list layouts, and [`values`] and [`decimal`] check the values against what
//! their columns can hold and convert them to the wire.

use std::borrow::Cow;
use std::sync::Arc;

use adbc_core::error::Result;
use arrow_array::cast::AsArray as _;
use arrow_array::{Array, ArrayRef, RecordBatch, StructArray, new_null_array};
use arrow_buffer::NullBuffer;
use arrow_schema::{ArrowError, DataType, Field, Fields, SchemaRef};

use crate::error::invalid_data;
use crate::types::{dictionary_keys, range_metadata};

mod decimal;
mod gather;
mod list;
mod values;

use gather::Rows;

/// Why a batch cannot be written. The field and row are filled in on the way out, so that valid
/// columns need not keep track of them.
#[derive(Debug)]
struct Refusal {
    /// The innermost column or struct field. The elements of a list go by its name.
    field: Option<String>,
    /// The index of the refused value in the array at hand, unless the whole array is refused.
    row: Option<usize>,
    /// Follows "holds a value at row N", if there is a row.
    reason: String,
}

impl From<String> for Refusal {
    fn from(reason: String) -> Self {
        Self {
            field: None,
            row: None,
            reason,
        }
    }
}

impl From<ArrowError> for Refusal {
    fn from(source: ArrowError) -> Self {
        source.to_string().into()
    }
}

/// Refuses the value at `row`, if the search for one found any.
fn refuse(row: Option<usize>, reason: std::fmt::Arguments<'_>) -> Normalized<()> {
    match row {
        Some(_) => Err(Refusal {
            row,
            ..reason.to_string().into()
        }),
        None => Ok(()),
    }
}

type Normalized<T = ArrayRef> = std::result::Result<T, Refusal>;

/// Converts a window of the bound stream to `schema`, the one Storage Write receives. A refused
/// value is reported by its row in the stream, where the window starts at `first_row`.
pub(crate) fn normalize_rows(batch: RecordBatch, schema: SchemaRef, first_row: usize) -> Result<RecordBatch> {
    let normalized = normalize_fields(batch.columns(), schema.fields(), None).and_then(|columns| match columns {
        Cow::Borrowed(_) if batch.schema_ref() == &schema => Ok(None),
        columns => Ok(Some(RecordBatch::try_new(schema, columns.into_owned())?)),
    });
    normalized
        .map(|changed| changed.unwrap_or(batch))
        .map_err(|Refusal { field, row, reason }| {
            let subject = field.map_or_else(|| "batch".to_owned(), |name| format!("field {name:?}"));
            invalid_data(match row {
                Some(row) => format!(
                    "BigQuery ingest {subject} holds a value at row {} {reason}",
                    first_row + row
                ),
                None => format!("failed to convert BigQuery ingest {subject}: {reason}"),
            })
        })
}

/// Normalizes the columns of a batch, or the children of a struct whose NULLs are `hidden`. They are
/// borrowed if none of them changed.
fn normalize_fields<'a>(
    columns: &'a [ArrayRef],
    fields: &Fields,
    hidden: Option<&NullBuffer>,
) -> Normalized<Cow<'a, [ArrayRef]>> {
    if columns.len() != fields.len() {
        return Err(format!("it has {} fields, not {}", columns.len(), fields.len()).into());
    }
    let mut normalized = Cow::Borrowed(columns);
    for (index, (column, field)) in columns.iter().zip(fields).enumerate() {
        let changed = normalize_column(column, field, hidden).map_err(|mut refusal| {
            refusal.field.get_or_insert_with(|| field.name().clone());
            refusal
        })?;
        if !Arc::ptr_eq(column, &changed)
            && let Some(column) = normalized.to_mut().get_mut(index)
        {
            *column = changed;
        }
    }
    Ok(normalized)
}

/// `hidden` has the NULLs of the structs around `column`. The values behind them are arbitrary, so
/// they are neither checked nor sent.
fn normalize_column(column: &ArrayRef, field: &Field, hidden: Option<&NullBuffer>) -> Normalized {
    match (column.data_type(), field.data_type()) {
        (source, target) if source == target && holds_any_value(field) => Ok(column.clone()),
        // The table settled the type of an all-NULL column. Its NULLs are normalized like any
        // others: a NULL list becomes an empty array.
        (DataType::Null, target) => normalize_column(&new_null_array(target, column.len()), field, None),
        (DataType::Dictionary(..), _) if let Some((values, key)) = dictionary_keys(column) => {
            let nulls = NullBuffer::union(column.nulls(), hidden);
            let rows = Rows::new(column.len(), nulls.as_ref(), key);
            normalize_column(&rows.gather(values)?, field, None)
        }
        (DataType::Struct(_), DataType::Struct(fields)) => {
            let array = column.as_struct();
            let nulls = NullBuffer::union(array.nulls(), hidden);
            let mut columns = normalize_fields(array.columns(), fields, nulls.as_ref())?;
            if let (Some(range), [start, end]) = (range_metadata(field), columns.as_ref()) {
                values::check_bounds(start, end)?;
                if range == "RANGE<DATETIME>" {
                    columns = vec![values::pack_datetimes(start), values::pack_datetimes(end)].into();
                }
            }
            match columns {
                Cow::Borrowed(_) if column.data_type() == field.data_type() => Ok(column.clone()),
                columns => Ok(Arc::new(StructArray::try_new(
                    fields.clone(),
                    columns.into_owned(),
                    nulls,
                )?)),
            }
        }
        (source, DataType::List(item)) if source.is_list() => list::normalize_list(column, item, hidden),
        _ => values::normalize_values(masked(column, hidden)?, field),
    }
}

/// Whether a column can store every value of its Arrow type.
fn holds_any_value(field: &Field) -> bool {
    match field.data_type() {
        DataType::Boolean | DataType::Int64 | DataType::Float64 | DataType::Null => true,
        DataType::Utf8 | DataType::Binary => values::max_length(field).is_none(),
        _ => false,
    }
}

/// `column` with the values that NULL structs hide made NULL.
fn masked(column: &ArrayRef, hidden: Option<&NullBuffer>) -> Normalized {
    let Some(hidden) = hidden.filter(|hidden| !column.nulls().is_some_and(|nulls| nulls.contains(hidden))) else {
        return Ok(column.clone());
    };
    let nulls = NullBuffer::union(column.nulls(), Some(hidden));
    let data = column.to_data().into_builder().nulls(nulls).build()?;
    Ok(arrow_array::make_array(data))
}

#[cfg(test)]
mod tests;
