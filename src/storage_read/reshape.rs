//! Converts Storage Read batches to the schema that REST results have.
//!
//! [`check_schema`] decides once per session whether every value converts without loss, while REST
//! can still read the result instead.

use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::{ArrayRef, ListArray, RecordBatch, RecordBatchOptions, StructArray};
use arrow_schema::{ArrowError, DataType, Field, IntervalUnit, Schema, SchemaRef, TimeUnit};

use crate::types::cast::cast_array;
use crate::types::timestamp_is_zoned;

/// Converts a batch of a session whose schema passed [`check_schema`].
pub(super) fn reshape(batch: RecordBatch, schema: &SchemaRef) -> Result<RecordBatch, ArrowError> {
    let rows = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    let (_, mut columns, _) = batch.into_parts();
    for (column, field) in columns.iter_mut().zip(schema.fields()) {
        if column.data_type() != field.data_type() {
            *column = convert(column, field.data_type(), field.name())?;
        }
    }
    RecordBatch::try_new_with_options(schema.clone(), columns, &rows)
}

/// `name` is the result column that the values belong to, however deep, so that a failure names
/// something the caller can find in the schema.
fn convert(column: &ArrayRef, target: &DataType, name: &str) -> Result<ArrayRef, ArrowError> {
    Ok(match (column.data_type(), target) {
        (DataType::List(_), DataType::List(item)) => {
            let (_, offsets, values, nulls) = column.as_list::<i32>().clone().into_parts();
            let values = convert(&values, item.data_type(), name)?;
            Arc::new(ListArray::try_new(item.clone(), offsets, values, nulls)?)
        }
        (DataType::Struct(_), DataType::Struct(fields)) => {
            let (_, mut children, nulls) = column.as_struct().clone().into_parts();
            for (child, field) in children.iter_mut().zip(fields) {
                *child = convert(child, field.data_type(), name)?;
            }
            Arc::new(StructArray::try_new(fields.clone(), children, nulls)?)
        }
        _ => cast_array(column, target).map_err(|reason| {
            ArrowError::CastError(format!(
                "failed to normalize BigQuery Storage Read column {name:?} from {} to {target}: {reason}",
                column.data_type()
            ))
        })?,
    })
}

/// Checks that [`reshape`] can convert every batch of a session, or says why not.
pub(super) fn check_schema(session: &Schema, result: &Schema) -> Result<(), String> {
    if session.fields().len() != result.fields().len() {
        return Err(format!(
            "the session has {} columns and the result has {}",
            session.fields().len(),
            result.fields().len()
        ));
    }
    let mut columns = session.fields().iter().zip(result.fields());
    match columns.find(|(source, target)| !converts(source, target)) {
        Some((source, target)) => Err(format!("column {source} cannot become {target}")),
        None => Ok(()),
    }
}

/// Whether `source` has the name of `target`, and every value it may hold converts without loss.
///
/// The conversion adopts the name and the nullability of `target`. Another name would relabel the
/// values, and a null in a field that takes none would fail a later batch, after the last chance to
/// read the result over REST.
fn converts(source: &Field, target: &Field) -> bool {
    use DataType::{Decimal128, Decimal256, Interval, List, Struct, Timestamp};
    use IntervalUnit::{DayTime, MonthDayNano, YearMonth};

    if source.name() != target.name() || (source.is_nullable() && !target.is_nullable()) {
        return false;
    }
    match (source.data_type(), target.data_type()) {
        (List(source), List(target)) => converts(source, target),
        (Struct(source), Struct(target)) => {
            source.len() == target.len()
                && source
                    .iter()
                    .zip(target)
                    .all(|(source, target)| converts(source, target))
        }
        // More scale is exact if the extra digits fit the target's precision. Query sessions report
        // canonical decimal types; this also accepts a stored column's parameters.
        (Decimal128(source_precision, source_scale), Decimal128(precision, scale) | Decimal256(precision, scale))
        | (Decimal256(source_precision, source_scale), Decimal256(precision, scale)) => {
            let added_scale = i16::from(*scale) - i16::from(*source_scale);
            added_scale >= 0 && i16::from(*source_precision) + added_scale <= i16::from(*precision)
        }
        // Zone labels may differ, including the two unzoned spellings (None and ""). A zoned
        // and an unzoned timestamp are TIMESTAMP and DATETIME, which must never be reconciled.
        (Timestamp(TimeUnit::Microsecond, source), Timestamp(TimeUnit::Microsecond, target)) => {
            timestamp_is_zoned(source.as_deref()) == timestamp_is_zoned(target.as_deref())
        }
        (Interval(YearMonth | DayTime), Interval(MonthDayNano)) => true,
        (source, target) => source == target,
    }
}

#[cfg(test)]
mod tests;
