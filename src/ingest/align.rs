//! Resolve an append's unspecified types and constraints from the destination table.
//!
//! Null fields and empty list elements inherit the column's type. Decimals inherit its type and
//! shape; STRING and BYTES fields without `BIGQUERY:max_length` inherit its length limit.
//! Normalization enforces these constraints because Storage Write can round decimals and accept
//! overlong strings. Schema comparison reports fields missing from the table or of another shape.

use std::sync::Arc;

use adbc_core::error::Result;
use arrow_schema::{DataType, Field, Fields, Schema};

use crate::error::{invalid_argument, invalid_data};
use crate::metadata;
use crate::rest::model::{TableFieldSchema, TableSchema};
use crate::types::decimal::{BigQueryDecimalType, bigquery_decimal_data_type};
use crate::types::schema::convert_field;
use crate::types::{BigQueryType, INGEST_FIELD, scalar_arrow_field_type};

use super::schema::{canonical_mode, resolve_column};

/// Fill unspecified types and constraints in an append's schema from the destination table.
pub(super) fn align_with_table(schema: &Schema, table: &TableSchema) -> Result<Schema> {
    Ok(Schema::new_with_metadata(
        align_fields(schema.fields(), &table.fields)?,
        schema.metadata().clone(),
    ))
}

fn align_fields(fields: &Fields, columns: &[TableFieldSchema]) -> Result<Fields> {
    fields
        .iter()
        .enumerate()
        .map(|(index, field)| match resolve_column(columns, index, field.name()) {
            Some(column) => align_field(field, column).map(Arc::new),
            None => Ok(field.clone()),
        })
        .collect()
}

fn align_field(field: &Field, column: &TableFieldSchema) -> Result<Field> {
    let mode = canonical_mode(&column.mode);
    // A converted column has the Arrow type reading it returns, so align that in turn to take the
    // column's declared decimal shapes and lengths.
    let as_column = || align_field(&convert_field(column)?.with_name(field.name()), column);
    match field.data_type() {
        DataType::Null if mode == "REQUIRED" => Err(invalid_argument(format!(
            "bound column {:?} has Arrow type Null, so every value is NULL, but column {:?} \
             of the table is REQUIRED",
            field.name(),
            column.name
        ))),
        DataType::Null => as_column(),
        DataType::List(item) if mode == "REPEATED" => match item.data_type() {
            DataType::Null => as_column(),
            _ => {
                let item = align_value(item, column)?;
                Ok(field.clone().with_data_type(DataType::List(Arc::new(item))))
            }
        },
        _ if mode == "REPEATED" => Ok(field.clone()),
        _ => align_value(field, column),
    }
}

/// Aligns the field of one value of `column`: for a `REPEATED` column, a list's item.
fn align_value(value: &Field, column: &TableFieldSchema) -> Result<Field> {
    match value.data_type() {
        DataType::Struct(children) if BigQueryType::from_rest(&column.r#type) == Some(BigQueryType::Struct) => {
            let children = align_fields(children, &column.fields)?;
            Ok(value.clone().with_data_type(DataType::Struct(children)))
        }
        DataType::Decimal128(_, _) | DataType::Decimal256(_, _) => with_column_decimal(value, column),
        DataType::Utf8 | DataType::Binary => with_column_length(value, column),
        _ => Ok(value.clone()),
    }
}

/// Adopt the destination decimal type, precision and scale. Normalization checks that values
/// fit exactly; sending them directly to Storage Write could round them.
fn with_column_decimal(values: &Field, column: &TableFieldSchema) -> Result<Field> {
    let family = match BigQueryType::from_rest(&column.r#type) {
        Some(BigQueryType::Numeric) => BigQueryDecimalType::Numeric,
        Some(BigQueryType::BigNumeric) => BigQueryDecimalType::BigNumeric,
        _ => return Ok(values.clone()),
    };
    let data_type = bigquery_decimal_data_type(family, column.precision, column.scale).map_err(|reason| {
        invalid_data(format!(
            "BigQuery {} column {:?} has an invalid decimal shape: {reason}",
            family.name(),
            column.name
        ))
    })?;
    let mut values = values.clone().with_data_type(data_type);
    let metadata = values.metadata_mut();
    for (key, value) in [(metadata::PRECISION, column.precision), (metadata::SCALE, column.scale)] {
        if column.precision == 0 {
            metadata.remove(key);
        } else {
            metadata.insert(key.to_owned(), value.to_string());
        }
    }
    Ok(values)
}

/// Inherit the column's maximum length for a STRING or BYTES field that declares none. Text bound
/// as JSON or GEOGRAPHY has no length.
fn with_column_length(values: &Field, column: &TableFieldSchema) -> Result<Field> {
    let mut values = values.clone();
    if column.max_length != 0
        && !values.metadata().contains_key(metadata::MAX_LENGTH)
        && let Some(BigQueryType::String | BigQueryType::Bytes) =
            scalar_arrow_field_type(values.data_type(), &values, INGEST_FIELD)?
    {
        values
            .metadata_mut()
            .insert(metadata::MAX_LENGTH, column.max_length.to_string());
    }
    Ok(values)
}

#[cfg(test)]
mod tests;
