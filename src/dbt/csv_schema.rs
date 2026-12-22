//! The load job's schema for a CSV seed, from the Arrow schema dbt declares its columns with.

use adbc_core::error::Result;
use arrow_schema::Field;

use crate::arrow_ipc_bigquery::reader::decode_schema as decode_ipc_schema;
use crate::error::{invalid_argument, not_implemented};
use crate::metadata;
use crate::rest::model::{TableFieldSchema, TableSchema};
use crate::types::decimal::{BigQueryDecimalType, bigquery_decimal_data_type, decimal_mapping};
use crate::types::{BigQueryType, scalar_arrow_field_type};

/// Decodes `adbc.bigquery.ingest.csv_schema`, an Arrow IPC schema. A column's `BIGQUERY:type`
/// metadata overrides its Arrow type, because BigQuery parses the CSV text.
pub(super) fn load_schema(encoded: &[u8]) -> Result<TableSchema> {
    let schema = decode_ipc_schema(encoded).map_err(|source| {
        invalid_argument(format!(
            "failed to decode the BigQuery CSV seed Arrow IPC schema: {source}"
        ))
    })?;
    if schema.fields().is_empty() {
        return Err(invalid_argument(
            "the BigQuery CSV seed Arrow IPC schema has no columns",
        ));
    }
    Ok(TableSchema {
        fields: schema
            .fields()
            .iter()
            .map(|field| load_field(field))
            .collect::<Result<_>>()?,
        ..TableSchema::default()
    })
}

fn load_field(field: &Field) -> Result<TableFieldSchema> {
    let mut column = TableFieldSchema {
        name: field.name().clone(),
        mode: if field.is_nullable() { "NULLABLE" } else { "REQUIRED" }.to_owned(),
        ..TableFieldSchema::default()
    };
    let kind = match field.metadata().get(metadata::TYPE) {
        Some(declared) => declared_type(declared, &mut column).ok_or_else(|| {
            not_implemented(format!(
                "BigQuery CSV seed field {:?} has unsupported GoogleSQL type {declared:?}",
                field.name()
            ))
        })?,
        None => implied_type(field, &mut column)?,
    };
    if let Some(decimal) = BigQueryDecimalType::from_name(kind.sql()) {
        bigquery_decimal_data_type(decimal, column.precision, column.scale)
            .map_err(|reason| invalid_decimal(field, &reason))?;
    }
    column.r#type = kind.rest().to_owned();
    Ok(column)
}

#[cold]
fn invalid_decimal(field: &Field, reason: &str) -> adbc_core::error::Error {
    invalid_argument(format!(
        "BigQuery CSV seed field {:?} has an invalid decimal type: {reason}",
        field.name()
    ))
}

/// Reads a scalar GoogleSQL type or alias in any case, and sets its parameters on `column`. A
/// parameter of zero is refused, since it would read as an absent one.
fn declared_type(declared: &str, column: &mut TableFieldSchema) -> Option<BigQueryType> {
    let upper = declared.trim().to_ascii_uppercase();
    let (name, parameters) = match upper.split_once('(') {
        Some((name, tail)) => (name.trim_end(), Some(tail.strip_suffix(')')?)),
        None => (upper.as_str(), None),
    };
    let kind = match name {
        "TEXT" => BigQueryType::String,
        name => BigQueryType::from_rest(name).filter(|kind| kind.is_scalar())?,
    };
    let Some(parameters) = parameters else {
        return Some(kind);
    };
    let positive = |text: &str| text.trim().parse().ok().filter(|value| *value > 0);
    match kind {
        BigQueryType::Numeric | BigQueryType::BigNumeric => {
            let (precision, scale) = parameters.split_once(',').unwrap_or((parameters, "0"));
            column.precision = positive(precision)?;
            column.scale = scale.trim().parse().ok()?;
        }
        BigQueryType::String | BigQueryType::Bytes => column.max_length = positive(parameters)?,
        _ => return None,
    }
    Some(kind)
}

/// The type that `field`'s Arrow type implies, with a decimal's parameters set on `column`.
fn implied_type(field: &Field, column: &mut TableFieldSchema) -> Result<BigQueryType> {
    let data_type = field.data_type();
    if let Some(kind) = scalar_arrow_field_type(data_type, field, "BigQuery CSV seed field")? {
        return Ok(kind);
    }
    if !data_type.is_decimal() {
        return Err(not_implemented(format!(
            "BigQuery CSV seed field {:?} has unsupported Arrow type {data_type}",
            field.name()
        )));
    }
    let mapping = decimal_mapping(data_type, None).map_err(|reason| invalid_decimal(field, &reason))?;
    if !mapping.narrows_its_arrow_domain() {
        column.precision = mapping.precision.into();
        column.scale = mapping.scale.into();
    }
    Ok(mapping.bigquery_type.bigquery_type())
}

#[cfg(test)]
mod tests;
