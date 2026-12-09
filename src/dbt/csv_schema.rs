//! The load job's schema for a CSV seed, from the Arrow schema dbt declares its columns with.

use adbc_core::error::Result;
use arrow_schema::Field;

use crate::arrow_ipc_bigquery::reader::decode_schema as decode_ipc_schema;
use crate::error::{invalid_argument, not_implemented};
use crate::metadata;
use crate::rest::model::{TableFieldSchema, TableSchema};
use crate::types::decimal::{BigQueryDecimalType, DecimalMapping, bigquery_decimal_data_type, decimal_mapping};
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

enum SeedType {
    Plain(BigQueryType),
    Decimal(DecimalMapping),
    Limited(BigQueryType, i64),
}

fn load_field(field: &Field) -> Result<TableFieldSchema> {
    let logical_name = field.metadata().get(metadata::TYPE);
    let seed_type = match logical_name {
        Some(logical_name) => parse_logical_type(logical_name).ok_or_else(|| {
            not_implemented(format!(
                "BigQuery CSV seed field {:?} has unsupported GoogleSQL type {logical_name:?}",
                field.name()
            ))
        })?,
        None => logical_type_from_physical(field)?,
    };
    let mut result = TableFieldSchema {
        name: field.name().clone(),
        mode: if field.is_nullable() { "NULLABLE" } else { "REQUIRED" }.to_owned(),
        ..TableFieldSchema::default()
    };
    let kind = match seed_type {
        SeedType::Plain(kind) => kind,
        SeedType::Limited(kind, length) => {
            result.max_length = length;
            kind
        }
        SeedType::Decimal(mapping) => {
            // Zero precision would read as the parameter-free type.
            if mapping.precision == 0 {
                return Err(invalid_decimal(field, "precision must be at least 1"));
            }
            result.precision = i64::from(mapping.precision);
            result.scale = i64::from(mapping.scale);
            bigquery_decimal_data_type(mapping.bigquery_type, result.precision, result.scale)
                .map_err(|reason| invalid_decimal(field, &reason))?;
            mapping.bigquery_type.bigquery_type()
        }
    };
    if !kind.is_scalar() {
        return Err(not_implemented(format!(
            "BigQuery CSV seed field {:?} has unsupported composite GoogleSQL type",
            field.name(),
        )));
    }
    result.r#type = kind.rest().to_owned();
    Ok(result)
}

#[cold]
fn invalid_decimal(field: &Field, reason: &str) -> adbc_core::error::Error {
    invalid_argument(format!(
        "BigQuery CSV seed field {:?} has invalid decimal parameters: {reason}",
        field.name()
    ))
}

fn parse_logical_type(value: &str) -> Option<SeedType> {
    let upper = value.trim().to_ascii_uppercase();
    let (name, parameters) = match upper.split_once('(') {
        Some((name, tail)) => (name.trim_end(), Some(tail.strip_suffix(')')?)),
        None => (upper.as_str(), None),
    };
    let name = match name {
        "TEXT" => "STRING",
        "INTEGER" => "INT64",
        "FLOAT" => "FLOAT64",
        "BOOLEAN" => "BOOL",
        "DECIMAL" => "NUMERIC",
        "BIGDECIMAL" => "BIGNUMERIC",
        name => name,
    };
    let logical_type = BigQueryType::from_sql(name)?;
    let Some(parameters) = parameters else {
        return Some(SeedType::Plain(logical_type));
    };
    match logical_type {
        BigQueryType::Numeric | BigQueryType::BigNumeric => {
            let (precision, scale) = parameters.split_once(',').unwrap_or((parameters, "0"));
            Some(SeedType::Decimal(DecimalMapping {
                bigquery_type: BigQueryDecimalType::from_name(logical_type.sql())?,
                precision: precision.trim().parse().ok()?,
                scale: scale.trim().parse().ok()?,
            }))
        }
        BigQueryType::String | BigQueryType::Bytes => {
            let length = parameters.trim().parse().ok()?;
            (length > 0).then_some(SeedType::Limited(logical_type, length))
        }
        _ => None,
    }
}

fn logical_type_from_physical(field: &Field) -> Result<SeedType> {
    if let Some(logical_type) = scalar_arrow_field_type(field.data_type(), field, "BigQuery CSV seed field")? {
        return Ok(SeedType::Plain(logical_type));
    }
    match field.data_type() {
        data_type if data_type.is_decimal() => {
            let mapping = decimal_mapping(data_type, None).map_err(|source| {
                invalid_argument(format!(
                    "BigQuery CSV seed field {:?} has invalid Arrow decimal type: {source}",
                    field.name()
                ))
            })?;
            Ok(if mapping.narrows_its_arrow_domain() {
                SeedType::Plain(mapping.bigquery_type.bigquery_type())
            } else {
                SeedType::Decimal(mapping)
            })
        }
        data_type => Err(not_implemented(format!(
            "BigQuery CSV seed field {:?} has unsupported Arrow type {data_type}",
            field.name()
        ))),
    }
}

#[cfg(test)]
mod tests;
