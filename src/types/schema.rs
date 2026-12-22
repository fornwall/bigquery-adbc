//! The REST result schema, converted into the driver's canonical Arrow schema.
//!
//! Each [`TableFieldSchema`] becomes an Arrow [`Field`] carrying the GoogleSQL type literal that
//! the decoder and consumers read, so the converted schema alone describes a result.

use std::fmt::Write as _;
use std::sync::Arc;

use adbc_core::error::Result;
use arrow_schema::{DataType, Field, Fields, Metadata, Schema, SchemaRef};

use crate::error::{invalid_data, not_implemented};
use crate::identifiers::write_quoted_identifier;
use crate::metadata;
use crate::rest::model::{TableFieldSchema, TableSchema};
use crate::types::{BigQueryType, insert_extension_metadata};

pub(crate) fn convert_schema(table_schema: &TableSchema) -> Result<SchemaRef> {
    let fields = table_schema
        .fields
        .iter()
        .map(convert_field)
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(Schema::new(fields)))
}

/// Converts one BigQuery REST field into its Arrow field.
///
/// The [`crate::rows`] decoder reads the Arrow field alone, so it must say everything the decoder
/// distinguishes: TIMESTAMP from DATETIME by the timezone, the decimals by their width, and RANGE
/// by its `BIGQUERY:type` metadata. That metadata is a GoogleSQL type literal, not the REST
/// spelling (`FLOAT`, `RECORD`), so a consumer can use it in a `CAST` or DDL.
///
/// A decimal is always NUMERIC's or BIGNUMERIC's full type, whatever precision and scale a table
/// declares: query results never report a declared shape, and a table's schema must match what
/// reading it returns, which clients such as DuckDB's `adbc_scan_table` check type for type. The
/// declared shape is metadata instead (see [`column_metadata`]).
///
/// The recursion is bounded: serde_json, which every REST schema comes from, refuses documents
/// nested deeper than 128 levels, and a field takes two.
pub(crate) fn convert_field(field: &TableFieldSchema) -> Result<Field> {
    if !matches!(field.mode.as_str(), "" | "NULLABLE" | "REQUIRED" | "REPEATED") {
        return Err(invalid_data(format!(
            "BigQuery returned unknown mode {:?} for field {:?}; expected NULLABLE, \
                 REQUIRED, or REPEATED",
            field.mode, field.name
        )));
    }

    let kind = BigQueryType::from_rest(&field.r#type).ok_or_else(|| {
        not_implemented(format!(
            "BigQuery column {:?} has type {}, which this driver does not implement; exclude it \
             from the query or CAST it to a supported type",
            field.name, field.r#type
        ))
    })?;

    // The canonical temporal types are microsecond, so a column declaring more sub-second digits
    // would decode wrongly rather than fail. BigQuery does not yet accept such columns ("Timestamp
    // precision type parameter is not supported"); this covers the field arriving populated.
    if matches!(
        kind,
        BigQueryType::Timestamp | BigQueryType::DateTime | BigQueryType::Time
    ) && let Some(digits) = declared_subsecond_digits(field)
        && digits > MAX_SUBSECOND_DIGITS
    {
        return Err(not_implemented(format!(
            "BigQuery column {:?} is {}({digits}), and the driver supports at most \
             microsecond precision; CAST it to {}({MAX_SUBSECOND_DIGITS}) or narrower",
            field.name, field.r#type, field.r#type
        )));
    }

    let data_type = match kind {
        BigQueryType::Range => {
            let element_name = field
                .range_element_type
                .as_ref()
                .map(|element| element.r#type.as_str())
                .ok_or_else(|| {
                    invalid_data(format!(
                        "BigQuery RANGE field {:?} is missing its element type",
                        field.name
                    ))
                })?;
            let bound = BigQueryType::range_element(element_name)
                .and_then(BigQueryType::canonical_data_type)
                .ok_or_else(|| {
                    invalid_data(format!(
                        "BigQuery RANGE field {:?} has unsupported element type \
                         {element_name}; use DATE, DATETIME, or TIMESTAMP",
                        field.name
                    ))
                })?;
            DataType::Struct(Fields::from_iter(
                ["start", "end"].map(|name| Field::new(name, bound.clone(), true)),
            ))
        }
        BigQueryType::Struct => DataType::Struct(
            field
                .fields
                .iter()
                .map(convert_field)
                .collect::<Result<Vec<_>>>()?
                .into(),
        ),
        scalar => scalar
            .canonical_data_type()
            .expect("Range and Struct, the only composite types, are matched above"),
    };
    let mut rich_type = String::new();
    write_element_type(&mut rich_type, field, false)
        .expect("the field and every child were converted, so each has an implemented type");
    let mut element = Metadata::new().with(metadata::TYPE, &rich_type);
    insert_extension_metadata(kind, &mut element);
    let mut metadata = column_metadata(field, kind);
    let data_type = if field.mode == "REPEATED" {
        metadata.insert(metadata::TYPE, format!("ARRAY<{rich_type}>"));
        metadata.insert("Repeated", "true");
        DataType::List(Arc::new(Field::new("item", data_type, true).with_metadata(element)))
    } else {
        metadata.extend(element);
        data_type
    };

    Ok(Field::new(&field.name, data_type, field.mode != "REQUIRED").with_metadata(metadata))
}

/// The GoogleSQL type literal of a REST field, exactly as its converted field's `BIGQUERY:type`
/// metadata spells it, without converting it: `None` for a type the driver does not implement,
/// at any depth.
pub(crate) fn googlesql_type_literal(field: &TableFieldSchema) -> Option<String> {
    let mut literal = String::new();
    write_type(&mut literal, field, false)?;
    Some(literal)
}

/// Writes a comma-separated `name type` list: a `STRUCT`'s fields, or with `ddl` a table's columns.
///
/// `ddl` adds what a column definition states beyond the type literal: `NOT NULL`, and the
/// parameters of a `STRING(L)`, `BYTES(L)`, `NUMERIC(P, S)` or `BIGNUMERIC(P, S)`. `None` for a
/// type the driver does not implement, at any depth.
pub(crate) fn write_fields(sql: &mut String, fields: &[TableFieldSchema], ddl: bool) -> Option<()> {
    for (index, field) in fields.iter().enumerate() {
        if index != 0 {
            sql.push_str(", ");
        }
        write_quoted_identifier(sql, &[&field.name]);
        sql.push(' ');
        write_type(sql, field, ddl)?;
    }
    Some(())
}

fn write_type(sql: &mut String, field: &TableFieldSchema, ddl: bool) -> Option<()> {
    if field.mode == "REPEATED" {
        sql.push_str("ARRAY<");
        write_element_type(sql, field, ddl)?;
        sql.push('>');
        return Some(());
    }
    write_element_type(sql, field, ddl)?;
    if ddl && field.mode == "REQUIRED" {
        sql.push_str(" NOT NULL");
    }
    Some(())
}

/// Writes the type of one value of `field`: for a `REPEATED` field, of one element.
fn write_element_type(sql: &mut String, field: &TableFieldSchema, ddl: bool) -> Option<()> {
    let kind = BigQueryType::from_rest(&field.r#type)?;
    sql.push_str(kind.sql());
    match kind {
        BigQueryType::Range => {
            let element = BigQueryType::range_element(&field.range_element_type.as_ref()?.r#type)?;
            sql.push('<');
            sql.push_str(element.sql());
            sql.push('>');
        }
        BigQueryType::Struct => {
            sql.push('<');
            write_fields(sql, &field.fields, ddl)?;
            sql.push('>');
        }
        BigQueryType::Numeric | BigQueryType::BigNumeric if ddl && field.precision != 0 => {
            write!(sql, "({}, {})", field.precision, field.scale).ok()?;
        }
        BigQueryType::String | BigQueryType::Bytes if ddl && field.max_length != 0 => {
            write!(sql, "({})", field.max_length).ok()?;
        }
        _ => {}
    }
    Some(())
}

/// The Arrow metadata of a converted column besides its type: unprefixed keys that other clients
/// already read, and the column properties BigQuery reported. Each property key is present only
/// where BigQuery reported a value.
fn column_metadata(field: &TableFieldSchema, kind: BigQueryType) -> Metadata {
    // The REST type name exactly as BigQuery reported it (`INTEGER`, `FLOAT`, `BOOLEAN`, `RECORD`,
    // ...). dbt 2.0 parses `Type`, `Repeated`, and `Description` to reconstruct composite type
    // strings and column comments.
    let mut metadata = Metadata::new().with("Type", &field.r#type);
    if let Some(description) = field.description.as_ref().filter(|description| !description.is_empty()) {
        metadata.insert("Description", description);
    }
    if field.max_length > 0 {
        metadata.insert("MaxLength", field.max_length.to_string());
        metadata.insert(metadata::MAX_LENGTH, field.max_length.to_string());
    }
    // BigQuery omits a zero scale, so `NUMERIC(10)` reports precision 10 alone.
    if kind.is_decimal() && field.precision != 0 {
        metadata.insert(metadata::PRECISION, field.precision.to_string());
        metadata.insert(metadata::SCALE, field.scale.to_string());
    }
    if let Some(collation) = field
        .collation
        .as_ref()
        .and_then(|collation| collation.as_str())
        .filter(|collation| !collation.is_empty())
    {
        metadata.insert("Collation", collation);
    }
    // As BigQuery spells them: `{"names":[...]}`.
    if let Some(policy_tags) = field
        .policy_tags
        .as_ref()
        .filter(|policy_tags| !policy_tags.names.is_empty())
        && let Ok(encoded) = serde_json::to_string(policy_tags)
    {
        metadata.insert("PolicyTags", encoded);
    }
    metadata
}

/// The sub-second digits an Arrow microsecond temporal type holds.
const MAX_SUBSECOND_DIGITS: i64 = 6;

/// The sub-second digits a temporal column declares in `timestampPrecision`, which stays raw
/// JSON so a schema patch can echo it back verbatim; an int64 may be a JSON string or number.
fn declared_subsecond_digits(field: &TableFieldSchema) -> Option<i64> {
    let declared = field.timestamp_precision.as_ref()?;
    declared.as_i64().or_else(|| declared.as_str()?.parse().ok())
}

#[cfg(test)]
mod tests;
