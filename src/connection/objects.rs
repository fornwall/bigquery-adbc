//! The `GetObjects` result.

use std::sync::Arc;

use adbc_core::error::Result;
use adbc_core::schemas;
use arrow_array::{ArrayRef, BooleanArray, Int16Array, Int32Array, RecordBatchReader, StringArray, StructArray};

use super::arrow::{list_array, listing_reader, struct_array};
use super::sql_pattern::SqlPattern;
use super::table_metadata::{ScannedCatalog, ScannedTable};
use crate::rest::model::{ForeignKey, TableConstraints, TableFieldSchema};
use crate::types::BigQueryType;
use crate::types::schema::googlesql_type_literal;

/// Lists the described columns matching `column_name` if `include_columns` is set. Constraints are
/// listed for each table described.
pub(super) fn objects_reader(
    catalog: Option<&ScannedCatalog>,
    include_columns: bool,
    column_name: Option<SqlPattern<'_>>,
) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
    listing_reader(
        &schemas::GET_OBJECTS_SCHEMA,
        &schemas::OBJECTS_DB_SCHEMA_SCHEMA,
        catalog,
        |db_schema| db_schema.tables.as_deref(),
        |tables| build_tables(tables, include_columns, column_name),
    )
}

fn strings<'a>(values: impl IntoIterator<Item = &'a str>) -> ArrayRef {
    Arc::new(StringArray::from_iter_values(values))
}

fn optional_strings<'a>(values: impl IntoIterator<Item = Option<&'a str>>) -> ArrayRef {
    Arc::new(StringArray::from_iter(values))
}

/// A name BigQuery omitted, as the null the ADBC schema reserves for it. A consumer would resolve
/// `""` as a name instead of falling back to the current catalog or schema.
fn absent_as_null(name: &str) -> Option<&str> {
    (!name.is_empty()).then_some(name)
}

fn build_tables(
    tables: &[&ScannedTable],
    include_columns: bool,
    column_name: Option<SqlPattern<'_>>,
) -> Result<StructArray> {
    let columns = list_array(
        tables,
        |table| {
            // get_objects cannot report a failure for one object, so an object described without a
            // schema, such as a view whose SQL no longer compiles, has no columns. get_table_schema
            // reports that as an error.
            let metadata = table.metadata.as_ref().filter(|_| include_columns)?;
            let fields = metadata.schema.iter().flat_map(|schema| &schema.fields);
            Some(
                (1..)
                    .zip(fields)
                    .filter(move |(_, field)| column_name.is_none_or(|pattern| pattern.matches(&field.name))),
            )
        },
        build_columns,
    )?;
    let constraints = list_array(
        tables,
        |table| {
            let constraints = table.metadata.as_ref()?.table_constraints.as_ref();
            Some(constraints.into_iter().flat_map(table_constraints))
        },
        build_constraints,
    )?;
    struct_array(
        &schemas::TABLE_SCHEMA,
        vec![
            strings(tables.iter().map(|table| table.name.as_str())),
            strings(tables.iter().map(|table| table.table_type)),
            columns,
            constraints,
        ],
    )
}

/// Builds the columns, each with its place among all of the table's.
fn build_columns(columns: &[(i32, &TableFieldSchema)]) -> Result<StructArray> {
    let fields = || columns.iter().map(|(_, field)| *field);
    let is_bytes = |field: &TableFieldSchema| BigQueryType::from_rest(&field.r#type) == Some(BigQueryType::Bytes);
    let length = |length: i64| i32::try_from(length).ok().filter(|length| *length != 0);
    // A repeated column can be empty, but cannot contain a NULL array.
    let is_nullable = |field: &TableFieldSchema| !matches!(field.mode.as_str(), "REQUIRED" | "REPEATED");
    // A NUMERIC without parameters has no known scale. With a precision, BigQuery omits a zero scale
    // from its JSON (`NUMERIC(P)` is `NUMERIC(P, 0)`), so 0 is known.
    let decimal_digits = |field: &TableFieldSchema| match BigQueryType::from_rest(&field.r#type) {
        Some(BigQueryType::Numeric | BigQueryType::BigNumeric) if field.precision != 0 => {
            i16::try_from(field.scale).ok()
        }
        _ => None,
    };
    let null_i16: ArrayRef = Arc::new(Int16Array::new_null(columns.len()));
    let null_string: ArrayRef = Arc::new(StringArray::new_null(columns.len()));
    struct_array(
        &schemas::COLUMN_SCHEMA,
        vec![
            strings(fields().map(|field| field.name.as_str())),
            Arc::new(Int32Array::from_iter_values(
                columns.iter().map(|(ordinal, _)| *ordinal),
            )),
            optional_strings(fields().map(|field| field.description.as_deref())),
            null_i16.clone(),
            // xdbc_type_name: the GoogleSQL type `get_table_schema` publishes as `BIGQUERY:type`, or
            // the REST one for a type the driver does not implement.
            Arc::new(StringArray::from_iter_values(fields().map(|field| {
                googlesql_type_literal(field).unwrap_or_else(|| field.r#type.clone())
            }))),
            // xdbc_column_size: a declared STRING or BYTES length, or a decimal precision.
            Arc::new(Int32Array::from_iter(
                fields().map(|field| length(field.max_length).or_else(|| length(field.precision))),
            )),
            Arc::new(Int16Array::from_iter(fields().map(decimal_digits))),
            null_i16.clone(),
            Arc::new(Int16Array::from_iter_values(
                fields().map(|field| i16::from(is_nullable(field))),
            )),
            optional_strings(fields().map(|field| field.default_value_expression.as_deref())),
            null_i16.clone(),
            null_i16,
            // xdbc_char_octet_length: a `BYTES(L)` length counts bytes. A `STRING(L)` one counts
            // characters, which bounds its UTF-8 size without stating it.
            Arc::new(Int32Array::from_iter(
                fields().map(|field| length(field.max_length).filter(|_| is_bytes(field))),
            )),
            strings(fields().map(|field| if is_nullable(field) { "YES" } else { "NO" })),
            null_string.clone(),
            null_string.clone(),
            null_string,
            // xdbc_is_autoincrement: false rather than null, since GoogleSQL has no such columns.
            Arc::new(BooleanArray::from(vec![false; columns.len()])),
            Arc::new(BooleanArray::from_iter(
                fields().map(|field| Some(field.generated_column.is_some())),
            )),
        ],
    )
}

enum Constraint<'a> {
    PrimaryKey(&'a [String]),
    ForeignKey(&'a ForeignKey),
}

fn table_constraints(constraints: &TableConstraints) -> impl Iterator<Item = Constraint<'_>> {
    let primary_key = constraints.primary_key.iter();
    primary_key
        .map(|key| Constraint::PrimaryKey(&key.columns))
        .chain(constraints.foreign_keys.iter().map(Constraint::ForeignKey))
}

fn build_constraints(constraints: &[Constraint<'_>]) -> Result<StructArray> {
    let column_names = list_array(
        constraints,
        |constraint| {
            Some(match constraint {
                Constraint::PrimaryKey(columns) => columns.iter().map(String::as_str).collect::<Vec<_>>(),
                Constraint::ForeignKey(key) => {
                    let references = key.column_references.iter();
                    references
                        .map(|reference| reference.referencing_column.as_str())
                        .collect()
                }
            })
        },
        |names| Ok(StringArray::from_iter_values(names)),
    )?;
    let column_usage = list_array(
        constraints,
        |constraint| match constraint {
            Constraint::PrimaryKey(_) => None,
            Constraint::ForeignKey(key) => {
                let table = key.referenced_table.as_ref()?;
                Some(key.column_references.iter().map(move |reference| (table, reference)))
            }
        },
        |usages| {
            let tables = || usages.iter().map(|(table, _)| *table);
            struct_array(
                &schemas::USAGE_SCHEMA,
                vec![
                    optional_strings(tables().map(|table| absent_as_null(&table.project_id))),
                    optional_strings(tables().map(|table| absent_as_null(&table.dataset_id))),
                    strings(tables().map(|table| table.table_id.as_str())),
                    strings(usages.iter().map(|(_, reference)| reference.referenced_column.as_str())),
                ],
            )
        },
    )?;
    struct_array(
        &schemas::CONSTRAINT_SCHEMA,
        vec![
            optional_strings(constraints.iter().map(|constraint| match constraint {
                Constraint::PrimaryKey(_) => None,
                Constraint::ForeignKey(key) => absent_as_null(&key.name),
            })),
            strings(constraints.iter().map(|constraint| match constraint {
                Constraint::PrimaryKey(_) => "PRIMARY KEY",
                Constraint::ForeignKey(_) => "FOREIGN KEY",
            })),
            column_names,
            column_usage,
        ],
    )
}

#[cfg(test)]
mod tests;
