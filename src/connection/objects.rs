//! The `GetObjects` result: the model it reports, the translation of one scanned BigQuery table
//! into it, and its Arrow conversion.

use std::sync::Arc;

use adbc_core::error::{Result, Status};
use adbc_core::schemas;
use arrow_array::{ArrayRef, Int16Array, RecordBatch, RecordBatchReader, StringArray, StructArray};

use super::arrow::{
    boolean_column, int16_column, int32_column, nested_list_array, nested_struct,
    optional_int16_column, optional_int32_column, optional_string_column, single_batch_reader,
    string_column, struct_fields,
};
use super::sql_pattern::SqlPattern;
use super::table_metadata::ScannedTable;
use crate::error::error;
use crate::rest::model::{TableConstraints, TableFieldSchema, TableSchema};
use crate::types::BigQueryType;
use crate::types::schema::googlesql_type_literal;

#[derive(Debug)]
pub(crate) struct ObjectCatalog {
    pub(crate) name: String,
    pub(crate) db_schemas: Option<Vec<ObjectDbSchema>>,
}

#[derive(Debug)]
pub(crate) struct ObjectDbSchema {
    pub(crate) name: String,
    pub(crate) tables: Option<Vec<ObjectTable>>,
}

#[derive(Debug)]
pub(crate) struct ObjectTable {
    pub(crate) name: String,
    pub(crate) table_type: &'static str,
    pub(crate) columns: Option<Vec<ObjectColumn>>,
    pub(crate) constraints: Option<Vec<ObjectConstraint>>,
}

#[derive(Debug)]
pub(crate) struct ObjectColumn {
    pub(crate) field: TableFieldSchema,
    pub(crate) ordinal_position: i32,
    /// The GoogleSQL type literal `xdbc_type_name` reports, which is the same spelling
    /// `get_table_schema` publishes for the column; see [`crate::types::schema::googlesql_type_literal`].
    pub(crate) type_name: String,
}

impl ObjectColumn {
    fn is_nullable(&self) -> bool {
        // A repeated column can be empty, but cannot contain a NULL array.
        !matches!(self.field.mode.as_str(), "REQUIRED" | "REPEATED")
    }
}

#[derive(Debug)]
pub(crate) struct ObjectConstraint {
    pub(crate) name: Option<String>,
    pub(crate) constraint_type: &'static str,
    pub(crate) column_names: Vec<String>,
    pub(crate) column_usage: Option<Vec<ObjectColumnUsage>>,
}

#[derive(Debug)]
pub(crate) struct ObjectColumnUsage {
    /// `None` where BigQuery named no project, which `USAGE_SCHEMA` types as nullable so the
    /// consumer resolves the reference against the current catalog.
    pub(crate) catalog: Option<String>,
    /// `None` where BigQuery named no dataset, nullable for the same reason as `catalog`.
    pub(crate) db_schema: Option<String>,
    pub(crate) table: String,
    pub(crate) column: String,
}

pub(crate) fn objects_reader(
    catalog: Option<ObjectCatalog>,
) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
    let catalogs = nested_struct(
        schemas::GET_OBJECTS_SCHEMA.fields(),
        catalog.as_slice(),
        |catalog| catalog.name.as_str(),
        |catalog| catalog.db_schemas.as_deref(),
        build_db_schemas,
    )?;
    Ok(single_batch_reader(RecordBatch::from(catalogs)))
}

fn build_db_schemas(db_schemas: &[&ObjectDbSchema]) -> Result<StructArray> {
    nested_struct(
        &struct_fields(&schemas::OBJECTS_DB_SCHEMA_SCHEMA),
        db_schemas,
        |schema| schema.name.as_str(),
        |schema| schema.tables.as_deref(),
        build_tables,
    )
}

fn build_tables(tables: &[&ObjectTable]) -> Result<StructArray> {
    let names = string_column(&mut tables.iter().map(|table| table.name.as_str()));
    let types = string_column(&mut tables.iter().map(|table| table.table_type));

    let table_columns = nested_list_array(tables, |table| table.columns.as_deref(), build_columns)?;
    let table_constraints = nested_list_array(
        tables,
        |table| table.constraints.as_deref(),
        build_constraints,
    )?;

    Ok(StructArray::try_new(
        struct_fields(&schemas::TABLE_SCHEMA),
        vec![
            Arc::new(names),
            Arc::new(types),
            Arc::new(table_columns),
            Arc::new(table_constraints),
        ],
        None,
    )?)
}

fn build_columns(columns: &[&ObjectColumn]) -> Result<StructArray> {
    let names = string_column(&mut columns.iter().map(|column| column.field.name.as_str()));
    let ordinal_positions = int32_column(&mut columns.iter().map(|column| column.ordinal_position));
    let remarks = optional_string_column(
        &mut columns
            .iter()
            .map(|column| column.field.description.as_deref()),
    );
    // The GoogleSQL type literal `get_table_schema` publishes as `BIGQUERY:type`, not the REST
    // spelling the Go driver reports (G77).
    let xdbc_type_names =
        string_column(&mut columns.iter().map(|column| column.type_name.as_str()));
    // A declared STRING/BYTES length, or a decimal precision; a type carrying neither has no
    // column size to report.
    let column_sizes = optional_int32_column(&mut columns.iter().map(|column| {
        let size = if column.field.max_length != 0 {
            column.field.max_length
        } else {
            column.field.precision
        };
        i32::try_from(size).ok().filter(|size| *size != 0)
    }));
    let decimal_digits = optional_int16_column(&mut columns.iter().map(|column| {
        // A parameter-free NUMERIC has no known scale, so null. With a precision, BigQuery omits
        // a zero scale from its JSON (NUMERIC(P) is NUMERIC(P, 0)), so 0 is known.
        match BigQueryType::from_rest(&column.field.r#type) {
            Some(BigQueryType::Numeric | BigQueryType::BigNumeric)
                if column.field.precision != 0 =>
            {
                i16::try_from(column.field.scale).ok()
            }
            _ => None,
        }
    }));
    // A `BYTES(L)` length counts bytes, so it is the octet length too. `STRING(L)` counts
    // characters, which bounds its UTF-8 size without stating it.
    let char_octet_lengths = optional_int32_column(&mut columns.iter().map(|column| {
        i32::try_from(column.field.max_length)
            .ok()
            .filter(|length| {
                *length != 0
                    && BigQueryType::from_rest(&column.field.r#type) == Some(BigQueryType::Bytes)
            })
    }));
    let nullable = int16_column(&mut columns.iter().map(|column| i16::from(column.is_nullable())));
    let defaults = optional_string_column(
        &mut columns
            .iter()
            .map(|column| column.field.default_value_expression.as_deref()),
    );
    let is_nullable = string_column(
        &mut columns
            .iter()
            .map(|column| if column.is_nullable() { "YES" } else { "NO" }),
    );
    // Known false rather than null: GoogleSQL has no identity or autoincrement columns.
    let is_autoincrement = boolean_column(&mut std::iter::repeat_n(false, columns.len()));
    let is_generated = boolean_column(
        &mut columns
            .iter()
            .map(|column| column.field.generated_column.is_some()),
    );

    let count = columns.len();
    let null_i16: ArrayRef = Arc::new(Int16Array::new_null(count));
    let null_string: ArrayRef = Arc::new(StringArray::new_null(count));
    Ok(StructArray::try_new(
        struct_fields(&schemas::COLUMN_SCHEMA),
        vec![
            Arc::new(names),
            Arc::new(ordinal_positions),
            Arc::new(remarks),
            null_i16.clone(),
            Arc::new(xdbc_type_names),
            Arc::new(column_sizes),
            Arc::new(decimal_digits),
            null_i16.clone(),
            Arc::new(nullable),
            Arc::new(defaults),
            null_i16.clone(),
            null_i16,
            Arc::new(char_octet_lengths),
            Arc::new(is_nullable),
            null_string.clone(),
            null_string.clone(),
            null_string,
            Arc::new(is_autoincrement),
            Arc::new(is_generated),
        ],
        None,
    )?)
}

fn build_constraints(constraints: &[&ObjectConstraint]) -> Result<StructArray> {
    let names = optional_string_column(
        &mut constraints
            .iter()
            .map(|constraint| constraint.name.as_deref()),
    );
    let types = string_column(
        &mut constraints
            .iter()
            .map(|constraint| constraint.constraint_type),
    );

    let column_names = nested_list_array(
        constraints,
        |constraint| Some(constraint.column_names.as_slice()),
        |names| Ok(string_column(&mut names.iter().map(|name| name.as_str()))),
    )?;
    let column_usage = nested_list_array(
        constraints,
        |constraint| constraint.column_usage.as_deref(),
        build_column_usage,
    )?;

    Ok(StructArray::try_new(
        struct_fields(&schemas::CONSTRAINT_SCHEMA),
        vec![
            Arc::new(names),
            Arc::new(types),
            Arc::new(column_names),
            Arc::new(column_usage),
        ],
        None,
    )?)
}

fn build_column_usage(usages: &[&ObjectColumnUsage]) -> Result<StructArray> {
    Ok(StructArray::try_new(
        struct_fields(&schemas::USAGE_SCHEMA),
        vec![
            Arc::new(optional_string_column(
                &mut usages.iter().map(|usage| usage.catalog.as_deref()),
            )),
            Arc::new(optional_string_column(
                &mut usages.iter().map(|usage| usage.db_schema.as_deref()),
            )),
            Arc::new(string_column(
                &mut usages.iter().map(|usage| usage.table.as_str()),
            )),
            Arc::new(string_column(
                &mut usages.iter().map(|usage| usage.column.as_str()),
            )),
        ],
        None,
    )?)
}

/// Builds a table row; skipped metadata yields null columns and constraints.
pub(super) fn object_table(
    table: ScannedTable,
    include_columns: bool,
    column_name: Option<SqlPattern<'_>>,
) -> Result<ObjectTable> {
    let ScannedTable {
        name,
        table_type,
        metadata,
    } = table;
    let (columns, constraints) = match metadata {
        None => (None, None),
        Some(metadata) => (
            include_columns.then(|| object_columns(metadata.schema, column_name)),
            Some(object_constraints(
                metadata.table_constraints.unwrap_or_default(),
            )?),
        ),
    };
    Ok(ObjectTable {
        name,
        table_type,
        columns,
        constraints,
    })
}

/// The columns `column_name` keeps of a described table, numbered by their place in the whole
/// table.
fn object_columns(
    schema: Option<TableSchema>,
    column_name: Option<SqlPattern<'_>>,
) -> Vec<ObjectColumn> {
    // adbc.h gives get_objects no per-object failure, so an object described without a schema
    // (such as a view whose SQL no longer compiles) is listed with no columns. get_table_schema
    // reports the missing schema as an error.
    let fields = schema.unwrap_or_default().fields;
    (1..)
        .zip(fields)
        .filter(|(_, field)| column_name.is_none_or(|pattern| pattern.matches(&field.name)))
        .map(|(ordinal_position, field)| {
            // `get_table_schema`'s GoogleSQL spelling, or the REST one for a type the driver does
            // not implement: `get_objects` has no per-object failure to report it with.
            let type_name = googlesql_type_literal(&field).unwrap_or_else(|| field.r#type.clone());
            ObjectColumn {
                field,
                ordinal_position,
                type_name,
            }
        })
        .collect()
}

/// A reference component BigQuery omitted, as the null the ADBC schema reserves for it.
///
/// An omitted `TableReference` field decodes to the empty string, which a consumer would resolve
/// as a name instead of falling back to the current catalog or schema.
fn absent_as_null(component: &str) -> Option<String> {
    (!component.is_empty()).then(|| component.to_owned())
}

fn object_constraints(constraints: TableConstraints) -> Result<Vec<ObjectConstraint>> {
    let mut objects = Vec::with_capacity(
        usize::from(constraints.primary_key.is_some()) + constraints.foreign_keys.len(),
    );
    if let Some(primary_key) = constraints.primary_key {
        objects.push(ObjectConstraint {
            name: None,
            constraint_type: "PRIMARY KEY",
            column_names: primary_key.columns,
            column_usage: None,
        });
    }
    for foreign_key in constraints.foreign_keys {
        let referenced_table = foreign_key.referenced_table.ok_or_else(|| {
            error(
                format!(
                    "BigQuery returned foreign key {:?} without a referenced table",
                    foreign_key.name
                ),
                Status::InvalidData,
            )
        })?;
        let mut column_names = Vec::with_capacity(foreign_key.column_references.len());
        let mut column_usage = Vec::with_capacity(foreign_key.column_references.len());
        for reference in foreign_key.column_references {
            column_names.push(reference.referencing_column);
            column_usage.push(ObjectColumnUsage {
                catalog: absent_as_null(&referenced_table.project_id),
                db_schema: absent_as_null(&referenced_table.dataset_id),
                table: referenced_table.table_id.clone(),
                column: reference.referenced_column,
            });
        }
        objects.push(ObjectConstraint {
            name: (!foreign_key.name.is_empty()).then_some(foreign_key.name),
            constraint_type: "FOREIGN KEY",
            column_names,
            column_usage: Some(column_usage),
        });
    }
    Ok(objects)
}

#[cfg(test)]
mod tests;
