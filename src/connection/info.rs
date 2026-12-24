//! Static `GetInfo` and `GetTableTypes` results; neither needs a BigQuery request.

use std::collections::HashSet;
use std::sync::Arc;

use adbc_core::constants;
use adbc_core::error::Result;
use adbc_core::options::InfoCode;
use adbc_core::schemas;
use arrow_array::{BooleanArray, Int64Array, RecordBatchReader, StringArray, UInt32Array};

use super::arrow::{dense_union, single_batch_reader, strings, union_offset};

pub(super) const TABLE: &str = "TABLE";
pub(super) const MATERIALIZED_VIEW: &str = "MATERIALIZED VIEW";
pub(super) const SNAPSHOT: &str = "SNAPSHOT";
/// The table types `GetTableTypes` lists and `GetObjects` reports: the REST API's, with a
/// materialized view spelled as in `INFORMATION_SCHEMA.TABLES`, the JDBC driver and the Go driver.
/// Unlike `INFORMATION_SCHEMA`, a clone is a `TABLE`, since a listing cannot tell it apart without
/// describing each table.
pub(super) const TABLE_TYPES: [&str; 5] = [TABLE, "VIEW", "EXTERNAL", MATERIALIZED_VIEW, SNAPSHOT];

enum InfoValue<'a> {
    /// `None` is a recognized code whose value is unknown or inapplicable: every one that adbc.h
    /// allows to be null has this type.
    Text(Option<&'a str>),
    Bool(bool),
    Int64(i64),
}

/// The values of the recognized codes, in ascending order.
fn info(driver_arrow_version: &str) -> [(InfoCode, InfoValue<'_>); 26] {
    use InfoValue::{Bool, Int64, Text};
    [
        (InfoCode::VendorName, Text(Some("Google BigQuery"))),
        // The BigQuery API's version. The service itself has no release numbers.
        (InfoCode::VendorVersion, Text(Some("v2"))),
        (InfoCode::VendorArrowVersion, Text(None)),
        (InfoCode::VendorSql, Bool(true)),
        (InfoCode::VendorSubstrait, Bool(false)),
        (InfoCode::VendorSubstraitMinVersion, Text(None)),
        (InfoCode::VendorSubstraitMaxVersion, Text(None)),
        (InfoCode::DriverName, Text(Some("bigquery-adbc"))),
        (InfoCode::DriverVersion, Text(Some(env!("CARGO_PKG_VERSION")))),
        (InfoCode::DriverArrowVersion, Text(Some(driver_arrow_version))),
        (InfoCode::DriverAdbcVersion, Int64(constants::ADBC_VERSION_1_1_0.into())),
        // ADBC 1.1 reserves [500, 1000) for Flight SQL's XDBC codes. `adbc_core` has no variants
        // for these. Include only documented answers with an unambiguous ADBC union type.
        // SQL_DDL_CATALOG: GoogleSQL has no CREATE/DROP for projects.
        (InfoCode::Other(500), Bool(false)),
        // SQL_DDL_SCHEMA: CREATE SCHEMA and DROP SCHEMA manage datasets.
        (InfoCode::Other(501), Bool(true)),
        // SQL_DDL_TABLE: CREATE TABLE and DROP TABLE.
        (InfoCode::Other(502), Bool(true)),
        // SQL_IDENTIFIER_QUOTE_CHAR: GoogleSQL quotes identifiers with backticks.
        (InfoCode::Other(504), Text(Some("`"))),
        // Omit SQL_SEARCH_STRING_ESCAPE (513): it describes metadata filters, for which ADBC
        // defines no escaping. GoogleSQL's LIKE escape would mislead metadata callers.
        // SQL_SUPPORTS_COLUMN_ALIASING: GoogleSQL's SELECT list takes `expression AS alias`.
        (InfoCode::Other(515), Bool(true)),
        // SQL_NULL_PLUS_NULL_IS_NULL: `||`, CONCAT and `+` all return NULL for a NULL argument.
        (InfoCode::Other(516), Bool(true)),
        // SQL_SUPPORTS_LIKE_ESCAPE_CLAUSE: GoogleSQL's LIKE takes no ESCAPE clause at all; a
        // wildcard is escaped with a backslash inside the pattern itself.
        (InfoCode::Other(523), Bool(false)),
        // SQL_SUPPORTS_NON_NULLABLE_COLUMNS: CREATE TABLE takes a NOT NULL column attribute.
        (InfoCode::Other(524), Bool(true)),
        // SQL_SCHEMA_TERM: BigQuery's name for an ADBC db_schema.
        (InfoCode::Other(529), Text(Some("dataset"))),
        // SQL_CATALOG_TERM: BigQuery's name for an ADBC catalog.
        (InfoCode::Other(531), Text(Some("project"))),
        // SQL_CATALOG_AT_START: qualified names read `project.dataset.table`.
        (InfoCode::Other(532), Bool(true)),
        // SQL_MAX_COLUMN_NAME_LENGTH: BigQuery column names are at most 300 characters.
        (InfoCode::Other(543), Int64(300)),
        // SQL_MAX_COLUMNS_IN_TABLE: BigQuery allows at most 10,000 columns in a table.
        (InfoCode::Other(548), Int64(10_000)),
        // SQL_DB_SCHEMA_NAME_LENGTH: dataset IDs are at most 1,024 characters, as
        // `validate_dataset_id` enforces.
        (InfoCode::Other(552), Int64(1_024)),
        // Omit SQL_MAX_CATALOG_NAME_LENGTH (554): the modern project-ID limit does not cover
        // legacy domain-scoped IDs, and project identifier validation belongs to BigQuery.
        // SQL_MAX_TABLE_NAME_LENGTH (559) is left out: BigQuery documents the table-name limit in
        // UTF-8 bytes, and the info code counts characters.
        // SQL_TRANSACTIONS_SUPPORTED: manual-commit mode runs BEGIN/COMMIT/ROLLBACK TRANSACTION in a
        // session.
        (InfoCode::Other(563), Bool(true)),
    ]
}

pub(super) fn info_reader(
    requested: Option<&HashSet<InfoCode>>,
) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
    // The `v` prefix is what the ADBC Driver Foundry's validation suite requires.
    let driver_arrow_version = format!("v{}", arrow_array::ARROW_VERSION);
    let mut codes = Vec::new();
    let mut strings = Vec::new();
    let mut booleans = Vec::new();
    let mut integers = Vec::new();
    let (type_ids, offsets) = info(&driver_arrow_version)
        .into_iter()
        .filter(|(code, _)| requested.is_none_or(|requested| requested.contains(code)))
        .map(|(code, value)| {
            codes.push(u32::from(&code));
            match value {
                InfoValue::Text(value) => (0, union_offset(&mut strings, value)),
                InfoValue::Bool(value) => (1, union_offset(&mut booleans, value)),
                InfoValue::Int64(value) => (2, union_offset(&mut integers, value)),
            }
        })
        .unzip();
    let values = dense_union(
        schemas::GET_INFO_SCHEMA.field(1).data_type(),
        type_ids,
        offsets,
        &[
            (0, Arc::new(StringArray::from(strings))),
            (1, Arc::new(BooleanArray::from(booleans))),
            (2, Arc::new(Int64Array::from(integers))),
        ],
    )?;
    single_batch_reader(
        &schemas::GET_INFO_SCHEMA,
        vec![Arc::new(UInt32Array::from(codes)), values],
    )
}

pub(super) fn table_types_reader() -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
    single_batch_reader(
        &schemas::GET_TABLE_TYPES_SCHEMA,
        vec![strings(&mut TABLE_TYPES.into_iter().map(Some))],
    )
}

#[cfg(test)]
mod tests;
