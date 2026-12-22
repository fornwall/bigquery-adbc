use std::thread;

use adbc_core::constants::{
    ADBC_OPTION_ISOLATION_LEVEL_DEFAULT, ADBC_OPTION_ISOLATION_LEVEL_SERIALIZABLE,
    ADBC_OPTION_ISOLATION_LEVEL_SNAPSHOT, ADBC_OPTION_VALUE_DISABLED, ADBC_OPTION_VALUE_ENABLED,
};
use adbc_core::error::Status;
use adbc_core::options::{ObjectDepth, OptionConnection, Statistics};
use adbc_core::{Connection as _, Database as _, Driver as _, Optionable as _, Statement as _};
use arrow_array::{Array, BooleanArray, Float64Array, Int16Array, Int64Array, RecordBatchReader, UnionArray};
use serde_json::json;

use super::table_metadata::{ScannedCatalog, ScannedSchema, ScannedTable, reported_table_type, table_type_name};
use super::{table_metadata_error, table_schema_metadata};
use crate::BigQueryDriver;
use crate::options::{AuthenticationType, BigQueryDatabaseOption};
use crate::rest::metadata::{MetadataError, Table, TableId};
use crate::test_support::arrow::{child_structs, list, string_at, strings, typed};
use crate::test_support::driver::test_connection_at;
use crate::test_support::errors::{assert_failure, assert_message};
use crate::test_support::http::{CapturedRequest, CapturedServer, capture_requests, error_body, ok};
use crate::test_support::identifiers::project;

mod disable_wildcards;
mod hidden_objects;
mod lifecycle;
mod objects;
mod options;
mod partitions;
mod statistics;
mod table_metadata;
mod table_schema;

fn anonymous_connection_at(endpoint: &str) -> crate::BigQueryConnection {
    anonymous_connection_at_with_defaults(endpoint, Some("test-project"), None)
}

fn anonymous_connection_at_with_defaults(
    endpoint: &str,
    project_id: Option<&str>,
    dataset_id: Option<&str>,
) -> crate::BigQueryConnection {
    let mut options = vec![
        (
            BigQueryDatabaseOption::AuthenticationType.into(),
            AuthenticationType::Anonymous.into(),
        ),
        (BigQueryDatabaseOption::Endpoint.into(), endpoint.into()),
    ];
    options.extend(project_id.map(|id| (BigQueryDatabaseOption::ProjectId.into(), id.into())));
    options.extend(dataset_id.map(|id| (BigQueryDatabaseOption::DatasetId.into(), id.into())));
    let mut driver = BigQueryDriver::try_new().unwrap();
    let mut database = driver.new_database_with_opts(options).unwrap();
    database.timing = crate::test_support::short_timing();
    database.new_connection().unwrap()
}

/// The path of every request in `requests`, in order.
fn paths(requests: &[CapturedRequest]) -> Vec<&str> {
    requests.iter().map(CapturedRequest::path).collect()
}

fn not_found_response() -> serde_json::Value {
    error_body("notFound", "Not found")
}

fn listed_table(table_id: &str) -> serde_json::Value {
    json!({"tableReference": {"tableId": table_id}, "type": "TABLE"})
}

fn described_table() -> serde_json::Value {
    json!({
        "type": "TABLE",
        "schema": {"fields": [{"name": "id", "type": "INTEGER"}]}
    })
}

/// A listing that found only `project.dataset.records`, described by `metadata`.
pub(super) fn described_table_of(metadata: &serde_json::Value) -> ScannedCatalog {
    let metadata = Table::decode(metadata.to_string().as_bytes()).unwrap();
    ScannedCatalog {
        name: project("project"),
        db_schemas: Some(vec![ScannedSchema {
            name: "dataset".to_owned(),
            tables: Some(vec![ScannedTable {
                name: "records".to_owned(),
                table_type: "TABLE",
                metadata: Some(Box::new(metadata)),
            }]),
        }]),
    }
}

/// More tables than `TABLE_METADATA_CONCURRENCY`, so some wait for an earlier `tables.get`.
const TABLES: usize = 17;

fn crowded_dataset_responses(described: usize) -> Vec<(u16, serde_json::Value)> {
    let listing = (0..TABLES)
        .map(|index| listed_table(&format!("table-{index:02}")))
        .collect::<Vec<_>>();
    let mut responses = vec![(200, json!({"tables": listing}))];
    responses.extend(std::iter::repeat_n((200, described_table()), described));
    responses
}

fn objects_batch(
    connection: &crate::BigQueryConnection,
    depth: ObjectDepth,
    db_schema: Option<&str>,
    table_name: Option<&str>,
    table_types: Option<Vec<&str>>,
) -> arrow_array::RecordBatch {
    only_batch(connection.get_objects(depth, None, db_schema, table_name, table_types, None))
}

/// The one batch every metadata result holds.
fn only_batch(
    reader: adbc_core::error::Result<Box<dyn RecordBatchReader + Send + 'static>>,
) -> arrow_array::RecordBatch {
    let mut reader = reader.unwrap();
    let batch = reader.next().unwrap().unwrap();
    assert!(reader.next().is_none(), "a metadata result is one batch");
    batch
}

/// `None` selects statistics; a depth selects object discovery through the same table walker.
fn discover_metadata(
    connection: &crate::BigQueryConnection,
    depth: Option<ObjectDepth>,
    catalog: Option<&str>,
    db_schema: Option<&str>,
    table_name: Option<&str>,
) -> adbc_core::error::Result<Box<dyn RecordBatchReader + Send + 'static>> {
    match depth {
        Some(depth) => connection.get_objects(depth, catalog, db_schema, table_name, None, None),
        None => connection.get_statistics(catalog, db_schema, table_name, false),
    }
}

/// The dataset names a metadata batch reports, and for each the names leading its rows: table
/// names in `get_objects`, and each statistic's table name in `get_statistics`.
fn reported_names(batch: &arrow_array::RecordBatch) -> Vec<(String, Vec<String>)> {
    let schemas = child_structs(batch.column(1));
    let rows = list(schemas.column(1));
    (0..schemas.len())
        .map(|index| {
            let names = if rows.is_null(index) {
                Vec::new()
            } else {
                let rows = rows.value(index);
                let rows = typed::<arrow_array::StructArray>(rows.as_ref());
                strings(rows.column(0)).into_iter().map(str::to_owned).collect()
            };
            (string_at(schemas.column(0), index).to_owned(), names)
        })
        .collect()
}
