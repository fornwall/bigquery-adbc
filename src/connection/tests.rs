use std::thread;

use adbc_core::constants::{
    ADBC_OPTION_ISOLATION_LEVEL_DEFAULT, ADBC_OPTION_ISOLATION_LEVEL_SERIALIZABLE,
    ADBC_OPTION_ISOLATION_LEVEL_SNAPSHOT, ADBC_OPTION_VALUE_DISABLED, ADBC_OPTION_VALUE_ENABLED,
};
use adbc_core::error::Status;
use adbc_core::options::{ObjectDepth, OptionConnection};
use adbc_core::{Connection as _, Database as _, Driver as _, Optionable as _, Statement as _};
use arrow_array::{Array, Int64Array, RecordBatchReader};
use serde_json::json;

use super::table_metadata::{ScannedCatalog, ScannedSchema, ScannedTable, reported_table_type};
use super::{table_metadata_error, table_schema_metadata};
use crate::BigQueryDriver;
use crate::options::{AuthenticationType, BigQueryDatabaseOption};
use crate::rest::json::decode_message;
use crate::rest::metadata::{Table, TableId};
use crate::rest::retry::RequestFailure;
use crate::test_support::arrow::{child_structs, list, strings, typed};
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
    anonymous_database(endpoint, Some("test-project"), None)
        .new_connection()
        .unwrap()
}

fn anonymous_database(endpoint: &str, project_id: Option<&str>, dataset_id: Option<&str>) -> crate::BigQueryDatabase {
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
    database
}

fn not_found_response() -> serde_json::Value {
    error_body("notFound", "Not found")
}

fn dataset(dataset_id: &str) -> serde_json::Value {
    json!({"datasetReference": {"datasetId": dataset_id}})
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
    let metadata = decode_message(metadata.to_string().as_bytes(), "the table").unwrap();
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

/// The [`outline`] of what [`discover_metadata`] finds.
#[track_caller]
fn listing(
    connection: &crate::BigQueryConnection,
    depth: Option<ObjectDepth>,
    catalog: Option<&str>,
    db_schema: Option<&str>,
    table_name: Option<&str>,
) -> String {
    outline(&only_batch(discover_metadata(
        connection, depth, catalog, db_schema, table_name,
    )))
}

/// The names in a metadata batch, as `project[dataset[table, table], dataset[]]`. A dataset
/// without brackets has a null list of tables, as a project can of datasets. A table's several
/// statistics name it once.
fn outline(batch: &arrow_array::RecordBatch) -> String {
    fn level(columns: &[arrow_array::ArrayRef], below: usize) -> String {
        let mut entries = Vec::new();
        for (row, name) in strings(&columns[0]).into_iter().enumerate() {
            entries.push(if below == 0 || list(&columns[1]).is_null(row) {
                name.to_owned()
            } else {
                let children = list(&columns[1]).value(row);
                let children = typed::<arrow_array::StructArray>(&children).columns();
                format!("{name}[{}]", level(children, below - 1))
            });
        }
        entries.dedup();
        entries.join(", ")
    }
    level(batch.columns(), 2)
}

/// The rows of every table a `get_objects` batch lists.
fn listed_tables(batch: &arrow_array::RecordBatch) -> &arrow_array::StructArray {
    child_structs(child_structs(batch.column(1)).column(1))
}

/// What `call` returns when BigQuery answers its requests with `responses`, all of which it must
/// use, and the paths requested, after the `/bigquery/v2/projects/` they share.
#[track_caller]
fn answering<T>(
    responses: Vec<(u16, serde_json::Value)>,
    call: impl FnOnce(&mut crate::BigQueryConnection) -> T,
) -> (T, Vec<String>) {
    answering_with_defaults((Some("test-project"), None), responses, call)
}

/// [`answering`], with the default project and dataset of the connection's database.
#[track_caller]
fn answering_with_defaults<T>(
    (project_id, dataset_id): (Option<&str>, Option<&str>),
    responses: Vec<(u16, serde_json::Value)>,
    call: impl FnOnce(&mut crate::BigQueryConnection) -> T,
) -> (T, Vec<String>) {
    let count = responses.len();
    let (endpoint, requests) = capture_requests(responses);
    let database = anonymous_database(&endpoint, project_id, dataset_id);
    let result = call(&mut database.new_connection().unwrap());
    let paths = paths(requests);
    assert_eq!(paths.len(), count, "{paths:?}");
    (result, paths)
}

/// [`answering`], for a mock that need not serve every request it could.
#[track_caller]
fn asking<T>(
    (endpoint, requests): (String, CapturedServer),
    call: impl FnOnce(&mut crate::BigQueryConnection) -> T,
) -> (T, Vec<String>) {
    let result = call(&mut anonymous_connection_at(&endpoint));
    (result, paths(requests))
}

/// Stops `requests`, and returns the path of each after the `/bigquery/v2/projects/` they share.
#[track_caller]
fn paths(requests: CapturedServer) -> Vec<String> {
    let requests = requests.stop().into_iter();
    requests
        .map(|request| {
            request
                .path()
                .strip_prefix("/bigquery/v2/projects/")
                .unwrap()
                .to_owned()
        })
        .collect()
}
