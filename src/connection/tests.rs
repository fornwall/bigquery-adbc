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

use super::table_metadata::{ScannedCatalog, ScannedSchema, ScannedTable, reported_table_type};
use super::{table_metadata_error, table_schema_metadata};
use crate::BigQueryDriver;
use crate::options::{AuthenticationType, BigQueryDatabaseOption};
use crate::rest::json::decode_message;
use crate::rest::metadata::{Table, TableId};
use crate::rest::retry::RequestFailure;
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
    let count = responses.len();
    let answered = asking(capture_requests(responses), Some("test-project"), call);
    assert_eq!(answered.1.len(), count, "{:?}", answered.1);
    answered
}

/// [`answering`], for any mock and with or without a project of the connection's own.
#[track_caller]
fn asking<T>(
    (endpoint, requests): (String, CapturedServer),
    project_id: Option<&str>,
    call: impl FnOnce(&mut crate::BigQueryConnection) -> T,
) -> (T, Vec<String>) {
    let mut connection = anonymous_connection_at_with_defaults(&endpoint, project_id, None);
    let result = call(&mut connection);
    let requests = requests.stop();
    let paths = paths(&requests).into_iter();
    let paths = paths.map(|path| path.strip_prefix("/bigquery/v2/projects/").unwrap().to_owned());
    (result, paths.collect())
}
