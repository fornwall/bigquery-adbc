//! End-to-end tests that drive this export layer through a real ADBC driver manager.
//!
//! Other `src/ffi` tests use the raw C structs. These load the exported entry point as a host
//! would, exercising vtable wiring, option plumbing and stream export together.

use std::collections::HashSet;

use adbc_core::error::Status;
use adbc_core::options::{
    AdbcVersion, InfoCode, ObjectDepth, OptionConnection, OptionDatabase, OptionStatement, OptionValue,
};
use adbc_core::{Connection, Database, Driver, Optionable, Statement};
use adbc_driver_manager::ManagedDriver;
use arrow_array::{Int64Array, RecordBatchReader};
use arrow_schema::DataType;
use serde_json::json;

use crate::options::{
    AuthenticationType, BigQueryConnectionOption, BigQueryDatabaseOption as O, BigQueryStatementOption, QueryPriority,
};
use crate::test_support::UNREACHABLE_ENDPOINT;
use crate::test_support::errors::assert_detail;
use crate::test_support::http::{capture_requests, completed_job, error_body};

fn live_project() -> String {
    std::env::var("BIGQUERY_ADBC_INTEGRATION_TEST_GCP_PROJECT")
        .expect("set BIGQUERY_ADBC_INTEGRATION_TEST_GCP_PROJECT to the project to test in")
}

fn load_driver() -> ManagedDriver {
    let init: adbc_ffi::FFI_AdbcDriverInitFunc = super::AdbcDriverBigqueryInit;
    ManagedDriver::load_static(&init, AdbcVersion::V110).unwrap()
}

fn anonymous_database_at(endpoint: &str) -> impl Database {
    load_driver()
        .new_database_with_opts([
            (OptionDatabase::Uri, "bigquery:///fixture-project".into()),
            (O::AuthenticationType.into(), AuthenticationType::Anonymous.into()),
            (O::Endpoint.into(), endpoint.to_owned().into()),
        ])
        .unwrap()
}

fn statement_at(endpoint: &str, sql: &str) -> impl Statement {
    let mut statement = anonymous_database_at(endpoint)
        .new_connection()
        .unwrap()
        .new_statement()
        .unwrap();
    statement.set_sql_query(sql).unwrap();
    statement
}

/// The rows of a reader's only batch.
fn rows(mut reader: impl RecordBatchReader) -> usize {
    let batch = reader.next().unwrap().unwrap();
    assert!(reader.next().is_none());
    batch.num_rows()
}

/// The dbt retry signal must survive the real manager's ADBC 1.1 error-detail callbacks.
#[test]
fn a_query_error_keeps_the_job_error_reason() {
    let reference = json!({"projectId": "fixture-project", "jobId": "failed-job", "location": "EU"});
    let (endpoint, requests) = capture_requests(vec![
        (
            200,
            json!({
                "jobComplete": true,
                "jobReference": reference,
                "errors": [{"reason": "backendError", "message": "unverified"}]
            }),
        ),
        (
            200,
            json!({
                "jobReference": reference,
                "status": {
                    "state": "DONE",
                    "errorResult": {"reason": "invalidQuery", "message": "failed"}
                }
            }),
        ),
    ]);
    let failure = statement_at(&endpoint, "SELECT 1 / 0").execute_update().unwrap_err();
    assert_eq!(failure.status, Status::InvalidArguments);
    assert_detail(&failure, "adbc.bigquery.job.error_reason", b"invalidQuery");
    requests.served(2);
}

/// An option set before `ConnectionInit` reaches `GetObjects`, as do its arguments.
#[test]
fn get_objects_accepts_disable_wildcards() {
    let (endpoint, requests) = capture_requests(vec![(400, error_body("invalid", "Invalid project ID supplied"))]);
    let connection = anonymous_database_at(&endpoint)
        .new_connection_with_opts([(
            BigQueryConnectionOption::GetObjectsDisableWildcards.into(),
            "true".into(),
        )])
        .unwrap();
    let objects = connection.get_objects(ObjectDepth::Catalogs, Some("%"), None, None, None, None);
    assert_eq!(rows(objects.unwrap()), 0);
    let path = "/bigquery/v2/projects/%25/datasets?";
    assert!(requests.served(1)[0].path().starts_with(path));
}

/// Exercise the real REST producer and C Stream importer together: a result with no batches
/// still has fields and metadata, both before and after EOF.
#[test]
fn an_empty_rest_result_keeps_its_schema() {
    let (endpoint, requests) = capture_requests(vec![completed_job(
        "empty-query",
        json!({
            "statementType": "SELECT",
            "schema": {"fields": [{"name": "answer", "type": "INTEGER"}]},
            "totalRows": "0"
        }),
    )]);
    let mut statement = statement_at(&endpoint, "SELECT 42 AS answer WHERE FALSE");
    let mut reader = statement.execute().unwrap();
    let schema = reader.schema();
    assert_eq!(schema.fields().len(), 1);
    assert_eq!(schema.field(0).name(), "answer");
    assert_eq!(schema.field(0).data_type(), &DataType::Int64);
    assert_eq!(schema.field(0).metadata()["BIGQUERY:type"], "INT64");
    assert_eq!(schema.metadata()["BIGQUERY:query_id"], "empty-query");
    assert_eq!(schema.metadata()["BIGQUERY:statistics:query:statement_type"], "SELECT");
    assert!(reader.next().is_none());
    assert!(reader.next().is_none());
    assert_eq!(reader.schema(), schema);
    requests.served(1);
}

/// A setup error must cross the ADBC boundary as an error, with no usable result published.
/// Reusing the same statement also checks that failed setup leaves execution state usable.
#[test]
fn a_statement_recovers_from_a_schema_failure() {
    let (endpoint, requests) = capture_requests(vec![
        completed_job("schema-failure", json!({"statementType": "SELECT", "totalRows": "0"})),
        completed_job(
            "schema-recovered",
            json!({
                "statementType": "SELECT",
                "schema": {"fields": [{"name": "answer", "type": "INTEGER"}]},
                "rows": [{"f": [{"v": "42"}]}],
                "totalRows": "1"
            }),
        ),
    ]);
    let mut statement = statement_at(&endpoint, "SELECT 42 AS answer");
    let Err(failure) = statement.execute() else {
        panic!("a SELECT without a schema published a reader");
    };
    assert_eq!(failure.status, Status::InvalidData);
    assert!(failure.message.contains("without a result schema"), "{failure}");

    let mut reader = statement.execute().unwrap();
    let batch = reader.next().unwrap().unwrap();
    assert_eq!(
        batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values(),
        &[42]
    );
    assert!(reader.next().is_none());
    requests.served(2);
}

/// A valid schema does not make a failed first conversion a successful empty result. Check this
/// through the manager so the producer error must survive the Arrow C Stream callbacks too.
#[test]
fn exported_rest_first_batch_failure_is_not_eof() {
    let (endpoint, requests) = capture_requests(vec![completed_job(
        "bad-row-query",
        json!({
            "statementType": "SELECT",
            "schema": {"fields": [{"name": "answer", "type": "INTEGER"}]},
            "rows": [{"f": [{"v": "not-an-integer"}]}],
            "totalRows": "1"
        }),
    )]);
    let mut statement = statement_at(&endpoint, "SELECT 42 AS answer");
    let mut reader = statement.execute().unwrap();
    let schema = reader.schema();
    assert_eq!(schema.field(0).data_type(), &DataType::Int64);
    let failure = reader
        .next()
        .expect("conversion failure must not become EOF")
        .unwrap_err();
    assert!(failure.to_string().contains("INT64"), "{failure}");
    assert_eq!(reader.schema(), schema);
    assert_eq!(schema.metadata()["BIGQUERY:query_id"], "bad-row-query");
    assert!(reader.next().is_none());
    requests.served(1);
}

/// Per-option behavior is tested natively. Here, a string and an integer option cross the C boundary,
/// and every getter whose type does not match the stored value reports `NotFound`.
#[test]
fn options_round_trip_as_their_own_type_only() {
    let mut statement = statement_at(UNREACHABLE_ENDPOINT, "SELECT 1");
    let string: OptionStatement = BigQueryStatementOption::Priority.into();
    let integer: OptionStatement = BigQueryStatementOption::MaximumBytesBilled.into();
    let batch = QueryPriority::Batch;
    statement.set_option(string.clone(), batch.into()).unwrap();
    statement
        .set_option(integer.clone(), OptionValue::Int(1_000_000))
        .unwrap();
    assert_eq!(statement.get_option_string(string.clone()).unwrap(), batch.as_str());
    assert_eq!(statement.get_option_int(integer.clone()).unwrap(), 1_000_000);

    let mismatches = [
        statement.get_option_bytes(string.clone()).unwrap_err(),
        statement.get_option_int(string.clone()).unwrap_err(),
        statement.get_option_double(string).unwrap_err(),
        statement.get_option_string(integer.clone()).unwrap_err(),
        statement.get_option_bytes(integer.clone()).unwrap_err(),
        statement.get_option_double(integer).unwrap_err(),
    ];
    for failure in mismatches {
        assert_eq!(failure.status, Status::NotFound);
        assert!(!failure.message.is_empty(), "the message must survive export");
    }
}

#[test]
#[ignore = "requires Google Cloud ADC"]
fn exported_driver_cancels_connection_stream() {
    let mut driver = load_driver();
    let database = driver
        .new_database_with_opts([(O::ProjectId.into(), live_project().into())])
        .unwrap();
    let connection = database.new_connection().unwrap();
    let cancellation = connection.get_cancel_handle();
    assert_eq!(cancellation.try_cancel().unwrap_err().status, Status::InvalidState);

    let mut info = connection.get_info(None).unwrap();
    cancellation.try_cancel().unwrap();
    assert!(info.next().unwrap().is_err());
    assert!(info.next().is_none());
    assert_eq!(cancellation.try_cancel().unwrap_err().status, Status::InvalidState);
}

#[test]
#[ignore = "requires Google Cloud ADC and access to the integration project"]
fn exported_driver_streams_metadata_and_query() {
    let project = live_project();
    let mut driver = load_driver();
    let database = driver
        .new_database_with_opts([(OptionDatabase::Uri, format!("bigquery:///{project}").into())])
        .unwrap();
    let mut connection = database.new_connection().unwrap();

    let codes = HashSet::from([InfoCode::VendorName, InfoCode::DriverName]);
    assert_eq!(rows(connection.get_info(Some(codes)).unwrap()), 2);
    assert_eq!(rows(connection.get_table_types().unwrap()), 5);
    assert_eq!(rows(connection.get_statistic_names().unwrap()), 7);
    // The catalog filter matches only the connection's own project, so build the pattern from it.
    for (catalog, expected) in [(&project, 1), (&format!("{project}-no-such-project"), 0)] {
        let objects = connection.get_objects(ObjectDepth::Catalogs, Some(catalog), None, None, None, None);
        assert_eq!(rows(objects.unwrap()), expected);
    }

    let table_schema = connection
        .get_table_schema(Some("bigquery-public-data"), Some("utility_us"), "country_code_iso")
        .unwrap();
    assert_eq!(table_schema.field(0).name(), "country_name");
    assert_eq!(table_schema.field(0).data_type(), &DataType::Utf8);

    connection
        .set_option(OptionConnection::CurrentCatalog, "bigquery-public-data".into())
        .unwrap();
    connection
        .set_option(OptionConnection::CurrentSchema, "utility_us".into())
        .unwrap();

    let mut statement = connection.new_statement().unwrap();
    statement
        .set_sql_query("SELECT COUNT(*) AS answer FROM country_code_iso")
        .unwrap();
    let mut reader = statement.execute().unwrap();
    let batch = reader.next().unwrap().unwrap();
    assert!(batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0) > 0);
    assert!(reader.next().is_none());

    let partitioned = statement.execute_partitions().unwrap();
    assert_eq!(partitioned.partitions.len(), 1);
    // The one-row `COUNT(*)` result's size.
    assert_eq!(partitioned.rows_affected, 1);
    let reader = connection.read_partition(&partitioned.partitions[0]).unwrap();
    // The partition reader's schema also carries metadata (query ID, statistics) from the job
    // that read the partition, which `execute_partitions` cannot know. Only the fields agree.
    let read_schema = reader.schema();
    assert_eq!(read_schema.fields(), partitioned.schema.fields());
    assert!(
        read_schema
            .metadata()
            .get("BIGQUERY:query_id")
            .is_some_and(|query_id| !query_id.is_empty()),
        "partition reader schema is missing a non-empty BIGQUERY:query_id"
    );
    assert_eq!(rows(reader), 1);
}
