//! Storage Read API results, checked value for value against the REST path.

use std::sync::Arc;

use adbc_core::error::{Error, Status};
use adbc_core::{Connection, Statement};
use adbc_driver_bigquery::metadata;
use adbc_driver_bigquery::options::{BigQueryStatementOption, WriteDisposition};
use adbc_driver_bigquery::{BigQueryConnection, BigQueryStatement};
use arrow_array::{Array, RecordBatch, StringArray, StructArray};
use arrow_schema::{ArrowError, Schema};

use crate::support::{
    DropTable, TYPE_SAMPLES, all_struct_values, assert_harvested_job_statistics, concatenated, connect,
    connect_with_dataset_at, execute_failure, execute_sql, int64_column, prepare_query, project, read_all,
    schema_without_job_metadata, scratch_fixture, scratch_table, set_option, typed,
};

const ROWS: i64 = 30_000;

/// About 500 bytes a row, which makes [`ROWS`] rows a result of about 15 MB: more than a first page
/// holds, which selects Storage Read.
const PADDING: &str = "REPEAT('x', 500) AS padding";

/// A query of `1..=ROWS` that is read through Storage Read.
pub(crate) fn storage_read_row_sequence(order_by: &str) -> String {
    format!("SELECT n, {PADDING} FROM UNNEST(GENERATE_ARRAY(1, {ROWS})) AS n{order_by}")
}

/// The values of [`storage_read_row_sequence`] in ascending order.
pub(crate) fn ascending() -> Vec<i64> {
    (1..=ROWS).collect()
}

/// Whether narrow rows came through Storage Read, which keeps BigQuery's batches: REST's hold at
/// most 1,024 rows.
fn used_storage_read(batches: &[RecordBatch]) -> bool {
    batches.iter().any(|batch| batch.num_rows() > 1024)
}

fn sorted_int64_column(batches: &[RecordBatch]) -> Vec<i64> {
    let mut values = int64_column(batches);
    values.sort_unstable();
    values
}

/// A statement for `sql` with Storage Read explicitly permitted or disabled.
fn storage_path_statement(connection: &mut BigQueryConnection, sql: &str, storage_read: bool) -> BigQueryStatement {
    let mut statement = prepare_query(connection, sql);
    set_option(
        &mut statement,
        BigQueryStatementOption::UseStorageApiDisabledClient,
        !storage_read,
    );
    statement
}

/// Checks that both paths read the same schema and values, and returns the Storage Read schema.
#[track_caller]
fn assert_paths_match(connection: &mut BigQueryConnection, sql: &str) -> Arc<Schema> {
    let [storage, rest] =
        [true, false].map(|storage_read| read_all(&mut storage_path_statement(connection, sql, storage_read)));
    let layout = |batches: &[RecordBatch]| batches.iter().map(RecordBatch::num_rows).collect::<Vec<_>>();
    assert_ne!(layout(&storage.1), layout(&rest.1), "Storage Read fell back to REST");
    assert_eq!(
        schema_without_job_metadata(&storage.0),
        schema_without_job_metadata(&rest.0)
    );
    let [storage_columns, rest_columns] = [&storage, &rest].map(|(schema, batches)| concatenated(schema, batches));
    for (index, field) in storage.0.fields().iter().enumerate() {
        assert_eq!(&storage_columns[index], &rest_columns[index], "{}", field.name());
    }
    storage.0
}

#[test]
#[ignore = "requires Google Cloud ADC and access to the integration project"]
fn storage_read_matches_rest_for_every_mapped_type() {
    // Values that vary by row, and those that cannot be bound back as parameters.
    let sql = format!(
        "SELECT {TYPE_SAMPLES},
           n, CAST(n AS FLOAT64) AS float64, CAST(n AS NUMERIC) AS `numeric`,
           CAST(n AS BIGNUMERIC) AS `bignumeric`, CAST(n AS STRING) AS `string`,
           CAST(CAST(n AS STRING) AS BYTES) AS `bytes`, MOD(n, 2) = 0 AS `bool`,
           [n, n + 1] AS `array`, [STRUCT(n AS a, [n, n + 1] AS b)] AS structs,
           STRUCT([n, n + 1] AS xs, STRUCT(n AS deep) AS nested) AS struct_of_array,
           IF(MOD(n, 3) = 0, NULL, n) AS nullable, IF(MOD(n, 5) = 0, NULL, [n]) AS nullable_array,
           IF(MOD(n, 7) = 0, NULL, STRUCT(CAST(NULL AS INT64) AS a, [n] AS b)) AS nullable_struct,
           CAST(NULL AS ARRAY<INT64>) AS null_array,
           [STRUCT(CAST(NULL AS ARRAY<INT64>) AS xs)] AS struct_of_null_array,
           -- Both paths must rename these fields the same way.
           STRUCT(n, 'x') AS unnamed_fields, STRUCT(n AS a, n + 1 AS a) AS duplicate_fields
         FROM UNNEST(GENERATE_ARRAY(1, 5000)) AS n"
    );
    assert_paths_match(&mut connect(project()), &sql);
}

/// A table's stored `NUMERIC(10, 2)` is reported as a plain NUMERIC. The job statistics survive
/// into the result schema, and reading a table bills bytes, where generated rows bill none.
#[test]
#[ignore = "requires Google Cloud ADC and write access to the integration project scratch dataset"]
fn storage_read_matches_rest_for_a_stored_table() {
    let (table, _drop_table, mut connection) = scratch_fixture("storage_read");
    execute_sql(
        &mut connection,
        &format!(
            "CREATE TABLE `{table}` (narrow NUMERIC(10, 2), wide BIGNUMERIC(20, 4), plain NUMERIC, n INT64, \
             padding STRING) AS SELECT CAST(n / 100 AS NUMERIC), CAST(n / 1000 AS BIGNUMERIC), \
             CAST(n AS NUMERIC), * FROM ({})",
            storage_read_row_sequence("")
        ),
    );
    let schema = assert_paths_match(&mut connection, &format!("SELECT * FROM `{table}` ORDER BY n"));
    assert_eq!(schema.metadata()[metadata::STATEMENT_TYPE], "SELECT");
    assert_harvested_job_statistics(schema.metadata());
}

/// The default single stream preserves `ORDER BY`, also inside a host's own runtime, and the
/// parallel streams of `bigquery.query.unordered_read` return the same rows.
#[test]
#[ignore = "requires Google Cloud ADC and access to the integration project"]
fn ordered_and_unordered_reads_return_every_row() {
    let host = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .build()
        .unwrap();
    host.block_on(host.spawn(async {
        let mut connection = connect(project());
        let mut ordered = prepare_query(&mut connection, &storage_read_row_sequence(" ORDER BY n DESC"));
        let (_, batches) = read_all(&mut ordered);
        assert!(used_storage_read(&batches));
        assert!(int64_column(&batches).into_iter().eq((1..=ROWS).rev()));

        let mut unordered = prepare_query(&mut connection, &storage_read_row_sequence(""));
        set_option(&mut unordered, BigQueryStatementOption::UnorderedRead, true);
        let (_, batches) = read_all(&mut unordered);
        assert!(used_storage_read(&batches));
        assert_eq!(sorted_int64_column(&batches), ascending());
    }))
    .unwrap();
}

/// Runs `sql` into `destination` as a partition.
fn write_partition(
    connection: &mut BigQueryConnection,
    sql: &str,
    destination: &str,
    disposition: WriteDisposition,
    storage_read: bool,
) -> Vec<u8> {
    let mut statement = storage_path_statement(connection, sql, storage_read);
    set_option(&mut statement, BigQueryStatementOption::DestinationTable, destination);
    set_option(&mut statement, BigQueryStatementOption::WriteDisposition, disposition);
    let mut result = statement.execute_partitions().unwrap();
    assert_eq!(result.partitions.len(), 1);
    result.partitions.pop().unwrap()
}

fn read_partition(connection: &BigQueryConnection, partition: &[u8]) -> Vec<RecordBatch> {
    let reader = connection.read_partition(partition).unwrap();
    reader.collect::<Result<_, _>>().unwrap()
}

/// `CreateReadSession` refuses a destination naming one partition, which carries a table
/// decorator, and a table with `require_partition_filter` (`INVALID_ARGUMENT`), though REST reads
/// both, so a Storage Read-sized partition written to either is read over REST.
#[test]
#[ignore = "requires Google Cloud ADC and write access to the integration project scratch dataset"]
fn reads_partitions_refused_a_read_session() {
    let mut connection = connect_with_dataset_at("US");
    for (options, decorator) in [("", "$20240101"), (" OPTIONS(require_partition_filter = true)", "")] {
        let table = scratch_table("storage_read_partition");
        let _drop_table = DropTable::table(&table);
        execute_sql(
            &mut connection,
            &format!("CREATE TABLE `{table}` (n INT64, padding STRING, d DATE) PARTITION BY d{options}"),
        );
        let partition = write_partition(
            &mut connection,
            &format!(
                "SELECT *, DATE '2024-01-01' AS d FROM ({})",
                storage_read_row_sequence("")
            ),
            &format!("{table}{decorator}"),
            WriteDisposition::WriteTruncate,
            true,
        );
        let batches = read_partition(&connection, &partition);
        assert_eq!(sorted_int64_column(&batches), ascending(), "{options}{decorator}");
        assert!(!used_storage_read(&batches), "BigQuery now grants the read session");
    }
}

/// A destination query's partition holds the destination table as its job left it, as
/// `jobs.getQueryResults` reports it: every earlier append included, but nothing written after
/// the job. Storage Read, REST paging and a complete first REST page must all agree once later
/// jobs append to the table and truncate it.
///
/// The partition has the table's `REQUIRED` modes, where a query's own result is all `NULLABLE`.
#[test]
#[ignore = "requires Google Cloud ADC and write access to the integration project scratch dataset"]
fn partitions_read_the_table_their_job_left() {
    let mut connection = connect_with_dataset_at("US");
    let table = scratch_table("storage_read_append");
    let _drop_table = DropTable::table(&table);
    execute_sql(
        &mut connection,
        &format!(
            "CREATE TABLE `{table}` (n INT64 NOT NULL, s STRUCT<x INT64 NOT NULL> NOT NULL, \
             r ARRAY<STRUCT<z INT64 NOT NULL>>, `flexible name-é` INT64, padding STRING)"
        ),
    );
    let write = |connection: &mut BigQueryConnection, first: i64, last: i64, disposition, storage_read| {
        let sql = format!(
            "SELECT n, STRUCT(n AS x) AS s, [STRUCT(n AS z)] AS r, n AS `flexible name-é`, {PADDING} \
             FROM UNNEST(GENERATE_ARRAY({first}, {last})) AS n"
        );
        write_partition(connection, &sql, &table, disposition, storage_read)
    };
    let storage_read = write(&mut connection, 1, ROWS, WriteDisposition::WriteAppend, true);
    let batch = read_partition(&connection, &storage_read).swap_remove(0);
    let (schema, s, r) = (
        batch.schema(),
        typed::<StructArray>(batch.column(1)),
        all_struct_values(batch.column(2)),
    );
    assert_eq!(schema.field(3).name(), "flexible name-é");
    for field in [schema.field(0), schema.field(1), &s.fields()[0], &r.fields()[0]] {
        assert!(!field.is_nullable(), "{field}");
    }

    let rest_pages = write(
        &mut connection,
        ROWS + 1,
        2 * ROWS,
        WriteDisposition::WriteAppend,
        false,
    );
    let complete_page = write(&mut connection, -1, -1, WriteDisposition::WriteTruncate, true);
    write(&mut connection, -2, -2, WriteDisposition::WriteAppend, true);
    for (what, partition, expected, through_storage_read) in [
        ("Storage Read", storage_read, 1..=ROWS, true),
        ("REST paging", rest_pages, 1..=2 * ROWS, false),
        ("a complete REST page", complete_page, -1..=-1, false),
    ] {
        let batches = read_partition(&connection, &partition);
        assert!(sorted_int64_column(&batches).into_iter().eq(expected), "{what}");
        assert_eq!(used_storage_read(&batches), through_storage_read, "{what}");
    }
}

/// BigQuery refuses every REST response holding a row over 20 MiB but keeps the job, whose rows
/// Storage Read returns, once each, even if the first page held only ordinary rows. With Storage
/// Read disabled the error says so.
#[test]
#[ignore = "requires Google Cloud ADC and access to the integration project"]
fn reads_a_row_too_large_for_rest() {
    let mut connection = connect(project());
    for rows in [1, 2_001] {
        let sql = format!(
            "SELECT n, IF(n = {rows}, (SELECT STRING_AGG(REPEAT('x', 1000000), '') \
             FROM UNNEST(GENERATE_ARRAY(1, 21))), REPEAT('y', 8192)) AS payload \
             FROM UNNEST(GENERATE_ARRAY(1, {rows})) AS n ORDER BY n"
        );
        let (schema, batches) = read_all(&mut storage_path_statement(&mut connection, &sql, true));
        assert!(int64_column(&batches).into_iter().eq(1..=rows));
        let payloads = concatenated(&schema, &batches).remove(1);
        for (row, payload) in typed::<StringArray>(&payloads).iter().enumerate() {
            let (length, byte) = if row + 1 == payloads.len() {
                (21_000_000, b'x')
            } else {
                (8_192, b'y')
            };
            let payload = payload.unwrap().as_bytes();
            assert!(payload.len() == length && payload.iter().all(|found| *found == byte));
        }

        let (_, failure) = execute_failure(&mut storage_path_statement(&mut connection, &sql, false));
        assert!(failure.contains("use_storage_api_disabled_client"), "{failure}");
    }
}

/// Arrow's INTERVAL holds its time part in i64 nanoseconds, about 2,562,047 hours, where BigQuery's
/// reaches 87,840,000. Past that, REST names the `CAST` that reads the value and Storage Read relays
/// BigQuery's own refusal, both as invalid data (a REST `ParseError` is `INVALID_DATA` through the C
/// API).
#[test]
#[ignore = "requires Google Cloud ADC and access to the integration project"]
fn interval_past_arrows_range_is_invalid_data() {
    let sql = format!(
        "SELECT *, INTERVAL 2562048 HOUR AS i FROM ({})",
        storage_read_row_sequence("")
    );
    let mut connection = connect(project());
    for storage_read in [true, false] {
        let failure = storage_path_statement(&mut connection, &sql, storage_read)
            .execute()
            .unwrap()
            .find_map(Result::err)
            .expect("no Arrow INTERVAL holds the value");
        match failure {
            ArrowError::ExternalError(source) if storage_read => {
                let failure = source.downcast::<Error>().unwrap();
                assert_eq!(failure.status, Status::InvalidData, "{failure}");
                assert!(failure.message.contains("OUT_OF_RANGE"), "{failure}");
            }
            ArrowError::ParseError(message) if !storage_read => {
                assert!(message.contains("CAST(x AS STRING)"), "{message}");
            }
            other => panic!("use_storage_read={storage_read}: {other}"),
        }
    }
}
