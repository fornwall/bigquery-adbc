//! Query execution, dry runs, destinations and result-schema job statistics.

use std::sync::Arc;

use adbc_core::Statement;
use adbc_core::error::Status;
use adbc_driver_bigquery::metadata;
use adbc_driver_bigquery::options::{BigQueryStatementOption, CreateDisposition, QueryPriority, WriteDisposition};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Decimal256Array, Float64Array,
    Int64Array, IntervalMonthDayNanoArray, ListArray, RecordBatchReader, StringArray, StructArray,
    Time64MicrosecondArray, TimestampMicrosecondArray,
};
use arrow_buffer::{IntervalMonthDayNano, i256};

use crate::cancellation::CANCELLABLE_QUERY;
use crate::support::{
    DropTable, SCRATCH_DATASET, assert_harvested_job_statistics, concatenated, connect, connect_at_location,
    connect_with_dataset, count_rows, decimal_array, execute_failure, int64_column, prepare_query, project, read_all,
    row_count, schema_without_job_metadata, scratch_fixture, scratch_table, set_option, typed,
};

/// Each GoogleSQL type arrives as its Arrow type and value, and as a dry run describes it.
#[test]
#[ignore = "requires Google Cloud ADC and access to the integration project"]
fn reads_every_type_as_its_dry_run_describes() {
    let micros = || TimestampMicrosecondArray::from(vec![1_123_456]);
    let interval = IntervalMonthDayNano::new(14, 3, 14_706_007_008_000);
    let scalars: [(&str, &str, ArrayRef); 14] = [
        ("42", "INT64", Arc::new(Int64Array::from(vec![42]))),
        ("1.25", "FLOAT64", Arc::new(Float64Array::from(vec![1.25]))),
        ("TRUE", "BOOL", Arc::new(BooleanArray::from(vec![true]))),
        ("'hello'", "STRING", Arc::new(StringArray::from(vec!["hello"]))),
        (
            r"b'\x01\xff'",
            "BYTES",
            Arc::new(BinaryArray::from_vec(vec![b"\x01\xff"])),
        ),
        ("DATE '1970-01-02'", "DATE", Arc::new(Date32Array::from(vec![1]))),
        (
            "TIME '00:00:01.123456'",
            "TIME",
            Arc::new(Time64MicrosecondArray::from(vec![1_123_456])),
        ),
        ("DATETIME '1970-01-01 00:00:01.123456'", "DATETIME", Arc::new(micros())),
        (
            "TIMESTAMP '1970-01-01 00:00:01.123456+00'",
            "TIMESTAMP",
            Arc::new(micros().with_timezone("UTC")),
        ),
        (
            "NUMERIC '123.456'",
            "NUMERIC",
            decimal_array(Decimal128Array::from(vec![123_456_000_000]), 38, 9),
        ),
        (
            "BIGNUMERIC '1.25'",
            "BIGNUMERIC",
            decimal_array(
                Decimal256Array::from(vec![i256::from_i128(125 * 10_i128.pow(36))]),
                76,
                38,
            ),
        ),
        (
            "INTERVAL '1-2 3 4:05:06.007008' YEAR TO SECOND",
            "INTERVAL",
            Arc::new(IntervalMonthDayNanoArray::from(vec![interval])),
        ),
        (
            "ST_GEOGPOINT(1, 2)",
            "GEOGRAPHY",
            Arc::new(StringArray::from(vec!["POINT(1 2)"])),
        ),
        (
            r#"JSON '{"a":1}'"#,
            "JSON",
            Arc::new(StringArray::from(vec![r#"{"a":1}"#])),
        ),
    ];
    let nested = [
        ("RANGE(DATE '1970-01-02', NULL)", "RANGE<DATE>"),
        ("[1, 2]", "ARRAY<INT64>"),
        (
            "STRUCT(DATE '1970-01-02' AS x, [42] AS ys)",
            "STRUCT<`x` DATE, `ys` ARRAY<INT64>>",
        ),
    ];
    let scalar_types = scalars.iter().map(|(sql, type_name, _)| (*sql, *type_name));
    let (columns, types): (Vec<_>, Vec<_>) = scalar_types.chain(nested).unzip();

    let mut connection = connect(project());
    let mut statement = prepare_query(&mut connection, &format!("SELECT {}", columns.join(", ")));
    statement.prepare().unwrap();
    assert!(statement.get_parameter_schema().unwrap().fields().is_empty());
    let described = statement.execute_schema().unwrap();
    let type_names = described
        .fields()
        .iter()
        .map(|field| field.metadata()[metadata::TYPE].as_str());
    assert_eq!(type_names.collect::<Vec<_>>(), types);

    let (schema, batches) = read_all(&mut statement);
    assert!(described.metadata().contains_key(metadata::TOTAL_BYTES_PROCESSED));
    assert_eq!(
        schema_without_job_metadata(&schema),
        schema_without_job_metadata(&described)
    );
    for (index, (sql, _, expected)) in scalars.iter().enumerate() {
        assert_eq!(batches[0].column(index), expected, "{sql}");
    }
    let day: ArrayRef = Arc::new(Date32Array::from(vec![1]));
    let (range, array, record) = (
        typed::<StructArray>(batches[0].column(14)),
        typed::<ListArray>(batches[0].column(15)),
        typed::<StructArray>(batches[0].column(16)),
    );
    assert!(range.column(0) == &day && range.column(1).is_null(0));
    assert_eq!(typed::<Int64Array>(&array.value(0)).values(), &[1, 2]);
    assert_eq!(record.column(0), &day);
    let ys = typed::<ListArray>(record.column(1)).value(0);
    assert_eq!(typed::<Int64Array>(&ys).values(), &[42]);

    // Each type name can be used in GoogleSQL, unlike BigQuery's REST spellings FLOAT and RECORD.
    let casts = types.iter().map(|type_name| format!("CAST(NULL AS {type_name})"));
    statement
        .set_sql_query(format!("SELECT {}", casts.collect::<Vec<_>>().join(", ")))
        .unwrap();
    set_option(&mut statement, BigQueryStatementOption::DryRun, true);
    let mut reader = statement.execute().unwrap();
    assert_eq!(reader.schema().fields().len(), types.len());
    assert!(reader.next().is_none());

    // A dry run drops nothing, and describes a statement without columns.
    let drop_table = format!(
        "DROP TABLE IF EXISTS `{}.{SCRATCH_DATASET}.adbc_dry_run_probe`",
        project()
    );
    statement.set_sql_query(drop_table).unwrap();
    assert!(statement.execute_schema().unwrap().fields().is_empty());
}

/// Batch priority and a destination table force `jobs.insert` and `jobs.getQueryResults`, whose
/// response lacks bytes billed, slot milliseconds and the statement type; the result reports them
/// all the same. Without a location, as in a dbt profile with only `priority: batch`, BigQuery infers
/// where the job runs, and the driver reads its rows from there.
#[test]
#[ignore = "requires Google Cloud ADC and write access to the integration project scratch dataset"]
fn a_query_run_as_a_job_reports_its_statistics() {
    let (table, _drop_table, mut connection) = scratch_fixture("query_job");
    // A real table, so the statistics are nonzero.
    let sql = "SELECT country_name FROM `bigquery-public-data.utility_us.country_code_iso` LIMIT 100";

    let mut batch = prepare_query(&mut connection, sql);
    set_option(&mut batch, BigQueryStatementOption::Priority, QueryPriority::Batch);
    set_option(&mut batch, BigQueryStatementOption::DisableQueryCache, true);
    // BigQuery may queue a batch query, and stops it at this timeout.
    set_option(&mut batch, BigQueryStatementOption::JobTimeout, 600_000_i64);
    let (schema, batches) = read_all(&mut batch);
    assert_eq!(row_count(&batches), 100);
    assert_eq!(schema.metadata()[metadata::STATEMENT_TYPE], "SELECT");
    assert_harvested_job_statistics(schema.metadata());

    let mut write = prepare_query(&mut connection, sql);
    set_option(&mut write, BigQueryStatementOption::DestinationTable, table.as_str());
    for (create, disposition, rows) in [
        (CreateDisposition::CreateIfNeeded, WriteDisposition::WriteTruncate, 100),
        (CreateDisposition::CreateNever, WriteDisposition::WriteAppend, 200),
    ] {
        set_option(&mut write, BigQueryStatementOption::CreateDisposition, create);
        set_option(&mut write, BigQueryStatementOption::WriteDisposition, disposition);
        let (schema, batches) = read_all(&mut write);
        assert!(batches.is_empty());
        assert_harvested_job_statistics(schema.metadata());
        assert_eq!(count_rows(&mut connection, &table), rows);
    }
}

/// A `project.catalog.namespace.table` destination names the BigLake dataset `catalog.namespace`,
/// the dataset BigQuery's SQL resolves the same path to. No such catalog exists, and
/// `CREATE_NEVER` keeps the job from creating anything.
#[test]
#[ignore = "requires Google Cloud ADC and access to the integration project"]
fn four_part_destination_resolves_like_sql() {
    let path = format!("{}.adbc_missing_catalog.adbc_missing_namespace.t", project());
    let dataset = format!("Dataset {}:adbc_missing_catalog.adbc_missing_namespace ", project());
    let mut connection = connect_at_location("US");
    let mut write = prepare_query(&mut connection, "SELECT 1 AS value");
    set_option(&mut write, BigQueryStatementOption::DestinationTable, path.as_str());
    set_option(
        &mut write,
        BigQueryStatementOption::CreateDisposition,
        CreateDisposition::CreateNever,
    );
    let read = prepare_query(&mut connection, &format!("SELECT * FROM `{path}`"));
    for mut statement in [write, read] {
        let (status, message) = execute_failure(&mut statement);
        assert_eq!(status, Status::NotFound, "{message}");
        assert!(message.contains(&dataset), "{message}");
    }
}

/// Query limits produce a refusal or timeout. The cache is off because a cached result bills
/// nothing and takes no time.
#[test]
#[ignore = "requires Google Cloud ADC and access to bigquery-public-data"]
fn query_limits_change_what_bigquery_does() {
    let mut connection = connect(project());
    let scan = "SELECT MAX(country_name) FROM `bigquery-public-data.utility_us.country_code_iso`";
    for (option, limit, sql, status, message) in [
        (
            BigQueryStatementOption::MaximumBytesBilled,
            1_i64,
            scan,
            Status::InvalidArguments,
            "bytes billed",
        ),
        (
            BigQueryStatementOption::JobTimeout,
            100,
            CANCELLABLE_QUERY,
            Status::Timeout,
            "bigquery.query.job_timeout (100 ms)",
        ),
    ] {
        let mut statement = prepare_query(&mut connection, sql);
        set_option(&mut statement, option, limit);
        set_option(&mut statement, BigQueryStatementOption::DisableQueryCache, true);
        let failure = execute_failure(&mut statement);
        assert!(failure.0 == status && failure.1.contains(message), "{failure:?}");
    }
}

/// dbt 2.0 derives its response code, row count, and cost telemetry from the job statistics on
/// the result schema. Results without rows report `StatementType` too: without it, dbt 2.0's
/// `code_and_rows` returns early and never reads `NumDMLAffectedRows`.
#[test]
#[ignore = "requires Google Cloud ADC and write access to the integration project scratch dataset"]
fn result_schemas_report_the_job_statistics() {
    let table = scratch_table("job_stats");
    let view = format!("{table}_view");
    let _drop_table = DropTable::table(&table);
    let _drop_view = DropTable::new("VIEW", &view);
    let mut connection = connect_with_dataset();
    for (sql, statement_type, affected_rows) in [
        (
            format!("CREATE TABLE `{table}` AS SELECT * FROM UNNEST([1, 2, 3]) AS value"),
            "CREATE_TABLE_AS_SELECT",
            None,
        ),
        (format!("SELECT value FROM `{table}`"), "SELECT", None),
        (
            format!("UPDATE `{table}` SET value = value + 1 WHERE TRUE"),
            "UPDATE",
            Some("3"),
        ),
        (
            format!(
                "MERGE `{table}` AS target USING (SELECT 9 AS value) AS source \
                 ON target.value = source.value \
                 WHEN NOT MATCHED THEN INSERT (value) VALUES (source.value)"
            ),
            "MERGE",
            Some("1"),
        ),
        (format!("DELETE FROM `{table}` WHERE value < 9"), "DELETE", Some("3")),
        // BigQuery reports a schema for a CREATE VIEW, so "no rows" is not "no columns".
        (
            format!("CREATE VIEW `{view}` AS SELECT value FROM `{table}`"),
            "CREATE_VIEW",
            None,
        ),
        (format!("DROP VIEW `{view}`"), "DROP_VIEW", None),
        // A script returns the rows of its last statement.
        (
            format!("DECLARE total INT64; SET total = (SELECT SUM(value) FROM `{table}`); SELECT total"),
            "SCRIPT",
            None,
        ),
    ] {
        let (schema, batches) = read_all(&mut prepare_query(&mut connection, &sql));
        let statistics = schema.metadata();
        assert!(!statistics[metadata::QUERY_ID].is_empty());
        assert_eq!(statistics[metadata::STATEMENT_TYPE], statement_type, "{sql}");
        let affected = statistics.get(metadata::NUM_DML_AFFECTED_ROWS).map(String::as_str);
        assert_eq!(affected, affected_rows, "{sql}");
        match statement_type {
            "SELECT" => assert_harvested_job_statistics(statistics),
            "SCRIPT" => assert_eq!(int64_column(&batches), [9]),
            _ => assert_eq!(row_count(&batches), 0, "{sql}"),
        }
    }
}

/// Narrow rows over REST arrive in a first page of 10,000 and further pages of 100,000, and follow
/// their page tokens without losing, repeating or reordering a row. A batch never spans pages, so
/// each page boundary shows as a short batch.
#[test]
#[ignore = "requires Google Cloud ADC and access to the integration project"]
fn reads_a_rest_result_across_row_capped_pages() {
    let mut connection = connect(project());
    let mut statement = prepare_query(
        &mut connection,
        "SELECT n FROM UNNEST(GENERATE_ARRAY(1, 250000)) AS n ORDER BY n",
    );
    set_option(
        &mut statement,
        BigQueryStatementOption::UseStorageApiDisabledClient,
        true,
    );
    let (_, batches) = read_all(&mut statement);
    assert!(int64_column(&batches).into_iter().eq(1..=250_000));
    let ends = (1..=batches.len()).map(|count| row_count(&batches[..count]));
    let page_ends = ends.filter(|end| [10_000, 110_000, 210_000].contains(end));
    assert_eq!(page_ends.count(), 3, "no batch ends at a page boundary");
}

/// BigQuery's 20 MiB row limit counts a string's own bytes, but its JSON spells a control
/// character, `<` or `>` as six (`\u0001`), so one row of 20 MB arrives as a 120 MB response.
/// Storage Read is disabled, so REST reads that whole response.
#[test]
#[ignore = "requires Google Cloud ADC and access to the integration project"]
fn reads_a_row_of_escaped_json() {
    let mut connection = connect(project());
    let mut statement = prepare_query(
        &mut connection,
        "SELECT ARRAY(SELECT REPEAT(CODE_POINTS_TO_STRING([1]), 1000000) \
         FROM UNNEST(GENERATE_ARRAY(1, 20))) AS escaped",
    );
    set_option(
        &mut statement,
        BigQueryStatementOption::UseStorageApiDisabledClient,
        true,
    );
    let (schema, batches) = read_all(&mut statement);
    let columns = concatenated(&schema, &batches);
    let row = typed::<ListArray>(&columns[0]).value(0);
    let expected = "\u{1}".repeat(1_000_000);
    assert_eq!(row.len(), 20);
    assert!(typed::<StringArray>(&row).iter().all(|value| value == Some(&expected)));
}
