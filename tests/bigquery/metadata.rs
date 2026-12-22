//! Table schemas, relation metadata, `get_objects` and `get_statistics`.

use adbc_core::error::{Error, Status};
use adbc_core::options::{ObjectDepth, Statistics};
use adbc_core::{Connection, schemas};
use adbc_driver_bigquery::options::BigQueryConnectionOption;
use arrow_array::{Array, Float64Array, Int16Array, RecordBatch, RecordBatchReader, UnionArray};
use arrow_schema::DataType;

use crate::support::{
    COUNTRY_CODE_ROWS, DropTable, SCRATCH_DATASET, all_struct_values, connect, connect_at_location,
    connect_with_dataset, execute_sql, only_batch, prepare_query, project, read_all, scratch_bucket, scratch_table,
    set_option, strings, typed,
};

/// Keep the offline snapshot identical to both public tables, including NULLs and field order.
#[test]
#[ignore = "requires Google Cloud ADC and access to bigquery-public-data"]
fn public_country_code_fixtures_match_both_regions() {
    let fixture: serde_json::Value = serde_json::from_str(include_str!("../fixtures/country_code_iso.json")).unwrap();
    let fields = fixture["schema"]["fields"].as_array().unwrap();
    let rows = fixture["rows"].as_array().unwrap();
    assert_eq!(rows.len(), usize::try_from(COUNTRY_CODE_ROWS).unwrap());
    for (location, dataset) in [("US", "utility_us"), ("EU", "utility_eu")] {
        let sql = format!("SELECT * FROM `bigquery-public-data.{dataset}.country_code_iso` ORDER BY country_name");
        let (schema, batches) = read_all(&mut prepare_query(&mut connect_at_location(project(), location), &sql));
        assert_eq!(schema.fields().len(), fields.len());
        for (index, field) in fields.iter().enumerate() {
            assert_eq!(schema.field(index).name(), field["name"].as_str().unwrap());
            assert_eq!(schema.field(index).data_type(), &DataType::Utf8);
            let stored = batches.iter().flat_map(|batch| strings(batch.column(index)));
            assert!(
                stored.eq(rows.iter().map(|row| row[index].as_str())),
                "{dataset}: {field}"
            );
        }
    }
}

/// `get_table_schema` metadata for each relation kind, in the Go driver's spelling: a table's
/// partitioning and clustering, view and materialized view SQL, and an external table's source.
/// Only a live `tables.get` verifies these definitions survive the BASIC metadata view.
#[test]
#[ignore = "requires Google Cloud ADC and write access to the integration project scratch dataset"]
fn table_metadata_describes_each_relation_kind() {
    let table = scratch_table("definition_metadata");
    let [view, materialized_view, external] = ["view", "mv", "external"].map(|kind| format!("{table}_{kind}"));
    let _drop_table = DropTable::table(&table);
    let _drop_view = DropTable::new("VIEW", &view);
    let _drop_materialized_view = DropTable::new("MATERIALIZED VIEW", &materialized_view);
    let _drop_external = DropTable::new("EXTERNAL TABLE", &external);
    let mut connection = connect_with_dataset();

    let missing = connection.get_table_schema(None, None, &table).unwrap_err();
    assert_eq!(missing.status, Status::NotFound);
    // dbt 2.0 matches this exact substring to classify missing relations.
    assert!(missing.message.contains("404 Not Found:"), "{missing}");

    // A materialized view's base table must be dataset-qualified even with a default dataset.
    let materialized_query =
        format!("SELECT event_date, COUNT(*) AS rows_seen FROM `{SCRATCH_DATASET}.{table}` GROUP BY event_date");
    // The external table is never read, so its source objects need not exist.
    let uri = format!("gs://{}/{external}/*.csv", scratch_bucket());
    for (name, ddl, expected) in [
        (
            &table,
            format!(
                "CREATE TABLE `{table}` (event_date DATE NOT NULL, id INT64) \
                 PARTITION BY event_date CLUSTER BY id \
                 OPTIONS(partition_expiration_days=7, require_partition_filter=true, \
                 description='definition metadata', labels=[('env', 'test')])"
            ),
            vec![
                ("Type", Some("TABLE")),
                ("Description", Some("definition metadata")),
                ("Labels", Some(r#"{"env":"test"}"#)),
                ("TimePartitioning.Type", Some("DAY")),
                ("TimePartitioning.Field", Some("event_date")),
                ("TimePartitioning.Expiration", Some("168h0m0s")),
                ("RequirePartitionFilter", Some("true")),
                ("Clustering.Fields", Some(r#"["id"]"#)),
                ("ViewQuery", None),
            ],
        ),
        (
            &view,
            format!("CREATE VIEW `{view}` AS SELECT 1 AS x"),
            vec![
                ("Type", Some("VIEW")),
                ("ViewQuery", Some("SELECT 1 AS x")),
                ("UseLegacySQL", Some("false")),
                ("Clustering.Fields", None),
            ],
        ),
        (
            &materialized_view,
            format!(
                "CREATE MATERIALIZED VIEW `{materialized_view}` \
                 OPTIONS(enable_refresh=true, refresh_interval_minutes=30) AS {materialized_query}"
            ),
            vec![
                ("Type", Some("MATERIALIZED_VIEW")),
                ("MaterializedView.Query", Some(&materialized_query)),
                ("MaterializedView.EnableRefresh", Some("true")),
                ("MaterializedView.RefreshInterval", Some("30m0s")),
            ],
        ),
        (
            &external,
            format!(
                "CREATE EXTERNAL TABLE `{external}` (id INT64) \
                 OPTIONS(format='CSV', uris=['{uri}'], compression='GZIP', ignore_unknown_values=true, \
                 max_bad_records=5)"
            ),
            vec![
                ("Type", Some("EXTERNAL")),
                ("ExternalDataConfig.SourceFormat", Some("CSV")),
                ("ExternalDataConfig.SourceURIs", Some(&format!(r#"["{uri}"]"#))),
                ("ExternalDataConfig.Compression", Some("GZIP")),
                ("ExternalDataConfig.IgnoreUnknownValues", Some("true")),
                ("ExternalDataConfig.MaxBadRecords", Some("5")),
            ],
        ),
    ] {
        execute_sql(&mut connection, &ddl);
        let schema = connection.get_table_schema(None, None, name).unwrap();
        for (key, value) in expected {
            assert_eq!(schema.metadata().get(key).map(String::as_str), value, "{name}: {key}");
        }
        assert_eq!(schema.field(0).is_nullable(), *name != table, "{name}");
    }

    // A listing spells the type as INFORMATION_SCHEMA does, and a filter may use the REST spelling.
    let types = Some(vec!["MATERIALIZED_VIEW"]);
    let listed = connection.get_objects(
        ObjectDepth::Tables,
        None,
        Some(SCRATCH_DATASET),
        Some(&materialized_view),
        types,
        None,
    );
    let tables = all_struct_values(all_struct_values(only_batch(listed.unwrap()).column(1)).column(1));
    assert_eq!(strings(tables.column(1)), [Some("MATERIALIZED VIEW")]);
    // Null, since an empty list would claim there are no columns.
    assert!(tables.column(2).is_null(0));
}

/// The names of the catalogs, schemas and tables in a `get_objects` or `get_statistics` result. The
/// latter repeats a table for each of its statistics.
#[track_caller]
fn names(result: Result<impl RecordBatchReader, Error>) -> [Vec<String>; 3] {
    let batch = only_batch(result.unwrap());
    let schemas = all_struct_values(batch.column(1));
    let tables = all_struct_values(schemas.column(1));
    [batch.column(0), schemas.column(0), tables.column(0)].map(|names| {
        let mut names: Vec<_> = strings(names).into_iter().flatten().map(str::to_owned).collect();
        names.dedup();
        names
    })
}

#[test]
#[ignore = "requires Google Cloud ADC and access to bigquery-public-data"]
fn lists_filtered_public_objects() {
    let filtered = connect("bigquery-public-data").get_objects(
        ObjectDepth::All,
        Some("bigquery-public-%"),
        Some("utility_us"),
        Some("country%"),
        Some(vec!["TABLE"]),
        Some("country_name"),
    );
    let batch = only_batch(filtered.unwrap());
    let schemas = all_struct_values(batch.column(1));
    let tables = all_struct_values(schemas.column(1));
    let columns = all_struct_values(tables.column(2));
    assert_eq!(strings(batch.column(0)), [Some("bigquery-public-data")]);
    assert_eq!(strings(schemas.column(0)), [Some("utility_us")]);
    // Other public tables may match `country%` too.
    let names = strings(tables.column(0));
    assert!(names.contains(&Some("country_code_iso")), "{names:?}");
    assert!(
        names.iter().flatten().all(|name| name.starts_with("country")),
        "{names:?}"
    );
    let columns = strings(columns.column(0));
    assert!(
        !columns.is_empty() && columns.iter().all(|name| *name == Some("country_name")),
        "{columns:?}"
    );
}

/// `tables.get` answers a name that cannot be a table ID with 400 rather than 404, and resolves a
/// snapshot decorator to the table; `tables.list` answers a name that cannot be a dataset ID with
/// 400. An exact filter naming any of them still matches nothing.
#[test]
#[ignore = "requires Google Cloud ADC and write access to the integration project scratch dataset"]
fn exact_filter_that_is_no_id_matches_nothing() {
    // A wildcard-free table name keeps GetStatistics on its exact-lookup path too.
    let table = scratch_table("exactfilter").replace('_', "");
    let _cleanup = DropTable::table(&table);
    let mut connection = connect_with_dataset();
    execute_sql(&mut connection, &format!("CREATE TABLE `{table}` AS SELECT 1 AS id"));
    let found = |schema: &str, name: Option<&str>| {
        [
            names(connection.get_objects(ObjectDepth::Tables, None, Some(schema), name, None, None)),
            names(connection.get_statistics(None, Some(schema), name, true)),
        ]
        .map(|[_, schemas, tables]| (schemas, tables))
    };
    for name in ["a*b", &format!("{table}@0"), &format!("{table}@-3600000")] {
        for (schemas, tables) in found(SCRATCH_DATASET, Some(name)) {
            assert_eq!(schemas, [SCRATCH_DATASET], "{name}");
            assert!(tables.is_empty(), "{name}");
        }
    }
    for (schemas, _) in found("a b", None) {
        assert!(schemas.is_empty());
    }
}

/// A foreign catalog is enumerated without a probe when its walk finds something, and probed when
/// it finds nothing. BigQuery answers a missing project with 404 and a malformed project ID with
/// 400 on every lookup, so neither may leave a catalog row, while a missing dataset in an existing
/// project leaves one with no schemas.
#[test]
#[ignore = "requires Google Cloud ADC and access to bigquery-public-data"]
fn lists_foreign_catalogs_only_if_they_exist() {
    const PUBLIC: &str = "bigquery-public-data";
    let connection = connect(project());
    for (catalog, schema, table, expected) in [
        (PUBLIC, Some("utility_us"), Some("country_code_iso"), [1, 1, 1]),
        (PUBLIC, Some("no_such_dataset_adbc"), None, [1, 0, 0]),
        ("adbc-no-such-project-7f3k2", None, None, [0, 0, 0]),
        (
            "adbc-no-such-project-7f3k2",
            Some("utility_us"),
            Some("country_code_iso"),
            [0, 0, 0],
        ),
        ("Nope", None, None, [0, 0, 0]),
        ("Nope", Some("utility_us"), Some("country_code_iso"), [0, 0, 0]),
    ] {
        let objects = connection.get_objects(ObjectDepth::Tables, Some(catalog), schema, table, None, None);
        let statistics = connection.get_statistics(Some(catalog), schema, table, true);
        for found in [names(objects), names(statistics)] {
            assert_eq!(
                found.each_ref().map(Vec::len),
                expected,
                "{catalog} {schema:?}: {found:?}"
            );
        }
        let catalogs = connection.get_objects(ObjectDepth::Catalogs, Some(catalog), None, None, None, None);
        assert_eq!(names(catalogs)[0].len(), expected[0], "{catalog}");
    }
}

/// The row count in the `get_statistics` batch of one table.
#[track_caller]
fn row_count_statistic(batch: &RecordBatch) -> f64 {
    let statistics = all_struct_values(all_struct_values(batch.column(1)).column(1));
    let keys = typed::<Int16Array>(statistics.column(2)).values();
    let row = keys
        .iter()
        .position(|key| *key == i16::from(Statistics::RowCount))
        .unwrap();
    // The union layout is tested offline in `src/connection/statistics.rs`.
    let values = typed::<UnionArray>(statistics.column(3));
    assert_eq!(values.type_id(row), 2);
    typed::<Float64Array>(values.child(2)).value(values.value_offset(row))
}

/// In a hidden dataset, whose name starts with an underscore, filters still find the objects. In
/// one created with `is_case_insensitive`, BigQuery resolves names without regard to case, so an
/// exact filter in another case finds them too, and reports the names BigQuery resolved it to.
#[test]
#[ignore = "requires Google Cloud ADC and permission to create a disposable dataset"]
fn finds_objects_in_a_hidden_case_insensitive_dataset() {
    let dataset = format!("_{}", scratch_table("case_insensitive"));
    let events = format!("{dataset}.events");
    let _drop_dataset = DropTable::new("SCHEMA", &dataset);
    let _drop_events = DropTable::table(&events);
    let mut connection = connect_at_location(project(), "US");
    execute_sql(
        &mut connection,
        &format!(
            "CREATE SCHEMA `{dataset}` \
             OPTIONS(location='US', default_table_expiration_days=1, is_case_insensitive=TRUE)"
        ),
    );
    execute_sql(&mut connection, &format!("CREATE TABLE `{events}` AS SELECT 42 AS id"));

    let expected = [project(), &dataset, "events"].map(|name| vec![name.to_owned()]);
    let listed = connection.get_objects(ObjectDepth::Tables, Some(project()), Some(&dataset), None, None, None);
    assert_eq!(names(listed), expected);
    for approximate in [false, true] {
        let reader = connection
            .get_statistics(Some(project()), Some(&dataset), Some("ev%"), approximate)
            .unwrap();
        assert_eq!(reader.schema(), schemas::GET_STATISTICS_SCHEMA.clone());
        assert_eq!(
            row_count_statistic(&only_batch(reader)),
            1.0,
            "approximate: {approximate}"
        );
    }

    // Literal filters, since a pattern would match the name's `_` as a wildcard.
    set_option(
        &mut connection,
        BigQueryConnectionOption::GetObjectsDisableWildcards,
        true,
    );
    let filter = dataset.to_uppercase();
    for (depth, table) in [(ObjectDepth::Tables, None), (ObjectDepth::All, Some("EVENTS"))] {
        let found = connection.get_objects(depth, Some(project()), Some(&filter), table, None, None);
        assert_eq!(names(found), expected, "{table:?}");
    }
    let schema = connection
        .get_table_schema(Some(project()), Some(&filter), "EVENTS")
        .unwrap();
    assert_eq!(schema.field(0).name(), "id");
}
