//! The dbt 2.0 option-only operations: CSV seeds, table copies, table descriptions, dataset
//! lookups and grants, and python-model uploads.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use adbc_core::error::{Error, Status};
use adbc_core::options::OptionValue;
use adbc_core::{Connection, Statement};
use adbc_driver_bigquery::metadata;
use adbc_driver_bigquery::options::{BigQueryDatabaseOption, BigQueryStatementOption, WriteDisposition};
use adbc_driver_bigquery::{BigQueryConnection, BigQueryStatement};
use arrow_schema::{DataType, Field, Schema};
use serde_json::{Value, json};

use crate::support::{
    DropTable, SCRATCH_DATASET, TempFile, connect_with, connect_with_dataset, connect_with_dataset_at, count_rows,
    db_option, execute_sql, google_api, project, query_string, report_failed_cleanup, scratch_bucket, scratch_table,
    scratch_tables, set_option, strings,
};

/// A statement configured by `options`, and then by the empty query that dbt finishes with.
fn operation<V: Into<OptionValue>>(
    connection: &mut BigQueryConnection,
    options: impl IntoIterator<Item = (BigQueryStatementOption, V)>,
) -> BigQueryStatement {
    let mut statement = connection.new_statement().unwrap();
    for (option, value) in options {
        set_option(&mut statement, option, value);
    }
    statement.set_sql_query("").unwrap();
    statement
}

/// Runs a CSV seed or table copy, whose job ID has `prefix`, and returns its row count.
fn run_job(statement: &mut BigQueryStatement, prefix: &str) -> Result<i64, Error> {
    let result = statement.execute_partitions()?;
    let job_id = &result.schema.metadata()[metadata::QUERY_ID];
    assert!(job_id.starts_with(prefix), "{job_id}");
    Ok(result.rows_affected)
}

/// The driver sends a seed's bytes unparsed under a schema of the declared `column_types`, and
/// BigQuery's CSV reader decides the rest. The connection has no location, as a dbt profile may
/// omit it, so the jobs run where the driver finds the dataset.
#[test]
#[ignore = "requires Google Cloud ADC and write access to the integration project scratch dataset"]
fn loads_csv_seeds() {
    let table = scratch_table("csv_seed");
    let _drop_table = DropTable::table(&table);
    let mut connection = connect_with_dataset();
    let fields: Vec<_> = [
        ("id", "INT64"),
        ("label", "TEXT"),
        ("civil", "DATETIME"),
        ("payload", "BYTES"),
        ("amount", "numeric(12,2)"),
        ("plain", "numeric"),
        ("widest", "bignumeric(76,38)"),
        ("short", "string(10)"),
    ]
    .into_iter()
    .map(|(name, declared)| {
        Field::new(name, DataType::Utf8, true)
            .with_metadata(HashMap::from([(metadata::TYPE.to_owned(), declared.to_owned())]))
    })
    .collect();
    let mut schema = Vec::new();
    arrow_ipc::writer::StreamWriter::try_new(&mut schema, &Schema::new(fields))
        .unwrap()
        .finish()
        .unwrap();
    let mut load = |disposition: WriteDisposition, contents: &[u8]| {
        let csv = TempFile::new(&format!("{}.csv", scratch_table("seed")), contents);
        let options = [
            (BigQueryStatementOption::DestinationTable, table.as_str().into()),
            (BigQueryStatementOption::CsvSchema, OptionValue::Bytes(schema.clone())),
            (BigQueryStatementOption::CsvFilepath, csv.0.to_str().unwrap().into()),
            (BigQueryStatementOption::WriteDisposition, disposition.into()),
        ];
        run_job(&mut operation(&mut connection, options), "adbc_csv_")
    };
    let mut reader = connect_with_dataset();

    // A seed without rows still creates the table. Columns match by position, so header names do
    // not matter. BigQuery rounds parameterized decimals, decodes BYTES as Base64, and keeps a
    // literal NULL as STRING data when no null marker is set.
    let rows = b"ignored,,,,,,,\n\
        7,NULL,2026-01-02 03:04:05,SGk=,1.239,1.5,1.5,short\n\
        8,\"\",2026-01-03 04:05:06,AAE=,-1.235,1.5,1.5,short\n";
    for (contents, loaded) in [(&b""[..], 0), (b"id,label\r\n", 0), (rows, 2)] {
        assert_eq!(load(WriteDisposition::WriteEmpty, contents).unwrap(), loaded);
        assert_eq!(count_rows(&mut reader, &table), loaded);
    }
    let stored = format!("SELECT STRING_AGG(FORMAT('%T', t), '\\n' ORDER BY id) FROM `{table}` AS t");
    assert_eq!(
        query_string(&mut reader, &stored),
        r#"(7, "NULL", DATETIME "2026-01-02 03:04:05", b"Hi", NUMERIC "1.24", NUMERIC "1.5", BIGNUMERIC "1.5", "short")
(8, "", DATETIME "2026-01-03 04:05:06", b"\x00\x01", NUMERIC "-1.24", NUMERIC "1.5", BIGNUMERIC "1.5", "short")"#
    );
    let columns = format!(
        "SELECT STRING_AGG(data_type, ', ' ORDER BY ordinal_position) \
         FROM `{SCRATCH_DATASET}.INFORMATION_SCHEMA.COLUMNS` WHERE table_name = '{table}'"
    );
    assert_eq!(
        query_string(&mut reader, &columns),
        "INT64, STRING, DATETIME, BYTES, NUMERIC(12, 2), NUMERIC, BIGNUMERIC(76, 38), STRING(10)"
    );

    // BigQuery refuses the upload with a 409 before creating a job, so no job may still run.
    let Error { status, message, .. } = load(WriteDisposition::WriteEmpty, rows).unwrap_err();
    assert_eq!(status, Status::AlreadyExists, "{message}");
    assert!(message.contains("duplicate: Already Exists: Table"), "{message}");
    assert!(!message.contains("may still run"), "{message}");

    // A byte order mark stays in the skipped header, and quoted fields hold newlines and quotes.
    let quoted = b"\xef\xbb\xbfid,label\r\n\
        1,\"first\nline, with \"\"quotes\"\"\",,,,,,\r\n\
        2,\"second\r\nline\",,,,,,\r\n";
    assert_eq!(load(WriteDisposition::WriteTruncate, quoted).unwrap(), 2);
    let labels = format!("SELECT STRING_AGG(CONCAT(id, ' ', label), '; ' ORDER BY id) FROM `{table}`");
    assert_eq!(
        query_string(&mut reader, &labels),
        "1 first\nline, with \"quotes\"; 2 second\nline"
    );
}

/// dbt's `copy_partitions` path: partition-decorated copies, which no SQL statement can address,
/// and the whole-table copies of its `copy` materialization.
#[test]
#[ignore = "requires Google Cloud ADC and write access to the integration project scratch dataset"]
fn copies_partitions_and_tables_without_running_a_query() {
    let ([source, target, created], _drop_tables) = scratch_tables(["copy_source", "copy_target", "copy_created"]);
    let mut connection = connect_with_dataset_at("US");
    for (table, day) in [(&source, "2024-01-02"), (&target, "2024-01-01")] {
        execute_sql(
            &mut connection,
            &format!(
                "CREATE TABLE `{table}` (day DATE, id INT64) PARTITION BY day CLUSTER BY id AS \
                 SELECT * FROM UNNEST([STRUCT(DATE '2024-01-01', 1), (DATE '2024-01-01', 2), (DATE '{day}', 3)])"
            ),
        );
    }
    let mut copy = |source: &str, destination: &str, disposition: WriteDisposition| {
        let options = [
            (BigQueryStatementOption::CopyTableSource, source.into()),
            (BigQueryStatementOption::CopyTableDestination, destination.into()),
            (
                BigQueryStatementOption::CopyTableWriteDisposition,
                OptionValue::from(disposition),
            ),
        ];
        run_job(&mut operation(&mut connection, options), "adbc_copy_")
    };

    // The source's two rows in the partition replace the target's three, and then join them.
    let mut reader = connect_with_dataset_at("US");
    for (disposition, expected) in [(WriteDisposition::WriteTruncate, 2), (WriteDisposition::WriteAppend, 4)] {
        let copied = copy(
            &format!("{source}$20240101"),
            &format!("{target}$20240101"),
            disposition,
        );
        assert_eq!(copied.unwrap(), 2);
        assert_eq!(count_rows(&mut reader, &target), expected);
    }

    // A whole-table copy creates the destination and keeps the physical layout a CTAS would drop.
    assert_eq!(copy(&source, &created, WriteDisposition::WriteTruncate).unwrap(), 3);
    let layout = format!(
        "SELECT STRING_AGG(column_name ORDER BY column_name) \
         FROM `{SCRATCH_DATASET}.INFORMATION_SCHEMA.COLUMNS` \
         WHERE table_name = '{created}' \
           AND (is_partitioning_column = 'YES' OR clustering_ordinal_position IS NOT NULL)"
    );
    assert_eq!(query_string(&mut reader, &layout), "day,id");

    // Several sources, as a `copy` model with a list of them names them, are one copy.
    let both = format!("{source},{target}");
    assert_eq!(copy(&both, &created, WriteDisposition::WriteTruncate).unwrap(), 7);
    assert_eq!(count_rows(&mut reader, &created), 7);

    let error = copy(&source, &created, WriteDisposition::WriteEmpty).unwrap_err();
    assert_eq!(error.status, Status::AlreadyExists);
    let missing = scratch_table("copy_missing");
    let error = copy(&missing, &created, WriteDisposition::WriteTruncate).unwrap_err();
    assert_eq!(error.status, Status::NotFound);
    assert!(error.message.contains(&missing), "{}", error.message);
}

/// dbt 2.0 sets a materialized view's description right after creating it. The view's
/// automatic initial refresh changes its ETag a second or two after creation, while ETag reads
/// briefly still return the old one, so an update guarded by `If-Match` failed in that window.
#[test]
#[ignore = "requires Google Cloud ADC and write access to the integration project scratch dataset"]
fn describes_a_materialized_view_while_it_refreshes() {
    const DESCRIPTION: &str = "Documented while the initial refresh runs.";
    let base = scratch_table("mv_description_base");
    let view = format!("{base}_mv");
    let _drop_base = DropTable::table(&base);
    let _drop_view = DropTable::new("MATERIALIZED VIEW", &view);
    let mut connection = connect_with_dataset_at("US");
    execute_sql(&mut connection, &format!("CREATE TABLE `{base}` AS SELECT 1 AS id"));
    // A materialized view's base table must be dataset-qualified even with a default dataset.
    execute_sql(
        &mut connection,
        &format!(
            "CREATE MATERIALIZED VIEW `{view}` AS \
             SELECT id, COUNT(*) AS rows_seen FROM `{SCRATCH_DATASET}.{base}` GROUP BY id"
        ),
    );
    let created = Instant::now();
    std::thread::sleep(Duration::from_millis(1_500));
    let options = [
        (BigQueryStatementOption::DestinationTable, view.as_str()),
        (BigQueryStatementOption::UpdateDescription, DESCRIPTION),
    ];
    assert_eq!(operation(&mut connection, options).execute_update().unwrap(), Some(0));

    // Read back after the refresh has landed, so it cannot have replaced the description.
    std::thread::sleep(Duration::from_secs(6).saturating_sub(created.elapsed()));
    let schema = connection.get_table_schema(None, None, &view).unwrap();
    assert_eq!(schema.metadata()["Description"], DESCRIPTION);
}

/// The dataset's location, if the dataset exists.
fn dataset_location(
    connection: &mut BigQueryConnection,
    project: &str,
    dataset: &str,
) -> Result<Option<String>, Error> {
    let request = json!({"project": project, "dataset": dataset}).to_string();
    let batches = operation(connection, [(BigQueryStatementOption::GetDatasetLocation, request)]).execute()?;
    let mut locations = batches.flat_map(|batch| {
        let batch = batch.unwrap();
        strings(batch.column(0))
            .into_iter()
            .map(|location| location.unwrap().to_owned())
            .collect::<Vec<_>>()
    });
    Ok(locations.next())
}

/// The location lookup against real `datasets.get` responses. Telling a missing dataset from a
/// missing project depends on the wording of two BigQuery 404s, which only a live run can pin.
#[test]
#[ignore = "requires Google Cloud ADC and read access to the integration project"]
fn looks_up_dataset_locations_without_running_a_job() {
    crate::backend::require_real_bigquery();
    let mut connection = connect_with_dataset();
    for (project, dataset, location) in [
        ("bigquery-public-data", "utility_us", Some("US")),
        ("bigquery-public-data", "utility_eu", Some("EU")),
        (project(), "adbc_no_such_dataset", None),
        // A name BigQuery could never hold draws the same 404 as an absent dataset.
        (project(), "adbc-not-a-dataset-name", None),
    ] {
        let found = dataset_location(&mut connection, project, dataset).unwrap();
        assert_eq!(found.as_deref(), location, "{dataset}");
    }
    let Error { status, message, .. } =
        dataset_location(&mut connection, "adbc-no-such-project-9182", "any").unwrap_err();
    assert_eq!(status, Status::NotFound);
    assert!(
        message.contains("Project adbc-no-such-project-9182 is not found"),
        "{message}"
    );
}

/// Repeated grants must compare the view's canonical project identity, even when dbt supplies a
/// project number. A disposable source dataset keeps its access-list changes out of shared state.
#[test]
#[ignore = "requires ADC and permission to create a disposable dataset and a scratch view"]
fn numeric_authorized_view_grants_are_idempotent() {
    crate::backend::require_real_bigquery();
    let number = integration_project_number();
    let [source, view] = ["numeric_view_source", "numeric_authorized_view"].map(scratch_table);
    let _drop_source = DropTable::new("SCHEMA", &source);
    let _drop_view = DropTable::new("VIEW", &view);
    let mut connection = connect_with_dataset();
    let location = dataset_location(&mut connection, project(), SCRATCH_DATASET)
        .unwrap()
        .unwrap();
    execute_sql(
        &mut connection,
        &format!("CREATE SCHEMA `{source}` OPTIONS(location='{location}')"),
    );
    execute_sql(&mut connection, &format!("CREATE VIEW `{view}` AS SELECT 42 AS answer"));

    let mut first_etag = None;
    for spelling in [&number, project(), &number] {
        let grants = json!({
            format!("{spelling}.{SCRATCH_DATASET}.{view}"): [{"project": spelling, "dataset": source}],
        });
        let mut grant = operation(
            &mut connection,
            [(BigQueryStatementOption::AuthorizeViewToDatasets, grants.to_string())],
        );
        assert_eq!(grant.execute_update().unwrap(), Some(0));

        let dataset = get_bigquery(&format!("projects/{}/datasets/{source}?fields=access,etag", project()));
        let granted: Vec<_> = dataset["access"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|entry| entry.get("view"))
            .collect();
        let expected = json!({"projectId": project(), "datasetId": SCRATCH_DATASET, "tableId": view});
        assert_eq!(granted, [&expected], "a repeated grant must leave one authorization");
        let first = first_etag.get_or_insert_with(|| dataset["etag"].clone());
        assert_eq!(
            &dataset["etag"], first,
            "an existing grant must issue no dataset update"
        );
    }
}

fn get_bigquery(path: &str) -> Value {
    let (status, body) = google_api(
        "GET",
        &format!("https://bigquery.googleapis.com/bigquery/v2/{path}"),
        None,
    )
    .unwrap();
    assert_eq!(status, 200, "{path}");
    serde_json::from_slice(&body).unwrap()
}

/// `projects.list` returns project numbers without requiring access to Resource Manager or the
/// gcloud CLI's separate credentials.
fn integration_project_number() -> String {
    let mut page_token = String::new();
    loop {
        let page = get_bigquery(&format!("projects?pageToken={page_token}"));
        let mut projects = page["projects"].as_array().into_iter().flatten();
        if let Some(found) = projects.find(|entry| entry["projectReference"]["projectId"] == project()) {
            return found["numericId"].as_str().unwrap().to_owned();
        }
        let next = page["nextPageToken"].as_str();
        page_token = next
            .expect("the integration project is absent from projects.list")
            .to_owned();
    }
}

/// The Cloud Storage JSON API path of a scratch object, whose slashes must not split it.
fn object_url(object: &str) -> String {
    let bucket = scratch_bucket();
    format!(
        "https://storage.googleapis.com/storage/v1/b/{bucket}/o/{}",
        object.replace('/', "%2F")
    )
}

/// Deletes a scratch object when the test that wrote it ends, assertion failure included.
struct DeleteObject(String);

impl Drop for DeleteObject {
    fn drop(&mut self) {
        let failure = match google_api("DELETE", &object_url(&self.0), None) {
            Ok((200..300 | 404, _)) => return,
            Ok((status, _)) => format!("HTTP {status}"),
            Err(error) => error.to_string(),
        };
        report_failed_cleanup(&format!("delete gs://{}/{}", scratch_bucket(), self.0), &failure);
    }
}

/// dbt 2.0's Python-model upload stores the source bytes under a nested object key, and a bucket
/// the caller cannot write to keeps the status Cloud Storage reported.
#[test]
#[ignore = "requires Google Cloud ADC and write access to the integration project scratch bucket"]
fn writes_a_dbt_python_model_source_to_cloud_storage() {
    crate::backend::require_real_bigquery();
    // Non-ASCII text and both line endings have to survive the multipart upload byte for byte.
    const CONTENT: &str =
        "# naïve café ✅ 汉字 \u{1f40d}\r\ndef model(dbt, session):\n    return session.table(\"raw_τ\")\n";
    // Cloud Storage bills the credentials' quota project, which for developer ADC may lack billing
    // and then refuses the upload; BigQuery bills the job's project instead.
    let mut connection = connect_with([
        db_option(BigQueryDatabaseOption::ProjectId, project()),
        db_option(BigQueryDatabaseOption::AuthenticationQuotaProject, project()),
    ]);
    let mut upload = |bucket: &str, object: &str| {
        let options = [
            (BigQueryStatementOption::WriteGcsBucket, bucket),
            (BigQueryStatementOption::WriteGcsObjectName, object),
            (BigQueryStatementOption::WriteGcsContent, CONTENT),
        ];
        let mut statement = operation(&mut connection, options);
        // dbt 2.0 finalizes the statement with a real, executable query, which must not run.
        statement.set_sql_query("SELECT 1").unwrap();
        statement.execute_update()
    };

    // Shaped like dbt 2.0's python model source, `{schema}/{alias}.py`.
    let object = format!("{SCRATCH_DATASET}/{}.py", scratch_table("write_gcs"));
    let _delete_object = DeleteObject(object.clone());
    // An object write has no row count: `None` here, -1 over the C ABI.
    assert_eq!(upload(&scratch_bucket(), &object).unwrap(), None);
    let (status, stored) = google_api("GET", &format!("{}?alt=media", object_url(&object)), None).unwrap();
    assert_eq!((status, std::str::from_utf8(&stored)), (200, Ok(CONTENT)));

    let missing = scratch_table("write_gcs_missing").replace('_', "-");
    let Error { status, message, .. } = upload(&missing, "sq_scratch/never_written.py").unwrap_err();
    assert!(
        matches!(status, Status::NotFound | Status::Unauthorized),
        "{status:?}: {message}"
    );
    assert!(message.contains(&format!("gs://{missing}/")), "{message}");
}
