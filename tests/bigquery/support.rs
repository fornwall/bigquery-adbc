//! Connection builders, scratch-resource guards and result accessors shared by every module.

use std::io::Write as _;
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, OnceLock};

use adbc_core::error::{Error, Status};
use adbc_core::options::{OptionDatabase, OptionValue};
use adbc_core::{Connection, Database, Driver, Optionable, Statement};
use adbc_driver_bigquery::metadata;
use adbc_driver_bigquery::options::BigQueryDatabaseOption;
use adbc_driver_bigquery::{BigQueryConnection, BigQueryDriver, BigQueryStatement};
use arrow_array::types::DecimalType;
use arrow_array::{
    Array, ArrayRef, Int64Array, ListArray, PrimitiveArray, RecordBatch, RecordBatchReader, StringArray, StructArray,
};
use arrow_schema::{ArrowError, Field, Schema};

use crate::regional_recovery::read_request;

pub(crate) fn project() -> &'static str {
    static PROJECT: OnceLock<String> = OnceLock::new();
    PROJECT.get_or_init(|| {
        std::env::var("BIGQUERY_ADBC_INTEGRATION_TEST_GCP_PROJECT")
            .expect("set BIGQUERY_ADBC_INTEGRATION_TEST_GCP_PROJECT to the project to test in")
    })
}

/// The row count of `bigquery-public-data.utility_us.country_code_iso`.
///
/// An exact count checks that an unqualified table name resolved to this fixture.
pub(crate) const COUNTRY_CODE_ROWS: i64 = 278;
pub(crate) const SCRATCH_DATASET: &str = "sq_scratch";

/// Sends one request to a Google API and returns its status and body: `forwarded` headers and body,
/// or else no body and ADC. Those name the test project for quota, since a developer's own quota
/// project may lack the billing that Cloud Storage requires.
///
/// Returns errors rather than panicking, so guards can use it while unwinding.
pub(crate) fn google_api(
    method: &str,
    url: &str,
    forwarded: Option<(http::HeaderMap, Vec<u8>)>,
) -> Result<(u16, Vec<u8>), Box<dyn std::error::Error>> {
    let (headers, body) = match forwarded {
        Some(forwarded) => forwarded,
        None => {
            let quota_project = db_option(BigQueryDatabaseOption::AuthenticationQuotaProject, project());
            (driver_headers([quota_project])?, Vec::new())
        }
    };
    // The driver installs its provider with its runtime, which may not exist yet.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
    runtime.block_on(async {
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(std::time::Duration::from_secs(60))
            .build()?;
        let request = client.request(method.parse()?, url).headers(headers).body(body);
        let response = request.send().await?;
        Ok((response.status().as_u16(), response.bytes().await?.to_vec()))
    })
}

/// The headers of a request that the driver sends with `options`, which authenticate it. It goes to a
/// server in this process instead of BigQuery.
pub(crate) fn driver_headers(
    options: impl IntoIterator<Item = (OptionDatabase, OptionValue)>,
) -> Result<http::HeaderMap, Box<dyn std::error::Error>> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let address = listener.local_addr()?;
    let endpoint = db_option(BigQueryDatabaseOption::Endpoint, format!("http://{address}"));
    let options: Vec<_> = scratch_options().into_iter().chain(options).chain([endpoint]).collect();
    let driver = std::thread::spawn(move || {
        let answer = try_connect(options).and_then(|connection| connection.get_table_schema(None, None, "unused"));
        // Without a token the driver sends nothing, and the server would wait.
        let _ = TcpStream::connect(address);
        answer
    });
    let (mut stream, _) = listener.accept()?;
    let request = read_request(&mut stream);
    let _ = stream.write_all(b"HTTP/1.1 404 \r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
    let answer = driver.join().unwrap();
    let (_, _, headers, _) = request.ok_or_else(|| format!("the driver sent no request: {:?}", answer.err()))?;
    Ok(headers)
}

/// Cloud Storage bucket for dbt 2.0 object-write tests. Each test deletes its own objects.
pub(crate) fn scratch_bucket() -> String {
    format!("{}-adbc-scratch", project())
}

pub(crate) fn db_option(key: BigQueryDatabaseOption, value: impl Into<OptionValue>) -> (OptionDatabase, OptionValue) {
    (key.into(), value.into())
}

fn try_connect(options: impl IntoIterator<Item = (OptionDatabase, OptionValue)>) -> Result<BigQueryConnection, Error> {
    let options = options.into_iter().chain(crate::backend::database_options());
    BigQueryDriver::try_new()?
        .new_database_with_opts(options)?
        .new_connection()
}

#[track_caller]
pub(crate) fn connect_with(options: impl IntoIterator<Item = (OptionDatabase, OptionValue)>) -> BigQueryConnection {
    try_connect(options).unwrap()
}

#[track_caller]
pub(crate) fn connect(project: &str) -> BigQueryConnection {
    connect_with([db_option(BigQueryDatabaseOption::ProjectId, project)])
}

/// A connection with a location, for tests that use `jobs.insert`: reconciling or cancelling a job
/// after a lost response needs its region.
#[track_caller]
pub(crate) fn connect_at_location(location: &str) -> BigQueryConnection {
    connect_with([
        db_option(BigQueryDatabaseOption::ProjectId, project()),
        db_option(BigQueryDatabaseOption::Location, location),
    ])
}

fn scratch_options() -> [(OptionDatabase, OptionValue); 2] {
    [
        db_option(BigQueryDatabaseOption::ProjectId, project()),
        db_option(BigQueryDatabaseOption::DatasetId, SCRATCH_DATASET),
    ]
}

#[track_caller]
pub(crate) fn connect_with_dataset() -> BigQueryConnection {
    connect_with(scratch_options())
}

/// [`connect_at_location`] with the scratch dataset.
#[track_caller]
pub(crate) fn connect_with_dataset_at(location: &str) -> BigQueryConnection {
    let location = db_option(BigQueryDatabaseOption::Location, location);
    connect_with(scratch_options().into_iter().chain([location]))
}

#[track_caller]
pub(crate) fn prepare_query(connection: &mut BigQueryConnection, sql: &str) -> BigQueryStatement {
    let mut statement = connection.new_statement().unwrap();
    statement.set_sql_query(sql).unwrap();
    statement
}

/// Sets one option, panicking on failure.
#[track_caller]
pub(crate) fn set_option<T: Optionable>(object: &mut T, key: impl Into<T::Option>, value: impl Into<OptionValue>) {
    object.set_option(key.into(), value.into()).unwrap();
}

/// Reads one option as a string, panicking on failure.
#[track_caller]
pub(crate) fn option_string<T: Optionable>(object: &T, key: impl Into<T::Option>) -> String {
    object.get_option_string(key.into()).unwrap()
}

/// The single batch `sql` returns.
#[track_caller]
pub(crate) fn query_batch(connection: &mut BigQueryConnection, sql: &str) -> RecordBatch {
    single_batch(&mut prepare_query(connection, sql))
}

/// The single `STRING` value `sql` returns.
#[track_caller]
pub(crate) fn query_string(connection: &mut BigQueryConnection, sql: &str) -> String {
    let batch = query_batch(connection, sql);
    let [Some(value)] = strings(batch.column(0))[..] else {
        panic!("{sql}: expected one string, not {batch:?}");
    };
    value.to_owned()
}

/// The single `INT64` value `sql` returns.
#[track_caller]
pub(crate) fn query_i64(connection: &mut BigQueryConnection, sql: &str) -> i64 {
    let values = int64_column(&[query_batch(connection, sql)]);
    let [value] = values[..] else {
        panic!("{sql}: expected one integer, not {values:?}");
    };
    value
}

/// The row count of `table`, a name or dotted path the query resolves.
#[track_caller]
pub(crate) fn count_rows(connection: &mut BigQueryConnection, table: &str) -> i64 {
    query_i64(connection, &format!("SELECT COUNT(*) FROM `{table}`"))
}

#[track_caller]
pub(crate) fn execute_sql(connection: &mut BigQueryConnection, sql: &str) {
    let mut statement = prepare_query(connection, sql);
    if let Err(error) = statement.execute_update() {
        panic!("{sql}: {error}");
    }
}

/// A unique table name for parallel tests in the scratch dataset.
///
/// The counter prevents collisions between threads that read the same clock tick.
pub(crate) fn scratch_table(prefix: &str) -> String {
    static SEQUENCE: AtomicI64 = AtomicI64::new(0);
    format!(
        "bigquery_adbc_{prefix}_{}_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
        SEQUENCE.fetch_add(1, Ordering::Relaxed)
    )
}

/// Drops a scratch table or view when the test ends, including during unwinding.
///
/// The guard opens its own connection because the test's connection may still be borrowed.
pub(crate) struct DropTable {
    object: &'static str,
    name: String,
}

impl DropTable {
    /// Drops `name` with `DROP {object} IF EXISTS`, `object` being `VIEW`, `EXTERNAL TABLE`, ...
    pub(crate) fn new(object: &'static str, name: &str) -> Self {
        project();
        Self {
            object,
            name: name.to_owned(),
        }
    }

    pub(crate) fn table(name: &str) -> Self {
        Self::new("TABLE", name)
    }
}

impl Drop for DropTable {
    fn drop(&mut self) {
        let dropped = || -> Result<(), Error> {
            let mut connection = try_connect(scratch_options())?;
            let mut statement = connection.new_statement()?;
            statement.set_sql_query(format!("DROP {} IF EXISTS `{}`", self.object, self.name))?;
            statement.execute_update()?;
            Ok(())
        };
        if let Err(error) = dropped() {
            report_failed_cleanup(
                &format!(
                    "drop {} `{}` from {}.{SCRATCH_DATASET}",
                    self.object,
                    self.name,
                    project()
                ),
                &error,
            );
        }
    }
}

/// Unique scratch tables named after `prefixes`, and the guards that drop them.
pub(crate) fn scratch_tables<const N: usize>(prefixes: [&str; N]) -> ([String; N], [DropTable; N]) {
    let tables = prefixes.map(scratch_table);
    let guards = tables.each_ref().map(|table| DropTable::table(table));
    (tables, guards)
}

/// A unique scratch table, the guard that drops it, and a connection to the scratch dataset.
#[track_caller]
pub(crate) fn scratch_fixture(prefix: &str) -> (String, DropTable, BigQueryConnection) {
    let table = scratch_table(prefix);
    let guard = DropTable::table(&table);
    (table, guard, connect_with_dataset())
}

/// A private temporary file, removed when the test ends.
pub(crate) struct TempFile(pub(crate) std::path::PathBuf);

impl TempFile {
    /// Creates `name`, which must be unique, such as a [`scratch_table`] name, holding `contents`.
    pub(crate) fn new(name: &str, contents: &[u8]) -> Self {
        use std::io::Write;

        // Armed before the file is opened, so the guard drops after the handle closes and Windows
        // can remove the file.
        let guard = Self(std::env::temp_dir().join(name));
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        options.open(&guard.0).unwrap().write_all(contents).unwrap();
        guard
    }
}

impl Drop for TempFile {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_file(&self.0) {
            report_failed_cleanup(&format!("remove {}", self.0.display()), &error);
        }
    }
}

/// Reports a scratch resource that could not be cleaned up.
///
/// Fails the test unless it is already unwinding. During unwinding, prints the leaked resource
/// instead of causing a double panic that would abort the process.
pub(crate) fn report_failed_cleanup(what: &str, error: &dyn std::fmt::Display) {
    assert!(std::thread::panicking(), "failed to {what}: {error}");
    eprintln!("leaked: failed to {what} while the test was already failing: {error}");
}

pub(crate) type Column = (Field, ArrayRef);

/// A nullable column.
pub(crate) fn column(name: &str, values: impl Array + 'static) -> Column {
    (Field::new(name, values.data_type().clone(), true), Arc::new(values))
}

pub(crate) fn batch_of(columns: impl IntoIterator<Item = Column>) -> RecordBatch {
    let (fields, columns): (Vec<_>, Vec<_>) = columns.into_iter().unzip();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

/// One non-nullable `Int64` column named `name`, which an ingest creates as `REQUIRED`.
pub(crate) fn int64_batch(name: &str, values: Vec<i64>) -> RecordBatch {
    RecordBatch::try_from_iter([(name, Arc::new(Int64Array::from(values)) as ArrayRef)]).unwrap()
}

#[track_caller]
pub(crate) fn typed<T: 'static>(array: &dyn Array) -> &T {
    array
        .as_any()
        .downcast_ref::<T>()
        .unwrap_or_else(|| panic!("expected a {}, found {}", std::any::type_name::<T>(), array.data_type()))
}

/// The struct items of a list column, flattened across every row.
#[track_caller]
pub(crate) fn all_struct_values(array: &ArrayRef) -> StructArray {
    typed::<StructArray>(typed::<ListArray>(array).values().as_ref()).clone()
}

/// The single batch of `reader`, asserting it is then exhausted.
#[track_caller]
pub(crate) fn only_batch(reader: impl IntoIterator<Item = Result<RecordBatch, ArrowError>>) -> RecordBatch {
    let mut reader = reader.into_iter();
    let batch = reader.next().expect("the result has no batch").unwrap();
    assert!(reader.next().is_none(), "the result has more than one batch");
    batch
}

/// Executes `statement` and returns its single batch.
#[track_caller]
pub(crate) fn single_batch(statement: &mut impl Statement) -> RecordBatch {
    only_batch(statement.execute().unwrap())
}

/// Checks the usage reported for a query of a stored table, which cannot be zero.
#[track_caller]
pub(crate) fn assert_harvested_job_statistics(metadata: &arrow_schema::Metadata) {
    for key in [metadata::TOTAL_BYTES_BILLED, metadata::SLOT_MILLIS] {
        assert!(metadata[key].parse::<i64>().unwrap() > 0, "{key} is {}", metadata[key]);
    }
}

/// Returns an immediate execution error or the first stream error.
///
/// Job failures can arrive after `execute` returns. Preserves embedded ADBC errors and maps
/// other Arrow errors to `Status::Unknown` with their original message.
pub(crate) fn outcome<R>(result: Result<R, Error>) -> Result<(), Error>
where
    R: Iterator<Item = Result<RecordBatch, ArrowError>>,
{
    let Some(error) = result?.find_map(Result::err) else {
        return Ok(());
    };
    let message = match error {
        ArrowError::ExternalError(source) => match source.downcast::<Error>() {
            Ok(error) => return Err(*error),
            Err(source) => source.to_string(),
        },
        other => other.to_string(),
    };
    Err(Error::with_message_and_status(message, Status::Unknown))
}

/// The ADBC status and message of a statement that must fail, at `execute` or on its stream.
#[track_caller]
pub(crate) fn execute_failure(statement: &mut impl Statement) -> (Status, String) {
    let error = outcome(statement.execute()).expect_err("the statement was expected to fail");
    (error.status, error.message)
}

/// The values of the first column of `batches`, a non-null `Int64` column.
#[track_caller]
pub(crate) fn int64_column(batches: &[RecordBatch]) -> Vec<i64> {
    batches
        .iter()
        .flat_map(|batch| {
            let column = typed::<Int64Array>(batch.column(0));
            assert_eq!(column.null_count(), 0, "unexpected NULL in the first column");
            column.values().iter().copied()
        })
        .collect()
}

/// One value of every type the driver maps, at its extremes and special values, as the columns of a
/// `SELECT`.
pub(crate) const TYPE_SAMPLES: &str = r#"
  CAST('9223372036854775807' AS INT64) AS int64_max,
  CAST('-9223372036854775808' AS INT64) AS int64_min,
  IEEE_DIVIDE(0, 0) AS float64_nan,
  IEEE_DIVIDE(1, 0) AS float64_infinity,
  IEEE_DIVIDE(-1, 0) AS float64_negative_infinity,
  CAST('-0' AS FLOAT64) AS float64_negative_zero,
  CAST('5e-324' AS FLOAT64) AS float64_subnormal,
  CAST('1.7976931348623157e308' AS FLOAT64) AS float64_max,
  CAST('-2.2250738585072014e-308' AS FLOAT64) AS float64_negative_min_normal,
  0.1 + 0.2 AS float64_shortest_round_trip,
  NUMERIC '99999999999999999999999999999.999999999' AS numeric_max,
  NUMERIC '-0.000000001' AS numeric_smallest,
  -- One digit more than the Decimal256(76, 38) that describes them.
  BIGNUMERIC '578960446186580977117854925043439539266.34992332820282019728792003956564819967' AS bignumeric_max,
  BIGNUMERIC '-578960446186580977117854925043439539266.34992332820282019728792003956564819968' AS bignumeric_min,
  BIGNUMERIC '0.00000000000000000000000000000000000001' AS bignumeric_smallest,
  FALSE AS bool_false,
  '' AS empty_string,
  CODE_POINTS_TO_STRING([97, 0, 9, 10, 13, 34, 92, 127, 233, 8232, 128013]) AS string_with_controls,
  b'' AS empty_bytes,
  b'\x00\x01\xff' AS bytes_with_nul,
  DATE '0001-01-01' AS date_min,
  DATE '9999-12-31' AS date_max,
  TIME '00:00:00' AS time_min,
  TIME '23:59:59.999999' AS time_max,
  DATETIME '0001-01-01 00:00:00' AS datetime_min,
  DATETIME '9999-12-31 23:59:59.999999' AS datetime_max,
  DATETIME '1969-12-31 23:59:59.999999' AS datetime_before_epoch,
  TIMESTAMP '0001-01-01 00:00:00+00' AS timestamp_min,
  TIMESTAMP '9999-12-31 23:59:59.999999+00' AS timestamp_max,
  TIMESTAMP '1969-12-31 23:59:59.999999+00' AS timestamp_before_epoch,
  MAKE_INTERVAL(-1, -2, -3, -4, -5, -6) AS interval_negative,
  INTERVAL '-1-2 3 -4:5:6.000001' YEAR TO SECOND AS interval_mixed_signs,
  INTERVAL -1 MICROSECOND AS interval_negative_zero_hour,
  INTERVAL '10000-0 -3660000 0:0:0' YEAR TO SECOND AS interval_extreme_parts,
  INTERVAL '0-0 0 -2562047:47:16.854775' YEAR TO SECOND AS interval_widest_decodable_time,
  JSON '{"b":[1,{"c":null}],"a":"\\u00e9\\ud83d\\udc0d\\n"}' AS json_escapes,
  JSON '18446744073709551615' AS json_u64_max,
  JSON 'null' AS json_null,
  ST_GEOGPOINT(1, 2) AS geography_point,
  ST_GEOGFROMTEXT('POINT EMPTY') AS geography_empty,
  ST_GEOGFROMTEXT('GEOMETRYCOLLECTION(POINT(1 2), LINESTRING(3 4, 5 6))') AS geography_collection,
  RANGE(DATE '0001-01-01', DATE '9999-12-31') AS range_date_extremes,
  RANGE(CAST(NULL AS DATETIME), DATETIME '1969-12-31 23:59:59.999999') AS range_unbounded_start,
  RANGE(TIMESTAMP '0001-01-01 00:00:00+00', NULL) AS range_unbounded_end,
  RANGE(CAST(NULL AS DATE), NULL) AS range_unbounded,
  ARRAY<INT64>[] AS empty_array,
  [TRUE, FALSE] AS array_of_bool,
  [IEEE_DIVIDE(0, 0), CAST('-0' AS FLOAT64), CAST('5e-324' AS FLOAT64)] AS array_of_float64,
  [NUMERIC '-99999999999999999999999999999.999999999', 0] AS array_of_numeric,
  [BIGNUMERIC '-0.5', 0] AS array_of_bignumeric,
  ['', 'x'] AS array_of_string,
  [b'\x00', b''] AS array_of_bytes,
  [DATE '0001-01-01'] AS array_of_date,
  [TIME '23:59:59.999999'] AS array_of_time,
  [DATETIME '9999-12-31 23:59:59.999999'] AS array_of_datetime,
  [TIMESTAMP '0001-01-01 00:00:00+00', TIMESTAMP '1969-12-31 23:59:59.999999+00'] AS array_of_timestamp,
  [MAKE_INTERVAL(-1, -2, -3, -4, -5, -6)] AS array_of_interval,
  [JSON '{"a":1}', JSON 'null'] AS array_of_json,
  [ST_GEOGPOINT(1, 2)] AS array_of_geography,
  [RANGE(DATE '2026-01-01', NULL)] AS array_of_range,
  [STRUCT(CAST(NULL AS TIMESTAMP) AS t, ARRAY<INT64>[] AS xs), STRUCT(TIMESTAMP '9999-12-31 23:59:59.999999+00', [1])]
    AS array_of_struct,
  [STRUCT(RANGE(DATE '2026-01-01', DATE '2026-02-01') AS r, INTERVAL 1 DAY AS i)] AS array_of_struct_of_range,
  STRUCT(STRUCT(STRUCT(NUMERIC '1.5' AS x) AS c) AS b) AS deep_struct,
  STRUCT(CAST(NULL AS INT64) AS a, CAST(NULL AS RANGE<DATE>) AS r) AS struct_of_nulls,
  STRUCT(ARRAY<STRING>[] AS xs, [STRUCT(JSON '[1]' AS j)] AS ys) AS struct_of_arrays,
  CAST(NULL AS STRUCT<a INT64, b STRING>) AS null_struct,
  CAST(NULL AS INT64) AS null_int64,
  CAST(NULL AS STRING) AS null_string,
  CAST(NULL AS BIGNUMERIC) AS null_bignumeric,
  CAST(NULL AS JSON) AS null_json,
  CAST(NULL AS INTERVAL) AS null_interval,
  CAST(NULL AS RANGE<TIMESTAMP>) AS null_range"#;

/// The values of a `STRING` column.
#[track_caller]
pub(crate) fn strings(array: &dyn Array) -> Vec<Option<&str>> {
    typed::<StringArray>(array).iter().collect()
}

/// The total row count of `batches`.
pub(crate) fn row_count(batches: &[RecordBatch]) -> usize {
    batches.iter().map(RecordBatch::num_rows).sum()
}

/// `values` as a decimal column of `(precision, scale)`.
pub(crate) fn decimal_array<T: DecimalType>(values: PrimitiveArray<T>, precision: u8, scale: i8) -> ArrayRef {
    Arc::new(values.with_precision_and_scale(precision, scale).unwrap())
}

#[track_caller]
pub(crate) fn read_all(statement: &mut impl Statement) -> (Arc<Schema>, Vec<RecordBatch>) {
    let reader = statement.execute().unwrap();
    let schema = reader.schema();
    let batches = reader.collect::<Result<Vec<_>, ArrowError>>().unwrap();
    (schema, batches)
}

#[track_caller]
pub(crate) fn concatenated(schema: &Arc<Schema>, batches: &[RecordBatch]) -> Vec<ArrayRef> {
    (0..schema.fields().len())
        .map(|column| {
            let arrays = batches
                .iter()
                .map(|batch| batch.column(column).as_ref())
                .collect::<Vec<_>>();
            arrow_select::concat::concat(&arrays).unwrap()
        })
        .collect()
}

/// `schema` without the per-job metadata, in which two reads of the same query legitimately differ.
pub(crate) fn schema_without_job_metadata(schema: &Schema) -> Schema {
    let mut metadata = schema.metadata().clone();
    for key in metadata::JOB_KEYS {
        metadata.remove(key);
    }
    Schema::new_with_metadata(schema.fields().clone(), metadata)
}
