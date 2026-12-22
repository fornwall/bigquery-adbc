//! Storage Write API bulk ingestion.

use std::sync::Arc;

use adbc_core::error::{Error, Status};
use adbc_core::options::{IngestMode, OptionStatement};
use adbc_core::{Connection, Statement};
use adbc_driver_bigquery::BigQueryConnection;
use adbc_driver_bigquery::metadata;
use adbc_driver_bigquery::options::BigQueryStatementOption;
use arrow_array::types::Int8Type;
use arrow_array::{
    Array, Date32Array, Decimal32Array, Decimal64Array, Decimal128Array, Decimal256Array, DictionaryArray,
    DurationMicrosecondArray, DurationMillisecondArray, DurationNanosecondArray, DurationSecondArray,
    FixedSizeBinaryArray, Int8Array, Int64Array, IntervalDayTimeArray, IntervalMonthDayNanoArray,
    IntervalYearMonthArray, ListArray, NullArray, RecordBatch, RecordBatchIterator, StringArray, StructArray,
    TimestampMicrosecondArray, TimestampSecondArray, make_array,
};
use arrow_buffer::{IntervalDayTime, IntervalMonthDayNano, NullBuffer, OffsetBuffer, i256};
use arrow_schema::ArrowError;

use crate::support::{
    Column, DropTable, SCRATCH_DATASET, batch_of, column, connect, connect_with_dataset, decimal_array, execute_sql,
    int64_batch, project, query_batch, query_i64, query_string, scratch_fixture, scratch_table, scratch_tables,
    set_option, strings,
};

fn annotated((mut field, values): Column, key: &str, value: &str) -> Column {
    field.metadata_mut().insert(key.to_owned(), value.to_owned());
    (field, values)
}

fn structs(columns: impl IntoIterator<Item = Column>) -> StructArray {
    batch_of(columns).into()
}

/// One row, a list of all `values`.
fn list(values: impl Array + 'static) -> ListArray {
    let (item, values) = column("item", values);
    ListArray::new(Arc::new(item), OffsetBuffer::from_lengths([values.len()]), values, None)
}

fn text(value: &str) -> StringArray {
    StringArray::from(vec![value])
}

/// Ingests `batch` into `table` with `mode` and returns the affected-row count.
#[track_caller]
fn ingest(
    connection: &mut BigQueryConnection,
    table: &str,
    mode: IngestMode,
    batch: RecordBatch,
) -> Result<Option<i64>, Error> {
    let mut ingest = connection.new_statement().unwrap();
    set_option(&mut ingest, OptionStatement::TargetTable, table);
    set_option(&mut ingest, OptionStatement::IngestMode, mode);
    ingest.bind(batch).unwrap();
    ingest.execute_update()
}

#[test]
#[ignore = "requires Google Cloud ADC and write access to the integration project scratch dataset"]
fn ingests_in_every_mode() {
    // BigQuery allows spaces and non-ASCII letters in a table name, so every request on the way
    // (table lookup and creation, the write stream, the TRUNCATE) has to quote or encode it.
    let (table, _drop_table, mut connection) = scratch_fixture("ingest naïve");
    let ids = format!("SELECT TO_JSON_STRING(ARRAY_AGG(t ORDER BY id)) FROM `{table}` AS t");

    let mut ingest = connection.new_statement().unwrap();
    set_option(&mut ingest, OptionStatement::TargetTable, table.clone());
    set_option(&mut ingest, BigQueryStatementOption::DryRun, true);
    ingest.bind(int64_batch("id", vec![1, 2])).unwrap();
    assert_eq!(ingest.execute_update().unwrap(), Some(0));
    let failure = connection.get_table_schema(None, None, &table).unwrap_err();
    assert_eq!(failure.status, Status::NotFound);

    // A dry run keeps the binding.
    set_option(&mut ingest, BigQueryStatementOption::DryRun, false);
    assert_eq!(ingest.execute_update().unwrap(), Some(2));

    ingest.bind(int64_batch("id", vec![3])).unwrap();
    let failure = ingest.execute_update().unwrap_err();
    assert_eq!(failure.status, Status::AlreadyExists);
    let remedy = "already exists; set adbc.ingest.mode to \"adbc.ingest.mode.append\"";
    assert!(failure.message.contains(remedy), "{failure}");

    set_option(&mut ingest, OptionStatement::IngestMode, IngestMode::Append);
    ingest.bind(int64_batch("id", vec![3])).unwrap();
    assert_eq!(ingest.execute_update().unwrap(), Some(1));
    assert_eq!(query_string(&mut connection, &ids), r#"[{"id":1},{"id":2},{"id":3}]"#);

    // Replacing truncates a table of the same schema, and recreates any other.
    set_option(&mut ingest, OptionStatement::IngestMode, IngestMode::Replace);
    ingest.bind(int64_batch("id", vec![7])).unwrap();
    assert_eq!(ingest.execute_update().unwrap(), Some(1));
    assert_eq!(query_string(&mut connection, &ids), r#"[{"id":7}]"#);
    ingest.bind(batch_of([column("id", text("seven"))])).unwrap();
    assert_eq!(ingest.execute_update().unwrap(), Some(1));
    assert_eq!(query_string(&mut connection, &ids), r#"[{"id":"seven"}]"#);
}

/// Every Arrow type that BigQuery stores as another, then the table's own rows under the schema
/// `GetTableSchema` reports, which is how DuckDB copies a table.
#[test]
#[ignore = "requires Google Cloud ADC and write access to the integration project scratch dataset"]
fn ingests_and_copies_every_type() {
    let ([source, copy], _drop_tables) = scratch_tables(["ingest_types", "ingest_copy"]);
    let mut connection = connect_with_dataset();

    let uuid = FixedSizeBinaryArray::try_from_iter([b"0123456789abcdef"].into_iter()).unwrap();
    let date = |day| Date32Array::from(vec![day]);
    let datetime = |micros: Option<i64>| TimestampMicrosecondArray::from(vec![micros]);
    let timestamp = |micros| TimestampMicrosecondArray::from(vec![micros]).with_timezone_utc();
    fn range<T: Array + 'static>(name: &str, element: &str, [start, end]: [T; 2]) -> Column {
        let bounds = structs([column("start", start), column("end", end)]);
        annotated(column(name, bounds), "BIGQUERY:type", &format!("RANGE<{element}>"))
    }
    let narrow = |value, precision, scale| decimal_array(Decimal32Array::from(vec![value]), precision, scale);
    let wide = |value, precision, scale| decimal_array(Decimal256Array::from(vec![value]), precision, scale);
    let numerics = decimal_array(Decimal128Array::from(vec![1, -150, 9_999_999_999]), 10, 2);
    let interval = IntervalMonthDayNano::new(14, 3, 14_706_007_008_999);
    let extension = "ARROW:extension:name";
    let document = annotated(
        column("document", text(r#"{"b": 1,  "a": 2}"#)),
        extension,
        "arrow.json",
    );
    let instant = TimestampSecondArray::from(vec![i64::MAX]).with_timezone_utc();
    let (fields, values, _) = structs([column("day", date(i32::MAX)), column("instant", instant)]).into_parts();
    let hidden = StructArray::new(fields, values, Some(NullBuffer::new_null(1)));

    let max_length = |column, length| annotated(column, metadata::MAX_LENGTH, length);
    let bigquery = |column, type_name| annotated(column, "BIGQUERY:type", type_name);
    let rows = batch_of([
        max_length(column("name", text("naïve")), "16"),
        max_length(column("category", DictionaryArray::<Int8Type>::from_iter(["odd"])), "8"),
        // A decimal is a NUMERIC if every value of its declared shape fits one.
        column("decimal32", narrow(123, 3, 2)),
        column("decimal64", decimal_array(Decimal64Array::from(vec![-12]), 2, -3)),
        column("decimal128", decimal_array(Decimal128Array::from(vec![123]), 38, 20)),
        column("decimal256", wide(i256::from_i128(123), 38, 9)),
        bigquery(column("explicit", wide(i256::from_i128(123), 38, 9)), "BIGNUMERIC"),
        // A `BIGNUMERIC(76, 38)` column could not hold these.
        column("largest", wide(i256::MAX, 76, 38)),
        column("smallest", wide(i256::MIN, 76, 38)),
        // Storage Write reads an array's decimals at the full scale of their BigQuery type,
        // whatever scale their Arrow type declares.
        column("numerics", list(numerics)),
        column("bignumerics", list(wide(i256::from_i128(-15_000_000_000), 48, 10))),
        column("nested", structs([column("xs", list(narrow(1, 9, 2)))])),
        range("dates", "DATE", [date(1), date(3)]),
        range("datetimes", "DATETIME", [datetime(Some(1_000_001)), datetime(None)]),
        range("timestamps", "TIMESTAMP", [timestamp(1_000_001), timestamp(2_000_002)]),
        column("months", IntervalYearMonthArray::from(vec![-25])),
        column(
            "day_time",
            IntervalDayTimeArray::from(vec![IntervalDayTime::new(-3, -14_706_008)]),
        ),
        column("mixed", IntervalMonthDayNanoArray::from(vec![interval])),
        // A duration is a span of time, so two days are 48 hours.
        column("seconds", DurationSecondArray::from(vec![172_800])),
        column("millis", DurationMillisecondArray::from(vec![-14_706_008])),
        column("micros", DurationMicrosecondArray::from(vec![14_706_007_008])),
        column("nanos", DurationNanosecondArray::from(vec![-14_706_007_008_999])),
        // Storage Write refuses these annotations on the storage that ingest writes.
        annotated(column("uuid", uuid), extension, "arrow.uuid"),
        annotated(column("flag", Int8Array::from(vec![1])), extension, "arrow.bool8"),
        bigquery(document, "STRING"),
        // Values outside BigQuery's domain are harmless under a NULL parent.
        column("hidden", hidden),
        // Storage Write fails for ARRAY<TIMESTAMP>, and the driver's error suggests this instead.
        column("instants", list(structs([column("ts", timestamp(3_000_000))]))),
    ]);
    let literals = rows
        .schema()
        .fields()
        .iter()
        .map(|field| format!("CONCAT('{0} ', FORMAT('%T', {0}))", field.name()))
        .collect::<Vec<_>>()
        .join(", ");
    let assert_stored = |connection: &mut BigQueryConnection, table: &str| {
        let stored = query_batch(connection, &format!("SELECT {literals} FROM `{table}`"));
        assert_eq!(
            stored
                .columns()
                .iter()
                .flat_map(|column| strings(column))
                .flatten()
                .collect::<Vec<_>>(),
            [
                r#"name "naïve""#,
                r#"category "odd""#,
                r#"decimal32 NUMERIC "1.23""#,
                r#"decimal64 NUMERIC "-12000""#,
                r#"decimal128 BIGNUMERIC "0.00000000000000000123""#,
                r#"decimal256 NUMERIC "0.000000123""#,
                r#"explicit BIGNUMERIC "0.000000123""#,
                r#"largest BIGNUMERIC "578960446186580977117854925043439539266.34992332820282019728792003956564819967""#,
                r#"smallest BIGNUMERIC "-578960446186580977117854925043439539266.34992332820282019728792003956564819968""#,
                r#"numerics [NUMERIC "0.01", NUMERIC "-1.5", NUMERIC "99999999.99"]"#,
                r#"bignumerics [BIGNUMERIC "-1.5"]"#,
                r#"nested STRUCT([NUMERIC "0.01"])"#,
                r#"dates RANGE<DATE> "[1970-01-02, 1970-01-04)""#,
                r#"datetimes RANGE<DATETIME> "[1970-01-01 00:00:01.000001, UNBOUNDED)""#,
                r#"timestamps RANGE<TIMESTAMP> "[1970-01-01 00:00:01.000001+00, 1970-01-01 00:00:02.000002+00)""#,
                r#"months INTERVAL "-2-1 0 0:0:0" YEAR TO SECOND"#,
                r#"day_time INTERVAL "0-0 -3 -4:5:6.008" YEAR TO SECOND"#,
                r#"mixed INTERVAL "1-2 3 4:5:6.007008" YEAR TO SECOND"#,
                r#"seconds INTERVAL "0-0 0 48:0:0" YEAR TO SECOND"#,
                r#"millis INTERVAL "0-0 0 -4:5:6.008" YEAR TO SECOND"#,
                r#"micros INTERVAL "0-0 0 4:5:6.007008" YEAR TO SECOND"#,
                r#"nanos INTERVAL "0-0 0 -4:5:6.007008" YEAR TO SECOND"#,
                r#"uuid b"0123456789abcdef""#,
                "flag 1",
                r#"document '{"b": 1,  "a": 2}'"#,
                "hidden NULL",
                r#"instants [STRUCT(TIMESTAMP "1970-01-01 00:00:03+00")]"#,
            ]
        );
    };
    ingest(&mut connection, &source, IngestMode::Create, rows).unwrap();
    assert_stored(&mut connection, &source);

    let schema = connection.get_table_schema(None, None, &source).unwrap();
    let mut declared = Vec::new();
    for field in schema.fields() {
        let keys = [metadata::MAX_LENGTH, metadata::PRECISION, metadata::SCALE];
        let values = keys.iter().filter_map(|key| field.metadata().get(key).cloned());
        declared.push(values.collect::<Vec<_>>().join(","));
    }
    assert_eq!(
        declared[..11],
        [
            "16", "8", "3,2", "5,0", "38,20", "38,9", "38,9", "", "", "10,2", "48,10"
        ]
    );

    let rows = query_batch(&mut connection, &format!("SELECT * FROM `{source}`"));
    // Only the table's schema declares the shape of a decimal inside a struct.
    let columns = rows.columns().iter().zip(schema.fields()).map(|(column, field)| {
        let column = column.to_data().into_builder().data_type(field.data_type().clone());
        make_array(column.build().unwrap())
    });
    let rows = RecordBatch::try_new(Arc::new(schema.clone()), columns.collect()).unwrap();
    ingest(&mut connection, &copy, IngestMode::Create, rows.clone()).unwrap();
    assert_stored(&mut connection, &copy);
    let copied = connection.get_table_schema(None, None, &copy).unwrap();
    assert_eq!(copied.fields(), schema.fields());
    // Each value fits the shape its column declares.
    let appended = ingest(&mut connection, &source, IngestMode::Append, rows).unwrap();
    assert_eq!(appended, Some(1));
}

/// BigQuery limits an AppendRows request to 10,000,000 bytes, envelope included. Three 8 MB rows are
/// over it in one batch while each can be sent, and 10.5 MB of 32 KiB rows fill a request up to the
/// encoder's target.
#[test]
#[ignore = "requires Google Cloud ADC and write access to the integration project scratch dataset"]
fn ingests_batches_over_the_request_limit() {
    let (table, _drop_table, mut connection) = scratch_fixture("large_ingest");
    let batches = [(8_000_000, 3), (32 * 1024, 320)].map(|(row_bytes, rows)| {
        let value = "x".repeat(row_bytes);
        Ok(batch_of([column(
            "payload",
            StringArray::from(vec![value.as_str(); rows]),
        )]))
    });
    let schema = batches[0].as_ref().unwrap().schema();
    let mut ingest = connection.new_statement().unwrap();
    set_option(&mut ingest, OptionStatement::TargetTable, table.clone());
    ingest
        .bind_stream(Box::new(RecordBatchIterator::new(batches, schema)))
        .unwrap();
    assert_eq!(ingest.execute_update().unwrap(), Some(323));

    let sql = format!("SELECT FORMAT('%d %d', COUNT(*), SUM(BYTE_LENGTH(payload))) FROM `{table}`");
    let expected = format!("323 {}", 3 * 8_000_000 + 320 * 32 * 1024);
    assert_eq!(query_string(&mut connection, &sql), expected);
}

/// The Python driver manager's `adbc_ingest(..., mode="create_append", catalog_name=...,
/// db_schema_name=...)`: the statement names the target on a connection without a default dataset.
/// The first run creates it even without rows, as for an empty DataFrame.
#[test]
#[ignore = "requires Google Cloud ADC and write access to the integration project scratch dataset"]
fn create_append_into_an_explicit_namespace() {
    const LABELS: [Option<&str>; 3] = [Some("naïve café — ✅ 汉字 🐍"), Some(""), None];

    let table = scratch_table("namespace_ingest");
    let _drop_table = DropTable::table(&table);
    let mut connection = connect(project());
    let rows = batch_of([
        column("id", Int64Array::from(vec![1, 2, 3])),
        column("label", StringArray::from(LABELS.to_vec())),
    ]);
    for rows in [rows.slice(0, 0), rows.clone(), rows] {
        let mut ingest = connection.new_statement().unwrap();
        set_option(&mut ingest, OptionStatement::TargetCatalog, project());
        set_option(&mut ingest, OptionStatement::TargetDbSchema, SCRATCH_DATASET);
        set_option(&mut ingest, OptionStatement::TargetTable, table.clone());
        set_option(&mut ingest, OptionStatement::IngestMode, IngestMode::CreateAppend);
        let count = i64::try_from(rows.num_rows()).unwrap();
        ingest.bind(rows).unwrap();
        assert_eq!(ingest.execute_update().unwrap(), Some(count));
    }

    let sql = format!(
        "SELECT label FROM `{}.{SCRATCH_DATASET}.{table}` ORDER BY id",
        project()
    );
    assert_eq!(
        strings(query_batch(&mut connection, &sql).column(0)),
        LABELS.iter().flat_map(|label| [*label; 2]).collect::<Vec<_>>()
    );
}

/// A producer of small batches (DuckDB, a streaming reader) sends one append per batch. Hundreds
/// of them are queued on the stream at once rather than a few, and every row lands exactly once.
/// docs/PERFORMANCE.md times this workload with the elapsed time it prints.
#[test]
#[ignore = "requires Google Cloud ADC and write access to the integration project scratch dataset"]
fn ingests_many_small_batches() {
    const BATCHES: i64 = 200;
    const ROWS_PER_BATCH: i64 = 1_024;

    let (table, _drop_table, mut connection) = scratch_fixture("small_batches_ingest");
    let batches = (0..BATCHES)
        .map(|index| {
            let ids = (index * ROWS_PER_BATCH..(index + 1) * ROWS_PER_BATCH).collect::<Vec<_>>();
            let labels = StringArray::from_iter_values(ids.iter().map(|id| format!("label-{id:012}")));
            Ok(batch_of([column("id", Int64Array::from(ids)), column("label", labels)]))
        })
        .collect::<Vec<_>>();
    let schema = batches[0].as_ref().unwrap().schema();
    let mut ingest = connection.new_statement().unwrap();
    set_option(&mut ingest, OptionStatement::TargetTable, table.clone());
    ingest
        .bind_stream(Box::new(RecordBatchIterator::new(batches, schema)))
        .unwrap();
    let started = std::time::Instant::now();
    let rows = BATCHES * ROWS_PER_BATCH;
    assert_eq!(ingest.execute_update().unwrap(), Some(rows));
    eprintln!(
        "ingested {BATCHES} batches of {ROWS_PER_BATCH} rows in {:?}",
        started.elapsed()
    );

    let sql = format!("SELECT COUNT(DISTINCT id) * 1000000 + COUNT(*) FROM `{table}`");
    assert_eq!(query_i64(&mut connection, &sql), rows * 1_000_000 + rows);
}

/// Storage Write matches fields by name, ignoring case and order at every struct level, and
/// writes an omitted NULLABLE or REPEATED column as its default value, else as NULL or `[]`. It
/// parses plain strings, which is how pandas binds JSON and GEOGRAPHY values, as it parses
/// `arrow.json` and `geoarrow.wkt` ones. A column pandas types `Null` takes the table's type.
#[test]
#[ignore = "requires Google Cloud ADC and write access to the integration project scratch dataset"]
fn appends_resolve_columns_against_the_table() {
    let (table, _drop_table, mut connection) = scratch_fixture("aligned_ingest");
    execute_sql(
        &mut connection,
        &format!(
            "CREATE TABLE `{table}` (id INT64 DEFAULT 0 NOT NULL, amount NUMERIC(10, 2), \
             customer STRUCT<id INT64, name STRING>, tags ARRAY<STRING>, \
             labels ARRAY<STRING> DEFAULT ['new'], note STRING, origin STRING DEFAULT 'adbc', \
             code STRING(5), seen TIMESTAMP, codes ARRAY<STRING>, j JSON, g GEOGRAPHY, wkt STRING, \
             js ARRAY<JSON>, nested STRUCT<j JSON, g GEOGRAPHY>)"
        ),
    );
    let rows = batch_of([
        column("CUSTOMER", structs([column("Name", text("Ada"))])),
        column("amount", decimal_array(Decimal128Array::from(vec![123]), 5, 1)),
        column("ID", Int64Array::from(vec![1])),
        column("code", text("abcde")),
        column("seen", NullArray::new(1)),
        column("codes", list(NullArray::new(0))),
        column("j", text(r#"{"b": 1,  "a": [1, 2.50]}"#)),
        column("g", text("POINT(1   2)")),
        annotated(
            column("wkt", text("POINT(1   2)")),
            "ARROW:extension:name",
            "geoarrow.wkt",
        ),
        column("js", list(StringArray::from(vec![r#"{"x": 1}"#, "[1, 2]"]))),
        column(
            "nested",
            structs([column("j", text(r#"{"y": 2}"#)), column("g", text("POINT(3 4)"))]),
        ),
    ]);
    let appended = ingest(&mut connection, &table, IngestMode::Append, rows).unwrap();
    assert_eq!(appended, Some(1));
    assert_eq!(
        query_string(
            &mut connection,
            &format!("SELECT TO_JSON_STRING(t) FROM `{table}` AS t")
        ),
        concat!(
            r#"{"id":1,"amount":"12.3","customer":{"id":null,"name":"Ada"},"tags":[],"#,
            r#""labels":["new"],"note":null,"origin":"adbc","code":"abcde","seen":null,"codes":[],"#,
            r#""j":{"a":[1,2.5],"b":1},"g":"POINT(1 2)","wkt":"POINT(1   2)","js":[{"x":1},[1,2]],"#,
            r#""nested":{"j":{"y":2},"g":"POINT(3 4)"}}"#
        )
    );
}

/// Ingests one batch and then fails: with a reader error, or by cancelling the statement and
/// offering another batch. In between, another connection commits a row of 99.
fn failed_ingest(connection: &mut BigQueryConnection, table: &str, mode: IngestMode, cancel: bool) -> Error {
    // Nullable, as the table's column must be for a `replace` to truncate it.
    let row = || batch_of([column("id", Int64Array::from(vec![5]))]);
    let mut ingest = connection.new_statement().unwrap();
    set_option(&mut ingest, OptionStatement::TargetTable, table.to_owned());
    set_option(&mut ingest, OptionStatement::IngestMode, mode);
    let cancel = cancel.then(|| ingest.get_cancel_handle());
    let insert = format!("INSERT INTO `{table}` VALUES (99)");
    let failure = std::iter::once_with(move || {
        // On another thread, because this one is inside the driver's runtime.
        let interfere = move || {
            execute_sql(&mut connect_with_dataset(), &insert);
            match cancel {
                Some(cancel) => cancel
                    .try_cancel()
                    .map(|()| row())
                    .map_err(|error| ArrowError::ExternalError(Box::new(error))),
                None => Err(ArrowError::ComputeError("the source broke".to_owned())),
            }
        };
        std::thread::spawn(interfere).join().unwrap()
    });
    let batches = std::iter::once(Ok(row())).chain(failure);
    ingest
        .bind_stream(Box::new(RecordBatchIterator::new(batches, row().schema())))
        .unwrap();
    ingest.execute_update().unwrap_err()
}

/// A failed `create` leaves its table to append retries and other writers, and a failed `replace`
/// leaves the old rows: the TRUNCATE waits until every row is on the finalized stream.
#[test]
#[ignore = "requires Google Cloud ADC and write access to the integration project scratch dataset"]
fn failed_ingests_commit_no_rows() {
    let mut connection = connect_with_dataset();
    for (cancel, status) in [(false, Status::InvalidData), (true, Status::Cancelled)] {
        let table = scratch_table("failed_ingest");
        let _drop_table = DropTable::table(&table);
        let ids = format!("SELECT TO_JSON_STRING(ARRAY_AGG(id ORDER BY id)) FROM `{table}`");

        let failure = failed_ingest(&mut connection, &table, IngestMode::Create, cancel);
        assert_eq!(failure.status, status, "{failure}");
        assert!(failure.message.contains("committed no rows"), "{failure}");
        assert!(failure.message.contains("adbc.ingest.mode.append"), "{failure}");
        assert_eq!(query_string(&mut connection, &ids), "[99]");

        let retry = ingest(&mut connection, &table, IngestMode::Append, int64_batch("id", vec![2]));
        assert_eq!(retry.unwrap(), Some(1));
        let failure = failed_ingest(&mut connection, &table, IngestMode::Replace, cancel);
        assert_eq!(failure.status, status, "{failure}");
        assert_eq!(query_string(&mut connection, &ids), "[2,99,99]");
    }
}
