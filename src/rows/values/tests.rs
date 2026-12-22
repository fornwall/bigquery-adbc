use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal128Type, Decimal256Type, Float64Type, Int64Type, IntervalMonthDayNanoType,
    Time64MicrosecondType, TimestampMicrosecondType,
};
use arrow_buffer::{IntervalMonthDayNano, i256};
use arrow_schema::Schema;

use crate::rest::model::TableFieldSchema;
use crate::rows::read_rows;
use crate::test_support::schema::{field, field_mode, range_field, record, table_schema};
use crate::types::schema::convert_schema;

use super::*;

/// Converts rows, each the JSON of its cells, starting at row 2048 of the result.
fn convert_to(schema: Schema, rows: &[&[&str]]) -> Result<RecordBatch, String> {
    let row = |cells: &&[&str]| {
        let cells: Vec<_> = cells.iter().map(|cell| format!(r#"{{"v":{cell}}}"#)).collect();
        format!(r#"{{"f":[{}]}}"#, cells.join(","))
    };
    let json = format!("[{}]", rows.iter().map(row).collect::<Vec<_>>().join(","));
    let rows = read_rows(json.as_bytes()).unwrap().pop().unwrap_or_default();
    rest_rows_to_record_batch(&rows, 2048, schema.into(), &CancelFlag::default()).map_err(|error| error.to_string())
}

fn convert<const N: usize>(fields: [TableFieldSchema; N], rows: &[&[&str]]) -> Result<RecordBatch, String> {
    let schema = convert_schema(&table_schema(fields)).unwrap();
    convert_to(schema.as_ref().clone(), rows)
}

/// Every column type from the wire to the Arrow column its converted field declares, with a NULL in
/// the row after it.
#[test]
fn decodes_every_column_type_beside_a_null() {
    let columns = [
        (field("text", "STRING"), r#""é🦀""#),
        (field("data", "BYTES"), r#""AQID""#),
        (field("number", "INT64"), r#""-7""#),
        (field("float", "FLOAT64"), r#""Infinity""#),
        (field("flag", "BOOL"), r#""true""#),
        (field("moment", "TIMESTAMP"), r#""1593676800123456""#),
        (field("date", "DATE"), r#""2020-07-02""#),
        (field("time", "TIME"), r#""12:34:56.789012""#),
        (field("datetime", "DATETIME"), r#""2020-07-02T12:34:56.789012""#),
        (field("numeric", "NUMERIC"), r#""123.45""#),
        // One digit past the declared precision of 76. Storage Read delivers it too.
        (
            field("bignumeric", "BIGNUMERIC"),
            r#""-578960446186580977117854925043439539266.34992332820282019728792003956564819968""#,
        ),
        (field("duration", "INTERVAL"), r#""1-2 3 4:05:06.007008009""#),
        (field("geography", "GEOGRAPHY"), r#""POINT(1 2)""#),
        (field("json", "JSON"), r#""{\"key\":true}""#),
        (range_field("dates", "DATE"), r#""[1970-01-01, 1970-01-03)""#),
        (
            range_field("datetimes", "DATETIME"),
            r#""[1970-01-01T00:00:01.123456, UNBOUNDED)""#,
        ),
        (range_field("timestamps", "TIMESTAMP"), r#""[1000001, 2123456)""#),
        (
            record("anonymous", "RECORD", [field("", "INT64"), field("", "STRING")]),
            r#"{"f":[{"v":"11"},{"v":"second"}]}"#,
        ),
        (
            field_mode("numbers", "INT64", "REPEATED"),
            r#"[{"v":"1"},{"v":null},{"v":"3"}]"#,
        ),
    ];
    let values = columns.each_ref().map(|(_, cell)| *cell);
    let nulls = ["null"; 19];
    let batch = convert(columns.map(|(field, _)| field), &[&values, &nulls]).unwrap();

    let column = |name: &str| batch.column_by_name(name).unwrap();
    let string = |name: &str| column(name).as_string::<i32>().value(0);
    let micros = |array: &ArrayRef| array.as_primitive::<TimestampMicrosecondType>().value(0);
    assert_eq!(string("text"), "é🦀");
    assert_eq!(column("data").as_binary::<i32>().value(0), &[1, 2, 3]);
    assert_eq!(column("number").as_primitive::<Int64Type>().value(0), -7);
    assert_eq!(column("float").as_primitive::<Float64Type>().value(0), f64::INFINITY);
    assert!(column("flag").as_boolean().value(0));
    assert_eq!(micros(column("moment")), 1_593_676_800_123_456);
    assert_eq!(column("date").as_primitive::<Date32Type>().value(0), 18_445);
    assert_eq!(
        column("time").as_primitive::<Time64MicrosecondType>().value(0),
        45_296_789_012
    );
    assert_eq!(micros(column("datetime")), 1_593_693_296_789_012);
    assert_eq!(
        column("numeric").as_primitive::<Decimal128Type>().value_as_string(0),
        "123.450000000"
    );
    assert_eq!(
        column("bignumeric").as_primitive::<Decimal256Type>().value(0),
        i256::MIN
    );
    assert_eq!(
        column("duration").as_primitive::<IntervalMonthDayNanoType>().value(0),
        IntervalMonthDayNano::new(14, 3, 14_706_007_008_009)
    );
    assert_eq!(string("geography"), "POINT(1 2)");
    assert_eq!(string("json"), r#"{"key":true}"#);

    let dates = column("dates").as_struct();
    assert_eq!(dates.column(0).as_primitive::<Date32Type>().value(0), 0);
    assert_eq!(dates.column(1).as_primitive::<Date32Type>().value(0), 2);
    let datetimes = column("datetimes").as_struct();
    assert_eq!(micros(datetimes.column(0)), 1_123_456);
    assert!(datetimes.column(1).is_null(0));
    let timestamps = column("timestamps").as_struct();
    assert_eq!(micros(timestamps.column(0)), 1_000_001);
    assert_eq!(micros(timestamps.column(1)), 2_123_456);

    let anonymous = column("anonymous").as_struct();
    assert_eq!(anonymous.column(0).as_primitive::<Int64Type>().value(0), 11);
    assert_eq!(anonymous.column(1).as_string::<i32>().value(0), "second");
    let numbers = column("numbers").as_list::<i32>();
    assert_eq!(
        numbers.value(0).as_primitive::<Int64Type>().iter().collect::<Vec<_>>(),
        [Some(1), None, Some(3)]
    );

    // BigQuery has no NULL array.
    let (arrays, others) = batch.columns().split_last().unwrap();
    assert!(others.iter().all(|column| column.is_null(1)));
    assert!(arrays.is_valid(1) && arrays.as_list::<i32>().value(1).is_empty());
}

#[test]
fn builds_nested_and_repeated_arrays() {
    let children = [
        field_mode("id", "INT64", "REQUIRED"),
        field_mode("tags", "STRING", "REPEATED"),
    ];
    let records = TableFieldSchema {
        mode: "REPEATED".to_owned(),
        ..record("records", "RECORD", children)
    };
    let two = r#"[{"v":{"f":[{"v":"1"},{"v":[{"v":"a"},{"v":"b"}]}]}},{"v":{"f":[{"v":"2"},{"v":[]}]}}]"#;
    let one = r#"[{"v":{"f":[{"v":"3"},{"v":[{"v":"c"}]}]}}]"#;
    let batch = convert([records], &[&[two], &["[]"], &["null"], &[one]]).unwrap();

    let records = batch.column(0).as_list::<i32>();
    assert_eq!(records.value_offsets(), &[0, 2, 2, 2, 3]);
    assert_eq!(records.null_count(), 0);
    let structs = records.values().as_struct();
    assert_eq!(structs.column(0).as_primitive::<Int64Type>().values(), &[1, 2, 3]);
    let tags = structs.column(1).as_list::<i32>();
    assert_eq!(tags.value_offsets(), &[0, 2, 2, 3]);
    let tags = tags.values().as_string::<i32>().iter().flatten().collect::<Vec<_>>();
    assert_eq!(tags, ["a", "b", "c"]);
}

/// An `UNBOUNDED` or empty bound is a NULL bound, not a NULL range.
#[test]
fn an_unbounded_range_has_null_bounds() {
    let literals = [
        r#""[UNBOUNDED, UNBOUNDED)""#,
        r#""[UNBOUNDED, 1970-01-03)""#,
        r#"" [1970-01-01,UNBOUNDED) ""#,
        r#""[, )""#,
    ];
    let rows = literals.each_ref().map(std::slice::from_ref);
    let batch = convert([range_field("dates", "DATE")], &rows).unwrap();
    let ranges = batch.column(0).as_struct();
    assert_eq!(ranges.null_count(), 0);
    let bounds = |index: usize| {
        ranges
            .column(index)
            .as_primitive::<Date32Type>()
            .iter()
            .collect::<Vec<_>>()
    };
    assert_eq!(bounds(0), [None, None, Some(0), None]);
    assert_eq!(bounds(1), [None, Some(2), None, None]);
}

/// A failure names the path to the value and its row in the result, but never quotes the value,
/// which can be sensitive or megabytes long.
#[test]
fn a_failure_names_the_place_of_the_value() {
    const NULL: &str = "BigQuery returned a NULL for a REQUIRED field";
    let required = |name, kind| field_mode(name, kind, "REQUIRED");
    let repeated = |field| TableFieldSchema {
        mode: "REPEATED".to_owned(),
        ..field
    };
    let shipment = || record("shipment", "RECORD", [field("day", "DATE")]);
    let pair = || record("pair", "RECORD", [field("id", "INT64"), field("label", "STRING")]);
    let invalid = |kind| format!("the value is not a valid {kind}");
    for (field, valid, cell, path, reason) in [
        (field("n", "INT64"), r#""1""#, r#""secret""#, "", invalid("INT64")),
        (field("n", "INT64"), "1", "1.5", "", invalid("INT64")),
        (field("n", "INT64"), "null", "true", "", invalid("INT64")),
        (field("b", "BOOL"), "true", r#""TRUE""#, "", invalid("BOOL")),
        (field("b", "BYTES"), r#""""#, r#""secret""#, "", invalid("BYTES")),
        (
            field("s", "STRING"),
            r#""""#,
            r#"[{"v":"secret"}]"#,
            "",
            "expected the text of a STRING, not an array or object".to_owned(),
        ),
        (
            repeated(field("a", "STRING")),
            "[]",
            r#""secret""#,
            "",
            "expected an array".to_owned(),
        ),
        (
            repeated(field("a", "DATE")),
            r#"[{"v":"2020-01-01"},{"v":null}]"#,
            r#"[{"v":"2020-01-01"},{"v":"secret"}]"#,
            ", element 1",
            invalid("DATE"),
        ),
        (
            repeated(record("orders", "RECORD", [shipment()])),
            r#"[{"v":{"f":[{"v":{"f":[{"v":"2026-09-17"}]}}]}}]"#,
            r#"[{"v":{"f":[{"v":{"f":[{"v":"secret"}]}}]}}]"#,
            ", element 0, field \"shipment\", field \"day\"",
            invalid("DATE"),
        ),
        (
            pair(),
            "null",
            r#""secret""#,
            "",
            "expected an object of 2 values".to_owned(),
        ),
        (
            pair(),
            "null",
            r#"{"f":[{"v":"1"}]}"#,
            "",
            "expected an object of 2 values".to_owned(),
        ),
        (
            pair(),
            "null",
            r#"{"f":[{"v":"1"},{"v":"2"},{"v":"3"}]}"#,
            "",
            "expected an object of 2 values".to_owned(),
        ),
        (
            range_field("r", "DATE"),
            "null",
            r#""""#,
            "",
            "expected a RANGE of 2 values".to_owned(),
        ),
        (
            range_field("r", "DATE"),
            "null",
            r#""[1970-01-01, 1970-01-03]""#,
            "",
            "expected a RANGE of 2 values".to_owned(),
        ),
        (
            range_field("r", "DATE"),
            "null",
            r#""[1970-01-01)""#,
            "",
            "expected a RANGE of 2 values".to_owned(),
        ),
        // A bound has the grammar and the calendar of its element type.
        (
            range_field("r", "TIMESTAMP"),
            "null",
            r#""[UNBOUNDED, 253402300800000000)""#,
            ", field \"end\"",
            invalid("TIMESTAMP"),
        ),
        (required("n", "INT64"), "1", "null", "", NULL.to_owned()),
        // The fields of a NULL record are absent rather than NULL.
        (
            record("r", "RECORD", [required("child", "INT64")]),
            "null",
            r#"{"f":[{"v":null}]}"#,
            ", field \"child\"",
            NULL.to_owned(),
        ),
    ] {
        let name = field.name.clone();
        convert([field.clone()], &[&[valid]]).unwrap();
        assert_eq!(
            convert([field], &[&[valid], &[cell], &[cell]]).unwrap_err(),
            format!("Parser error: failed to decode BigQuery result row 2049, column {name:?}{path}: {reason}"),
            "{cell}"
        );
    }

    let two = || [field("a", "INT64"), field("b", "STRING")];
    for cells in [&["1"][..], &["1", "2", "3"]] {
        assert_eq!(
            convert(two(), &[&["1", "2"], cells]).unwrap_err(),
            "Parser error: failed to decode BigQuery result row 2049: expected an object of 2 values"
        );
    }
}

/// A string column is checked as UTF-8 only once, as a whole.
#[test]
fn a_failure_names_the_row_that_is_not_utf8() {
    let schema = convert_schema(&table_schema([field("s", "STRING")])).unwrap();
    // The first two are only valid together.
    for (cells, row) in [([&b"\xc3"[..], b"\xa9", b""], 0), ([b"", b"a", b"\xff"], 2)] {
        let cells = cells.map(|cell| [br#"{"f":[{"v":""#, cell, br#""}]}"#].concat());
        let json = [b"[", cells.join(&b","[..]).as_slice(), b"]"].concat();
        let rows = read_rows(&json).unwrap().pop().unwrap();
        let error = rest_rows_to_record_batch(&rows, 0, schema.clone(), &CancelFlag::default()).unwrap_err();
        let expected = format!("result row {row}, column \"s\": the value is not UTF-8");
        assert!(error.to_string().ends_with(&expected), "{error}");
    }
}

#[test]
fn preserves_row_count_for_zero_column_batches() {
    for rows in [&[][..], &[&[][..]; 3]] {
        let batch = convert([], rows).unwrap();
        assert_eq!((batch.num_columns(), batch.num_rows()), (0, rows.len()));
    }
}

#[test]
fn a_cancelled_conversion_yields_no_batch() {
    let schema = convert_schema(&table_schema([field("value", "INT64")])).unwrap();
    let cancellation = CancelFlag::default();
    cancellation.set();
    let error = rest_rows_to_record_batch(&RestRows::default(), 0, schema, &cancellation).unwrap_err();
    assert!(error.to_string().contains("was cancelled"), "{error}");
}

/// Anything but a type that schema conversion produces is a defect here, reported rather than
/// decoded wrongly.
#[test]
fn refuses_columns_schema_conversion_cannot_produce() {
    for data_type in [
        DataType::Decimal128(10, 2),
        DataType::Decimal256(20, 4),
        DataType::Int32,
    ] {
        let schema = Schema::new(vec![Field::new("column", data_type, true)]);
        let error = convert_to(schema, &[&["1"]]).unwrap_err();
        assert!(error.contains("no REST decoder for Arrow type"), "{error}");
    }
}
