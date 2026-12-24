use adbc_core::error::Status;
use arrow_schema::{IntervalUnit, TimeUnit};

use crate::test_support::arrow::range_bounds;
use crate::test_support::schema::{decimal, field, field_mode, range_field, record, table_schema};
use crate::types::decimal::{BIGNUMERIC_PRECISION, BIGNUMERIC_SCALE, NUMERIC_PRECISION, NUMERIC_SCALE};

use super::*;
use crate::test_support::errors::assert_failure;

/// One metadata value of a converted field, as the `&str` every assertion compares against.
fn meta<'a>(field: &'a Field, key: &str) -> Option<&'a str> {
    field.metadata().get(key).map(String::as_str)
}

#[test]
fn converts_every_type_but_struct() {
    let micros = |zone: Option<&str>| DataType::Timestamp(TimeUnit::Microsecond, zone.map(Into::into));
    let range = |bound| DataType::Struct(range_bounds(bound));
    let numeric = DataType::Decimal128(NUMERIC_PRECISION, NUMERIC_SCALE);
    let bignumeric = DataType::Decimal256(BIGNUMERIC_PRECISION, BIGNUMERIC_SCALE);
    for (column, data_type, extension) in [
        (field("STRING", "STRING"), DataType::Utf8, None),
        (field("BYTES", "BYTES"), DataType::Binary, None),
        (field("INT64", "INTEGER"), DataType::Int64, None),
        (field("FLOAT64", "FLOAT"), DataType::Float64, None),
        (field("BOOL", "BOOLEAN"), DataType::Boolean, None),
        (field("TIMESTAMP", "TIMESTAMP"), micros(Some("UTC")), None),
        (field("DATE", "DATE"), DataType::Date32, None),
        (field("TIME", "TIME"), DataType::Time64(TimeUnit::Microsecond), None),
        (field("DATETIME", "DATETIME"), micros(None), None),
        (field("NUMERIC", "NUMERIC"), numeric, None),
        (field("BIGNUMERIC", "BIGNUMERIC"), bignumeric, None),
        (
            field("INTERVAL", "INTERVAL"),
            DataType::Interval(IntervalUnit::MonthDayNano),
            None,
        ),
        (field("GEOGRAPHY", "GEOGRAPHY"), DataType::Utf8, Some("geoarrow.wkt")),
        (field("JSON", "JSON"), DataType::Utf8, Some("arrow.json")),
        (range_field("RANGE<DATE>", "DATE"), range(DataType::Date32), None),
        (range_field("RANGE<DATETIME>", "DATETIME"), range(micros(None)), None),
        (
            range_field("RANGE<TIMESTAMP>", "TIMESTAMP"),
            range(micros(Some("UTC"))),
            None,
        ),
    ] {
        let converted = convert_field(&column).unwrap();
        assert_eq!(converted.data_type(), &data_type, "{}", column.name);
        // Each column is named after its GoogleSQL type.
        assert_eq!(meta(&converted, metadata::TYPE), Some(column.name.as_str()));
        assert_eq!(meta(&converted, "ARROW:extension:name"), extension, "{}", column.name);
        assert!(converted.is_nullable());
    }
    let required = convert_field(&field_mode("id", "INT64", "REQUIRED")).unwrap();
    assert!(!required.is_nullable());
}

/// A STRUCT's rich type is a GoogleSQL literal a consumer may use in a CAST, so child names are
/// quoted identifiers with string-literal escapes: the backslash is doubled before the backtick,
/// or a name ending in a backslash would escape the closing backtick. BigQuery's flexible column
/// names admit neither character, so this checks the escaping, not a reachable decode.
#[test]
fn escapes_struct_child_names() {
    let table = table_schema([record(
        "r",
        "RECORD",
        [field("a\\", "INT64"), field("b`c", "INT64"), field("d\\`e", "INT64")],
    )]);
    let schema = convert_schema(&table).unwrap();
    assert_eq!(
        meta(schema.field(0), metadata::TYPE),
        Some("STRUCT<`a\\\\` INT64, `b\\`c` INT64, `d\\\\\\`e` INT64>")
    );
}

/// Each property is published where BigQuery reported a value, as BigQuery spells it: dbt 2.0 parses
/// `Type`, `Repeated` and `Description`. The properties of a repeated column are on the list, and what
/// describes one value, such as the CRS of a GEOGRAPHY, on its item.
#[test]
fn a_column_publishes_what_bigquery_reported() {
    let tags = |names: &[&str]| {
        let names = names.iter().map(ToString::to_string).collect();
        Some(crate::rest::model::PolicyTagList { names })
    };
    let schema = convert_schema(&table_schema([
        TableFieldSchema {
            max_length: 32,
            collation: Some(serde_json::json!("und:ci")),
            policy_tags: tags(&["projects/p/1", "projects/p/2"]),
            ..field("text", "STRING")
        },
        // An empty collation and an empty tag list say nothing.
        TableFieldSchema {
            collation: Some(serde_json::json!("")),
            policy_tags: tags(&[]),
            ..field("plain", "BYTES")
        },
        TableFieldSchema {
            max_length: 16,
            ..field_mode("names", "STRING", "REPEATED")
        },
        TableFieldSchema {
            description: Some("a payload".to_owned()),
            ..record(
                "payload",
                "RECORD",
                [
                    field_mode("id", "INTEGER", "REQUIRED"),
                    field_mode("places", "GEOGRAPHY", "REPEATED"),
                ],
            )
        },
    ]))
    .unwrap();
    let item = |field: &Field| match field.data_type() {
        DataType::List(item) => item.clone(),
        other => panic!("a repeated column is a list, not {other}"),
    };
    let DataType::Struct(members) = schema.field(3).data_type() else {
        panic!("a RECORD is a struct");
    };
    assert!(!members[0].is_nullable());

    for (field, published) in [
        (
            schema.field(0),
            &[
                ("Type", "STRING"),
                ("MaxLength", "32"),
                ("Collation", "und:ci"),
                ("PolicyTags", r#"{"names":["projects/p/1","projects/p/2"]}"#),
                (metadata::TYPE, "STRING"),
                (metadata::MAX_LENGTH, "32"),
            ][..],
        ),
        (schema.field(1), &[("Type", "BYTES"), (metadata::TYPE, "BYTES")]),
        (
            schema.field(2),
            &[
                ("Type", "STRING"),
                ("Repeated", "true"),
                ("MaxLength", "16"),
                (metadata::TYPE, "ARRAY<STRING>"),
                (metadata::MAX_LENGTH, "16"),
            ],
        ),
        (&item(schema.field(2)), &[(metadata::TYPE, "STRING")]),
        (
            schema.field(3),
            &[
                ("Type", "RECORD"),
                ("Description", "a payload"),
                (metadata::TYPE, "STRUCT<`id` INT64, `places` ARRAY<GEOGRAPHY>>"),
            ],
        ),
        (&members[0], &[("Type", "INTEGER"), (metadata::TYPE, "INT64")]),
        (
            &members[1],
            &[
                ("Type", "GEOGRAPHY"),
                ("Repeated", "true"),
                (metadata::TYPE, "ARRAY<GEOGRAPHY>"),
            ],
        ),
        (
            &item(&members[1]),
            &[
                (metadata::TYPE, "GEOGRAPHY"),
                ("ARROW:extension:name", "geoarrow.wkt"),
                (
                    "ARROW:extension:metadata",
                    r#"{"crs":"EPSG:4326","crs_type":"authority_code","edges":"spherical"}"#,
                ),
            ],
        ),
    ] {
        let published = Metadata::from_iter(published.iter().copied());
        assert_eq!(field.metadata(), &published, "{}", field.name());
    }
}

/// A table's schema converts to what reading the table returns. Query results report every
/// decimal without its declared shape, so a declared one converts to the same full type, and
/// clients that bind a scan from `GetTableSchema` and check the stream against it agree. The
/// declared shape moves to metadata; BigQuery omits a zero scale (`NUMERIC(10)`).
#[test]
fn a_declared_decimal_shape_is_metadata() {
    let schema = convert_schema(&table_schema([
        decimal(field("numeric", "NUMERIC"), 10, 2),
        decimal(field("integral", "NUMERIC"), 10, 0),
        decimal(field("bignumeric", "BIGNUMERIC"), 20, 4),
        field("plain", "NUMERIC"),
    ]))
    .unwrap();
    let numeric = DataType::Decimal128(NUMERIC_PRECISION, NUMERIC_SCALE);
    let bignumeric = DataType::Decimal256(BIGNUMERIC_PRECISION, BIGNUMERIC_SCALE);
    for (index, data_type, shape) in [
        (0, &numeric, Some(("10", "2"))),
        (1, &numeric, Some(("10", "0"))),
        (2, &bignumeric, Some(("20", "4"))),
        (3, &numeric, None),
    ] {
        let field = schema.field(index);
        assert_eq!(field.data_type(), data_type, "{}", field.name());
        let declared = meta(field, metadata::PRECISION).zip(meta(field, metadata::SCALE));
        assert_eq!(declared, shape, "{}", field.name());
    }
}

/// `get_objects` spells a column's type without converting it; the literal must be the one the
/// converted field carries, and `None` once any nested type is unimplemented.
#[test]
fn a_type_literal_matches_the_field_metadata() {
    let nested = TableFieldSchema {
        fields: vec![
            field_mode("ids", "INTEGER", "REPEATED"),
            range_field("period", "DATETIME"),
            record("inner", "RECORD", [field("flag", "BOOLEAN")]),
        ],
        ..field_mode("record", "RECORD", "REPEATED")
    };
    let columns = [
        field("ratio", "FLOAT"),
        field_mode("tags", "STRING", "REPEATED"),
        range_field("window", "TIMESTAMP"),
        nested,
    ];
    let schema = convert_schema(&table_schema(columns.clone())).unwrap();
    for (column, converted) in columns.iter().zip(schema.fields()) {
        assert_eq!(
            googlesql_type_literal(column).as_deref(),
            meta(converted, metadata::TYPE),
            "{}",
            column.name
        );
    }
    assert_eq!(
        googlesql_type_literal(&columns[3]).as_deref(),
        Some(
            "ARRAY<STRUCT<`ids` ARRAY<INT64>, `period` RANGE<DATETIME>, `inner` STRUCT<`flag` \
             BOOL>>>"
        )
    );

    assert_eq!(googlesql_type_literal(&field("mystery", "FOREIGN")), None);
    assert_eq!(
        googlesql_type_literal(&record("outer", "STRUCT", [field("mystery", "FOREIGN")])),
        None
    );
    assert_eq!(googlesql_type_literal(&range_field("period", "INT64")), None);
}

#[test]
fn a_field_that_makes_no_sense_is_refused() {
    for (column, fragments) in [
        (
            field("missing", "RANGE"),
            ["\"missing\"", "is missing its element type"],
        ),
        (
            range_field("unsupported", "STRING"),
            ["\"unsupported\"", "unsupported element type STRING"],
        ),
        (
            field_mode("value", "STRING", "UNKNOWN"),
            ["\"value\"", "unknown mode \"UNKNOWN\""],
        ),
    ] {
        let error = convert_field(&column).unwrap_err();
        assert_failure(&error, Status::InvalidData, &fragments);
    }
}

/// A temporal column declaring more sub-second digits than Arrow's microsecond type holds would
/// decode wrongly, so it is refused, as on the parameter path, with an error naming the CAST that
/// makes it readable.
#[test]
fn sub_microsecond_temporal_columns_are_refused() {
    let precise = |kind: &str, precision: serde_json::Value| TableFieldSchema {
        timestamp_precision: Some(precision),
        ..field(format!("{}_column", kind.to_lowercase()), kind)
    };

    for kind in ["TIMESTAMP", "DATETIME", "TIME"] {
        // BigQuery spells an int64 as a JSON string; a number is accepted the same way.
        for precision in [serde_json::json!("12"), serde_json::json!(9)] {
            let failure = convert_schema(&table_schema([precise(kind, precision.clone())]))
                .expect_err(&format!("{kind} {precision}"));
            assert_failure(
                &failure,
                Status::NotImplemented,
                &["at most microsecond precision", &format!("CAST it to {kind}(6)")],
            );
        }
    }

    // Six digits or fewer is exactly what the canonical type holds, and a precision spelled as
    // something other than an integer declares nothing.
    for precision in [
        serde_json::json!("6"),
        serde_json::json!(0),
        serde_json::json!("not a number"),
    ] {
        let schema = convert_schema(&table_schema([precise("TIMESTAMP", precision.clone())]))
            .unwrap_or_else(|failure| panic!("{precision}: {failure}"));
        assert_eq!(
            schema.field(0).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
        );
    }
}
