use std::collections::HashMap;

use adbc_core::error::Status;
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use serde_json::{Value as JsonValue, json};

use super::load_schema;
use crate::arrow_ipc_bigquery::encode_schema_fixture;
use crate::test_support::arrow::bigquery_typed;
use crate::types::ARROW_EXTENSION_NAME_KEY;

fn field(name: &str, physical_type: DataType, logical_type: &str) -> Field {
    bigquery_typed(Field::new(name, physical_type, true), logical_type)
}

/// The load job's schema fields for a seed declaring `fields`, as the JSON the job sends.
fn load_fields(fields: Vec<Field>) -> JsonValue {
    let schema = load_schema(&encode_schema_fixture(&Schema::new(fields))).unwrap();
    serde_json::to_value(schema.fields).unwrap()
}

/// One nullable load column of `type`, with `parameters` such as a precision.
fn column(name: &str, r#type: &str, parameters: &[(&str, &str)]) -> JsonValue {
    let mut column = json!({"name": name, "type": r#type, "mode": "NULLABLE"});
    for &(key, value) in parameters {
        column[key] = value.into();
    }
    column
}

/// dbt's `column_types` reach the load job exactly as declared, parameters included and absent
/// parameters left absent, whatever Arrow type dbt inferred; nothing in the CSV is parsed. dbt's
/// BigQuery type aliases are canonicalized.
#[test]
fn declared_column_types_become_the_load_schema_exactly() {
    let fields = load_fields(vec![
        field("id", DataType::Utf8, "int64"),
        field("amount", DataType::Utf8, "numeric(12, 2)"),
        field("whole", DataType::Utf8, "numeric(8)"),
        field("plain", DataType::Utf8, "numeric"),
        field("aliased", DataType::Utf8, "decimal(20,4)"),
        field("widest", DataType::Utf8, "bignumeric(76, 38)"),
        field("huge", DataType::Utf8, "bignumeric"),
        field("happened_at", DataType::Utf8, "timestamp"),
        field("day", DataType::Utf8, "date"),
        field("active", DataType::Utf8, "boolean"),
        field("label", DataType::Int64, "string(100)"),
        field("payload", DataType::Utf8, "bytes(16)"),
        field("duration", DataType::Utf8, "interval"),
        field("text_value", DataType::Int64, "text"),
        field("float_value", DataType::Utf8, "float"),
        field("integer_value", DataType::Utf8, "integer"),
    ]);
    assert_eq!(
        fields,
        json!([
            column("id", "INTEGER", &[]),
            column("amount", "NUMERIC", &[("precision", "12"), ("scale", "2")]),
            column("whole", "NUMERIC", &[("precision", "8")]),
            column("plain", "NUMERIC", &[]),
            column("aliased", "NUMERIC", &[("precision", "20"), ("scale", "4")]),
            column("widest", "BIGNUMERIC", &[("precision", "76"), ("scale", "38")]),
            column("huge", "BIGNUMERIC", &[]),
            column("happened_at", "TIMESTAMP", &[]),
            column("day", "DATE", &[]),
            column("active", "BOOLEAN", &[]),
            column("label", "STRING", &[("maxLength", "100")]),
            column("payload", "BYTES", &[("maxLength", "16")]),
            column("duration", "INTERVAL", &[]),
            column("text_value", "STRING", &[]),
            column("float_value", "FLOAT", &[]),
            column("integer_value", "INTEGER", &[]),
        ])
    );
}

/// A column without `column_types` takes the type its Arrow type implies, including extension
/// types, a decimal's own parameters and its nullability. An undeclared `Decimal256(76, 38)`
/// carries values up to about 5.79e38, which a declared `BIGNUMERIC(76, 38)` (38 integer digits)
/// would refuse, so it loads as a plain BIGNUMERIC.
#[test]
fn undeclared_columns_take_the_type_their_arrow_type_implies() {
    let extension_field = |name: &str, data_type: DataType, extension: &str| {
        Field::new(name, data_type, true).with_metadata(HashMap::from([(
            ARROW_EXTENSION_NAME_KEY.to_owned(),
            extension.to_owned(),
        )]))
    };
    let fields = load_fields(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("active", DataType::Boolean, true),
        Field::new("day", DataType::Date32, true),
        Field::new("text", DataType::Utf8, true),
        field("overridden_text", DataType::Int64, "string"),
        Field::new("amount", DataType::Decimal128(10, 2), true),
        Field::new(
            "local_time",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("".into())),
            true,
        ),
        extension_field("document", DataType::LargeUtf8, "arrow.json"),
        extension_field("location", DataType::Utf8View, "geoarrow.wkt"),
        Field::new("widest", DataType::Decimal256(76, 38), true),
    ]);
    assert_eq!(
        fields,
        json!([
            {"name": "id", "type": "INTEGER", "mode": "REQUIRED"},
            column("active", "BOOLEAN", &[]),
            column("day", "DATE", &[]),
            column("text", "STRING", &[]),
            column("overridden_text", "STRING", &[]),
            column("amount", "NUMERIC", &[("precision", "10"), ("scale", "2")]),
            column("local_time", "DATETIME", &[]),
            column("document", "JSON", &[]),
            column("location", "GEOGRAPHY", &[]),
            column("widest", "BIGNUMERIC", &[]),
        ])
    );
}

#[test]
fn malformed_type_parameters_are_rejected() {
    for (logical_type, status) in [
        ("NUMERIC()", Status::NotImplemented),
        ("NUMERIC(1, 2, 3)", Status::NotImplemented),
        ("STRING(0)", Status::NotImplemented),
        ("STRING<INT64>", Status::NotImplemented),
        ("BYTES(-1)", Status::NotImplemented),
        ("DATE(10)", Status::NotImplemented),
        ("ARRAY<INT64>", Status::NotImplemented),
        ("NUMERIC(0)", Status::InvalidArguments),
        ("NUMERIC(40, 2)", Status::InvalidArguments),
        ("NUMERIC(5, 6)", Status::InvalidArguments),
        ("BIGNUMERIC(77, 38)", Status::InvalidArguments),
    ] {
        let schema = Schema::new(vec![field("value", DataType::Utf8, logical_type)]);
        let error = load_schema(&encode_schema_fixture(&schema)).unwrap_err();
        assert_eq!(error.status, status, "{logical_type}: {}", error.message);
    }
}
