use std::slice;
use std::sync::Arc;

use adbc_core::error::Status;
use arrow_schema::{DataType, Field, IntervalUnit, Schema, TimeUnit};

use super::*;
use crate::metadata::{MAX_LENGTH, PRECISION, SCALE, TYPE};
use crate::test_support::arrow::range_bounds;
use crate::test_support::errors::assert_failure;
use crate::test_support::schema::{decimal, field, field_mode, record, table_schema};
use crate::types::MAX_SCHEMA_NESTING_DEPTH;

const ORDERS: TableId<'static> = TableId {
    project_id: "project",
    dataset_id: "dataset",
    table_id: "orders",
};

fn created_table(fields: Vec<Field>) -> Result<TableSchema> {
    arrow_schema_to_bigquery(&normalize_schema(&Schema::new(fields))?)
}

/// `x` with `metadata`.
fn x(data_type: DataType, metadata: &[(&str, &str)]) -> Field {
    let mut field = Field::new("x", data_type, true);
    for &(key, value) in metadata {
        field.metadata_mut().insert(key, value);
    }
    field
}

fn list(data_type: DataType) -> DataType {
    DataType::new_list(data_type, true)
}

fn item(data_type: DataType) -> Arc<Field> {
    Arc::new(Field::new("item", data_type, true))
}

fn structure(fields: Vec<Field>) -> DataType {
    DataType::Struct(fields.into())
}

fn timestamp(unit: TimeUnit) -> DataType {
    DataType::Timestamp(unit, Some("UTC".into()))
}

/// The column that each Arrow type creates, as DDL, and the type its values are converted to.
#[test]
fn arrow_types_have_a_column_type() {
    use DataType::{Binary, Boolean, Date32, Decimal32, Decimal64, Decimal128, Decimal256, Duration, Int64, Utf8};

    let days = DataType::Struct(range_bounds(Date32));
    let interval = || DataType::Interval(IntervalUnit::MonthDayNano);
    let numeric = [(TYPE, "NUMERIC"), (PRECISION, "10"), (SCALE, "2")];
    let bignumeric = [(TYPE, "BIGNUMERIC"), (PRECISION, "10"), (SCALE, "2")];
    let numerics = [(TYPE, "ARRAY<NUMERIC>"), (PRECISION, "10"), (SCALE, "2")];
    for (field, normalized, column) in [
        (
            x(DataType::LargeList(item(DataType::Int32)), &[]),
            list(Int64),
            "ARRAY<INT64>",
        ),
        (
            x(DataType::ListView(item(DataType::LargeUtf8)), &[]),
            list(Utf8),
            "ARRAY<STRING>",
        ),
        (
            x(DataType::LargeListView(item(DataType::UInt32)), &[]),
            list(Int64),
            "ARRAY<INT64>",
        ),
        (
            x(DataType::FixedSizeList(item(Boolean), 3), &[]),
            list(Boolean),
            "ARRAY<BOOL>",
        ),
        (
            x(structure(vec![Field::new("select", DataType::Int8, false)]), &[]),
            structure(vec![Field::new("select", Int64, false)]),
            "STRUCT<`select` INT64 NOT NULL>",
        ),
        // Every interval but this one is rewritten.
        (
            x(DataType::Interval(IntervalUnit::YearMonth), &[]),
            DataType::Interval(IntervalUnit::YearMonth),
            "INTERVAL",
        ),
        (
            x(DataType::Interval(IntervalUnit::DayTime), &[]),
            interval(),
            "INTERVAL",
        ),
        (
            x(list(Duration(TimeUnit::Second)), &[]),
            list(interval()),
            "ARRAY<INTERVAL>",
        ),
        // A decimal takes NUMERIC if it fits.
        (x(Decimal32(3, 2), &[]), Decimal128(3, 2), "NUMERIC(3, 2)"),
        (x(Decimal64(2, -3), &[]), Decimal128(5, 0), "NUMERIC(5, 0)"),
        (x(Decimal128(38, 20), &[]), Decimal256(38, 20), "BIGNUMERIC(38, 20)"),
        (x(Decimal256(38, 9), &[]), Decimal128(38, 9), "NUMERIC(38, 9)"),
        (
            x(Decimal256(38, 9), &[(TYPE, "BIGNUMERIC")]),
            Decimal256(38, 9),
            "BIGNUMERIC(38, 9)",
        ),
        (
            x(list(Decimal256(38, 9)), &[(TYPE, "ARRAY<BIGNUMERIC>")]),
            list(Decimal256(38, 9)),
            "ARRAY<BIGNUMERIC(38, 9)>",
        ),
        // Reading plain BIGNUMERIC returns values that BIGNUMERIC(76, 38) would refuse.
        (x(Decimal256(76, 38), &[]), Decimal256(76, 38), "BIGNUMERIC"),
        (
            x(list(Decimal256(76, 38)), &[]),
            list(Decimal256(76, 38)),
            "ARRAY<BIGNUMERIC>",
        ),
        (x(Decimal256(75, 38), &[]), Decimal256(75, 38), "BIGNUMERIC(75, 38)"),
        // As `GetTableSchema` reports a column with parameters.
        (x(Decimal128(38, 9), &numeric), Decimal128(10, 2), "NUMERIC(10, 2)"),
        (
            x(Decimal256(76, 38), &bignumeric),
            Decimal256(10, 2),
            "BIGNUMERIC(10, 2)",
        ),
        (
            x(list(Decimal128(38, 9)), &numerics),
            list(Decimal128(10, 2)),
            "ARRAY<NUMERIC(10, 2)>",
        ),
        (x(Utf8, &[(MAX_LENGTH, "32")]), Utf8, "STRING(32)"),
        (x(Binary, &[(MAX_LENGTH, "64")]), Binary, "BYTES(64)"),
        (x(list(Utf8), &[(MAX_LENGTH, "16")]), list(Utf8), "ARRAY<STRING(16)>"),
        // What an item says of itself counts.
        (
            x(
                DataType::List(Arc::new(x(Utf8, &[(MAX_LENGTH, "8")]))),
                &[(MAX_LENGTH, "16")],
            ),
            list(Utf8),
            "ARRAY<STRING(8)>",
        ),
        (x(days.clone(), &[(TYPE, "RANGE<DATE>")]), days.clone(), "RANGE<DATE>"),
        (
            x(list(days.clone()), &[(TYPE, "ARRAY<RANGE<DATE>>")]),
            list(days),
            "ARRAY<RANGE<DATE>>",
        ),
    ] {
        let schema = normalize_schema(&Schema::new(vec![field])).unwrap();
        assert!(schema.field(0).data_type().equals_datatype(&normalized), "{schema}");
        let ddl = create_or_replace_table_ddl("t", &arrow_schema_to_bigquery(&schema).unwrap());
        assert_eq!(ddl, format!("CREATE OR REPLACE TABLE t (`x` {column})"));
    }
}

#[test]
fn fields_without_a_column_are_refused() {
    use DataType::{Date32, Decimal128, FixedSizeList, Float64, Int64, LargeList, Utf8};
    use Status::{InvalidArguments, NotImplemented};

    let named = |name: &str| Field::new(name, Int64, true);
    let entries = structure(vec![Field::new("key", Utf8, false), named("value")]);
    let map = DataType::Map(Arc::new(Field::new("entries", entries, false)), false);
    let range = |data_type| DataType::Struct(range_bounds(data_type));
    let mislabelled = structure(vec![Field::new("lower", Date32, true), Field::new("end", Date32, true)]);
    let empty = || structure(vec![]);
    let siblings = structure(vec![named("Email"), named("email")]);
    let nested_name = structure(vec![named("total-sales")]);
    let shape = |precision, scale| x(Decimal128(38, 9), &[(PRECISION, precision), (SCALE, scale)]);
    let shape_error = "field \"x\" has invalid BIGQUERY:precision and BIGQUERY:scale metadata";
    let in_struct = "wrap each inner list in a STRUCT";
    let staging = "\"x\" is ARRAY<TIMESTAMP>, which BigQuery Storage Write cannot append; ingest it as \
                   ARRAY<STRUCT<ts TIMESTAMP>>";
    let long = "a".repeat(301);
    for (field, status, causes) in [
        (
            x(DataType::UInt64, &[]),
            NotImplemented,
            &["\"x\"", "UInt64", "cast it to Int64"][..],
        ),
        // An element is named by its list, as the name of an item is nothing the caller bound.
        (x(list(DataType::UInt64), &[]), NotImplemented, &["\"x\"", "UInt64"]),
        (
            x(list(LargeList(item(Int64))), &[]),
            NotImplemented,
            &["\"x\"", in_struct],
        ),
        (
            x(FixedSizeList(item(list(Int64)), 1), &[]),
            NotImplemented,
            &["\"x\"", in_struct],
        ),
        (
            x(FixedSizeList(item(Int64), -1), &[]),
            InvalidArguments,
            &["\"x\"", "length -1"],
        ),
        (
            x(DataType::Dictionary(Box::new(Utf8), Box::new(Utf8)), &[]),
            InvalidArguments,
            &["\"x\"", "key type Utf8"],
        ),
        (x(map, &[]), NotImplemented, &["\"x\"", "ARRAY<STRUCT<key, value>>"]),
        (x(empty(), &[]), InvalidArguments, &["column \"x\" has no fields"]),
        (x(list(empty()), &[]), InvalidArguments, &["column \"x\" has no fields"]),
        // Storage Write would write both into one column.
        (
            x(siblings, &[]),
            InvalidArguments,
            &["\"x\"", "\"Email\" and \"email\""],
        ),
        (named(""), InvalidArguments, &["cannot be empty"]),
        (
            named("2024_revenue"),
            InvalidArguments,
            &["\"2024_revenue\" starts with \"2\""],
        ),
        (
            named("total sales"),
            InvalidArguments,
            &["\"total sales\" contains \" \""],
        ),
        (named(&long), InvalidArguments, &["301 characters long"]),
        (
            x(list(nested_name), &[]),
            InvalidArguments,
            &["\"total-sales\" contains \"-\""],
        ),
        (x(Float64, &[(TYPE, "STRING")]), InvalidArguments, &["incompatible"]),
        (x(Int64, &[(TYPE, "INTEGER")]), InvalidArguments, &["INT64"]),
        (x(Int64, &[(TYPE, "NOT_A_TYPE")]), NotImplemented, &["NOT_A_TYPE"]),
        (x(list(Float64), &[(TYPE, "FLOAT64")]), InvalidArguments, &["\"x\""]),
        (
            x(structure(vec![named("child")]), &[(TYPE, "INT64")]),
            InvalidArguments,
            &["\"x\""],
        ),
        (
            x(range(Date32), &[(TYPE, "RANGE<STRING>")]),
            InvalidArguments,
            &["\"x\""],
        ),
        (x(range(Date32), &[(TYPE, "RANGE<DATE")]), InvalidArguments, &["\"x\""]),
        (
            x(range(Date32), &[(TYPE, "RANGE<TIMESTAMP>")]),
            InvalidArguments,
            &["\"x\""],
        ),
        (x(mislabelled, &[(TYPE, "RANGE<DATE>")]), InvalidArguments, &["\"x\""]),
        (
            x(Decimal128(38, 20), &[(TYPE, "NUMERIC")]),
            InvalidArguments,
            &["\"x\""],
        ),
        (
            shape("ten", "2"),
            InvalidArguments,
            &[shape_error, "both must be integers"],
        ),
        (
            shape("0", "0"),
            InvalidArguments,
            &[shape_error, "precision must be at least 1"],
        ),
        (
            shape("80", "2"),
            InvalidArguments,
            &[shape_error, "precision 80 and scale 2 do not fit BIGNUMERIC"],
        ),
        (
            x(Utf8, &[(MAX_LENGTH, "0")]),
            InvalidArguments,
            &["\"x\"", "positive integer"],
        ),
        (
            x(Utf8, &[(MAX_LENGTH, "many")]),
            InvalidArguments,
            &["\"x\"", "positive integer"],
        ),
        (
            x(Int64, &[(MAX_LENGTH, "8")]),
            InvalidArguments,
            &["\"x\"", "only to STRING and BYTES"],
        ),
        (x(list(timestamp(TimeUnit::Second)), &[]), NotImplemented, &[staging]),
        (
            Field::new_struct(
                "record",
                vec![x(LargeList(item(timestamp(TimeUnit::Nanosecond))), &[])],
                true,
            ),
            NotImplemented,
            &[staging],
        ),
    ] {
        assert_failure(&created_table(vec![field]).unwrap_err(), status, causes);
    }
}

#[test]
fn unusual_fields_that_have_a_column_are_accepted() {
    // An underscore may lead, and 300 characters fit.
    let long = "a".repeat(300);
    let name = |name: &str| Field::new(name, DataType::Int64, true);
    // The name of a list's item is not that of a column. Arrow Java writes `$data$`.
    let items = |name: &str, data_type| x(DataType::List(Arc::new(Field::new(name, data_type, true))), &[]);
    let timestamps = structure(vec![Field::new("ts", timestamp(TimeUnit::Microsecond), true)]);
    for field in [
        name("_private"),
        name(&long),
        items("$data$", DataType::Int64),
        items("", DataType::Int64),
        // Only an array of bare TIMESTAMPs cannot be written.
        items("item", timestamps),
        items("item", DataType::Timestamp(TimeUnit::Microsecond, None)),
        items("item", DataType::Date32),
    ] {
        created_table(vec![field]).unwrap();
    }
}

/// The bound must refuse a chain of structs before a recursive walk overflows the stack.
#[test]
fn deeply_nested_schemas_are_refused() {
    let chain = |levels| {
        let nest = |data_type, _| structure(vec![x(data_type, &[])]);
        created_table(vec![x((0..levels).fold(DataType::Utf8, nest), &[])])
    };
    let bound = MAX_SCHEMA_NESTING_DEPTH.to_string();
    assert_failure(&chain(100).unwrap_err(), Status::InvalidArguments, &["nested", &bound]);
    chain(MAX_SCHEMA_NESTING_DEPTH - 1).unwrap();
}

/// A query result says its GoogleSQL types in metadata.
#[test]
fn a_query_schema_ingests_into_the_same_types() {
    let range = TableFieldSchema {
        range_element_type: Some(FieldElementType {
            r#type: "DATE".to_owned(),
        }),
        ..field("range", "RANGE")
    };
    let scalars = "INTEGER FLOAT BOOLEAN STRING BYTES JSON GEOGRAPHY DATE TIME TIMESTAMP DATETIME INTERVAL NUMERIC";
    let mut original: Vec<_> = scalars.split(' ').map(|kind| field(kind, kind)).collect();
    original.extend([
        range,
        field_mode("required", "STRING", "REQUIRED"),
        field_mode("repeated", "FLOAT", "REPEATED"),
        record("record", "RECORD", [field("child", "FLOAT")]),
    ]);
    let arrow = crate::types::schema::convert_schema(&table_schema(original.clone())).unwrap();
    let created = arrow_schema_to_bigquery(&normalize_schema(&arrow).unwrap()).unwrap();
    assert!(schemas_match(&created.fields, &original), "{created:?}");
}

/// Storage Write checks the extensions it knows, and refuses `arrow.uuid` on the BYTES that a
/// `FixedSizeBinary(16)` becomes and `arrow.json` for a STRING column (verified live). So a field whose
/// type changes loses its extension, unless that selects its column type, as does one whose
/// `BIGQUERY:type` selects another.
#[test]
fn extensions_that_storage_write_would_refuse_are_dropped() {
    const NAME: &str = ARROW_EXTENSION_NAME_KEY;
    let uuid = || x(DataType::FixedSizeBinary(16), &[(NAME, "arrow.uuid")]);
    let text = |extension, kind| x(DataType::Utf8, &[(NAME, extension), (TYPE, kind)]);
    let json = || x(DataType::LargeUtf8, &[(NAME, "arrow.json")]);
    let elements = |field: Field, kind| x(DataType::List(Arc::new(field)), &[(TYPE, kind)]);
    for (field, kept, kind) in [
        (uuid(), None, "BYTES"),
        (elements(uuid(), "ARRAY<BYTES>"), None, "BYTES"),
        (x(structure(vec![uuid()]), &[]), None, "RECORD"),
        (json(), Some("arrow.json"), "JSON"),
        (
            x(DataType::Int64, &[(NAME, "example.custom")]),
            Some("example.custom"),
            "INTEGER",
        ),
        (text("geoarrow.wkt", "GEOGRAPHY"), Some("geoarrow.wkt"), "GEOGRAPHY"),
        (text("geoarrow.wkt", "JSON"), None, "JSON"),
        (text("arrow.json", "STRING"), None, "STRING"),
        (x(structure(vec![text("arrow.json", "STRING")]), &[]), None, "RECORD"),
        (elements(json(), "ARRAY<STRING>"), None, "STRING"),
    ] {
        let mut schema = Schema::new(vec![field]);
        schema = normalize_schema(&schema).unwrap();
        let mut value = schema.field(0);
        while let DataType::List(child) = value.data_type() {
            value = child;
        }
        if let DataType::Struct(children) = value.data_type() {
            value = &children[0];
        }
        assert_eq!(value.metadata().get(NAME).map(String::as_str), kept, "{schema}");
        assert_eq!(arrow_schema_to_bigquery(&schema).unwrap().fields[0].r#type, kind);
    }
}

/// Only an append's table can type a field of nulls, so the conversion lets it pass.
#[test]
fn an_untyped_field_is_refused_by_its_path() {
    for (field, path) in [
        (x(DataType::Null, &[]), "x"),
        (
            Field::new_struct("outer", vec![x(DataType::Null, &[])], true),
            "outer.x",
        ),
        (x(list(DataType::Null), &[]), "x"),
    ] {
        let failure = reject_untyped_fields(&created_table(vec![field]).unwrap()).unwrap_err();
        let cause = format!("field {path:?} has type Null");
        assert_failure(&failure, Status::NotImplemented, &[&cause, "cast it"]);
    }
}

/// Storage Write reads the NUMERIC or BIGNUMERIC elements of an array at the full scale of the type,
/// whatever their Arrow type says.
#[test]
fn array_decimals_are_written_at_full_scale() {
    let [narrow, numeric] = [DataType::Decimal128(10, 2), DataType::Decimal128(38, 9)];
    let record = |elements: &DataType| {
        structure(vec![
            x(list(elements.clone()), &[]),
            Field::new("y", narrow.clone(), true),
        ])
    };
    for (normalized, written) in [
        (list(narrow.clone()), list(numeric.clone())),
        (list(DataType::Decimal256(48, 10)), list(DataType::Decimal256(76, 38))),
        (record(&narrow), record(&numeric)),
        (list(record(&narrow)), list(record(&numeric))),
        (narrow.clone(), narrow.clone()),
    ] {
        let schema = storage_write_schema(&Schema::new(vec![x(normalized, &[])]));
        assert_eq!(schema.field(0).data_type(), &written);
    }
}

/// The differences that an append of `data` into `table` is refused for.
fn differences(table: &[TableFieldSchema], data: &[TableFieldSchema]) -> Option<String> {
    let schema = |fields: &[TableFieldSchema]| table_schema(fields.iter().cloned());
    let failure = validate_existing_schema(ORDERS, &schema(table), &schema(data)).err()?;
    assert_eq!(failure.status, Status::AlreadyExists);
    let (start, remedy) = (
        "BigQuery ingest target project.dataset.orders has an incompatible schema: ",
        "; change the bound schema to match, or set adbc.ingest.mode to \"adbc.ingest.mode.replace\" to recreate the \
         table",
    );
    let differences = failure
        .message
        .strip_prefix(start)
        .and_then(|rest| rest.strip_suffix(remedy));
    Some(differences.expect(&failure.message).to_owned())
}

/// Whether an append into a column takes data of another, whose whole domain has to fit, and whether
/// `replace` takes the two for the same column.
#[test]
fn a_column_is_compared_with_the_data() {
    let plain = |kind| field("x", kind);
    let mode = |mode| field_mode("x", "INT64", mode);
    let numeric = |precision, scale| decimal(plain("NUMERIC"), precision, scale);
    let bignumeric = |precision, scale| decimal(plain("BIGDECIMAL"), precision, scale);
    let string = |max_length| TableFieldSchema {
        max_length,
        ..plain("STRING")
    };
    let range = |element: &str| TableFieldSchema {
        range_element_type: Some(FieldElementType {
            r#type: element.to_owned(),
        }),
        ..plain("RANGE")
    };
    for (table, data, fits, same) in vec![
        (plain("INT64"), plain("INTEGER"), true, true),
        (plain("INT64"), plain("STRING"), false, false),
        (mode(""), mode("NULLABLE"), true, true),
        // Nullable data may hold no NULL. The service checks.
        (mode("REQUIRED"), mode("NULLABLE"), true, false),
        (mode("NULLABLE"), mode("REQUIRED"), true, false),
        (mode("NULLABLE"), mode("REPEATED"), false, false),
        (mode("REPEATED"), mode("REQUIRED"), false, false),
        (range("DATE"), range("DATE"), true, true),
        (range("DATE"), range("TIMESTAMP"), false, false),
        // Plain NUMERIC is NUMERIC(38, 9).
        (plain("DECIMAL"), numeric(38, 9), true, true),
        (plain("NUMERIC"), numeric(10, 2), true, false),
        (plain("NUMERIC"), numeric(38, 10), false, false),
        (numeric(10, 2), numeric(10, 2), true, true),
        (numeric(10, 2), numeric(5, 1), true, false),
        (numeric(10, 2), numeric(10, 3), false, false),
        (numeric(10, 2), numeric(11, 2), false, false),
        (numeric(10, 2), plain("NUMERIC"), false, false),
        // Plain BIGNUMERIC holds more than BIGNUMERIC(76, 38).
        (plain("BIGNUMERIC"), bignumeric(0, 0), true, true),
        (plain("BIGNUMERIC"), bignumeric(76, 38), true, false),
        (bignumeric(76, 38), plain("BIGNUMERIC"), false, false),
        (plain("BIGNUMERIC"), numeric(10, 2), false, false),
        (string(0), string(8), true, false),
        (string(8), string(8), true, true),
        (string(8), string(3), true, false),
        (string(8), string(9), false, false),
        (string(8), string(0), false, false),
        // Storage Write parses text as JSON or WKT, and stores WKT as text, but not JSON.
        (plain("JSON"), plain("STRING"), true, false),
        (plain("GEOGRAPHY"), plain("STRING"), true, false),
        (plain("STRING"), plain("GEOGRAPHY"), true, false),
        (plain("STRING"), plain("JSON"), false, false),
        (plain("JSON"), plain("GEOGRAPHY"), false, false),
        (plain("GEOGRAPHY"), plain("JSON"), false, false),
        (string(8), plain("GEOGRAPHY"), false, false),
    ] {
        let nested = |column: &TableFieldSchema| record("record", "RECORD", [column.clone()]);
        for (table, data) in [(nested(&table), nested(&data)), (table, data)] {
            let (table, data) = (slice::from_ref(&table), slice::from_ref(&data));
            let difference = differences(table, data);
            assert_eq!(difference.is_none(), fits, "{difference:?}: {table:?}, {data:?}");
            assert_eq!(schemas_match(table, data), same, "{table:?}, {data:?}");
        }
    }
}

/// An append finds its columns as Storage Write does: by name, ignoring case and order, at any depth.
/// It can leave out a column that is not REQUIRED.
#[test]
fn a_mismatch_names_every_column() {
    let table = [
        field_mode("id", "INTEGER", "REQUIRED"),
        record(
            "customer",
            "RECORD",
            [
                field("id", "INT64"),
                field_mode("tier", "STRING", "REQUIRED"),
                field("name", "STRING"),
            ],
        ),
        field_mode("tags", "STRING", "REPEATED"),
        decimal(field("big", "BIGNUMERIC"), 76, 38),
    ];
    let customer = |fields: Vec<TableFieldSchema>| record("Customer", "STRUCT", fields);
    let data = [customer(vec![field("TIER", "STRING")]), field("ID", "INT64")];
    assert_eq!(differences(&table, &data), None);
    // `replace` creates the columns, order and spelling of the data.
    assert!(!schemas_match(&table, &data));
    let [a, b] = ["a", "b"].map(|name| field(name, "INT64"));
    assert!(!schemas_match(&[a.clone(), b.clone()], &[b.clone(), a.clone()]));
    assert!(!schemas_match(&[a.clone(), b], slice::from_ref(&a)));
    assert!(!schemas_match(&[a], &[field("A", "INT64")]));

    let data = [
        customer(vec![field("id", "STRING"), field("age", "INT64")]),
        field("note", "STRING"),
        field("tags", "STRING"),
        field("big", "BIGNUMERIC"),
    ];
    let expected = [
        "column \"customer.id\" is INT64 NULLABLE in the table but STRING NULLABLE in the bound data",
        "bound column \"customer.age\" is not in the table",
        "REQUIRED column \"customer.tier\" is missing from the bound data",
        "bound column \"note\" is not in the table",
        "column \"tags\" is STRING REPEATED in the table but STRING NULLABLE in the bound data",
        "column \"big\" is BIGNUMERIC(76, 38) NULLABLE in the table but BIGNUMERIC NULLABLE in the bound data",
        "REQUIRED column \"id\" is missing from the bound data",
    ];
    assert_eq!(differences(&table, &data).unwrap(), expected.join("; "));

    // Storage Write fills only a NULLABLE column with its default.
    let with_default = |mode| TableFieldSchema {
        default_value_expression: Some("0".to_owned()),
        ..field_mode("id", "INT64", mode)
    };
    let data = [field("name", "STRING")];
    let table = |mode| [data[0].clone(), with_default(mode)];
    assert_eq!(differences(&table("NULLABLE"), &data), None);
    let missing = "REQUIRED column \"id\" is missing from the bound data, and Storage Write does not fill a REQUIRED \
                   column with its default value";
    assert_eq!(differences(&table("REQUIRED"), &data).unwrap(), missing);
}

/// Storage Write fails every append to a table with a flexible column name, whether or not the append
/// has that column, and only once its retries run out.
#[test]
fn an_unwritable_target_column_is_refused() {
    let data = table_schema([field("id", "INTEGER")]);
    for (column, path, reason) in [
        (field("first name", "STRING"), "first name", "contains \" \""),
        (
            record("customer", "RECORD", [field("2nd", "STRING")]),
            "customer.2nd",
            "starts with \"2\"",
        ),
    ] {
        let table = table_schema([field("id", "INTEGER"), column]);
        let failure = validate_existing_schema(ORDERS, &table, &data).unwrap_err();
        let cause = format!("target project.dataset.orders has column {path:?}, whose name {reason}");
        assert_failure(&failure, Status::NotImplemented, &[&cause, "recreate the table"]);
    }
}

/// Every table has a schema, and BigQuery says of anything else what it is.
#[test]
fn a_target_that_is_not_a_table_is_refused() {
    let target = |table_type: &str, schema| Table {
        table_type: table_type.to_owned(),
        schema,
        ..Table::default()
    };
    let schema = || Some(TableSchema::default());
    for (target, cause) in [
        (target("TABLE", schema()), None),
        (target("", schema()), None),
        (target("", None), Some("project.dataset.orders has no schema")),
        (
            target("VIEW", schema()),
            Some("project.dataset.orders is a VIEW, not a table"),
        ),
        (
            target("EXTERNAL", schema()),
            Some("project.dataset.orders is a EXTERNAL, not a table"),
        ),
    ] {
        match (appendable_schema(ORDERS, &target), cause) {
            (Ok(_), None) => {}
            (outcome, cause) => {
                let causes = [cause.unwrap(), "set adbc.ingest.target_table to a table"];
                assert_failure(&outcome.unwrap_err(), Status::InvalidArguments, &causes);
            }
        }
    }
}
