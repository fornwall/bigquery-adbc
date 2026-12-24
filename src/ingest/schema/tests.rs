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

fn x(data_type: DataType) -> Field {
    Field::new("x", data_type, true)
}

/// `x` with `metadata`.
fn tagged(data_type: DataType, metadata: &[(&str, &str)]) -> Field {
    let mut field = x(data_type);
    for &(key, value) in metadata {
        field.metadata_mut().insert(key, value);
    }
    field
}

/// `x` with this GoogleSQL type.
fn typed(data_type: DataType, kind: &str) -> Field {
    tagged(data_type, &[(TYPE, kind)])
}

/// `x` with this maximum length.
fn limited(data_type: DataType, length: &str) -> Field {
    tagged(data_type, &[(MAX_LENGTH, length)])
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
    use DataType::{
        Binary, Boolean, Date32, Decimal32, Decimal64, Decimal128, Decimal256, Duration, FixedSizeList, Int8, Int32,
        Int64, Interval, LargeList, LargeListView, LargeUtf8, List, ListView, UInt32, Utf8,
    };
    use IntervalUnit::{DayTime, MonthDayNano, YearMonth};

    let days = || DataType::Struct(range_bounds(Date32));
    let durations = list(Duration(TimeUnit::Second));
    let select = |data_type| structure(vec![Field::new("select", data_type, false)]);
    let (numeric, big, wide) = (Decimal128(38, 9), Decimal256(76, 38), || Decimal256(38, 9));
    let shaped = |data_type, kind| tagged(data_type, &[(TYPE, kind), (PRECISION, "10"), (SCALE, "2")]);
    let own_limit = List(Arc::new(limited(Utf8, "8")));
    for (field, normalized, column) in [
        (x(LargeList(item(Int32))), list(Int64), "ARRAY<INT64>"),
        (x(ListView(item(LargeUtf8))), list(Utf8), "ARRAY<STRING>"),
        (x(LargeListView(item(UInt32))), list(Int64), "ARRAY<INT64>"),
        (x(FixedSizeList(item(Boolean), 3)), list(Boolean), "ARRAY<BOOL>"),
        (x(select(Int8)), select(Int64), "STRUCT<`select` INT64 NOT NULL>"),
        // Every interval but this one is rewritten.
        (x(Interval(YearMonth)), Interval(YearMonth), "INTERVAL"),
        (x(Interval(DayTime)), Interval(MonthDayNano), "INTERVAL"),
        (x(durations), list(Interval(MonthDayNano)), "ARRAY<INTERVAL>"),
        // A decimal takes NUMERIC if it fits.
        (x(Decimal32(3, 2)), Decimal128(3, 2), "NUMERIC(3, 2)"),
        (x(Decimal64(2, -3)), Decimal128(5, 0), "NUMERIC(5, 0)"),
        (x(Decimal128(38, 20)), Decimal256(38, 20), "BIGNUMERIC(38, 20)"),
        (x(wide()), Decimal128(38, 9), "NUMERIC(38, 9)"),
        (typed(wide(), "BIGNUMERIC"), wide(), "BIGNUMERIC(38, 9)"),
        (
            typed(list(wide()), "ARRAY<BIGNUMERIC>"),
            list(wide()),
            "ARRAY<BIGNUMERIC(38, 9)>",
        ),
        // Reading plain BIGNUMERIC returns values that BIGNUMERIC(76, 38) would refuse.
        (x(big.clone()), big.clone(), "BIGNUMERIC"),
        (x(list(big.clone())), list(big.clone()), "ARRAY<BIGNUMERIC>"),
        (x(Decimal256(75, 38)), Decimal256(75, 38), "BIGNUMERIC(75, 38)"),
        // As `GetTableSchema` reports a column with parameters.
        (shaped(numeric.clone(), "NUMERIC"), Decimal128(10, 2), "NUMERIC(10, 2)"),
        (shaped(big, "BIGNUMERIC"), Decimal256(10, 2), "BIGNUMERIC(10, 2)"),
        (
            shaped(list(numeric), "ARRAY<NUMERIC>"),
            list(Decimal128(10, 2)),
            "ARRAY<NUMERIC(10, 2)>",
        ),
        (limited(Utf8, "32"), Utf8, "STRING(32)"),
        (limited(Binary, "64"), Binary, "BYTES(64)"),
        (limited(list(Utf8), "16"), list(Utf8), "ARRAY<STRING(16)>"),
        // What an item says of itself counts.
        (limited(own_limit, "16"), list(Utf8), "ARRAY<STRING(8)>"),
        (typed(days(), "RANGE<DATE>"), days(), "RANGE<DATE>"),
        (
            typed(list(days()), "ARRAY<RANGE<DATE>>"),
            list(days()),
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
    use DataType::{Date32, Decimal128, Dictionary, FixedSizeList, Float64, Int64, LargeList, UInt64, Utf8};
    use Status::{InvalidArguments, NotImplemented};

    let long = "a".repeat(301);
    let named = |name: &str| Field::new(name, Int64, true);
    let entries = structure(vec![Field::new("key", Utf8, false), named("value")]);
    let map = DataType::Map(Arc::new(Field::new("entries", entries, false)), false);
    let keyed_by_text = Dictionary(Box::new(Utf8), Box::new(Utf8));
    let siblings = structure(vec![named("Email"), named("email")]);
    let nested_name = structure(vec![named("a-b")]);
    let nested_timestamps = structure(vec![x(LargeList(item(timestamp(TimeUnit::Nanosecond))))]);
    let empty = || structure(vec![]);
    let range = || DataType::Struct(range_bounds(Date32));
    let mislabelled = structure(vec![Field::new("lower", Date32, true), Field::new("end", Date32, true)]);
    let shaped = |precision, scale| tagged(Decimal128(38, 9), &[(PRECISION, precision), (SCALE, scale)]);

    let array_of_arrays = "wrap each inner list in a STRUCT";
    let same_name = "column \"x\" cannot carry both \"Email\" and \"email\"";
    let timestamps = "\"x\" is ARRAY<TIMESTAMP>, which BigQuery Storage Write cannot append; ingest it as \
                      ARRAY<STRUCT<ts TIMESTAMP>>";
    let misshaped = "field \"x\" has invalid BIGQUERY:precision and BIGQUERY:scale metadata: precision 80 and scale 2 do \
                     not fit BIGNUMERIC";
    for (field, status, cause) in [
        (x(UInt64), NotImplemented, "\"x\" has type UInt64"),
        // An element is named by its list, as the name of an item is nothing the caller bound.
        (x(list(UInt64)), NotImplemented, "\"x\" has type UInt64"),
        (x(list(LargeList(item(Int64)))), NotImplemented, array_of_arrays),
        (x(FixedSizeList(item(list(Int64)), 1)), NotImplemented, array_of_arrays),
        (
            x(FixedSizeList(item(Int64), -1)),
            InvalidArguments,
            "\"x\" has length -1",
        ),
        (x(keyed_by_text), InvalidArguments, "\"x\" has key type Utf8"),
        (x(map), NotImplemented, "\"x\" is a map"),
        (x(empty()), InvalidArguments, "column \"x\" has no fields"),
        (x(list(empty())), InvalidArguments, "column \"x\" has no fields"),
        // Storage Write would write both into one column.
        (x(siblings), InvalidArguments, same_name),
        (named(""), InvalidArguments, "cannot be empty"),
        (named("2nd"), InvalidArguments, "\"2nd\" starts with \"2\""),
        (named("a b"), InvalidArguments, "\"a b\" contains \" \""),
        (named(&long), InvalidArguments, "301 characters long"),
        (x(list(nested_name)), InvalidArguments, "\"a-b\" contains \"-\""),
        (typed(Float64, "STRING"), InvalidArguments, "incompatible"),
        (typed(Int64, "INTEGER"), InvalidArguments, "INT64"),
        (typed(Int64, "NOT_A_TYPE"), NotImplemented, "NOT_A_TYPE"),
        (typed(list(Float64), "FLOAT64"), InvalidArguments, "\"x\""),
        (typed(structure(vec![named("y")]), "INT64"), InvalidArguments, "\"x\""),
        (typed(range(), "RANGE<STRING>"), InvalidArguments, "\"x\""),
        (typed(range(), "RANGE<DATE"), InvalidArguments, "\"x\""),
        (typed(range(), "RANGE<TIMESTAMP>"), InvalidArguments, "\"x\""),
        (typed(mislabelled, "RANGE<DATE>"), InvalidArguments, "\"x\""),
        (typed(Decimal128(38, 20), "NUMERIC"), InvalidArguments, "\"x\""),
        (shaped("ten", "2"), InvalidArguments, "both must be integers"),
        (shaped("0", "0"), InvalidArguments, "precision must be at least 1"),
        (shaped("80", "2"), InvalidArguments, misshaped),
        (limited(Utf8, "0"), InvalidArguments, "\"x\" must be a positive integer"),
        (
            limited(Utf8, "many"),
            InvalidArguments,
            "\"x\" must be a positive integer",
        ),
        (limited(Int64, "8"), InvalidArguments, "only to STRING and BYTES"),
        (x(list(timestamp(TimeUnit::Second))), NotImplemented, timestamps),
        (x(nested_timestamps), NotImplemented, timestamps),
    ] {
        assert_failure(&created_table(vec![field]).unwrap_err(), status, &[cause]);
    }
}

#[test]
fn unusual_fields_that_have_a_column_are_accepted() {
    use DataType::{Date32, Int64, List, Timestamp};
    use TimeUnit::Microsecond;

    // An underscore may lead, and 300 characters fit.
    let long = "a".repeat(300);
    let name = |name: &str| Field::new(name, Int64, true);
    let timestamps = structure(vec![Field::new("ts", timestamp(Microsecond), true)]);
    for field in [
        name("_private"),
        name(&long),
        // The name of a list's item is not that of a column. Arrow Java writes `$data$`.
        x(List(Arc::new(name("$data$")))),
        x(List(Arc::new(name("")))),
        // Only an array of bare TIMESTAMPs cannot be written.
        x(list(timestamps)),
        x(list(Timestamp(Microsecond, None))),
        x(list(Date32)),
    ] {
        created_table(vec![field]).unwrap();
    }
}

/// The bound must refuse a chain of structs before a recursive walk overflows the stack.
#[test]
fn deeply_nested_schemas_are_refused() {
    let chain = |levels| {
        let nest = |data_type, _| structure(vec![x(data_type)]);
        created_table(vec![x((0..levels).fold(DataType::Utf8, nest))])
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
    const JSON: &str = "arrow.json";
    const WKT: &str = "geoarrow.wkt";
    const CUSTOM: &str = "example.custom";

    let uuid = || tagged(DataType::FixedSizeBinary(16), &[(NAME, "arrow.uuid")]);
    let custom = tagged(DataType::Int64, &[(NAME, CUSTOM)]);
    let text = |extension, kind| tagged(DataType::Utf8, &[(NAME, extension), (TYPE, kind)]);
    let json = || tagged(DataType::LargeUtf8, &[(NAME, JSON)]);
    let array = |field: Field, kind| typed(DataType::List(Arc::new(field)), kind);
    let record = |field| x(structure(vec![field]));
    for (field, kept, kind) in [
        (uuid(), None, "BYTES"),
        (array(uuid(), "ARRAY<BYTES>"), None, "BYTES"),
        (record(uuid()), None, "RECORD"),
        (json(), Some(JSON), "JSON"),
        (custom, Some(CUSTOM), "INTEGER"),
        (text(WKT, "GEOGRAPHY"), Some(WKT), "GEOGRAPHY"),
        (text(WKT, "JSON"), None, "JSON"),
        (text(JSON, "STRING"), None, "STRING"),
        (record(text(JSON, "STRING")), None, "RECORD"),
        (array(json(), "ARRAY<STRING>"), None, "STRING"),
    ] {
        let schema = normalize_schema(&Schema::new(vec![field])).unwrap();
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
    let untyped = || x(DataType::Null);
    for (field, path) in [
        (untyped(), "x"),
        (Field::new_struct("outer", vec![untyped()], true), "outer.x"),
        (x(list(DataType::Null)), "x"),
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
    use DataType::{Decimal128, Decimal256};

    let narrow = || Decimal128(10, 2);
    let full = || Decimal128(38, 9);
    let record = |elements| structure(vec![x(list(elements)), Field::new("y", narrow(), true)]);
    for (normalized, written) in [
        (list(narrow()), list(full())),
        (list(Decimal256(48, 10)), list(Decimal256(76, 38))),
        (record(narrow()), record(full())),
        (list(record(narrow())), list(record(full()))),
        (narrow(), narrow()),
    ] {
        let schema = storage_write_schema(&Schema::new(vec![x(normalized)]));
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
    let check = |table_type: &str, schema| {
        let target = Table {
            table_type: table_type.to_owned(),
            schema,
            ..Table::default()
        };
        appendable_schema(ORDERS, &target).map(drop)
    };
    let schema = || Some(TableSchema::default());
    check("TABLE", schema()).unwrap();
    check("", schema()).unwrap();
    for (outcome, cause) in [
        (check("", None), "has no schema"),
        (check("VIEW", schema()), "is a VIEW, not a table"),
        (check("EXTERNAL", schema()), "is a EXTERNAL, not a table"),
    ] {
        let causes = [
            &format!("project.dataset.orders {cause}"),
            "set adbc.ingest.target_table to a table",
        ];
        assert_failure(&outcome.unwrap_err(), Status::InvalidArguments, &causes);
    }
}
