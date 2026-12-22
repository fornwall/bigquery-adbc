use adbc_core::error::Status;
use arrow_array::cast::AsArray as _;
use arrow_array::{Array, RecordBatch, new_null_array};
use arrow_schema::{DataType, Field, Schema, TimeUnit};

use super::*;
use crate::ingest::normalize::normalize_rows;
use crate::ingest::schema::{arrow_schema_to_bigquery, normalize_schema, validate_existing_schema};
use crate::metadata::{MAX_LENGTH, TYPE};
use crate::rest::metadata::TableId;
use crate::test_support::errors::{assert_failure, assert_message};
use crate::test_support::schema::{decimal, field, field_mode, record, table_schema};
use crate::types::ARROW_EXTENSION_NAME_KEY;

const TARGET: TableId<'static> = TableId {
    project_id: "p",
    dataset_id: "d",
    table_id: "t",
};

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

/// Checks that an append of `bound` fits `table`, whose columns settle what it leaves open.
fn align(bound: Field, table: &TableSchema) -> Schema {
    let normalized = normalize_schema(&Schema::new(vec![bound])).unwrap();
    let aligned = align_with_table(&normalized, table).unwrap();
    validate_existing_schema(TARGET, table, &arrow_schema_to_bigquery(&aligned).unwrap()).unwrap();
    aligned
}

/// Storage Write rounds a decimal and stores a string that is too long, so the values are checked
/// against the type and the length that are taken here.
#[test]
fn a_field_takes_what_it_leaves_open_from_its_column() {
    use DataType::{Binary, Decimal128, Decimal256, Null, Utf8};

    let string = |length, mode| TableFieldSchema {
        max_length: length,
        ..field_mode("X", "STRING", mode)
    };
    let bytes = TableFieldSchema {
        max_length: 3,
        ..field("X", "BYTES")
    };
    let numeric = |mode| decimal(field_mode("X", "NUMERIC", mode), 10, 2);
    let labelled = [(ARROW_EXTENSION_NAME_KEY, "example.label")];
    let utc = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    for (bound, column, data_type, max_length) in [
        // A column that holds only nulls has no type of its own in pandas and Polars.
        (x(Null, &[]), field("X", "TIMESTAMP"), utc, None),
        (x(Null, &[]), numeric("NULLABLE"), Decimal128(10, 2), None),
        (x(Null, &[]), string(5, "NULLABLE"), Utf8, Some("5")),
        (x(list(Null), &[]), string(5, "REPEATED"), list(Utf8), Some("5")),
        (x(list(Null), &[]), numeric("REPEATED"), list(Decimal128(10, 2)), None),
        // A decimal read from the column has the full shape of its type.
        (x(Decimal128(38, 9), &[]), numeric("NULLABLE"), Decimal128(10, 2), None),
        (
            x(list(Decimal256(38, 9)), &[]),
            numeric("REPEATED"),
            list(Decimal128(10, 2)),
            None,
        ),
        (
            x(Decimal128(38, 9), &[(TYPE, "NUMERIC")]),
            field("X", "BIGNUMERIC"),
            Decimal256(76, 38),
            None,
        ),
        (
            x(Decimal128(38, 9), &[]),
            decimal(field("X", "BIGNUMERIC"), 76, 38),
            Decimal256(76, 38),
            None,
        ),
        (x(Utf8, &[]), string(5, "NULLABLE"), Utf8, Some("5")),
        (x(Utf8, &labelled), string(5, "NULLABLE"), Utf8, Some("5")),
        (x(Utf8, &[]), string(0, "NULLABLE"), Utf8, None),
        (x(Binary, &[]), bytes, Binary, Some("3")),
        (x(list(Utf8), &[]), string(5, "REPEATED"), list(Utf8), Some("5")),
        // The comparison judges a length that is declared.
        (x(Utf8, &[(MAX_LENGTH, "2")]), string(5, "NULLABLE"), Utf8, Some("2")),
    ] {
        let nested = Field::new_struct("record", vec![bound.clone()], true);
        let table = table_schema([record("record", "RECORD", [column.clone()]), column]);
        for bound in [bound, nested] {
            let aligned = align(bound, &table);
            let mut value = aligned.field(0);
            if let DataType::Struct(children) = value.data_type() {
                value = &children[0];
            }
            assert_eq!(value.name(), "x");
            assert!(value.data_type().equals_datatype(&data_type), "{value}");
            // Each element has the length, rather than the list.
            if let DataType::List(item) = value.data_type() {
                value = item;
            }
            assert_eq!(
                value.metadata().get(MAX_LENGTH).map(String::as_str),
                max_length,
                "{value}"
            );
        }
    }

    // A GEOGRAPHY has no length to take, so it does not fit a STRING column with one.
    let bound = Schema::new(vec![x(Utf8, &[(TYPE, "GEOGRAPHY")])]);
    let aligned = align_with_table(&bound, &table_schema([string(5, "NULLABLE")])).unwrap();
    assert_eq!(aligned.field(0), bound.field(0));
}

/// The nulls of an untyped column become NULLs, or the empty arrays that BigQuery has for them.
#[test]
fn untyped_nulls_fill_their_columns() {
    let table = table_schema([field("x", "STRING"), field_mode("tags", "STRING", "REPEATED")]);
    let bound = Schema::new(vec![
        x(DataType::Null, &[]),
        x(list(DataType::Null), &[]).with_name("tags"),
    ]);
    let columns = bound.fields().iter().map(|field| new_null_array(field.data_type(), 2));
    let batch = RecordBatch::try_new(Arc::new(bound.clone()), columns.collect()).unwrap();
    let aligned = align_with_table(&bound, &table).unwrap();
    let normalized = normalize_rows(batch, Arc::new(aligned), 0).unwrap();
    assert_eq!(normalized.column(0).null_count(), 2);
    let tags = normalized.column(1).as_list::<i32>();
    assert_eq!((tags.null_count(), tags.value_offsets()), (0, &[0, 0, 0][..]));
}

/// The comparison reports an untyped field that the table lacks, or has with another shape, as adbc.h
/// asks.
#[test]
fn a_null_field_needs_a_nullable_column() {
    let untyped = |name: &str| Field::new(name, DataType::Null, true);
    let table = table_schema([field("tags", "STRING"), field("detail", "INTEGER")]);
    let bound = Schema::new(vec![
        untyped("extra"),
        x(list(DataType::Null), &[]).with_name("tags"),
        Field::new_struct("detail", vec![untyped("note")], true),
    ]);
    let aligned = align_with_table(&bound, &table).unwrap();
    let failure = validate_existing_schema(TARGET, &table, &arrow_schema_to_bigquery(&aligned).unwrap()).unwrap_err();
    assert_eq!(failure.status, Status::AlreadyExists);
    let causes = [
        "bound column \"extra\" is not in the table",
        "column \"tags\" is STRING NULLABLE in the table but NULL REPEATED in the bound data",
        "column \"detail\" is INT64 NULLABLE in the table but STRUCT NULLABLE in the bound data",
    ];
    assert_message(&failure, &causes);

    let required = table_schema([field_mode("extra", "INTEGER", "REQUIRED")]);
    let failure = align_with_table(&Schema::new(vec![untyped("extra")]), &required).unwrap_err();
    let causes = ["\"extra\" has Arrow type Null", "REQUIRED"];
    assert_failure(&failure, Status::InvalidArguments, &causes);
}
