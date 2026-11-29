use adbc_core::schemas;
use arrow_array::{Array, Int16Array, Int32Array, RecordBatch, StructArray};

use crate::rest::model::TableFieldSchema;
use crate::test_support::arrow::{child_structs, string_at, typed};
use crate::test_support::schema::{decimal, field, field_mode};

use super::{
    ObjectCatalog, ObjectColumn, ObjectColumnUsage, ObjectConstraint, ObjectDbSchema, ObjectTable,
    objects_reader,
};

/// The one `get_objects` batch for a `records` table with `columns` and `constraints`.
fn records_batch(
    columns: Option<Vec<ObjectColumn>>,
    constraints: Option<Vec<ObjectConstraint>>,
) -> RecordBatch {
    let table = ObjectTable {
        name: "records".to_owned(),
        table_type: "TABLE",
        columns,
        constraints,
    };
    let db_schema = ObjectDbSchema {
        name: "dataset".to_owned(),
        tables: Some(vec![table]),
    };
    let mut reader = objects_reader(Some(ObjectCatalog {
        name: "project".to_owned(),
        db_schemas: Some(vec![db_schema]),
    }))
    .unwrap();
    let batch = reader.next().unwrap().unwrap();
    assert!(reader.next().is_none());
    batch
}

/// The table struct array of a [`records_batch`].
fn tables(batch: &RecordBatch) -> StructArray {
    child_structs(child_structs(batch.column(1)).column(1)).clone()
}

#[test]
fn builds_complete_get_objects_hierarchy() {
    let columns = vec![
        ObjectColumn {
            field: TableFieldSchema {
                description: Some("row identifier".to_owned()),
                ..field_mode("required_id", "INTEGER", "REQUIRED")
            },
            ordinal_position: 1,
            type_name: "INT64".to_owned(),
        },
        ObjectColumn {
            field: TableFieldSchema {
                max_length: 64,
                ..field_mode("label", "STRING", "NULLABLE")
            },
            ordinal_position: 4,
            type_name: "STRING".to_owned(),
        },
    ];
    let constraints = vec![ObjectConstraint {
        name: Some("label_fk".to_owned()),
        constraint_type: "FOREIGN KEY",
        column_names: vec!["label".to_owned()],
        column_usage: Some(vec![ObjectColumnUsage {
            catalog: Some("project".to_owned()),
            db_schema: Some("dataset".to_owned()),
            table: "labels".to_owned(),
            column: "label".to_owned(),
        }]),
    }];
    let batch = records_batch(Some(columns), Some(constraints));
    assert_eq!(batch.schema(), schemas::GET_OBJECTS_SCHEMA.clone());
    assert_eq!(string_at(batch.column(0), 0), "project");

    let tables = tables(&batch);
    let columns = child_structs(tables.column(2));
    assert_eq!(string_at(columns.column(0), 1), "label");
    assert_eq!(string_at(columns.column(4), 1), "STRING");
    assert_eq!(typed::<Int32Array>(columns.column(1)).value(1), 4);

    let constraints = child_structs(tables.column(3));
    let usage = child_structs(constraints.column(3));
    assert_eq!(string_at(usage.column(2), 0), "labels");
}

#[test]
fn column_nullability_distinguishes_repeated_from_nullable() {
    let columns = ["", "NULLABLE", "REQUIRED", "REPEATED"]
        .into_iter()
        .map(|mode| ObjectColumn {
            field: field_mode("value", "INTEGER", mode),
            ordinal_position: 1,
            type_name: "INT64".to_owned(),
        })
        .collect();
    let batch = records_batch(Some(columns), None);
    let columns = child_structs(tables(&batch).column(2)).clone();
    let nullable = typed::<Int16Array>(columns.column(8));
    for (row, expected) in [true, true, false, false].into_iter().enumerate() {
        assert_eq!(nullable.value(row), i16::from(expected));
        assert_eq!(
            string_at(columns.column(13), row),
            if expected { "YES" } else { "NO" }
        );
    }
}

/// An empty `fk_catalog` or `fk_db_schema` would make a consumer resolve `""."dataset"."table"`
/// instead of falling back to the current catalog or schema.
#[test]
fn an_unnamed_foreign_key_component_is_null_rather_than_empty() {
    let usage = |catalog: Option<&str>, db_schema: Option<&str>| ObjectColumnUsage {
        catalog: catalog.map(str::to_owned),
        db_schema: db_schema.map(str::to_owned),
        table: "labels".to_owned(),
        column: "label".to_owned(),
    };
    let batch = records_batch(
        None,
        Some(vec![ObjectConstraint {
            name: None,
            constraint_type: "FOREIGN KEY",
            column_names: vec!["label".to_owned(), "label".to_owned()],
            column_usage: Some(vec![
                usage(Some("project"), Some("dataset")),
                usage(None, None),
            ]),
        }]),
    );
    let constraints = child_structs(tables(&batch).column(3)).clone();
    let usages = child_structs(constraints.column(3));
    assert_eq!(string_at(usages.column(0), 0), "project");
    assert_eq!(string_at(usages.column(1), 0), "dataset");
    assert!(usages.column(0).is_null(1), "an unnamed project is null");
    assert!(usages.column(1).is_null(1), "an unnamed dataset is null");
    for row in 0..2 {
        assert_eq!(string_at(usages.column(2), row), "labels");
        assert_eq!(string_at(usages.column(3), row), "label");
    }
}

/// A bare `NUMERIC` reports no precision or scale (its real scale is 9), so both are null.
/// BigQuery reads `NUMERIC(10)` as `NUMERIC(10, 0)` and omits the zero scale from its JSON, so
/// there the scale is a known 0. A declared length is a column size, never a decimal scale. A
/// `BYTES(L)` length counts bytes, so it is the octet length too; a `STRING(L)` length counts
/// characters, and an undeclared length is unknown.
#[test]
fn column_sizes_are_reported_only_where_bigquery_declares_them() {
    let column = |r#type: &str, precision: i64, scale: i64, max_length: i64| ObjectColumn {
        field: TableFieldSchema {
            max_length,
            ..decimal(field("value", r#type), precision, scale)
        },
        ordinal_position: 1,
        type_name: r#type.to_owned(),
    };
    // Each column's size, decimal digits and octet length.
    let (columns, expected): (Vec<_>, Vec<_>) = [
        (column("NUMERIC", 0, 0, 0), (None, None, None)),
        (column("NUMERIC", 38, 9, 0), (Some(38), Some(9), None)),
        (column("BIGNUMERIC", 10, 0, 0), (Some(10), Some(0), None)),
        (column("STRING", 0, 0, 16), (Some(16), None, None)),
        (column("BYTES", 0, 0, 16), (Some(16), None, Some(16))),
        (column("BYTES", 0, 0, 0), (None, None, None)),
    ]
    .into_iter()
    .unzip();
    let batch = records_batch(Some(columns), None);
    let columns = child_structs(tables(&batch).column(2)).clone();
    let sizes = typed::<Int32Array>(columns.column(5));
    let digits = typed::<Int16Array>(columns.column(6));
    let octets = typed::<Int32Array>(columns.column(12));
    let reported = sizes
        .iter()
        .zip(digits)
        .zip(octets)
        .map(|((size, digits), octets)| (size, digits, octets))
        .collect::<Vec<_>>();
    assert_eq!(reported, expected);
}
