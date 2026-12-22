use arrow_array::{Array, Int16Array, Int32Array, RecordBatch, StructArray};
use serde_json::json;

use super::*;
use crate::connection::tests::described_table_of;
use crate::test_support::arrow::{child_structs, list, string_at, strings, typed};

fn records(metadata: &serde_json::Value, column_name: Option<&str>) -> StructArray {
    let catalog = described_table_of(metadata);
    let mut reader = objects_reader(Some(&catalog), true, column_name.map(SqlPattern::new)).unwrap();
    let batch: RecordBatch = reader.next().unwrap().unwrap();
    assert!(reader.next().is_none());
    assert_eq!(batch.schema(), schemas::GET_OBJECTS_SCHEMA.clone());
    assert_eq!(string_at(batch.column(0), 0), "project");
    let db_schemas = child_structs(batch.column(1));
    assert_eq!(string_at(db_schemas.column(0), 0), "dataset");
    let tables = child_structs(db_schemas.column(1));
    assert_eq!(string_at(tables.column(0), 0), "records");
    tables.clone()
}

/// An empty `fk_catalog` or `fk_db_schema` would make a consumer resolve `""."dataset"."table"`
/// instead of falling back to the current catalog or schema.
#[test]
fn constraints_name_their_columns_and_references() {
    let reference = |column| json!([{"referencingColumn": column, "referencedColumn": "id"}]);
    let tables = records(
        &json!({"tableConstraints": {
            "primaryKey": {"columns": ["id", "label"]},
            "foreignKeys": [
                {
                    "name": "label_fk",
                    "referencedTable": {"projectId": "p", "datasetId": "d", "tableId": "labels"},
                    "columnReferences": reference("label")
                },
                {"referencedTable": {"tableId": "owners"}, "columnReferences": reference("owner")}
            ]
        }}),
        None,
    );
    let constraints = child_structs(tables.column(3));
    let names = typed::<StringArray>(constraints.column(0));
    assert_eq!(names.iter().collect::<Vec<_>>(), [None, Some("label_fk"), None]);
    assert_eq!(
        strings(constraints.column(1)),
        ["PRIMARY KEY", "FOREIGN KEY", "FOREIGN KEY"]
    );
    let columns = list(constraints.column(2));
    let columns = |index| {
        strings(&columns.value(index))
            .into_iter()
            .map(str::to_owned)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        (columns(0), columns(1)),
        (vec!["id".to_owned(), "label".to_owned()], vec!["label".to_owned()])
    );

    let usage = list(constraints.column(3));
    assert!(usage.is_null(0), "a primary key references nothing");
    let usage = child_structs(constraints.column(3));
    let component = |index| typed::<StringArray>(usage.column(index)).iter().collect::<Vec<_>>();
    assert_eq!(component(0), [Some("p"), None]);
    assert_eq!(component(1), [Some("d"), None]);
    assert_eq!(component(2), [Some("labels"), Some("owners")]);
    assert_eq!(component(3), [Some("id"), Some("id")]);
}

/// A repeated column can be empty but never null. A bare `NUMERIC` reports no precision or scale (its
/// real scale is 9). BigQuery reads `NUMERIC(10)` as `NUMERIC(10, 0)` and omits the zero scale from
/// its JSON, so there the scale is a known 0. A declared length is never a decimal scale. A
/// `BYTES(L)` length counts bytes, so it is the octet length too.
#[test]
fn columns_report_only_what_is_declared() {
    let cases = [
        (json!({"type": "INTEGER"}), (true, None, None, None)),
        (json!({"type": "INTEGER", "mode": "NULLABLE"}), (true, None, None, None)),
        (
            json!({"type": "INTEGER", "mode": "REQUIRED"}),
            (false, None, None, None),
        ),
        (
            json!({"type": "INTEGER", "mode": "REPEATED"}),
            (false, None, None, None),
        ),
        (json!({"type": "NUMERIC"}), (true, None, None, None)),
        (
            json!({"type": "NUMERIC", "precision": "38", "scale": "9"}),
            (true, Some(38), Some(9), None),
        ),
        (
            json!({"type": "BIGNUMERIC", "precision": "10"}),
            (true, Some(10), Some(0), None),
        ),
        (
            json!({"type": "STRING", "maxLength": "16"}),
            (true, Some(16), None, None),
        ),
        (
            json!({"type": "BYTES", "maxLength": "16"}),
            (true, Some(16), None, Some(16)),
        ),
        (json!({"type": "BYTES"}), (true, None, None, None)),
    ];
    let fields = cases.iter().map(|(field, _)| {
        let mut field = field.clone();
        field["name"] = json!("value");
        field
    });
    let tables = records(&json!({"schema": {"fields": fields.collect::<Vec<_>>()}}), None);
    let columns = child_structs(tables.column(2));
    let optional = |index: usize, row: usize| {
        let array = typed::<Int32Array>(columns.column(index));
        array.is_valid(row).then(|| array.value(row))
    };
    let digits = typed::<Int16Array>(columns.column(6));
    for (row, (field, (nullable, size, scale, octets))) in cases.iter().enumerate() {
        assert_eq!(
            typed::<Int16Array>(columns.column(8)).value(row),
            i16::from(*nullable),
            "{field}"
        );
        assert_eq!(
            string_at(columns.column(13), row),
            if *nullable { "YES" } else { "NO" },
            "{field}"
        );
        assert_eq!(optional(5, row), *size, "{field}");
        assert_eq!(digits.is_valid(row).then(|| digits.value(row)), *scale, "{field}");
        assert_eq!(optional(12, row), *octets, "{field}");
    }
}

/// adbc.h: ordinal_position is "The column's ordinal position in the table (starting from 1)", so a
/// column filter must not renumber the columns it keeps. A view whose SQL no longer compiles is
/// described without a schema; it has an empty list of columns rather than none.
#[test]
fn column_ordinals_count_filtered_out_columns() {
    let metadata = json!({"schema": {"fields": [
        {"name": "id", "type": "INT64"},
        {"name": "label", "type": "STRING"},
        {"name": "labelled_at", "type": "TIMESTAMP"}
    ]}});
    let all: &[_] = &[("id", 1), ("label", 2), ("labelled_at", 3)];
    for (metadata, column_name, expected) in [
        (&metadata, None, all),
        (&metadata, Some("label%"), &all[1..]),
        (&json!({}), None, &[]),
    ] {
        let tables = records(metadata, column_name);
        assert!(list(tables.column(2)).is_valid(0));
        let columns = child_structs(tables.column(2));
        let ordinals = typed::<Int32Array>(columns.column(1)).values();
        let listed = strings(columns.column(0)).into_iter().zip(ordinals.iter().copied());
        assert_eq!(listed.collect::<Vec<_>>(), expected);
    }
}
