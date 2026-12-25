use std::collections::HashMap;
use std::sync::Arc;

use adbc_core::error::{Result, Status};
use arrow_array::cast::AsArray;
use arrow_array::types::{
    ArrowDictionaryKeyType, Date32Type, Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type, UInt32Type,
    UInt64Type,
};
use arrow_array::{
    Array, ArrayRef, Date32Array, Date64Array, DictionaryArray, Int8Array, Int64Array, ListArray, PrimitiveArray,
    RecordBatch, StringArray, StructArray,
};
use arrow_buffer::{ArrowNativeType, NullBuffer};
use arrow_schema::{DataType, Field, Schema};

use super::normalize_rows;
use crate::ingest::schema::normalize_schema;

/// Normalizes `column` to `target`, as the only column of a window from row 100 of its stream.
pub(super) fn normalize_to(column: ArrayRef, target: Field) -> Result<ArrayRef> {
    let source = Field::new(target.name(), column.data_type().clone(), true);
    let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![source])), vec![column]).unwrap();
    normalize_rows(batch, Arc::new(Schema::new(vec![target])), 100).map(|batch| batch.column(0).clone())
}

/// Normalizes `column` to what the driver makes of the type and metadata of `source`.
pub(super) fn normalize_as(column: ArrayRef, source: Field) -> Result<ArrayRef> {
    let schema = normalize_schema(&Schema::new(vec![source])).unwrap();
    normalize_to(column, schema.field(0).clone())
}

pub(super) fn normalize(column: ArrayRef) -> Result<ArrayRef> {
    let source = Field::new("value", column.data_type().clone(), true);
    normalize_as(column, source)
}

/// Checks that the value at `row` of the stream is refused for `reason`, which does not repeat it.
#[track_caller]
pub(super) fn assert_refused(result: Result<ArrayRef>, field: &str, row: usize, reason: &str) {
    let failure = result.unwrap_err();
    assert_eq!(failure.status, Status::InvalidData);
    assert_eq!(
        failure.message,
        format!("BigQuery ingest field {field:?} holds a value at row {row} {reason}")
    );
}

pub(super) const CALENDAR: &str = "outside BigQuery's calendar, years 1 to 9999";

/// A struct with NULLs in rows 0 and 2, over a child that has none.
fn record(child: ArrayRef) -> StructArray {
    let field = Field::new("child", child.data_type().clone(), false);
    let nulls = NullBuffer::from(vec![false, true, false, true]);
    StructArray::new(vec![field].into(), vec![child], Some(nulls))
}

#[test]
fn unchanged_arrays_are_shared() {
    let days: ArrayRef = Arc::new(Date32Array::from(vec![Some(0), None, Some(1)]));
    // Its NULL struct hides a value, which is not worth a copy because any STRING can be stored.
    let labels: ArrayRef = Arc::new(StringArray::from(vec!["a", "hidden", "c"]));
    let fields = vec![
        Field::new("day", DataType::Date32, true),
        Field::new("label", DataType::Utf8, false),
    ];
    let nulls = NullBuffer::from(vec![true, false, true]);
    let mut column: ArrayRef = Arc::new(StructArray::new(fields.into(), vec![days, labels], Some(nulls)));
    let inner = Field::new("inner", column.data_type().clone(), true);
    column = Arc::new(StructArray::new(vec![inner].into(), vec![column], None));
    assert!(Arc::ptr_eq(&normalize(column.clone()).unwrap(), &column));

    // New metadata needs a new struct, but not new children.
    let described = Field::new("day", DataType::Date32, false)
        .with_metadata(HashMap::from([("description".to_owned(), "Calendar day".to_owned())]));
    let days: ArrayRef = Arc::new(Date32Array::from(vec![0, 1]));
    let plain = Field::new("day", DataType::Date32, false);
    let column = Arc::new(StructArray::new(vec![plain].into(), vec![days.clone()], None));
    let target = Field::new("value", DataType::Struct(vec![described].into()), false);
    let normalized = normalize_to(column, target.clone()).unwrap();
    assert_eq!(normalized.data_type(), target.data_type());
    assert!(Arc::ptr_eq(normalized.as_struct().column(0), &days));
}

#[test]
fn null_structs_hide_the_values_of_their_children() {
    let cases: [(ArrayRef, DataType); 3] = [
        (
            Arc::new(Date32Array::from(vec![i32::MAX, 0, i32::MIN, 1])),
            DataType::Date32,
        ),
        // The cast would refuse the hidden values too.
        (
            Arc::new(Date64Array::from(vec![i64::MAX, 0, i64::MIN, 86_400_000])),
            DataType::Date32,
        ),
        (
            Arc::new(DictionaryArray::<Int8Type>::new(
                Int8Array::from(vec![0, 1, 0, 2]),
                Arc::new(Date32Array::from(vec![i32::MAX, 0, 1])),
            )),
            DataType::Date32,
        ),
    ];
    for (child, target) in cases {
        let normalized = normalize(Arc::new(record(child).slice(1, 3))).unwrap();
        let child = normalized.as_struct().column(0);
        assert_eq!(child.data_type(), &target);
        assert_eq!(child.as_ref(), &Date32Array::from(vec![Some(0), None, Some(1)]));
    }

    let visible = record(Arc::new(Date32Array::from(vec![0, 0, i32::MAX, i32::MAX])));
    assert_refused(normalize(Arc::new(visible)), "child", 103, CALENDAR);
}

/// A NULL struct also hides what is in the structs and lists below it, NULL elements included.
#[test]
fn null_structs_hide_nested_values() {
    let list = ListArray::from_iter_primitive::<Date32Type, _, _>([
        Some(vec![Some(i32::MAX)]),
        Some(vec![Some(0)]),
        Some(vec![None, Some(i32::MIN)]),
        Some(vec![Some(1)]),
    ]);
    let days = Field::new("days", list.data_type().clone(), false);
    let inner = StructArray::new(vec![days].into(), vec![Arc::new(list)], None);
    let normalized = normalize(Arc::new(record(Arc::new(inner)).slice(1, 3))).unwrap();
    let list = normalized.as_struct().column(0).as_struct().column(0).as_list::<i32>();
    assert_eq!((list.value_offsets(), list.null_count()), (&[0, 1, 1, 2][..], 0));
    assert_eq!(list.values().as_ref(), &Date32Array::from(vec![0, 1]));
}

/// A NULL column of an unknown type takes the type of its target, so its NULL lists become empty.
#[test]
fn untyped_nulls_take_the_target_type() {
    let target = DataType::new_list(DataType::Int64, true);
    let nulls = arrow_array::new_null_array(&DataType::Null, 2);
    let normalized = normalize_to(nulls, Field::new("value", target, true)).unwrap();
    assert_eq!(normalized.as_list::<i32>().value_offsets(), [0, 0, 0]);
}

/// Neither a column nor a struct field may get lost.
#[test]
fn a_different_number_of_fields_is_refused() {
    let fields = |count: usize| -> Vec<_> {
        let name = |index| Field::new(format!("field_{index}"), DataType::Int64, false);
        (0..count).map(name).collect()
    };
    for (source, target) in [(1, 2), (2, 1)] {
        let columns = vec![Arc::new(Int64Array::from(vec![1])) as ArrayRef; source];
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields(source))), columns.clone()).unwrap();
        let failure = normalize_rows(batch, Arc::new(Schema::new(fields(target))), 0).unwrap_err();
        let reason = format!("it has {source} fields, not {target}");
        assert_eq!(
            failure.message,
            format!("failed to convert BigQuery ingest batch: {reason}")
        );

        let record = Arc::new(StructArray::new(fields(source).into(), columns, None));
        let target = Field::new("record", DataType::Struct(fields(target).into()), false);
        let failure = normalize_to(record, target).unwrap_err();
        assert_eq!(
            failure.message,
            format!("failed to convert BigQuery ingest field \"record\": {reason}")
        );
    }
}

#[test]
fn a_dictionary_is_unpacked() {
    fn unpacks<K: ArrowDictionaryKeyType>() {
        // A key behind a NULL can be anything.
        let keys = [1, 100, 0, 2].map(K::Native::usize_as).to_vec();
        let keys = PrimitiveArray::<K>::new(keys.into(), Some(vec![true, false, true, true].into()));
        let values = Int8Array::from(vec![Some(-1), Some(7), None]);
        let normalized = normalize(Arc::new(DictionaryArray::new(keys, Arc::new(values)))).unwrap();
        let expected = Int64Array::from(vec![Some(7), None, Some(-1), None]);
        assert_eq!(normalized.as_ref(), &expected, "keys of type {}", K::DATA_TYPE);
    }
    unpacks::<Int8Type>();
    unpacks::<Int16Type>();
    unpacks::<Int32Type>();
    unpacks::<Int64Type>();
    unpacks::<UInt8Type>();
    unpacks::<UInt16Type>();
    unpacks::<UInt32Type>();
    unpacks::<UInt64Type>();

    let lists = ListArray::from_iter_primitive::<Int64Type, _, _>([Some(vec![Some(1)]), None]);
    let keys = Int8Array::from(vec![1, 0]);
    let dictionary = DictionaryArray::new(keys, Arc::new(lists));
    let normalized = normalize(Arc::new(dictionary)).unwrap();
    assert_eq!(normalized.as_list::<i32>().value_offsets(), [0, 0, 1]);
}
