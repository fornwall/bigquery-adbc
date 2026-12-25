use arrow_array::types::Date32Type;
use arrow_array::{
    Date32Array, FixedSizeListArray, Int32Array, Int64Array, LargeListArray, LargeListViewArray, ListViewArray,
    NullArray, StructArray,
};
use arrow_buffer::OffsetBuffer;
use arrow_schema::DataType;

use super::super::tests::{CALENDAR, assert_refused, normalize, normalize_to};
use super::*;

const NULL_ELEMENT: &str = "with a NULL element, which a BigQuery array cannot hold";

fn item(data_type: DataType) -> FieldRef {
    Arc::new(Field::new("item", data_type, true))
}

fn list(values: impl Array + 'static, offsets: Vec<i32>, nulls: Option<Vec<bool>>) -> ListArray {
    let item = item(values.data_type().clone());
    ListArray::new(
        item,
        OffsetBuffer::new(offsets.into()),
        Arc::new(values),
        nulls.map(NullBuffer::from),
    )
}

#[test]
fn every_layout_becomes_a_list_without_nulls() {
    let numbers = || Int64Array::from(vec![90, 91, 1, 2, 80, 3]);
    let narrow = || Arc::new(Int32Array::from(vec![90, 91, 1, 2, 80, 3]));
    let nulls = || Some(NullBuffer::from(vec![false, true, true]));
    let int32 = || item(DataType::Int32);
    let cases: Vec<(&str, ArrayRef, &[i32], &[i64])> = vec![
        (
            "a NULL list hides nothing",
            Arc::new(list(numbers().slice(2, 2), vec![0, 0, 2], Some(vec![false, true]))),
            &[0, 0, 2],
            &[1, 2],
        ),
        (
            "NULL lists hide values",
            Arc::new(list(
                numbers(),
                vec![0, 2, 4, 5, 6],
                Some(vec![false, true, false, true]),
            )),
            &[0, 0, 2, 2, 3],
            &[1, 2, 3],
        ),
        (
            "every list is NULL",
            Arc::new(list(numbers(), vec![0, 2, 6], Some(vec![false, false]))),
            &[0, 0, 0],
            &[],
        ),
        (
            "a slice of lists",
            Arc::new(list(numbers(), vec![0, 2, 2, 4, 6], Some(vec![true, false, true, true])).slice(1, 2)),
            &[0, 0, 2],
            &[1, 2],
        ),
        (
            "a slice of lists that hide values",
            Arc::new(list(numbers(), vec![0, 1, 2, 4, 6], Some(vec![true, false, true, true])).slice(1, 2)),
            &[0, 0, 2],
            &[1, 2],
        ),
        (
            "large lists",
            Arc::new(LargeListArray::new(
                int32(),
                OffsetBuffer::from_lengths([2, 2, 0]),
                narrow(),
                nulls(),
            )),
            &[0, 0, 2, 2],
            &[1, 2],
        ),
        (
            "views in another order",
            Arc::new(ListViewArray::new(
                int32(),
                vec![4, 2, 0].into(),
                vec![2, 2, 1].into(),
                narrow(),
                nulls(),
            )),
            &[0, 0, 2, 3],
            &[1, 2, 90],
        ),
        (
            "views that overlap",
            Arc::new(LargeListViewArray::new(
                int32(),
                vec![0, 2, 1].into(),
                vec![1, 2, 2].into(),
                narrow(),
                None,
            )),
            &[0, 1, 3, 5],
            &[90, 1, 2, 91, 1],
        ),
        (
            "lists of a fixed size",
            Arc::new(FixedSizeListArray::new(int32(), 2, narrow(), nulls())),
            &[0, 0, 2, 4],
            &[1, 2, 80, 3],
        ),
    ];
    for (name, column, offsets, values) in cases {
        let normalized = normalize(column).unwrap();
        let list = normalized.as_list::<i32>();
        assert_eq!((list.value_offsets(), list.null_count()), (offsets, 0), "{name}");
        assert_eq!(list.values().as_ref(), &Int64Array::from(values.to_vec()), "{name}");
    }
}

#[test]
fn unchanged_elements_are_shared() {
    // The elements outside a slice are neither checked nor touched.
    let days: ArrayRef = Arc::new(list(Date32Array::from(vec![i32::MAX, 0, 1]), vec![0, 1, 3], None).slice(1, 1));
    assert!(Arc::ptr_eq(&normalize(days.clone()).unwrap(), &days));

    let elements: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
    let offsets = OffsetBuffer::<i64>::from_lengths([2, 1]);
    let large = LargeListArray::new(item(DataType::Int64), offsets, elements.clone(), None);
    let normalized = normalize(Arc::new(large)).unwrap();
    let values = normalized.as_list::<i32>().values().to_data();
    assert!(values.buffers()[0].ptr_eq(&elements.to_data().buffers()[0]));
}

/// The row is the one of the outermost list, whatever slices, empty and NULL lists are around the
/// element.
#[test]
fn refused_elements_are_reported_by_their_row() {
    let days = Date32Array::from(vec![i32::MAX, 0, i32::MAX]);
    let inner = list(days, vec![0, 1, 1, 2, 3], None);
    let field = Field::new("days", inner.data_type().clone(), false);
    let records = StructArray::new(vec![field].into(), vec![Arc::new(inner)], None);
    let outer = list(records, vec![0, 1, 1, 3, 4], None);
    assert_refused(normalize(Arc::new(outer.slice(1, 3))), "days", 102, CALENDAR);

    let days = Date32Array::from(vec![Some(i32::MAX), Some(1), None, Some(i32::MAX), None]);
    let hidden = Some(vec![true, true, false, true, true]);
    let gathered = list(days, vec![0, 1, 2, 3, 4, 5], hidden);
    assert_refused(normalize(Arc::new(gathered.slice(1, 3))), "value", 102, CALENDAR);
    assert_refused(normalize(Arc::new(gathered.slice(4, 1))), "value", 100, NULL_ELEMENT);

    let days = Arc::new(Date32Array::from(vec![0, 0, i32::MAX]));
    let view = LargeListViewArray::new(item(DataType::Date32), vec![2, 0].into(), vec![1, 2].into(), days, None);
    assert_refused(normalize(Arc::new(view)), "value", 100, CALENDAR);

    let canonical = ListArray::from_iter_primitive::<Date32Type, _, _>([Some(vec![Some(1)]), Some(vec![None])]);
    assert_refused(normalize(Arc::new(canonical)), "value", 101, NULL_ELEMENT);
}

#[test]
fn elements_that_exceed_the_offsets_are_refused() {
    let count = i32::MAX.as_usize();
    let elements = Arc::new(NullArray::new(count));
    let sizes = vec![i64::from(i32::MAX), 1];
    let view = LargeListViewArray::new(item(DataType::Null), vec![0, 0].into(), sizes.into(), elements, None);
    let target = Field::new("value", DataType::List(item(DataType::Null)), true);
    let failure = normalize_to(Arc::new(view), target).unwrap_err();
    assert_eq!(
        failure.message,
        "failed to convert BigQuery ingest field \"value\": its lists have too many elements for 32-bit offsets"
    );
}
