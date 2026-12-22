use std::sync::Arc;

use arrow_array::types::Int8Type;
use arrow_array::{
    BinaryArray, BinaryViewArray, BooleanArray, Decimal32Array, DictionaryArray, FixedSizeBinaryArray,
    FixedSizeListArray, Float32Array, Int8Array, Int64Array, LargeBinaryArray, LargeListArray, LargeListViewArray,
    LargeStringArray, ListArray, ListViewArray, NullArray, StringArray, StringViewArray, StructArray, new_empty_array,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::Field;

use super::*;
use crate::arrow_ipc_bigquery::writer::PlannedBatch;
use crate::ingest::normalize::normalize_rows;
use crate::ingest::schema::normalize_schema;

fn item(data_type: &DataType) -> Arc<Field> {
    Arc::new(Field::new("item", data_type.clone(), false))
}

fn record(child: ArrayRef) -> ArrayRef {
    let field = Field::new("child", child.data_type().clone(), true);
    Arc::new(StructArray::from(vec![(Arc::new(field), child)]))
}

/// Every layout is sized as the IPC writer frames its normalized rows. Only the NULLs of columns, the
/// first offset of each array and the padding of buffers are left out, and the rows of a dictionary
/// take a byte for a bit, as each is sized on its own.
#[test]
fn a_size_is_that_of_the_normalized_rows() {
    const ROWS: usize = 1_200;
    fn cycled<T: Copy, C: FromIterator<T>>(values: &[T]) -> C {
        values.iter().copied().cycle().take(ROWS).collect()
    }
    let texts: Vec<_> = cycled(&["", "a", "a value longer than an inline view", "b", "", "last"]);
    let binaries: Vec<_> = texts.iter().map(|text| text.as_bytes()).collect();
    let strings: ArrayRef = Arc::new(StringArray::from(texts.clone()));
    let decimals = Decimal32Array::from(vec![1; ROWS])
        .with_precision_and_scale(9, 0)
        .unwrap();
    let dictionary = |values: ArrayRef| {
        let keys: Int8Array = cycled(&[Some(2), None, Some(2), Some(0), Some(2), Some(5)]);
        Arc::new(DictionaryArray::<Int8Type>::new(keys, values)) as ArrayRef
    };
    let nulls: NullBuffer = cycled(&[true, false, true, true, true, true]);
    let (starts, sizes): (Vec<i32>, Vec<i32>) = (cycled(&[2, 0, 1, 2, 6, 0]), cycled(&[1, 6, 2, 4, 0, 6]));
    let wide = |values: &[i32]| values.iter().copied().map(i64::from).collect::<Vec<_>>();
    let large_views = (wide(&starts), wide(&sizes));
    let text = item(&DataType::Utf8);
    let lengths = || OffsetBuffer::from_lengths(cycled::<_, Vec<_>>(&[1, 0, 2, 0, 3, 0]));
    let list = ListArray::new(text.clone(), lengths(), strings.clone(), None);
    let columns: Vec<ArrayRef> = vec![
        strings.clone(),
        Arc::new(LargeStringArray::from(texts.clone())),
        Arc::new(StringViewArray::from(texts)),
        Arc::new(BinaryArray::from(binaries.clone())),
        Arc::new(LargeBinaryArray::from(binaries.clone())),
        Arc::new(BinaryViewArray::from(binaries)),
        Arc::new(FixedSizeBinaryArray::new(3, vec![0; 3 * ROWS].into(), None)),
        Arc::new(BooleanArray::from(vec![true; ROWS])),
        // Normalization widens these.
        Arc::new(Float32Array::from(vec![1.5; ROWS])),
        dictionary(Arc::new(decimals.clone())),
        Arc::new(decimals),
        dictionary(strings.clone()),
        dictionary(record(strings.clone())),
        dictionary(Arc::new(list.clone())),
        record(strings.clone()),
        Arc::new(ListViewArray::new(
            text.clone(),
            starts.into(),
            sizes.into(),
            strings.clone(),
            Some(nulls.clone()),
        )),
        Arc::new(LargeListViewArray::new(
            text,
            large_views.0.into(),
            large_views.1.into(),
            strings,
            Some(nulls),
        )),
        Arc::new(LargeListArray::new(
            item(list.data_type()),
            OffsetBuffer::from_lengths([1; ROWS]),
            Arc::new(list.clone()),
            None,
        )),
        Arc::new(list),
        Arc::new(FixedSizeListArray::new(
            item(&DataType::Int64),
            2,
            Arc::new(Int64Array::from(vec![1; 2 * ROWS])),
            None,
        )),
    ];
    for column in columns {
        let batch = RecordBatch::try_from_iter_with_nullable([("value", column.clone(), true)]).unwrap();
        let schema = Arc::new(normalize_schema(&batch.schema()).unwrap());
        let framed = |rows: Range<usize>| {
            let normalized = normalize_rows(batch.slice(rows.start, rows.len()), schema.clone(), 0).unwrap();
            PlannedBatch::new(&normalized).unwrap().framed_size()
        };
        let size = size_of_all(batch.columns(), schema.fields(), usize::MAX);
        for rows in [0..ROWS, 7..1_000] {
            let (size, actual) = (size(rows.clone()), framed(rows.clone()) - framed(0..0));
            let expected = actual.saturating_sub(512)..=actual + 512 + rows.len();
            assert!(
                expected.contains(&size),
                "{rows:?} of {}: {size}, not {actual}",
                column.data_type()
            );
        }
    }
}

/// An append gives a column of NULLs the type of its table, which can take more than a NULL.
#[test]
fn nulls_are_sized_as_the_type_they_become() {
    let texts = DataType::Struct(
        vec![
            Field::new("a", DataType::Utf8, true),
            Field::new("b", DataType::Binary, true),
        ]
        .into(),
    );
    let no_value = |data_type: &DataType| {
        let keys = Int8Array::from(vec![None; 1_000]);
        Arc::new(DictionaryArray::<Int8Type>::new(keys, new_empty_array(data_type))) as ArrayRef
    };
    let null: ArrayRef = Arc::new(NullArray::new(1_000));
    for (column, target, size) in [
        (null.clone(), DataType::Utf8, 4_000),
        (null.clone(), DataType::Decimal256(76, 38), 32_000),
        (null.clone(), texts.clone(), 8_125),
        (
            record(null),
            DataType::Struct(vec![Field::new("child", DataType::Int64, true)].into()),
            8_125,
        ),
        (no_value(&DataType::Null), texts.clone(), 9_000),
        (no_value(&texts), texts.clone(), 9_000),
        (no_value(&DataType::Utf8), DataType::Utf8, 4_000),
    ] {
        assert_eq!(size_of(&column, &target, usize::MAX)(0..1_000), size, "{target}");
    }
}

/// Empty strings followed by long ones: the density of the first rows would put every remaining row
/// in one window, which normalization would copy whole. The same goes for a few long values that
/// all rows of a dictionary or list view refer to.
#[test]
fn a_window_is_limited_by_the_size_of_its_rows() {
    const TARGET: usize = 100_000;
    let long = "x".repeat(10_000);
    let skewed: ArrayRef = Arc::new(LargeStringArray::from_iter_values(
        (0..3_000).map(|_| "").chain((0..200).map(|_| long.as_str())),
    ));
    let value = Arc::new(StringArray::from(vec![long.as_str()]));
    let repeated: ArrayRef = Arc::new(DictionaryArray::<Int8Type>::new(vec![0; 3_200].into(), value.clone()));
    let views = ListViewArray::new(
        item(&DataType::Utf8),
        vec![0; 3_200].into(),
        vec![1; 3_200].into(),
        value,
        None,
    );
    for (column, offset, suggested, expected) in [
        (&skewed, 0, 1_000, 1_000..=1_000),
        (&skewed, 2_990, 1_000_000, 10..=30),
        // A single row is a window, however long.
        (&skewed, 3_000, 0, 1..=1),
        (&repeated, 0, usize::MAX, 9..=9),
        (&(Arc::new(views) as ArrayRef), 0, usize::MAX, 9..=9),
    ] {
        let batch = RecordBatch::try_from_iter([("value", column.clone())]).unwrap();
        let schema = normalize_schema(&batch.schema()).unwrap();
        let rows = window_rows(&batch, &schema, offset, suggested, TARGET);
        assert!(
            expected.contains(&rows),
            "{rows} rows from {offset} of {}",
            column.data_type()
        );
    }
}

#[test]
fn nested_views_are_not_sized_past_the_limit() {
    let mut column: ArrayRef = Arc::new(Int64Array::from(vec![1; 1_000]));
    for _ in 0..6 {
        let (offsets, sizes) = (vec![0; 1_000].into(), vec![1_000; 1_000].into());
        column = Arc::new(ListViewArray::new(
            item(column.data_type()),
            offsets,
            sizes,
            column,
            None,
        ));
    }
    let batch = RecordBatch::try_from_iter([("value", column)]).unwrap();
    let schema = normalize_schema(&batch.schema()).unwrap();
    let size = size_of_all(batch.columns(), schema.fields(), 100_000)(0..1_000);
    assert!((100_001..200_000).contains(&size), "{size}");
}
