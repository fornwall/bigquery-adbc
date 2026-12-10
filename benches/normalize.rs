//! Microbenchmark for the Arrow normalization path: normalization alone, and `encode`, which also
//! sizes each request's window and frames it as Arrow IPC.

mod support;

use std::collections::HashMap;
use std::sync::Arc;

use adbc_driver_bigquery::internals::{ingest_encode, ingest_normalize};
use adbc_driver_bigquery::metadata;
use arrow_array::types::{Int16Type, Int32Type, Int64Type};
use arrow_array::{
    Array, ArrayRef, BooleanArray, Date32Array, Decimal128Array, Decimal256Array, DictionaryArray, Int16Array,
    Int32Array, Int64Array, IntervalMonthDayNanoArray, LargeBinaryArray, LargeStringArray, ListArray, RecordBatch,
    StringArray, StructArray, Time64MicrosecondArray, TimestampMicrosecondArray,
};
use arrow_buffer::{IntervalMonthDayNano, NullBuffer, OffsetBuffer, i256};
use arrow_schema::{DataType, Field, Schema};

use support::{print_header, run_case};

/// Builds the column at an index, of a number of rows, and the field it is normalized to.
type Column = fn(usize, usize) -> (ArrayRef, Field);

/// Each kind of input, and the most rows it is measured with.
const KINDS: [(&str, usize, Column); 13] = [
    ("canonical", 1024, canonical),
    ("calendar", 1024, calendar),
    ("nested", 1024, nested),
    ("coercing", 1024, coercing),
    ("large-offsets", 65_536, large_offsets),
    ("list-gather", 1024, list_gather),
    ("list-window", 65_536, list_window),
    ("decimal-precision", 65_536, |index, rows| decimal(index, rows, i8::MAX)),
    ("decimal-scale", 65_536, |index, rows| decimal(index, rows, 2)),
    ("dictionary-runs", 65_536, |index, rows| {
        dictionary(index, rows, |row| (row % 32 < 28).then_some(row % 256))
    }),
    ("dictionary-scattered", 65_536, |index, rows| {
        dictionary(index, rows, |row| (row % 32 < 28).then_some(row * 73 % 256))
    }),
    ("dictionary-alternating", 65_536, |index, rows| {
        dictionary(index, rows, |row| row.is_multiple_of(2).then_some(row * 73 % 256))
    }),
    ("dictionary-labels", 65_536, dictionary_labels),
];

fn main() {
    print_header();
    for rows in [1, 1024, 65_536] {
        for (kind, _, column) in KINDS.into_iter().filter(|&(_, most_rows, _)| rows <= most_rows) {
            for (width, column_count) in [("narrow", 2), ("wide", 16)] {
                let (columns, fields): (Vec<_>, Vec<_>) = (0..column_count).map(|index| column(index, rows)).unzip();
                let input = columns
                    .into_iter()
                    .zip(&fields)
                    .map(|(column, field)| (field.name(), column, field.is_nullable()));
                let batch = RecordBatch::try_from_iter_with_nullable(input).expect("the benchmark columns agree");
                let schema = Arc::new(Schema::new(fields));
                run_case(
                    &format!("{kind}/{width}"),
                    rows,
                    || batch.clone(),
                    |batch| ingest_normalize(batch, schema.clone()).expect("the benchmark batch normalizes"),
                );
                run_case(
                    &format!("{kind}/{width}/encode"),
                    rows,
                    || (),
                    |()| ingest_encode(&batch, schema.clone()).expect("the benchmark batch encodes"),
                );
            }
        }
    }
}

/// Decimals at their wire scale, declared with three integer digits and at most `declared_scale`
/// fractional ones.
fn decimal(index: usize, row_count: usize, declared_scale: i8) -> (ArrayRef, Field) {
    let scale = if index.is_multiple_of(2) { 9 } else { 38 };
    let declared_scale = scale.min(declared_scale);
    let column: ArrayRef = if index.is_multiple_of(2) {
        Arc::new(
            Decimal128Array::from_iter((0..row_count + 2).map(|row| (row % 16 != 1).then_some(1_230_000_000_i128)))
                .with_precision_and_scale(38, scale)
                .expect("the benchmark NUMERIC shape is valid")
                .slice(1, row_count),
        )
    } else {
        let value = i256::from_i128(123)
            * i256::from_i128(10)
                .checked_pow(36)
                .expect("the benchmark value fits BIGNUMERIC");
        Arc::new(
            Decimal256Array::from_iter((0..row_count + 2).map(|row| (row % 16 != 1).then_some(value)))
                .with_precision_and_scale(76, scale)
                .expect("the benchmark BIGNUMERIC shape is valid")
                .slice(1, row_count),
        )
    };
    let field = Field::new(format!("column_{index}"), column.data_type().clone(), true).with_metadata(HashMap::from([
        (metadata::PRECISION.to_owned(), (declared_scale + 3).to_string()),
        (metadata::SCALE.to_owned(), declared_scale.to_string()),
    ]));
    (column, field)
}

/// Slices of a dictionary of 256 values, with the key that `key` returns in each row.
fn dictionary(index: usize, row_count: usize, key: fn(usize) -> Option<usize>) -> (ArrayRef, Field) {
    let values: ArrayRef = if index.is_multiple_of(2) {
        Arc::new(Int64Array::from_iter_values(0..256))
    } else {
        Arc::new(StringArray::from_iter_values(
            (0..256).map(|row| format!("dictionary value {row}")),
        ))
    };
    let field = Field::new(format!("column_{index}"), values.data_type().clone(), true);
    let keys = Int32Array::from_iter(
        (0..row_count + 2).map(|row| key(row).map(|key| i32::try_from(key).expect("benchmark keys fit i32"))),
    );
    let dictionary = DictionaryArray::<Int32Type>::new(keys, values).slice(1, row_count);
    (Arc::new(dictionary), field)
}

/// A dictionary of 200-byte labels, which hold nearly every byte of the batch, then BOOLEAN columns:
/// the first request's window is sized by walking the keys.
fn dictionary_labels(index: usize, row_count: usize) -> (ArrayRef, Field) {
    let column: ArrayRef = if index == 0 {
        let labels = StringArray::from_iter_values((0..1_000).map(|label| format!("{label:0>200}")));
        let keys = Int16Array::from_iter_values(
            (0..row_count).map(|row| i16::try_from(row * 7 % 1_000).expect("the benchmark keys index 1,000 labels")),
        );
        Arc::new(DictionaryArray::<Int16Type>::new(keys, Arc::new(labels)))
    } else {
        Arc::new(BooleanArray::from_iter(
            (0..row_count).map(|row| Some(row.is_multiple_of(3))),
        ))
    };
    let data_type = match column.data_type() {
        DataType::Dictionary(_, values) => values.as_ref().clone(),
        data_type => data_type.clone(),
    };
    (column, Field::new(format!("column_{index}"), data_type, true))
}

/// DATE and TIMESTAMP values within three structs.
fn nested(index: usize, row_count: usize) -> (ArrayRef, Field) {
    let (mut column, _) = calendar(index, row_count);
    for name in ["value", "inner", "outer"] {
        let field = Field::new(name, column.data_type().clone(), false);
        column = Arc::new(StructArray::new(vec![field].into(), vec![column], None));
    }
    let field = Field::new(format!("column_{index}"), column.data_type().clone(), false);
    (column, field)
}

/// Slices of lists that hide values behind null entries, so the rest has to be gathered.
fn list_gather(index: usize, row_count: usize) -> (ArrayRef, Field) {
    let length = row_count + 2;
    let values: ArrayRef = if index.is_multiple_of(2) {
        Arc::new(Int64Array::from_iter_values(
            (0..length * 2).map(|value| i64::try_from(value).expect("benchmark values fit i64")),
        ))
    } else {
        Arc::new(StringArray::from_iter_values(
            (0..length * 2).map(|_| "gather benchmark"),
        ))
    };
    let item = Arc::new(Field::new("item", values.data_type().clone(), false));
    let list = ListArray::new(
        item,
        OffsetBuffer::from_lengths(std::iter::repeat_n(2, length)),
        values,
        Some(NullBuffer::from_iter((0..length).map(|row| row % 4 != 1))),
    )
    .slice(1, row_count);
    let field = Field::new(format!("column_{index}"), list.data_type().clone(), true);
    (Arc::new(list), field)
}

/// DATE and TIMESTAMP values, whose range is checked.
fn calendar(index: usize, row_count: usize) -> (ArrayRef, Field) {
    let column: ArrayRef = if index.is_multiple_of(2) {
        Arc::new(Date32Array::from_iter_values((0..row_count).map(|row| {
            10_000 + i32::try_from(row % 10_000).expect("benchmark day offsets fit i32")
        })))
    } else {
        Arc::new(TimestampMicrosecondArray::from_iter_values((0..row_count).map(|row| {
            946_684_800_000_000 + i64::try_from(row).expect("benchmark row counts fit i64") * 1_000_001
        })))
    };
    let field = Field::new(format!("column_{index}"), column.data_type().clone(), false);
    (column, field)
}

/// Slices of lists, where only the values within the slice are checked.
fn list_window(index: usize, row_count: usize) -> (ArrayRef, Field) {
    let (values, _) = calendar(index, (row_count + 2) * 2);
    let item = Arc::new(Field::new("item", values.data_type().clone(), false));
    let list = ListArray::new(
        item,
        OffsetBuffer::from_lengths(std::iter::repeat_n(2, row_count + 2)),
        values,
        None,
    )
    .slice(1, row_count);
    let field = Field::new(format!("column_{index}"), list.data_type().clone(), false);
    (Arc::new(list), field)
}

/// Types that keep their layout but whose values are checked.
fn canonical(index: usize, row_count: usize) -> (ArrayRef, Field) {
    let column: ArrayRef = match index % 4 {
        0 => Arc::new(Time64MicrosecondArray::from(vec![3_723_000_004; row_count])),
        1 => Arc::new(
            Decimal128Array::from(vec![12_345_i128; row_count])
                .with_precision_and_scale(10, 2)
                .expect("the static decimal shape is valid"),
        ),
        2 => Arc::new(IntervalMonthDayNanoArray::from(vec![
            IntervalMonthDayNano::new(
                1, 2, 3_000
            );
            row_count
        ])),
        _ => Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>((0..row_count).map(
            |row| Some(vec![Some(i64::try_from(row).expect("benchmark row counts fit i64"))]),
        ))),
    };
    let field = Field::new(format!("column_{index}"), column.data_type().clone(), false);
    (column, field)
}

/// Types that are cast.
fn coercing(index: usize, row_count: usize) -> (ArrayRef, Field) {
    if index.is_multiple_of(2) {
        let column = Arc::new(Int32Array::from_iter_values(
            (0..row_count).map(|row| i32::try_from(row).expect("benchmark row counts fit i32")),
        )) as ArrayRef;
        (column, Field::new(format!("column_{index}"), DataType::Int64, false))
    } else {
        let column = Arc::new(LargeStringArray::from_iter_values(
            (0..row_count).map(|_| "normalize benchmark"),
        )) as ArrayRef;
        (column, Field::new(format!("column_{index}"), DataType::Utf8, false))
    }
}

/// Slices of STRING and BYTES whose large offsets are narrowed while the values are shared.
fn large_offsets(index: usize, row_count: usize) -> (ArrayRef, Field) {
    let value = |row: usize| match row % 4 {
        0 => Some("large offset benchmark"),
        1 => None,
        2 => Some(""),
        _ => Some("non-ASCII: é中"),
    };
    let (column, data_type): (ArrayRef, _) = if index.is_multiple_of(2) {
        (
            Arc::new(LargeStringArray::from_iter((0..row_count + 2).map(value)).slice(1, row_count)),
            DataType::Utf8,
        )
    } else {
        (
            Arc::new(
                LargeBinaryArray::from_iter((0..row_count + 2).map(|row| value(row).map(str::as_bytes)))
                    .slice(1, row_count),
            ),
            DataType::Binary,
        )
    };
    (column, Field::new(format!("column_{index}"), data_type, true))
}
