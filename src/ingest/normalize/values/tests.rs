use arrow_array::types::{
    ArrowTimestampType, Date64Type, DurationMicrosecondType, DurationMillisecondType, DurationNanosecondType,
    DurationSecondType, IntervalYearMonthType, Time32MillisecondType, Time32SecondType, Time64MicrosecondType,
    Time64NanosecondType, TimestampMillisecondType, TimestampSecondType,
};
use arrow_array::{
    BinaryArray, Date32Array, IntervalDayTimeArray, LargeStringArray, PrimitiveArray, StringArray, StructArray,
    Time64MicrosecondArray, Time64NanosecondArray, TimestampMicrosecondArray, TimestampNanosecondArray,
};
use arrow_buffer::{IntervalDayTime, NullBuffer};

use super::super::tests::{CALENDAR as CALENDAR_REASON, assert_refused, normalize, normalize_as};
use super::*;
use crate::test_support::arrow::{bigquery_typed, range_bounds};

/// The `valid` values are written, and each of the `invalid` ones is refused unless it is NULL.
#[track_caller]
fn check_values<T: ArrowPrimitiveType>(valid: &[T::Native], invalid: &[T::Native], reason: &str) {
    normalize(Arc::new(PrimitiveArray::<T>::from_iter_values(valid.iter().copied()))).unwrap();
    for &value in invalid {
        let nulls = NullBuffer::from(vec![true, false, true]);
        let column = PrimitiveArray::<T>::new(vec![valid[0], value, value].into(), Some(nulls));
        normalize(Arc::new(column.slice(0, 2))).unwrap();
        assert_refused(normalize(Arc::new(column)), "value", 102, reason);
    }
}

#[test]
fn values_are_checked_against_their_bigquery_type() {
    fn check_timestamps<T: ArrowTimestampType>(per_second: i64) {
        let (first, end) = (-62_135_596_800 * per_second, 253_402_300_800 * per_second);
        check_values::<T>(
            &[first, end - 1],
            &[i64::MIN, first - 1, end, i64::MAX],
            CALENDAR_REASON,
        );
    }
    check_values::<Date32Type>(
        &[-719_162, 2_932_896],
        &[i32::MIN, -719_163, 2_932_897],
        CALENDAR_REASON,
    );
    let days = [-62_135_596_800_000, 253_402_214_400_000];
    check_values::<Date64Type>(&days, &[days[0] - 86_400_000, days[1] + 86_400_000], CALENDAR_REASON);
    check_values::<Date64Type>(&days, &[-1, 1], "that is not a whole day, which a DATE cannot store");
    check_timestamps::<TimestampSecondType>(1);
    check_timestamps::<TimestampMillisecondType>(1_000);
    check_timestamps::<TimestampMicrosecondType>(1_000_000);

    let reason = "that is not a time within one day";
    check_values::<Time32SecondType>(&[0, 86_399], &[-1, 86_400], reason);
    check_values::<Time32MillisecondType>(&[0, 86_399_999], &[-1, 86_400_000], reason);
    check_values::<Time64MicrosecondType>(&[0, 86_399_999_999], &[-1, 86_400_000_000], reason);
    check_values::<Time64NanosecondType>(&[0, 86_399_999_999_999], &[-1, 86_400_000_000_000], reason);

    let reason = "longer than the 2562047 hours that 64 bits of nanoseconds hold";
    let limit = i64::MAX / 1_000_000_000;
    check_values::<DurationSecondType>(&[-limit, limit], &[i64::MIN, -limit - 1, limit + 1], reason);
    check_values::<DurationMillisecondType>(&[-limit * 1_000], &[-limit * 1_001, i64::MAX], reason);
    check_values::<DurationMicrosecondType>(&[i64::MAX / 1_000], &[i64::MAX / 1_000 + 1], reason);
    check_values::<DurationNanosecondType>(&[i64::MIN, i64::MAX], &[], reason);

    let reason = "outside BigQuery's INTERVAL, which holds 120000 months and 3660000 days";
    check_values::<IntervalYearMonthType>(&[-120_000, 120_000], &[-120_001, 120_001], reason);
    let days = |days| IntervalDayTime::new(days, i32::MAX);
    check_values::<IntervalDayTimeType>(&[days(-3_660_000)], &[days(3_660_001)], reason);
    let value = |months, days| IntervalMonthDayNano::new(months, days, i64::MAX);
    let (valid, invalid) = ([value(120_000, -3_660_000)], [value(120_001, 0), value(0, -3_660_001)]);
    check_values::<IntervalMonthDayNanoType>(&valid, &invalid, reason);
}

#[test]
fn temporal_values_are_converted_to_microseconds() {
    fn durations<T: ArrowPrimitiveType<Native = i64>>(value: i64) -> ArrayRef {
        Arc::new(PrimitiveArray::<T>::from_iter([Some(value), None]))
    }
    let intervals = |months, days, nanoseconds| -> ArrayRef {
        let value = IntervalMonthDayNano::new(months, days, nanoseconds);
        Arc::new(IntervalMonthDayNanoArray::from(vec![Some(value), None]))
    };
    let day_time = IntervalDayTimeArray::from(vec![Some(IntervalDayTime::new(-3, -14_706_008)), None]);
    let time = Time64NanosecondArray::from(vec![Some(3_723_456_789_999), None]);
    let timestamp = TimestampNanosecondArray::from(vec![Some(-1_999), None]).with_timezone("Europe/Stockholm");
    let cases: [(ArrayRef, ArrayRef); 9] = [
        // Three days are 72 hours, as a bound parameter has them too.
        (
            durations::<DurationSecondType>(259_200),
            intervals(0, 0, 259_200_000_000_000),
        ),
        (
            durations::<DurationMillisecondType>(-273_906_008),
            intervals(0, 0, -273_906_008_000_000),
        ),
        (
            durations::<DurationMicrosecondType>(273_906_007_008),
            intervals(0, 0, 273_906_007_008_000),
        ),
        (durations::<DurationNanosecondType>(-1_999), intervals(0, 0, -1_000)),
        (Arc::new(day_time), intervals(0, -3, -14_706_008_000_000)),
        (intervals(-14, -3, -1_999), intervals(-14, -3, -1_000)),
        (intervals(14, 3, 1_000), intervals(14, 3, 1_000)),
        (
            Arc::new(time),
            Arc::new(Time64MicrosecondArray::from(vec![Some(3_723_456_789), None])),
        ),
        // An instant is rounded down, not towards zero.
        (
            Arc::new(timestamp),
            Arc::new(TimestampMicrosecondArray::from(vec![Some(-2), None]).with_timezone("UTC")),
        ),
    ];
    for (column, expected) in cases {
        assert_eq!(&normalize(column).unwrap(), &expected);
    }
}

/// Characters count for a STRING and bytes for a BYTES.
#[test]
fn values_longer_than_their_column_are_refused() {
    let normalize = |column: ArrayRef, limit: &str| {
        let field = Field::new("code", column.data_type().clone(), true);
        let limit = (metadata::MAX_LENGTH.to_owned(), limit.to_owned());
        normalize_as(column, field.with_metadata([limit]))
    };
    normalize(Arc::new(StringArray::from(vec![Some("abc"), Some("äöü"), None])), "3").unwrap();
    let reason = "longer than its column's maximum length of 3 characters";
    let text = Arc::new(LargeStringArray::from(vec!["abc", "abcd"]));
    assert_refused(normalize(text, "3"), "code", 101, reason);
    let bytes = Arc::new(BinaryArray::from(vec![&b"ab"[..], b"abc"]));
    let reason = "longer than its column's maximum length of 2 bytes";
    assert_refused(normalize(bytes, "2"), "code", 101, reason);
}

fn range(kind: &str, start: ArrayRef, end: ArrayRef) -> (ArrayRef, Field) {
    let bounds = range_bounds(start.data_type().clone());
    let field = Field::new("period", DataType::Struct(bounds.clone()), true);
    let column = StructArray::new(bounds, vec![start, end], None);
    (Arc::new(column), bigquery_typed(field, format!("RANGE<{kind}>")))
}

#[test]
fn a_range_must_end_after_it_starts() {
    let dates = |values: Vec<Option<i32>>| -> ArrayRef { Arc::new(Date32Array::from(values)) };
    let instants = |value, zone: Option<&str>| -> ArrayRef {
        Arc::new(TimestampNanosecondArray::from(vec![value]).with_timezone_opt(zone))
    };
    let unbounded = (
        dates(vec![Some(0), None, Some(0), None]),
        dates(vec![Some(1), Some(0), None, None]),
    );
    let (column, field) = range("DATE", unbounded.0, unbounded.1);
    assert!(Arc::ptr_eq(&normalize_as(column.clone(), field).unwrap(), &column));

    for (kind, start, end) in [
        ("DATE", dates(vec![Some(0)]), dates(vec![Some(0)])),
        ("DATE", dates(vec![Some(0)]), dates(vec![Some(-1)])),
        ("DATETIME", instants(0, None), instants(-1, None)),
        // They are equal once they are microseconds.
        ("TIMESTAMP", instants(1, Some("UTC")), instants(999, Some("UTC"))),
    ] {
        let (column, field) = range(kind, start, end);
        // A plain STRUCT with the same fields is in no order.
        normalize(column.clone()).unwrap();
        let reason = "whose lower bound is not below its upper bound";
        assert_refused(normalize_as(column, field), "period", 100, reason);
    }
}

/// Without the packing, a range of raw epoch microseconds would be stored as other dates.
#[test]
fn only_the_bounds_of_a_datetime_range_are_packed() {
    let bounds = |value: Option<i64>| -> ArrayRef { Arc::new(TimestampMicrosecondArray::from(vec![value])) };
    let packed = bounds(Some(138_630_961_516_511_233));
    let (column, field) = range("DATETIME", bounds(Some(1_000_001)), bounds(None));
    assert_eq!(&normalize(column.clone()).unwrap(), &column);
    let normalized = normalize_as(column.clone(), field).unwrap();
    assert_eq!(normalized.as_struct().columns(), [packed.clone(), bounds(None)]);

    // The type of an ARRAY is on the list, not on its item.
    let item = Arc::new(Field::new("item", column.data_type().clone(), true));
    let list = arrow_array::FixedSizeListArray::new(item, 1, column, None);
    let field = Field::new("periods", list.data_type().clone(), true);
    let field = bigquery_typed(field, "ARRAY<RANGE<DATETIME>>");
    let normalized = normalize_as(Arc::new(list), field).unwrap();
    assert_eq!(normalized.as_list::<i32>().values().as_struct().column(0), &packed);

    // A NULL bound can have any value behind it.
    for value in [i64::MIN, i64::MAX] {
        pack_civil_datetime(value);
    }
}
