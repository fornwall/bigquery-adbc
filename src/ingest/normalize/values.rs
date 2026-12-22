//! Checks values against what BigQuery can store, and converts them to the wire.
//!
//! A value of the right Arrow type can still be outside its BigQuery type. Refusing it before the
//! request names its column and row, which a service error does not.

use std::ops::Range;
use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::types::{
    ArrowPrimitiveType, Date32Type, IntervalDayTimeType, IntervalMonthDayNanoType, TimestampMicrosecondType,
};
use arrow_array::{Array, ArrayRef, IntervalMonthDayNanoArray, downcast_primitive_array};
use arrow_buffer::{Buffer, IntervalMonthDayNano};
use arrow_schema::{DataType, Field, IntervalUnit, TimeUnit};

use super::decimal::normalize_decimal;
use super::{Normalized, refuse};
use crate::metadata;
use crate::types::cast::cast_array;
use crate::types::temporal::{
    MICROSECONDS_PER_DAY, MILLISECONDS_PER_DAY, NANOSECONDS_PER_DAY, SECONDS_PER_DAY, check_interval_months_days,
    civil_from_days, truncate_to_microsecond_precision,
};

/// 0001-01-01 to 9999-12-31, as days since the epoch.
const CALENDAR: Range<i64> = -719_162..2_932_897;

pub(super) fn normalize_values(column: ArrayRef, field: &Field) -> Normalized {
    if column.data_type().is_decimal() {
        return normalize_decimal(&column, field);
    }
    check_domain(&column)?;
    let column = match column.data_type() {
        DataType::Duration(unit) => duration_intervals(&column, *unit),
        DataType::Interval(IntervalUnit::MonthDayNano) => truncate_intervals(column),
        _ => cast_array(&column, field.data_type())?,
    };
    check_max_length(&column, field)?;
    Ok(column)
}

/// Refuses the first value that is `invalid`, for `reason`. The values behind NULLs are arbitrary.
///
/// Almost every column is valid, so one pass without branches looks at all its values first, four at
/// a time because the compiler does not unroll loops when it optimizes for size.
pub(super) fn check<T: Copy>(
    column: &ArrayRef,
    values: &[T],
    invalid: impl Fn(T) -> bool,
    reason: std::fmt::Arguments<'_>,
) -> Normalized<()> {
    let (fours, rest) = values.as_chunks();
    let found = fours.iter().fold(false, |found, &[a, b, c, d]| {
        found | invalid(a) | invalid(b) | invalid(c) | invalid(d)
    });
    if !rest.iter().fold(found, |found, &value| found | invalid(value)) {
        return Ok(());
    }
    let mut rows = values.iter().zip(0..column.len());
    let refused = rows.find(|&(&value, row)| invalid(value) && column.is_valid(row));
    refuse(refused.map(|(_, row)| row), reason)
}

/// The nanoseconds in a `unit`.
const fn nanoseconds(unit: TimeUnit) -> i64 {
    match unit {
        TimeUnit::Second => 1_000_000_000,
        TimeUnit::Millisecond => 1_000_000,
        TimeUnit::Microsecond => 1_000,
        TimeUnit::Nanosecond => 1,
    }
}

fn check_domain(column: &ArrayRef) -> Normalized<()> {
    let calendar = |per_day| {
        let range = CALENDAR.start * per_day..CALENDAR.end * per_day;
        (range, "outside BigQuery's calendar, years 1 to 9999")
    };
    let (range, reason) = match column.data_type() {
        DataType::Date32 => calendar(1),
        DataType::Date64 => {
            let partial_day = |value| value % MILLISECONDS_PER_DAY != 0;
            let reason = format_args!("that is not a whole day, which a DATE cannot store");
            check(
                column,
                column.as_primitive::<arrow_array::types::Date64Type>().values(),
                partial_day,
                reason,
            )?;
            calendar(MILLISECONDS_PER_DAY)
        }
        // 64 bits of nanoseconds reach from 1677 to 2262.
        DataType::Timestamp(TimeUnit::Nanosecond, _) => return Ok(()),
        DataType::Timestamp(TimeUnit::Second, _) => calendar(SECONDS_PER_DAY),
        DataType::Timestamp(TimeUnit::Millisecond, _) => calendar(MILLISECONDS_PER_DAY),
        DataType::Timestamp(TimeUnit::Microsecond, _) => calendar(MICROSECONDS_PER_DAY),
        DataType::Time32(unit) | DataType::Time64(unit) => (
            0..NANOSECONDS_PER_DAY / nanoseconds(*unit),
            "that is not a time within one day",
        ),
        DataType::Duration(unit) if *unit != TimeUnit::Nanosecond => {
            let limit = i64::MAX / nanoseconds(*unit);
            (
                -limit..limit + 1,
                "longer than the 2562047 hours that 64 bits of nanoseconds hold",
            )
        }
        DataType::Interval(unit) => return check_intervals(column, *unit),
        _ => return Ok(()),
    };
    let values = values_buffer(column);
    let reason = format_args!("{reason}");
    // One comparison tells both ends of the range.
    let span = range.end.abs_diff(range.start);
    let outside = |value: i64| value.wrapping_sub(range.start).cast_unsigned() >= span;
    if column.data_type().primitive_width() == Some(size_of::<i32>()) {
        check(
            column,
            values.typed_data::<i32>(),
            |value| outside(value.into()),
            reason,
        )
    } else {
        check(column, values.typed_data::<i64>(), outside, reason)
    }
}

/// The values of a primitive column of any type. `Array::to_data` has them too, but costs as much
/// as a small batch does.
fn values_buffer(column: &dyn Array) -> &Buffer {
    downcast_primitive_array!(
        column => column.values().inner(),
        data_type => unreachable!("{data_type} is not a primitive type"),
    )
}

/// Checks months and days. No Arrow interval has too long a time (see [`check_interval_months_days`]).
fn check_intervals(column: &ArrayRef, unit: IntervalUnit) -> Normalized<()> {
    let outside = |months, days| check_interval_months_days(months, days).is_err();
    let reason = format_args!("outside BigQuery's INTERVAL, which holds 120000 months and 3660000 days");
    match unit {
        IntervalUnit::YearMonth => {
            let values = column
                .as_primitive::<arrow_array::types::IntervalYearMonthType>()
                .values();
            check(column, values, |months| outside(months, 0), reason)
        }
        IntervalUnit::DayTime => {
            let values = column.as_primitive::<IntervalDayTimeType>().values();
            check(column, values, |value| outside(0, value.days), reason)
        }
        IntervalUnit::MonthDayNano => {
            let values = column.as_primitive::<IntervalMonthDayNanoType>().values();
            check(column, values, |value| outside(value.months, value.days), reason)
        }
    }
}

/// The durations as intervals, truncated to microseconds.
///
/// A duration is exact elapsed time, so all of it goes into the time of the interval and none into
/// its days. BigQuery does the same: `INTERVAL 172800 SECOND` has 48 hours and no days.
fn duration_intervals(column: &ArrayRef, unit: TimeUnit) -> ArrayRef {
    let interval = |&value: &i64| {
        // Only a value behind a NULL can overflow.
        let nanoseconds = value.wrapping_mul(nanoseconds(unit));
        IntervalMonthDayNano::new(0, 0, truncate_to_microsecond_precision(nanoseconds))
    };
    let intervals = values_buffer(column).typed_data().iter().map(interval).collect();
    Arc::new(IntervalMonthDayNanoArray::new(intervals, column.nulls().cloned()))
}

/// The intervals truncated to microseconds, which most already are.
fn truncate_intervals(column: ArrayRef) -> ArrayRef {
    let array = column.as_primitive::<IntervalMonthDayNanoType>();
    let whole = |whole, value: &IntervalMonthDayNano| whole & (value.nanoseconds % 1_000 == 0);
    if array.values().iter().fold(true, whole) {
        return column;
    }
    let truncated = array.unary::<_, IntervalMonthDayNanoType>(|value| IntervalMonthDayNano {
        nanoseconds: truncate_to_microsecond_precision(value.nanoseconds),
        ..value
    });
    Arc::new(truncated)
}

/// The `BIGQUERY:max_length` of a field. Schema conversion has refused one that is not a positive
/// integer.
pub(super) fn max_length(field: &Field) -> Option<usize> {
    field.metadata().get(metadata::MAX_LENGTH)?.parse().ok()
}

/// Storage Write stores a value longer than its column allows without complaint (observed, not
/// documented). BigQuery counts the characters of a `STRING(L)` and the bytes of a `BYTES(L)`.
fn check_max_length(column: &ArrayRef, field: &Field) -> Normalized<()> {
    let Some(limit) = max_length(field) else {
        return Ok(());
    };
    let too_long =
        |value: Option<&str>| value.is_some_and(|value| value.len() > limit && value.chars().count() > limit);
    let (row, unit) = match column.data_type() {
        DataType::Utf8 => (column.as_string::<i32>().iter().position(too_long), "characters"),
        DataType::Binary => {
            let too_long = |value: Option<&[u8]>| value.is_some_and(|value| value.len() > limit);
            (column.as_binary::<i32>().iter().position(too_long), "bytes")
        }
        _ => return Ok(()),
    };
    refuse(
        row,
        format_args!("longer than its column's maximum length of {limit} {unit}"),
    )
}

/// Refuses a RANGE that does not end after it starts. A NULL bound is unbounded.
pub(super) fn check_bounds(start: &ArrayRef, end: &ArrayRef) -> Normalized<()> {
    fn disordered<T: ArrowPrimitiveType>(start: &ArrayRef, end: &ArrayRef) -> Option<usize> {
        let mut bounds = start.as_primitive::<T>().iter().zip(end.as_primitive::<T>());
        bounds.position(|bounds| matches!(bounds, (Some(start), Some(end)) if start >= end))
    }
    let row = match start.data_type() {
        DataType::Date32 => disordered::<Date32Type>(start, end),
        _ => disordered::<TimestampMicrosecondType>(start, end),
    };
    refuse(row, format_args!("whose lower bound is not below its upper bound"))
}

/// Packs the bounds of a `RANGE<DATETIME>` the way Storage Write takes them. The values behind
/// NULLs are packed too, whatever they are.
pub(super) fn pack_datetimes(column: &ArrayRef) -> ArrayRef {
    let array = column.as_primitive::<TimestampMicrosecondType>();
    Arc::new(array.unary::<_, TimestampMicrosecondType>(pack_civil_datetime))
}

/// BigQuery's packed DATETIME: year, month, day, hour, minute, second and microsecond, from the
/// most significant bits down, in 4, 5, 5, 6, 6 and 20 bits below the year.
fn pack_civil_datetime(micros: i64) -> i64 {
    const MICROS_PER_SECOND: i64 = 1_000_000;
    let (year, month, day) = civil_from_days(micros.div_euclid(MICROSECONDS_PER_DAY));
    let time = micros.rem_euclid(MICROSECONDS_PER_DAY);
    let (seconds, micros) = (time / MICROS_PER_SECOND, time % MICROS_PER_SECOND);
    let (minutes, second) = (seconds / 60, seconds % 60);
    let (hour, minute) = (minutes / 60, minutes % 60);
    let date = (((year << 4) | month) << 5) | day;
    (((((date << 5) | hour) << 6 | minute) << 6) | second) << 20 | micros
}

#[cfg(test)]
mod tests;
