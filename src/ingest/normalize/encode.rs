//! Encoding normalized values the way BigQuery's ingest wire format wants them.
//!
//! Three rewrites that Arrow itself has no notion of: a duration becomes the month-day-nano
//! interval BigQuery reads as `INTERVAL`, an interval is truncated to BigQuery's microsecond
//! precision, and a `RANGE<DATETIME>` bound is bit-packed into the single integer the Storage
//! Write API expects. Each one changes the values, never the row count or the null mask.

use std::sync::Arc;

use adbc_core::error::Result;
use arrow_array::builder::IntervalMonthDayNanoBuilder;
use arrow_array::types::{
    ArrowPrimitiveType, DurationMicrosecondType, DurationMillisecondType, DurationNanosecondType, DurationSecondType,
    IntervalMonthDayNanoType, TimestampMicrosecondType,
};
use arrow_array::{ArrayRef, PrimitiveArray, TimestampMicrosecondArray};
use arrow_schema::TimeUnit;

use super::downcast_array;
use super::site::ValueSite;
use crate::error::invalid_data;
use crate::types::temporal::{
    MICROSECONDS_PER_DAY, check_interval_micros, civil_from_days, truncate_to_microsecond_precision,
};

pub(super) fn encode_duration_column(column: &ArrayRef, unit: TimeUnit, site: &ValueSite<'_>) -> Result<ArrayRef> {
    match unit {
        TimeUnit::Second => encode_duration_values::<DurationSecondType>(column, 1_000_000_000, site),
        TimeUnit::Millisecond => encode_duration_values::<DurationMillisecondType>(column, 1_000_000, site),
        TimeUnit::Microsecond => encode_duration_values::<DurationMicrosecondType>(column, 1_000, site),
        TimeUnit::Nanosecond => encode_duration_values::<DurationNanosecondType>(column, 1, site),
    }
}

fn encode_duration_values<T>(column: &ArrayRef, scale: i128, site: &ValueSite<'_>) -> Result<ArrayRef>
where
    T: ArrowPrimitiveType<Native = i64>,
{
    let array = downcast_array::<PrimitiveArray<T>>(column, site.name())?;
    let mut builder = IntervalMonthDayNanoBuilder::with_capacity(array.len());
    for (index, value) in array.iter().enumerate() {
        let Some(value) = value else {
            builder.append_null();
            continue;
        };
        let Some(nanoseconds) = duration_interval_nanoseconds(i128::from(value) * scale) else {
            let (name, row) = (site.name(), site.row(index));
            return Err(invalid_data(format!(
                "Arrow duration ingest field {name:?} contains an out-of-range value \
                 at row {row}; the maximum is {MAX_DURATION_HOURS} hours"
            )));
        };
        builder.append_value(arrow_buffer::IntervalMonthDayNano::new(0, 0, nanoseconds));
    }
    Ok(Arc::new(builder.finish()))
}

/// The whole hours of the longest duration an ingested INTERVAL carries, for the message that
/// refuses a longer one: `i64::MAX` nanoseconds.
const MAX_DURATION_HOURS: i64 = i64::MAX / (3_600 * 1_000_000_000);

/// The nanosecond component of the INTERVAL an Arrow duration of `nanoseconds` becomes, or `None`
/// when no ingested INTERVAL carries that span.
///
/// The whole span goes in the time component. A duration is exact elapsed time, and BigQuery
/// spells it that way too: `INTERVAL 172800 SECOND` and a TIMESTAMP difference both report 48 for
/// `EXTRACT(HOUR)` and 0 for `EXTRACT(DAY)`. This also matches `format_interval`
/// (`src/parameters/values.rs`) for the same Arrow value bound as a parameter.
///
/// The span is therefore bounded by the `i64` nanoseconds of a month-day-nano interval
/// ([`MAX_DURATION_HOURS`], narrower than BigQuery's +/-10,000 years); a longer duration is refused
/// rather than respelled in days.
fn duration_interval_nanoseconds(nanoseconds: i128) -> Option<i64> {
    // Truncating towards zero first keeps the sub-microsecond policy identical for the durations
    // that do fit, whichever unit they arrived in.
    let micros = i64::try_from(nanoseconds / 1_000).ok()?;
    check_interval_micros(micros).ok()?;
    micros.checked_mul(1_000)
}

pub(super) fn truncate_interval_precision(column: &ArrayRef, site: &ValueSite<'_>) -> Result<ArrayRef> {
    let array = downcast_array::<PrimitiveArray<IntervalMonthDayNanoType>>(column, site.name())?;
    // Folded over the whole column with no early exit, so the scan vectorizes. Null slots join it:
    // at worst they cost an unneeded pass, which changes no logical value.
    let aligned = array
        .values()
        .iter()
        .fold(true, |aligned, value| aligned & (value.nanoseconds % 1_000 == 0));
    if aligned {
        return Ok(column.clone());
    }
    Ok(Arc::new(array.unary::<_, IntervalMonthDayNanoType>(|value| {
        arrow_buffer::IntervalMonthDayNano::new(
            value.months,
            value.days,
            truncate_to_microsecond_precision(value.nanoseconds),
        )
    })))
}

/// Encodes the normalized bounds of a `RANGE<DATETIME>`, whose values are within BigQuery's
/// calendar. The arithmetic is total, so the arbitrary payload of a null slot is packed too.
pub(super) fn encode_datetime_bounds(column: &ArrayRef, site: &ValueSite<'_>) -> Result<ArrayRef> {
    let array = downcast_array::<TimestampMicrosecondArray>(column, site.name())?;
    Ok(Arc::new(
        array.unary::<_, TimestampMicrosecondType>(pack_civil_datetime),
    ))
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
mod tests {
    use adbc_core::error::Status;
    use arrow_array::cast::AsArray;
    use arrow_array::types::IntervalMonthDayNanoType;
    use arrow_array::{DurationNanosecondArray, DurationSecondArray};

    use super::*;

    /// Sub-microsecond nanoseconds are truncated towards zero, the same policy every other
    /// temporal ingest column applies.
    #[test]
    fn duration_nanoseconds_below_a_microsecond_are_truncated_towards_zero() {
        let column: ArrayRef = Arc::new(DurationNanosecondArray::from(vec![1_500, -1_500]));
        let encoded = encode_duration_column(&column, TimeUnit::Nanosecond, &ValueSite::column("span", 0)).unwrap();
        let values = encoded.as_primitive::<IntervalMonthDayNanoType>();
        assert_eq!(values.value(0), arrow_buffer::IntervalMonthDayNano::new(0, 0, 1_000));
        assert_eq!(values.value(1), arrow_buffer::IntervalMonthDayNano::new(0, 0, -1_000));
    }

    /// A duration no INTERVAL can carry names the field and row without exposing the value.
    #[test]
    fn a_duration_beyond_the_interval_range_is_refused_by_field_and_row() {
        let column: ArrayRef = Arc::new(DurationSecondArray::from(vec![0, i64::MAX]));
        let failure = encode_duration_column(&column, TimeUnit::Second, &ValueSite::column("span", 0)).unwrap_err();
        assert_eq!(failure.status, Status::InvalidData);
        assert_eq!(
            failure.message,
            "Arrow duration ingest field \"span\" contains an out-of-range value at row 1; \
             the maximum is 2562047 hours"
        );
    }

    /// A null bound's payload is arbitrary, so packing must accept any integer.
    #[test]
    fn null_datetime_bounds_pack_any_payload() {
        let values = vec![i64::MIN, 1_000_001, i64::MAX];
        let nulls = arrow_buffer::NullBuffer::from(vec![false, true, false]);
        let column: ArrayRef = Arc::new(TimestampMicrosecondArray::new(values.into(), Some(nulls)));
        let packed = encode_datetime_bounds(&column, &ValueSite::column("start", 0)).unwrap();
        let packed = packed.as_primitive::<TimestampMicrosecondType>();
        assert_eq!(
            packed.iter().collect::<Vec<_>>(),
            [None, Some(138_630_961_516_511_233), None]
        );
    }
}
