//! The Arrow casts that bulk ingest and Storage Read results need.
//!
//! `arrow-cast` would link every string, decimal and temporal parsing kernel to reach a handful of
//! type pairs; these kernels cover exactly those pairs. They trust their input arrays, which
//! `crate::ffi::import::import_batch` and the IPC reader validate in full.

use std::sync::Arc;

use arrow_array::builder::GenericByteBuilder;
use arrow_array::cast::AsArray;
use arrow_array::types::{
    BinaryType, BinaryViewType, ByteArrayType, ByteViewType, Date32Type, Date64Type, Decimal128Type, Decimal256Type,
    DecimalType, Float16Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, IntervalDayTimeType,
    IntervalMonthDayNanoType, IntervalYearMonthType, LargeBinaryType, LargeUtf8Type, StringViewType,
    Time32MillisecondType, Time32SecondType, Time64MicrosecondType, Time64NanosecondType, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType, UInt8Type, UInt16Type, UInt32Type,
    Utf8Type,
};
use arrow_array::{
    Array, ArrayRef, ArrowNativeTypeOp, ArrowPrimitiveType, BinaryArray, FixedSizeBinaryArray, GenericByteArray,
    GenericByteViewArray, PrimitiveArray,
};
use arrow_buffer::{ArrowNativeType, IntervalMonthDayNano, OffsetBuffer};
use arrow_schema::{DataType, IntervalUnit, TimeUnit};

use crate::types::temporal::MILLISECONDS_PER_DAY;

/// The failure is a reason, which the callers put after the name of the column.
type CastResult = Result<ArrayRef, String>;

/// Casts `column` to `data_type`, a canonical BigQuery Arrow type.
pub(crate) fn cast_array(column: &ArrayRef, data_type: &DataType) -> CastResult {
    if column.data_type() == data_type {
        return Ok(column.clone());
    }
    Ok(match (column.data_type(), data_type) {
        // Integers and floats whose whole domain fits the target, so no value can be rejected.
        (DataType::Int8, DataType::Int64) => unary::<Int8Type, Int64Type>(column, i64::from),
        (DataType::Int16, DataType::Int64) => unary::<Int16Type, Int64Type>(column, i64::from),
        (DataType::Int32, DataType::Int64) => unary::<Int32Type, Int64Type>(column, i64::from),
        (DataType::UInt8, DataType::Int64) => unary::<UInt8Type, Int64Type>(column, i64::from),
        (DataType::UInt16, DataType::Int64) => unary::<UInt16Type, Int64Type>(column, i64::from),
        (DataType::UInt32, DataType::Int64) => unary::<UInt32Type, Int64Type>(column, i64::from),
        (DataType::Float16, DataType::Float64) => unary::<Float16Type, Float64Type>(column, f64::from),
        (DataType::Float32, DataType::Float64) => unary::<Float32Type, Float64Type>(column, f64::from),
        (DataType::LargeUtf8, DataType::Utf8) => narrow_offsets::<LargeUtf8Type, Utf8Type>(column.as_string::<i64>())?,
        (DataType::Utf8View, DataType::Utf8) => from_view::<StringViewType, Utf8Type>(column.as_string_view())?,
        (DataType::LargeBinary, DataType::Binary) => {
            narrow_offsets::<LargeBinaryType, BinaryType>(column.as_binary::<i64>())?
        }
        (DataType::BinaryView, DataType::Binary) => from_view::<BinaryViewType, BinaryType>(column.as_binary_view())?,
        (DataType::FixedSizeBinary(_), DataType::Binary) => from_fixed_size_binary(column.as_fixed_size_binary())?,
        (DataType::Date64, DataType::Date32) => to_date32(column)?,
        (DataType::Decimal128(_, source_scale), DataType::Decimal128(precision, scale)) => {
            widen_decimal::<Decimal128Type, Decimal128Type>(column, *source_scale, *precision, *scale)?
        }
        (DataType::Decimal128(_, source_scale), DataType::Decimal256(precision, scale)) => {
            widen_decimal::<Decimal128Type, Decimal256Type>(column, *source_scale, *precision, *scale)?
        }
        (DataType::Decimal256(_, source_scale), DataType::Decimal256(precision, scale)) => {
            widen_decimal::<Decimal256Type, Decimal256Type>(column, *source_scale, *precision, *scale)?
        }
        // Ingest validates a time of day against the BigQuery TIME range before rescaling it.
        (DataType::Time32(TimeUnit::Second), DataType::Time64(TimeUnit::Microsecond)) => {
            unary::<Time32SecondType, Time64MicrosecondType>(column, |value| i64::from(value) * 1_000_000)
        }
        (DataType::Time32(TimeUnit::Millisecond), DataType::Time64(TimeUnit::Microsecond)) => {
            unary::<Time32MillisecondType, Time64MicrosecondType>(column, |value| i64::from(value) * 1_000)
        }
        (DataType::Time64(TimeUnit::Nanosecond), DataType::Time64(TimeUnit::Microsecond)) => {
            unary::<Time64NanosecondType, Time64MicrosecondType>(column, floor_to_microseconds)
        }
        (DataType::Timestamp(unit, _), DataType::Timestamp(TimeUnit::Microsecond, timezone)) => {
            to_timestamp_micros(column, *unit, timezone.clone())?
        }
        (DataType::Interval(IntervalUnit::YearMonth), DataType::Interval(IntervalUnit::MonthDayNano)) => {
            unary::<IntervalYearMonthType, IntervalMonthDayNanoType>(column, |months| {
                IntervalMonthDayNano::new(months, 0, 0)
            })
        }
        (DataType::Interval(IntervalUnit::DayTime), DataType::Interval(IntervalUnit::MonthDayNano)) => {
            unary::<IntervalDayTimeType, IntervalMonthDayNanoType>(column, |value| {
                IntervalMonthDayNano::new(0, value.days, i64::from(value.milliseconds) * 1_000_000)
            })
        }
        _ => return Err(unsupported()),
    })
}

/// Converts every value of a column known to be of type `S` with `op`, which cannot fail.
fn unary<S: ArrowPrimitiveType, T: ArrowPrimitiveType>(
    column: &ArrayRef,
    op: impl Fn(S::Native) -> T::Native,
) -> ArrayRef {
    Arc::new(column.as_primitive::<S>().unary::<_, T>(op))
}

fn unsupported() -> String {
    "the cast is not supported".to_string()
}

#[cold]
fn out_of_range() -> String {
    "value is out of range".to_owned()
}

/// Rebases 64-bit offsets onto the values they address, so that they fit 32 bits whenever those
/// values do. The values are shared.
fn narrow_offsets<F, T>(array: &GenericByteArray<F>) -> CastResult
where
    F: ByteArrayType<Offset = i64>,
    T: ByteArrayType<Offset = i32, Native = F::Native>,
{
    let (offsets, values, nulls) = array.clone().into_parts();
    let first = offsets.first();
    let length = offsets.last() - first;
    if i32::try_from(length).is_err() {
        return Err(format!("{length} bytes of values do not fit 32-bit offsets"));
    }
    let values = values.slice_with_length(first.as_usize(), length.as_usize());
    #[expect(clippy::cast_possible_truncation, reason = "offsets ascend, and the last one fits")]
    let offsets = offsets
        .iter()
        // A checked subtraction would keep the loop from vectorizing.
        .map(|offset| offset.wrapping_sub(first) as i32)
        .collect::<Vec<_>>();
    GenericByteArray::<T>::try_new(OffsetBuffer::new(offsets.into()), values, nulls)
        .map(|array| Arc::new(array) as ArrayRef)
        .map_err(|source| format!("failed to narrow the offsets: {source}"))
}

/// Copies the values of a view array, which can repeat a few bytes past what 32-bit offsets address.
fn from_view<V, T>(array: &GenericByteViewArray<V>) -> CastResult
where
    V: ByteViewType,
    T: ByteArrayType,
    V::Native: AsRef<T::Native>,
{
    let length = array.total_bytes_len();
    if i32::try_from(length).is_err() {
        return Err("view values do not fit 32-bit offsets".to_owned());
    }
    let mut builder = GenericByteBuilder::<T>::with_capacity(array.len(), length);
    builder.extend(array);
    Ok(Arc::new(builder.finish()))
}

fn from_fixed_size_binary(array: &FixedSizeBinaryArray) -> CastResult {
    let (width, values, nulls) = array.clone().into_parts();
    OffsetBuffer::try_from_repeated_length(width.as_usize(), array.len())
        .map_err(|_| format!("{} values of {width} bytes do not fit 32-bit offsets", array.len()))
        .and_then(|offsets| BinaryArray::try_new(offsets, values, nulls).map_err(|source| source.to_string()))
        .map(|array| Arc::new(array) as ArrayRef)
}

fn to_date32(column: &ArrayRef) -> CastResult {
    let values = column
        .as_primitive::<Date64Type>()
        .try_unary::<_, Date32Type, _>(|value| {
            if value.rem_euclid(MILLISECONDS_PER_DAY) != 0 {
                return Err("value is not aligned to an Arrow Date64 day".to_owned());
            }
            i32::try_from(value / MILLISECONDS_PER_DAY).map_err(|_| out_of_range())
        })?;
    Ok(Arc::new(values))
}

/// Pads a decimal with zeros to `scale`. Only a Storage Read column gets here, and the check of its
/// session's schema made sure that `precision` holds it. Ingest rescales decimals itself.
fn widen_decimal<S, T>(column: &ArrayRef, source_scale: i8, precision: u8, scale: i8) -> CastResult
where
    S: DecimalType,
    T: DecimalType<Native: From<i32> + From<S::Native>>,
{
    let added = u32::try_from(i16::from(scale) - i16::from(source_scale)).map_err(|_| unsupported())?;
    T::Native::from(10_i32)
        .pow_checked(added)
        .and_then(|factor| {
            let widen = |value| T::Native::from(value).mul_checked(factor);
            column.as_primitive::<S>().try_unary::<_, T, _>(widen)
        })
        .and_then(|values| values.with_precision_and_scale(precision, scale))
        .map(|array| Arc::new(array) as ArrayRef)
        // Arrow's error holds the value.
        .map_err(|_| out_of_range())
}

/// Rounding a time towards zero instead would move an instant before 1970 into a later microsecond,
/// and make a time just before midnight valid.
const fn floor_to_microseconds(nanoseconds: i64) -> i64 {
    nanoseconds.div_euclid(1_000)
}

/// Rescales an instant. Timestamp values are absolute, so the target time zone is metadata only:
/// ingest only ever relabels a zoned timestamp as UTC or drops an empty zone.
fn to_timestamp_micros(column: &ArrayRef, unit: TimeUnit, timezone: Option<Arc<str>>) -> CastResult {
    let values = match unit {
        TimeUnit::Second => scale_up::<TimestampSecondType>(column, 1_000_000)?,
        TimeUnit::Millisecond => scale_up::<TimestampMillisecondType>(column, 1_000)?,
        TimeUnit::Microsecond => column.as_primitive::<TimestampMicrosecondType>().clone(),
        TimeUnit::Nanosecond => column
            .as_primitive::<TimestampNanosecondType>()
            .unary::<_, TimestampMicrosecondType>(floor_to_microseconds),
    };
    Ok(Arc::new(values.with_timezone_opt(timezone)))
}

fn scale_up<T>(column: &ArrayRef, scale: i64) -> Result<PrimitiveArray<TimestampMicrosecondType>, String>
where
    T: ArrowPrimitiveType<Native = i64>,
{
    column
        .as_primitive::<T>()
        .try_unary::<_, TimestampMicrosecondType, _>(|value| value.checked_mul(scale).ok_or_else(out_of_range))
}

#[cfg(test)]
mod tests;
