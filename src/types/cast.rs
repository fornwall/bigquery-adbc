//! The Arrow casts that bulk ingest and Storage Read results need.
//!
//! `arrow-cast` would link every string, decimal and temporal parsing kernel to reach a handful of
//! type pairs; these kernels cover exactly those pairs. They trust their input arrays, which
//! `crate::ffi::import::import_batch` and the IPC reader validate in full.

use std::sync::Arc;

use arrow_array::builder::GenericByteBuilder;
use arrow_array::cast::AsArray;
use arrow_array::types::{
    ArrowDictionaryKeyType, BinaryType, BinaryViewType, ByteArrayType, ByteViewType, Date32Type, Date64Type,
    Decimal128Type, Decimal256Type, DecimalType, Float16Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
    Int64Type, IntervalDayTimeType, IntervalMonthDayNanoType, IntervalYearMonthType, LargeBinaryType, LargeUtf8Type,
    StringViewType, Time32MillisecondType, Time32SecondType, Time64MicrosecondType, Time64NanosecondType,
    TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType, UInt8Type,
    UInt16Type, UInt32Type, Utf8Type,
};
use arrow_array::{
    Array, ArrayRef, ArrowNativeTypeOp, ArrowPrimitiveType, BinaryArray, FixedSizeBinaryArray, GenericByteArray,
    GenericByteViewArray, PrimitiveArray, downcast_dictionary_array, make_array,
};
use arrow_buffer::{ArrowNativeType, Buffer, IntervalMonthDayNano, MutableBuffer, NullBuffer, OffsetBuffer};
use arrow_data::ArrayData;
use arrow_data::transform::MutableArrayData;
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
        (DataType::Dictionary(_, _), _) => {
            return cast_array(&unpack_dictionary(column)?, data_type);
        }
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

/// Materializes a dictionary as its value type, the shape the Storage Write API expects.
///
/// This is `arrow_select::take::take(values, keys)`, without linking its kernels for each type.
fn unpack_dictionary(column: &ArrayRef) -> CastResult {
    downcast_dictionary_array!(
        column => expand_dictionary(column.values(), column.keys()),
        _ => Err(unsupported()),
    )
}

/// The index of a NULL row, among those of the values that a gather copies.
const NULL_ROW: usize = usize::MAX;

/// The average run from which a type-erased `MutableArrayData` extend for each run is faster than
/// copying the values one at a time.
const MIN_RUN_ROWS: usize = 8;

/// Only reading the keys is generic, so each gather is compiled once.
fn expand_dictionary<K: ArrowDictionaryKeyType>(values: &ArrayRef, keys: &PrimitiveArray<K>) -> CastResult {
    let indices = keys.values().iter().map(|key| key.to_usize().unwrap_or(NULL_ROW));
    gather(values, indices.collect(), keys.nulls())
}

/// Splits indices into runs that ascend by one and runs of [`NULL_ROW`].
fn runs(indices: &[usize]) -> impl Iterator<Item = &[usize]> {
    indices.chunk_by(|&index, &next| next == if index == NULL_ROW { NULL_ROW } else { index + 1 })
}

fn gather(values: &ArrayRef, mut indices: Vec<usize>, nulls: Option<&NullBuffer>) -> CastResult {
    for (row, index) in indices.iter_mut().enumerate() {
        if nulls.is_some_and(|nulls| nulls.is_null(row)) {
            *index = NULL_ROW;
        } else if *index >= values.len() {
            return Err("a dictionary key is out of bounds".to_owned());
        }
    }
    let run_count = runs(&indices).count();
    // One run is a slice, which shares its buffers.
    if let Some(&first) = indices.first()
        && first != NULL_ROW
        && run_count == 1
    {
        return Ok(values.slice(first, indices.len()));
    }
    let scattered = run_count * MIN_RUN_ROWS > indices.len();
    match values.data_type() {
        DataType::Utf8 => gather_bytes::<Utf8Type>(values, &indices, scattered),
        DataType::LargeUtf8 => gather_bytes::<LargeUtf8Type>(values, &indices, scattered),
        DataType::Binary => gather_bytes::<BinaryType>(values, &indices, scattered),
        DataType::LargeBinary => gather_bytes::<LargeBinaryType>(values, &indices, scattered),
        data_type => match data_type.primitive_width() {
            Some(width) if scattered => gather_fixed_width(&values.to_data(), &indices, width),
            _ => gather_runs(values, &indices),
        },
    }
}

fn gather_runs(values: &ArrayRef, indices: &[usize]) -> CastResult {
    let values = values.to_data();
    let mut gathered = MutableArrayData::new(vec![&values], indices.contains(&NULL_ROW), indices.len());
    for run in runs(indices) {
        match run.first() {
            Some(&first) if first != NULL_ROW => gathered.try_extend(0, first, first + run.len()),
            _ => gathered.try_extend_nulls(run.len()),
        }
        .map_err(|source| format!("failed to expand the dictionary: {source}"))?;
    }
    Ok(make_array(gathered.freeze()))
}

/// Gathers strings or binary values, refusing more bytes than their offsets can address before
/// copying any.
fn gather_bytes<T: ByteArrayType>(values: &ArrayRef, indices: &[usize], scattered: bool) -> CastResult {
    let array = values.as_bytes::<T>();
    let length = indices
        .iter()
        .filter(|&&index| index != NULL_ROW)
        .map(|&index| array.value_length(index).as_usize())
        .sum::<usize>();
    if T::Offset::from_usize(length).is_none() {
        return Err(format!(
            "{length} bytes of expanded dictionary values do not fit {}-bit offsets",
            size_of::<T::Offset>() * 8
        ));
    }
    if !scattered {
        return gather_runs(values, indices);
    }
    let mut gathered = GenericByteBuilder::<T>::with_capacity(indices.len(), length);
    for &index in indices {
        if index == NULL_ROW || array.is_null(index) {
            gathered.append_null();
        } else {
            gathered.append_value(array.value(index));
        }
    }
    Ok(Arc::new(gathered.finish()))
}

/// Gathers primitive values, whose layout only depends on their `width` in bytes.
fn gather_fixed_width(values: &ArrayData, indices: &[usize], width: usize) -> CastResult {
    let source = values.buffers().first().map_or(&[][..], Buffer::as_slice);
    let mut gathered = MutableBuffer::from_len_zeroed(indices.len() * width);
    for (value, &index) in gathered.chunks_exact_mut(width).zip(indices) {
        if index != NULL_ROW {
            let start = (values.offset() + index) * width;
            value.copy_from_slice(source.get(start..start + width).ok_or_else(out_of_range)?);
        }
    }
    let valid = NullBuffer::from_iter(indices.iter().map(|&index| index != NULL_ROW && values.is_valid(index)));
    ArrayData::builder(values.data_type().clone())
        .len(indices.len())
        .add_buffer(gathered.into())
        .nulls(Some(valid).filter(|nulls| nulls.null_count() > 0))
        .build()
        .map(make_array)
        .map_err(|source| format!("failed to expand the dictionary: {source}"))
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
