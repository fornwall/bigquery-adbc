use arrow_array::{
    BinaryViewArray, Date32Array, Date64Array, Decimal128Array, Decimal256Array, Float16Array, Float32Array,
    Float64Array, Int64Array, IntervalDayTimeArray, IntervalMonthDayNanoArray, IntervalYearMonthArray,
    LargeBinaryArray, LargeStringArray, StringArray, StringViewArray, Time32MillisecondArray, Time32SecondArray,
    Time64MicrosecondArray, Time64NanosecondArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray, UInt64Array,
};
use arrow_buffer::{IntervalDayTime, NullBuffer, i256};

use super::*;
use crate::test_support::arrow::{decimal_array, typed};

/// `half::f16`, reached through arrow rather than through a dev-dependency on `half`.
type F16 = <Float16Type as ArrowPrimitiveType>::Native;

fn cast(column: impl Array + 'static, data_type: &DataType) -> ArrayRef {
    cast_array(&col(column), data_type).unwrap()
}

fn col(array: impl Array + 'static) -> ArrayRef {
    Arc::new(array)
}

/// Array equality compares the data types, time zones included.
#[track_caller]
fn assert_casts(column: &ArrayRef, expected: &dyn Array) {
    let converted = cast_array(column, expected.data_type()).unwrap();
    assert_eq!(converted.as_ref(), expected, "{}", column.data_type());
}

#[test]
fn integers_whose_complete_domain_fits_widen_to_int64() {
    fn widens<T: ArrowPrimitiveType>(min: T::Native, max: T::Native)
    where
        i64: From<T::Native>,
    {
        assert_casts(
            &col(PrimitiveArray::<T>::from_iter([Some(min), None, Some(max)])),
            &Int64Array::from(vec![Some(i64::from(min)), None, Some(i64::from(max))]),
        );
    }
    widens::<Int8Type>(i8::MIN, i8::MAX);
    widens::<Int16Type>(i16::MIN, i16::MAX);
    widens::<Int32Type>(i32::MIN, i32::MAX);
    widens::<UInt8Type>(0, u8::MAX);
    widens::<UInt16Type>(0, u16::MAX);
    widens::<UInt32Type>(0, u32::MAX);
}

#[test]
fn values_convert_to_the_canonical_type() {
    let micros = |values: Vec<Option<i64>>| TimestampMicrosecondArray::from(values);
    let month_day_nano = |months, days, nanos| Some(IntervalMonthDayNano::new(months, days, nanos));
    let text = vec![Some("short"), None, Some("a string too long for an inline view")];
    let fixed = [Some(b"ab"), None, Some(b"cd"), Some(b"ef")].into_iter();
    let cases = [
        (
            col(Float16Array::from(vec![Some(F16::from_f32(0.5)), None, Some(F16::MAX)])),
            col(Float64Array::from(vec![Some(0.5), None, Some(65504.0)])),
        ),
        (col(Float32Array::from(vec![0.25])), col(Float64Array::from(vec![0.25]))),
        (col(StringViewArray::from(text.clone())), col(StringArray::from(text))),
        (
            col(BinaryViewArray::from(vec![Some(b"ab".as_slice()), None])),
            col(BinaryArray::from_opt_vec(vec![Some(b"ab".as_slice()), None])),
        ),
        (
            col(FixedSizeBinaryArray::try_from_sparse_iter_with_size(fixed, 2)
                .unwrap()
                .slice(1, 3)),
            col(BinaryArray::from_opt_vec(vec![
                None,
                Some(b"cd".as_slice()),
                Some(b"ef"),
            ])),
        ),
        (
            col(Date64Array::from(vec![
                Some(0),
                None,
                Some(86_400_000),
                Some(-86_400_000),
            ])),
            col(Date32Array::from(vec![Some(0), None, Some(1), Some(-1)])),
        ),
        (
            col(Time32SecondArray::from(vec![Some(0), None, Some(86_399)])),
            col(Time64MicrosecondArray::from(vec![Some(0), None, Some(86_399_000_000)])),
        ),
        (
            col(Time32MillisecondArray::from(vec![Some(1), None])),
            col(Time64MicrosecondArray::from(vec![Some(1_000), None])),
        ),
        (
            col(Time64NanosecondArray::from(vec![Some(1_999), None])),
            col(Time64MicrosecondArray::from(vec![Some(1), None])),
        ),
        (
            col(TimestampSecondArray::from(vec![Some(1), None, Some(-1)])),
            col(micros(vec![Some(1_000_000), None, Some(-1_000_000)])),
        ),
        (
            col(TimestampMillisecondArray::from(vec![1])),
            col(micros(vec![Some(1_000)])),
        ),
        // An instant rounds down, so a pre-1970 one does not move into a later microsecond.
        (
            col(TimestampNanosecondArray::from(vec![Some(1_999), None, Some(-1_999)])),
            col(micros(vec![Some(1), None, Some(-2)])),
        ),
        // Relabelling a zone, or dropping an empty one, keeps the epoch value.
        (
            col(micros(vec![Some(7)]).with_timezone("America/New_York")),
            col(micros(vec![Some(7)]).with_timezone("UTC")),
        ),
        (col(micros(vec![Some(7)]).with_timezone("")), col(micros(vec![Some(7)]))),
        (
            col(IntervalYearMonthArray::from(vec![Some(14), None, Some(-25)])),
            col(IntervalMonthDayNanoArray::from(vec![
                month_day_nano(14, 0, 0),
                None,
                month_day_nano(-25, 0, 0),
            ])),
        ),
        (
            col(IntervalDayTimeArray::from(vec![
                Some(IntervalDayTime::new(2, -3)),
                None,
            ])),
            col(IntervalMonthDayNanoArray::from(vec![
                month_day_nano(0, 2, -3_000_000),
                None,
            ])),
        ),
    ];
    for (column, expected) in cases {
        assert_casts(&column, &expected);
    }
}

/// The casts only widen: a decimal pair that would drop a digit is refused even when the values
/// would survive. The whole reason is compared, which must not contain the value.
#[test]
fn casts_that_could_change_a_value_are_refused() {
    let max = decimal_array(Decimal128Array::from(vec![i128::MAX]), 38, 0);
    let at_scale_two = decimal_array(Decimal128Array::from(vec![120]), 10, 2);
    let wide = decimal_array(Decimal256Array::from(vec![i256::from_i128(1)]), 10, 9);
    let source = BinaryViewArray::from_iter_values([vec![b'x'; 65_536]]);
    let repeated = vec![source.views()[0]; 32_768].into();
    let repeated = BinaryViewArray::new(repeated, source.data_buffers().to_vec(), None);
    let date64 = |value| col(Date64Array::from(vec![value]));
    let past_date32 = (i64::from(i32::MAX) + 1) * MILLISECONDS_PER_DAY;

    let unsupported = "the cast is not supported";
    let unaligned = "value is not aligned to an Arrow Date64 day";
    let out_of_range = "value is out of range";
    for (column, target, reason) in [
        (col(UInt64Array::from(vec![0])), DataType::Int64, unsupported),
        (at_scale_two, DataType::Decimal128(10, 1), unsupported),
        (wide.clone(), DataType::Decimal256(10, 0), unsupported),
        (wide, DataType::Decimal128(10, 9), unsupported),
        (max, DataType::Decimal128(38, 9), out_of_range),
        (date64(86_400_001), DataType::Date32, unaligned),
        (date64(-1), DataType::Date32, unaligned),
        (date64(past_date32), DataType::Date32, out_of_range),
        (
            col(TimestampSecondArray::from(vec![i64::MIN])),
            DataType::Timestamp(TimeUnit::Microsecond, None),
            out_of_range,
        ),
        (col(repeated), DataType::Binary, "view values do not fit 32-bit offsets"),
    ] {
        assert_eq!(cast_array(&column, &target).unwrap_err(), reason, "{target}");
    }
}

#[test]
fn narrowing_large_offsets_shares_the_values_of_a_slice() {
    fn narrows<F, T>(array: &GenericByteArray<F>, target: &DataType)
    where
        F: ByteArrayType<Offset = i64>,
        T: ByteArrayType<Offset = i32, Native = F::Native>,
        F::Native: PartialEq,
    {
        for (start, length) in [(0, 0), (3, 0), (0, 65_560), (1, 1), (3, 17), (8, 65_536)] {
            let source = array.slice(start, length);
            let narrowed = cast(source.clone(), target);
            let narrowed = narrowed.as_bytes::<T>();
            assert!(narrowed.iter().eq(source.iter()));
            assert_eq!(narrowed.nulls(), source.nulls());
            let first = source.value_offsets()[0].as_usize();
            assert_eq!(narrowed.values().as_ptr(), source.values()[first..].as_ptr());
        }
    }
    let strings = LargeStringArray::from_iter((0..65_560).map(|row| match row % 4 {
        0 => Some("large offset benchmark"),
        1 => None,
        2 => Some(""),
        _ => Some("non-ASCII: é中"),
    }));
    narrows::<_, Utf8Type>(&strings, &DataType::Utf8);
    let (offsets, values, nulls) = strings.into_parts();
    narrows::<_, BinaryType>(&LargeBinaryArray::new(offsets, values, nulls), &DataType::Binary);
}

#[test]
fn views_reserve_nothing_for_null_payloads() {
    let source = StringViewArray::from_iter_values(["x".repeat(65_536)]);
    let mut validity = vec![false; 1_024];
    validity[0] = true;
    let repeated = StringViewArray::new(
        vec![source.views()[0]; validity.len()].into(),
        source.data_buffers().to_vec(),
        Some(NullBuffer::from(validity)),
    );
    let materialized = cast(repeated, &DataType::Utf8);
    assert_eq!(materialized.null_count(), 1_023);
    assert_eq!(typed::<StringArray>(&materialized).value(0).len(), 65_536);
    assert!(materialized.get_buffer_memory_size() < 131_072);
}

/// Rescaling reaches all of `i256`, which is what a BIGNUMERIC holds: one digit more than any
/// precision allows. The payload of a null slot is arbitrary and must not fail the cast.
#[test]
fn decimals_widen_in_type_and_scale() {
    for (column, target, expected) in [
        (
            decimal_array(Decimal128Array::from(vec![-12]), 2, -3),
            DataType::Decimal128(5, 0),
            i256::from_i128(-12_000),
        ),
        (
            decimal_array(Decimal128Array::from(vec![123]), 38, 20),
            DataType::Decimal256(38, 20),
            i256::from_i128(123),
        ),
        (
            decimal_array(Decimal128Array::from(vec![i128::MAX]), 38, 0),
            DataType::Decimal256(76, 38),
            i256::from_i128(i128::MAX) * i256::from_i128(10).checked_pow(38).unwrap(),
        ),
        (
            decimal_array(Decimal256Array::from(vec![i256::MIN]), 38, 38),
            DataType::Decimal256(76, 38),
            i256::MIN,
        ),
    ] {
        let widened = cast(column, &target);
        assert_eq!(widened.data_type(), &target);
        let value = match target {
            DataType::Decimal128(..) => i256::from_i128(typed::<Decimal128Array>(&widened).value(0)),
            _ => typed::<Decimal256Array>(&widened).value(0),
        };
        assert_eq!(value, expected, "{target}");
    }

    let garbage = Decimal128Array::new(vec![123, i128::MAX].into(), Some(NullBuffer::from(vec![true, false])));
    let widened = cast(decimal_array(garbage, 10, 2), &DataType::Decimal128(38, 9));
    let widened = typed::<Decimal128Array>(&widened);
    assert_eq!((widened.value(0), widened.is_null(1)), (1_230_000_000, true));
}
