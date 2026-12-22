use arrow_array::types::UInt64Type;
use arrow_array::{
    BinaryViewArray, Date32Array, Date64Array, Decimal128Array, Decimal256Array, DictionaryArray, Float16Array,
    Float32Array, Float64Array, Int8Array, Int32Array, Int64Array, IntervalDayTimeArray, IntervalMonthDayNanoArray,
    IntervalYearMonthArray, LargeBinaryArray, LargeStringArray, ListArray, StringArray, StringViewArray,
    Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray, Time64NanosecondArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray, UInt64Array,
};
use arrow_buffer::{IntervalDayTime, i256};
use arrow_select::take::take;

use super::*;
use crate::test_support::arrow::{decimal_array, typed};

/// `half::f16`, reached through arrow rather than through a dev-dependency on `half`.
type F16 = <Float16Type as ArrowPrimitiveType>::Native;

fn cast(column: impl Array + 'static, data_type: &DataType) -> ArrayRef {
    cast_array(&(Arc::new(column) as ArrayRef), data_type).unwrap()
}

#[track_caller]
fn assert_casts(column: impl Array + 'static, data_type: &DataType, expected: &dyn Array) {
    assert_eq!(cast(column, data_type).as_ref(), expected);
}

/// The whole reason, which must not contain the value.
fn cast_error(column: impl Array + 'static, data_type: &DataType) -> String {
    cast_array(&(Arc::new(column) as ArrayRef), data_type).unwrap_err()
}

#[test]
fn integers_whose_complete_domain_fits_widen_to_int64() {
    fn widens<T: ArrowPrimitiveType>(min: T::Native, max: T::Native)
    where
        i64: From<T::Native>,
    {
        assert_casts(
            PrimitiveArray::<T>::from_iter([Some(min), None, Some(max)]),
            &DataType::Int64,
            &Int64Array::from(vec![Some(i64::from(min)), None, Some(i64::from(max))]),
        );
    }
    widens::<Int8Type>(i8::MIN, i8::MAX);
    widens::<Int16Type>(i16::MIN, i16::MAX);
    widens::<Int32Type>(i32::MIN, i32::MAX);
    widens::<UInt8Type>(0, u8::MAX);
    widens::<UInt16Type>(0, u16::MAX);
    widens::<UInt32Type>(0, u32::MAX);

    let refused = cast_error(UInt64Array::from(vec![0]), &DataType::Int64);
    assert_eq!(refused, "the cast is not supported");
}

#[test]
fn floats_widen_to_float64() {
    assert_casts(
        Float16Array::from(vec![Some(F16::from_f32(0.5)), None, Some(F16::MAX)]),
        &DataType::Float64,
        &Float64Array::from(vec![Some(0.5), None, Some(65504.0)]),
    );

    assert_casts(
        Float32Array::from(vec![0.25_f32]),
        &DataType::Float64,
        &Float64Array::from(vec![0.25]),
    );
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
fn views_and_fixed_size_binaries_materialize() {
    let view = StringViewArray::from(vec![Some("short"), None, Some("a string too long for an inline view")]);
    assert_casts(
        view,
        &DataType::Utf8,
        &StringArray::from(vec![Some("short"), None, Some("a string too long for an inline view")]),
    );

    let view = BinaryViewArray::from(vec![Some(b"ab".as_slice()), None]);
    assert_casts(
        view,
        &DataType::Binary,
        &BinaryArray::from_opt_vec(vec![Some(b"ab".as_slice()), None]),
    );

    let fixed = FixedSizeBinaryArray::try_from_sparse_iter_with_size(
        [Some(b"ab"), None, Some(b"cd"), Some(b"ef")].into_iter(),
        2,
    )
    .unwrap();
    let expanded = cast(fixed.slice(1, 3), &DataType::Binary);
    assert!(expanded.is_null(0));
    let expanded = typed::<BinaryArray>(&expanded);
    assert_eq!(expanded.len(), 3);
    assert_eq!(expanded.value(1), b"cd");
    assert_eq!(expanded.value(2), b"ef");
}

#[test]
fn repeated_views_reject_offset_overflow() {
    let source = BinaryViewArray::from_iter_values([vec![b'x'; 65_536]]);
    let repeated = BinaryViewArray::new(
        vec![source.views()[0]; 32_768].into(),
        source.data_buffers().to_vec(),
        None,
    );
    let message = cast_error(repeated, &DataType::Binary);
    assert_eq!(message, "view values do not fit 32-bit offsets");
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

#[test]
fn date64_requires_exact_days_in_range() {
    assert_casts(
        Date64Array::from(vec![Some(0), None, Some(86_400_000), Some(-86_400_000)]),
        &DataType::Date32,
        &Date32Array::from(vec![Some(0), None, Some(1), Some(-1)]),
    );

    for value in [86_400_001, -1] {
        let message = cast_error(Date64Array::from(vec![value]), &DataType::Date32);
        assert_eq!(message, "value is not aligned to an Arrow Date64 day");
    }

    let message = cast_error(
        Date64Array::from(vec![(i64::from(i32::MAX) + 1) * MILLISECONDS_PER_DAY]),
        &DataType::Date32,
    );
    assert_eq!(message, "value is out of range");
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

    let overflowing = decimal_array(Decimal128Array::from(vec![i128::MAX]), 38, 0);
    let message = cast_error(overflowing, &DataType::Decimal128(38, 9));
    assert_eq!(message, "value is out of range");

    let garbage = Decimal128Array::new(vec![123, i128::MAX].into(), Some(NullBuffer::from(vec![true, false])));
    let widened = cast(decimal_array(garbage, 10, 2), &DataType::Decimal128(38, 9));
    let widened = typed::<Decimal128Array>(&widened);
    assert_eq!((widened.value(0), widened.is_null(1)), (1_230_000_000, true));
}

/// These casts only widen: dropping a fractional digit or an integer one could change the value,
/// so a pair that needs to is refused even when the values would survive.
#[test]
fn a_decimal_cast_that_would_narrow_is_refused() {
    let at_scale_two = decimal_array(Decimal128Array::from(vec![120]), 10, 2);
    let wide = decimal_array(Decimal256Array::from(vec![i256::from_i128(1)]), 10, 9);
    for (column, target) in [
        (at_scale_two, DataType::Decimal128(10, 1)),
        (wide.clone(), DataType::Decimal256(10, 0)),
        (wide, DataType::Decimal128(10, 9)),
    ] {
        let message = cast_error(column, &target);
        assert_eq!(message, "the cast is not supported");
    }
}

#[test]
fn times_rescale_to_microseconds() {
    let micros = DataType::Time64(TimeUnit::Microsecond);

    assert_casts(
        Time32SecondArray::from(vec![Some(0), None, Some(86_399)]),
        &micros,
        &Time64MicrosecondArray::from(vec![Some(0), None, Some(86_399_000_000)]),
    );

    assert_casts(
        Time32MillisecondArray::from(vec![Some(1), None]),
        &micros,
        &Time64MicrosecondArray::from(vec![Some(1_000), None]),
    );

    assert_casts(
        Time64NanosecondArray::from(vec![Some(1_999), None]),
        &micros,
        &Time64MicrosecondArray::from(vec![Some(1), None]),
    );
}

#[test]
fn timestamp_rescaling_keeps_the_instant() {
    let utc = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    let naive = DataType::Timestamp(TimeUnit::Microsecond, None);

    assert_casts(
        TimestampSecondArray::from(vec![Some(1), None, Some(-1)]),
        &naive,
        &TimestampMicrosecondArray::from(vec![Some(1_000_000), None, Some(-1_000_000)]),
    );

    assert_casts(
        TimestampMillisecondArray::from(vec![Some(1)]),
        &naive,
        &TimestampMicrosecondArray::from(vec![1_000]),
    );

    // An instant rounds down, so a pre-1970 one does not move into a later microsecond.
    assert_casts(
        TimestampNanosecondArray::from(vec![Some(1_999), None, Some(-1_999)]),
        &naive,
        &TimestampMicrosecondArray::from(vec![Some(1), None, Some(-2)]),
    );

    // Relabelling a zone keeps the epoch value: only the metadata changes. Array equality
    // compares the data types, zones included.
    assert_casts(
        TimestampMicrosecondArray::from(vec![7]).with_timezone("America/New_York".to_string()),
        &utc,
        &TimestampMicrosecondArray::from(vec![7]).with_timezone("UTC".to_string()),
    );

    // An empty zone is dropped rather than relabelled, and must not shift either.
    assert_casts(
        TimestampMicrosecondArray::from(vec![7]).with_timezone(String::new()),
        &naive,
        &TimestampMicrosecondArray::from(vec![7]),
    );

    let message = cast_error(TimestampSecondArray::from(vec![i64::MIN]), &naive);
    assert_eq!(message, "value is out of range");
}

#[test]
fn narrower_intervals_become_month_day_nano_intervals() {
    assert_casts(
        IntervalYearMonthArray::from(vec![Some(14), None, Some(-25)]),
        &DataType::Interval(IntervalUnit::MonthDayNano),
        &IntervalMonthDayNanoArray::from(vec![
            Some(IntervalMonthDayNano::new(14, 0, 0)),
            None,
            Some(IntervalMonthDayNano::new(-25, 0, 0)),
        ]),
    );

    assert_casts(
        IntervalDayTimeArray::from(vec![Some(IntervalDayTime::new(2, -3)), None]),
        &DataType::Interval(IntervalUnit::MonthDayNano),
        &IntervalMonthDayNanoArray::from(vec![Some(IntervalMonthDayNano::new(0, 2, -3_000_000)), None]),
    );
}

/// The values themselves are cast after expansion, so a dictionary of a narrower type still lands
/// on the normalized BigQuery type.
#[test]
fn dictionary_values_are_cast_after_expansion() {
    let dictionary = DictionaryArray::<Int32Type>::new(
        Int32Array::from(vec![Some(0), None]),
        Arc::new(Int8Array::from(vec![7])),
    );
    assert_casts(dictionary, &DataType::Int64, &Int64Array::from(vec![Some(7), None]));
}

#[test]
fn dictionary_expansion_matches_arrow_select_take() {
    // One representative per value layout the gathers must copy correctly: each byte type, with
    // values sliced away from their buffers' start, primitives, decimals with parameters, zoned
    // timestamps, lists.
    let value_arrays: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(vec![Some("a"), None, Some("bcd")])),
        Arc::new(StringArray::from(vec![Some("skipped"), Some("a"), None, Some("bcd")]).slice(1, 3)),
        Arc::new(LargeStringArray::from(vec![Some("a"), None, Some("bcd")])),
        Arc::new(LargeBinaryArray::from_opt_vec(vec![
            Some(b"ab".as_slice()),
            None,
            Some(b""),
        ])),
        Arc::new(Int64Array::from(vec![Some(1), None, Some(i64::MAX)])),
        Arc::new(Int64Array::from(vec![Some(9), Some(1), None, Some(i64::MAX)]).slice(1, 3)),
        Arc::new(BinaryArray::from_opt_vec(vec![
            Some(b"ab".as_slice()),
            None,
            Some(b"c"),
        ])),
        decimal_array(Decimal128Array::from(vec![Some(1), None, Some(-2)]), 38, 9),
        Arc::new(TimestampMicrosecondArray::from(vec![Some(1), None, Some(-1)]).with_timezone("UTC".to_string())),
        Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(vec![
            Some(vec![Some(1), Some(2)]),
            None,
            Some(vec![]),
        ])),
    ];
    let keys = Int32Array::from(vec![
        Some(2),
        None,
        Some(0),
        Some(1),
        Some(2),
        None,
        None,
        Some(2),
        Some(0),
    ]);
    for values in value_arrays {
        let dictionary = DictionaryArray::new(keys.clone(), values.clone());
        let expanded = cast(dictionary.clone(), values.data_type());
        let expected = take(values.as_ref(), &keys, None).unwrap();
        assert_eq!(expanded.as_ref(), expected.as_ref(), "{}", values.data_type());

        // A sliced dictionary gathers through its logical key window.
        let sliced = dictionary.slice(1, 3);
        let expanded = cast(sliced, values.data_type());
        let expected = take(values.as_ref(), &keys.slice(1, 3), None).unwrap();
        assert_eq!(expanded.as_ref(), expected.as_ref(), "sliced {}", values.data_type());
    }

    // The narrowest signed keys and the widest unsigned ones.
    let values: ArrayRef = Arc::new(StringArray::from(vec!["a", "b"]));
    let keys = vec![Some(1), None, Some(0)];
    let narrow = DictionaryArray::<Int8Type>::new(keys.into(), values.clone());
    let wide = DictionaryArray::<UInt64Type>::new(vec![Some(1), None, Some(0)].into(), values);
    let expected = StringArray::from(vec![Some("b"), None, Some("a")]);
    assert_casts(narrow, &DataType::Utf8, &expected);
    assert_casts(wide, &DataType::Utf8, &expected);
}

#[test]
fn contiguous_dictionary_keys_reuse_buffers() {
    let values: ArrayRef = Arc::new(StringArray::from(vec![
        Some("outside"),
        Some("first"),
        None,
        Some("last"),
        Some("outside"),
    ]));
    let dictionary = DictionaryArray::<Int32Type>::new(Int32Array::from(vec![4, 1, 2, 3, 0]), values.clone());
    let expanded = cast(dictionary.slice(1, 3), &DataType::Utf8);
    assert_eq!(expanded.as_ref(), values.slice(1, 3).as_ref());
    assert_eq!(
        typed::<StringArray>(&expanded).value_data().as_ptr(),
        typed::<StringArray>(&values).value_data().as_ptr(),
    );

    let empty = expand_dictionary(&values, &Int32Array::from(Vec::<i32>::new())).unwrap();
    assert_eq!(empty.as_ref(), values.slice(0, 0).as_ref());
}

#[test]
fn dictionary_runs_match_arrow_take() {
    // Five values make ascending key runs too short for `MutableArrayData`, so they are copied row
    // by row; sixty-four make them long enough for it. A NULL value inside a run ends it.
    let text = |count: usize| -> ArrayRef {
        Arc::new(StringArray::from_iter(
            (0..count).map(|index| (index % 7 != 1).then(|| format!("value {index}"))),
        ))
    };
    let numbers = |count: usize| -> ArrayRef {
        Arc::new(Int64Array::from_iter(
            (0..count).map(|index| (index % 7 != 1).then(|| i64::try_from(index).unwrap())),
        ))
    };
    let valid: [fn(usize) -> bool; 4] = [|_| true, |_| false, |row| row % 32 < 28, |row| row % 2 == 0];
    for values in [text(5), numbers(5), text(64), numbers(64)] {
        for valid in valid {
            // An invalid key behind a NULL is never read.
            let keys = Int32Array::new(
                (0..160)
                    .map(|row| {
                        if valid(row) {
                            i32::try_from(row % values.len()).unwrap()
                        } else {
                            -1
                        }
                    })
                    .collect(),
                Some(NullBuffer::from_iter((0..160).map(valid))),
            );
            for start in [0, 1, 7, 8, 31, 63, 64] {
                for length in [0, 1, 3, 32, 65] {
                    let keys = keys.slice(start, length);
                    let expanded = expand_dictionary(&values, &keys).unwrap();
                    let expected = take(values.as_ref(), &keys, None).unwrap();
                    assert_eq!(
                        expanded.as_ref(),
                        expected.as_ref(),
                        "{} values, {start}/{length}",
                        values.len()
                    );
                }
            }
        }
    }
}

/// Repeating one value can expand a small dictionary past 32-bit offsets. That is refused from the
/// keys alone, before gigabytes are copied into a buffer that could never be an array.
#[test]
fn oversized_dictionary_expansion_is_refused() {
    let values: ArrayRef = Arc::new(StringArray::from(vec!["x".repeat(1 << 20)]));
    let keys = Int32Array::from(vec![0; 2048]);
    let message = expand_dictionary(&values, &keys).unwrap_err();
    assert_eq!(
        message,
        "2147483648 bytes of expanded dictionary values do not fit 32-bit offsets"
    );
}

#[test]
fn out_of_bounds_dictionary_keys_are_rejected() {
    let values: ArrayRef = Arc::new(StringArray::from(vec!["a"]));
    for key in [5, 1, -1] {
        for keys in [vec![Some(key)], vec![None, Some(0), Some(key), None]] {
            let message = expand_dictionary(&values, &Int32Array::from(keys)).unwrap_err();
            assert_eq!(message, "a dictionary key is out of bounds");
        }
    }
}
