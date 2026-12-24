//! The literal each bound value renders as, and the values that are refused.

use super::*;

/// The largest INTERVAL time component BigQuery accepts, in microseconds: the documented second
/// range ends at .999999, but `INTERVAL '0-0 0 87840000:0:0.000001'` is refused while
/// `INTERVAL '0-0 0 87840000:0:0'` is accepted (observed).
const MAX_INTERVAL_MICROS: i64 = 316_224_000_000_000_000;

const OUTSIDE_CALENDAR: &str = "outside BigQuery's supported year range 1 to 9999";

#[track_caller]
fn assert_renders(array: ArrayRef, expected_type: &str, expected: &str) {
    let label = format!("{} -> {expected}", array.data_type());
    let parameter = one_parameter(array);
    assert_eq!(ptype(&parameter).r#type, expected_type, "{label}");
    assert_eq!(value_of(&parameter), Some(expected), "{label}");
}

/// Compares the whole message, which must not contain the value.
#[track_caller]
fn assert_refused(array: ArrayRef, reason: &str) {
    let data_type = array.data_type().to_string();
    let error = parameters_for_row(&one_column_batch(array), 0, ParameterMode::Positional).unwrap_err();
    assert_eq!(error.status, Status::InvalidData);
    let refusal = error
        .message
        .strip_prefix("bound BigQuery parameter 0 \"value\" at row 0 is ");
    let refusal = refusal.unwrap_or(&error.message);
    let cast = format!("an Arrow {data_type} that BigQuery cannot hold: ");
    assert_eq!(refusal.strip_prefix(&cast).unwrap_or(refusal), reason, "{data_type}");
}

/// Floats spell their non-finite values and keep a signed zero. A narrower float widens exactly,
/// as ingest widens it, rather than being respelled by its shortest single-precision decimal
/// (`0.1`), which is a different FLOAT64.
#[test]
fn floats_keep_non_finite_values_and_signed_zero() {
    for (value, expected) in [
        (f64::NAN, "NaN"),
        (f64::INFINITY, "Infinity"),
        (f64::NEG_INFINITY, "-Infinity"),
        (-0.0, "-0"),
        (0.0, "0"),
    ] {
        assert_renders(col(Float64Array::from(vec![value])), "FLOAT64", expected);
    }
    for (value, expected) in [
        (f32::NAN, "NaN"),
        (f32::NEG_INFINITY, "-Infinity"),
        (-0.0, "-0"),
        (0.1, "0.10000000149011612"),
    ] {
        assert_renders(col(Float32Array::from(vec![value])), "FLOAT64", expected);
    }
    for (value, expected) in [(F16::NAN, "NaN"), (F16::INFINITY, "Infinity"), (-F16::ZERO, "-0")] {
        assert_renders(col(Float16Array::from(vec![value])), "FLOAT64", expected);
    }
}

/// BigQuery's DATE range is 0001-01-01 to 9999-12-31, and a TIME is one day. A Date64 carries
/// milliseconds, but a DATE has no time of day, so anything but an exact UTC midnight is refused
/// rather than truncated.
#[test]
fn dates_and_times_stay_within_bigquerys_range() {
    for (days, expected) in [(-719_162, "0001-01-01"), (0, "1970-01-01"), (2_932_896, "9999-12-31")] {
        assert_renders(col(Date32Array::from(vec![days])), "DATE", expected);
    }
    assert_renders(col(Date64Array::from(vec![86_400_000])), "DATE", "1970-01-02");
    for days in [-719_163, 2_932_897] {
        assert_refused(col(Date32Array::from(vec![days])), OUTSIDE_CALENDAR);
    }
    for millis in [86_400_001, -1, i64::MIN] {
        assert_refused(
            col(Date64Array::from(vec![millis])),
            "value is not aligned to an Arrow Date64 day",
        );
    }
    let aligned = i64::MIN / 86_400_000 * 86_400_000;
    assert_refused(col(Date64Array::from(vec![aligned])), "value is out of range");

    let times: [(ArrayRef, &str, ArrayRef, ArrayRef); 5] = [
        (
            col(Time32SecondArray::from(vec![86_399])),
            "23:59:59",
            col(Time32SecondArray::from(vec![86_400])),
            col(Time32SecondArray::from(vec![-1])),
        ),
        (
            col(Time32MillisecondArray::from(vec![86_399_999])),
            "23:59:59.999000",
            col(Time32MillisecondArray::from(vec![86_400_000])),
            col(Time32MillisecondArray::from(vec![-1])),
        ),
        (
            col(Time64MicrosecondArray::from(vec![86_399_999_999])),
            "23:59:59.999999",
            col(Time64MicrosecondArray::from(vec![86_400_000_000])),
            col(Time64MicrosecondArray::from(vec![-1])),
        ),
        (
            col(Time64NanosecondArray::from(vec![86_399_999_999_999])),
            "23:59:59.999999",
            col(Time64NanosecondArray::from(vec![86_400_000_000_000])),
            col(Time64NanosecondArray::from(vec![-1])),
        ),
        (
            col(Time64NanosecondArray::from(vec![3_723_000_004_999])),
            "01:02:03.000004",
            col(Time64NanosecondArray::from(vec![i64::MAX])),
            col(Time64NanosecondArray::from(vec![i64::MIN])),
        ),
    ];
    for (last, expected, past_end, negative) in times {
        assert_renders(last, "TIME", expected);
        assert_refused(past_end, "a time outside a day");
        assert_refused(negative, "a time outside a day");
    }
}

/// A zoned timestamp is a TIMESTAMP and a naive one a DATETIME. Instants round sub-microsecond
/// precision down, so a value just before the epoch stays there. Scaling a second or millisecond
/// extreme to microseconds leaves i64 and is refused as such; a microsecond extreme needs no
/// scaling and is refused by the calendar; nanoseconds span only 1677 to 2262, so both extremes
/// bind.
#[test]
fn timestamps_round_down_to_microseconds() {
    let utc = || Some(Arc::<str>::from("UTC"));
    for (micros, timezone, expected_type, expected) in [
        (-1, utc(), "TIMESTAMP", "1969-12-31T23:59:59.999999Z"),
        (1_000_002, None, "DATETIME", "1970-01-01T00:00:01.000002"),
    ] {
        let array = TimestampMicrosecondArray::from(vec![micros]).with_timezone_opt(timezone);
        assert_renders(col(array), expected_type, expected);
    }
    for (nanos, timezone, expected) in [
        (-1_999, utc(), "1969-12-31T23:59:59.999998Z"),
        (1_999, None, "1970-01-01T00:00:00.000001"),
        (-500, None, "1969-12-31T23:59:59.999999"),
        (i64::MIN, None, "1677-09-21T00:12:43.145224"),
        (i64::MAX, None, "2262-04-11T23:47:16.854775"),
    ] {
        let zoned = timezone.is_some();
        let array = TimestampNanosecondArray::from(vec![nanos]).with_timezone_opt(timezone);
        let expected_type = if zoned { "TIMESTAMP" } else { "DATETIME" };
        assert_renders(col(array), expected_type, expected);
    }
    for value in [i64::MIN, i64::MAX] {
        assert_refused(col(TimestampSecondArray::from(vec![value])), "value is out of range");
        assert_refused(
            col(TimestampMillisecondArray::from(vec![value])),
            "value is out of range",
        );
        assert_refused(col(TimestampMicrosecondArray::from(vec![value])), OUTSIDE_CALENDAR);
    }
}

/// Intervals and durations bind as INTERVAL in GoogleSQL's `Y-M D H:M:S[.F]` spelling, each sign
/// governing its group: ZetaSQL prints -1 microsecond as `0-0 0 -0:0:0.000001`, so a negative
/// sub-hour span carries its sign on a zero hour. Sub-microsecond precision truncates toward zero,
/// keeping a span's magnitude symmetric. A duration puts its whole span in the time component, as
/// ingest does, so two days are 48 hours on both paths.
#[test]
fn intervals_and_durations_render_as_googlesql() {
    let day_time = |days, millis| col(IntervalDayTimeArray::from(vec![IntervalDayTime::new(days, millis)]));
    let month_day_nano = |months, days, nanos| {
        col(IntervalMonthDayNanoArray::from(vec![IntervalMonthDayNano::new(
            months, days, nanos,
        )]))
    };
    let cases = [
        (col(IntervalYearMonthArray::from(vec![-25])), "-2-1 0 0:0:0"),
        (day_time(-3, -14_706_008), "0-0 -3 -4:5:6.008000"),
        // Milliseconds cannot leave the range a day-time interval's days already bound.
        (day_time(0, i32::MIN), "0-0 0 -596:31:23.648000"),
        (month_day_nano(14, 3, 14_706_007_008_999), "1-2 3 4:5:6.007008"),
        (month_day_nano(0, 0, -1_999), "0-0 0 -0:0:0.000001"),
        (month_day_nano(0, 0, i64::MIN), "0-0 0 -2562047:47:16.854775"),
        (col(DurationSecondArray::from(vec![-1])), "0-0 0 -0:0:1"),
        (col(DurationSecondArray::from(vec![172_800])), "0-0 0 48:0:0"),
        (col(DurationSecondArray::from(vec![-172_800])), "0-0 0 -48:0:0"),
        (col(DurationSecondArray::from(vec![90_061])), "0-0 0 25:1:1"),
        (
            col(DurationMillisecondArray::from(vec![14_706_008])),
            "0-0 0 4:5:6.008000",
        ),
        (
            col(DurationMicrosecondArray::from(vec![-14_706_007_008])),
            "0-0 0 -4:5:6.007008",
        ),
        (
            col(DurationMicrosecondArray::from(vec![MAX_INTERVAL_MICROS])),
            "0-0 0 87840000:0:0",
        ),
        (
            col(DurationMicrosecondArray::from(vec![-MAX_INTERVAL_MICROS])),
            "0-0 0 -87840000:0:0",
        ),
        (col(DurationNanosecondArray::from(vec![1_999])), "0-0 0 0:0:0.000001"),
        // A nanosecond duration cannot overflow: it only ever truncates.
        (
            col(DurationNanosecondArray::from(vec![i64::MIN])),
            "0-0 0 -2562047:47:16.854775",
        ),
    ];
    for (array, expected) in cases {
        assert_renders(array, "INTERVAL", expected);
    }

    // An Arrow duration is the only bound value wider than an INTERVAL's time.
    for refused in [
        col(IntervalYearMonthArray::from(vec![120_001])),
        day_time(3_660_001, 0),
        month_day_nano(i32::MIN, 0, i64::MIN),
        col(DurationSecondArray::from(vec![i64::MAX])),
        col(DurationMillisecondArray::from(vec![i64::MIN])),
        col(DurationMicrosecondArray::from(vec![MAX_INTERVAL_MICROS + 1])),
        col(DurationMicrosecondArray::from(vec![-MAX_INTERVAL_MICROS - 1])),
    ] {
        assert_refused(
            refused,
            "outside BigQuery's INTERVAL, which holds 120000 months, 3660000 days and 87840000 hours",
        );
    }
}

#[test]
fn converts_scalar_parameter_rows() {
    let numeric = decimal_array(Decimal128Array::from(vec![Some(12_345), None]), 10, 2);
    let label: DictionaryArray<Int8Type> = vec![Some("first"), None].into_iter().collect();
    let batch = RecordBatch::try_from_iter([
        ("text", col(StringArray::from(vec![Some("hello"), None]))),
        ("integer", col(Int64Array::from(vec![Some(42), None]))),
        ("float", col(Float64Array::from(vec![Some(f64::INFINITY), None]))),
        ("boolean", col(BooleanArray::from(vec![Some(true), None]))),
        ("bytes", col(BinaryArray::from(vec![Some(&[1, 2, 3][..]), None]))),
        ("numeric", numeric),
        ("label", col(label)),
    ])
    .unwrap();

    let parameters = parameters_for_row(&batch, 0, ParameterMode::Named).unwrap();
    let rendered: Vec<_> = parameters
        .iter()
        .map(|parameter| {
            let name = parameter.name.as_str();
            (name, ptype(parameter).r#type.as_str(), value_of(parameter))
        })
        .collect();
    assert_eq!(
        rendered,
        [
            ("text", "STRING", Some("hello")),
            ("integer", "INT64", Some("42")),
            ("float", "FLOAT64", Some("Infinity")),
            ("boolean", "BOOL", Some("true")),
            ("bytes", "BYTES", Some("AQID")),
            ("numeric", "NUMERIC", Some("123.45")),
            ("label", "STRING", Some("first")),
        ]
    );

    let nulls = parameters_for_row(&batch, 1, ParameterMode::Positional).unwrap();
    assert!(nulls.iter().all(|parameter| parameter.name.is_empty()));
    assert_eq!(values(&nulls), [None::<&str>; 7]);
}

/// BigQuery's parameter-free BIGNUMERIC spans one significant digit more than
/// `Decimal256(76, 38)` can declare, so the declared precision understates the type's own domain.
/// The read paths return the whole `i256` range and ingest accepts it back; binding a value the
/// driver itself just returned must not be refused by a third, stricter rule.
#[test]
fn bignumeric_parameters_accept_the_whole_i256_domain() {
    let bignumeric = |value: i256| decimal_array(Decimal256Array::from(vec![value]), 76, 38);

    for (value, expected) in [
        (
            i256::MAX,
            "578960446186580977117854925043439539266.34992332820282019728792003956564819967",
        ),
        (
            i256::MIN,
            "-578960446186580977117854925043439539266.34992332820282019728792003956564819968",
        ),
    ] {
        assert_renders(bignumeric(value), "BIGNUMERIC", expected);
    }

    // `1e38` is the smallest BIGNUMERIC value whose unscaled integer needs the 77th digit.
    let one_e38 = i256::from_string(&format!("1{}", "0".repeat(76))).unwrap();
    let expected_one_e38 = format!("1{}.{}", "0".repeat(38), "0".repeat(38));
    assert_renders(bignumeric(one_e38), "BIGNUMERIC", &expected_one_e38);

    // Only that shape is exempt.
    for (array, width) in [
        (decimal_array(Decimal32Array::from(vec![654_321]), 5, 2), 32),
        (decimal_array(Decimal64Array::from(vec![654_321]), 5, 2), 64),
        (decimal128(654_321, 5, 2), 128),
        (decimal256(654_321, 5, 2), 256),
    ] {
        assert_refused(
            array,
            &format!("an Arrow Decimal{width} outside its declared precision 5"),
        );
    }
    let outside_precision = i256::from_string(&format!("1{}", "0".repeat(75))).unwrap();
    let ordinary = decimal_array(Decimal256Array::from(vec![outside_precision]), 75, 38);
    assert_refused(ordinary, "an Arrow Decimal256 outside its declared precision 75");
}

#[test]
fn bytes_are_padded_base64() {
    let bytes = &[1, 2][..];
    for array in [
        col(BinaryArray::from(vec![bytes])),
        col(LargeBinaryArray::from(vec![bytes])),
        col(BinaryViewArray::from(vec![bytes])),
        col(FixedSizeBinaryArray::try_from_iter(std::iter::once(bytes)).unwrap()),
    ] {
        assert_renders(array, "BYTES", "AQI=");
    }
    assert_renders(col(BinaryArray::from(vec![&[][..]])), "BYTES", "");
}

#[test]
fn converts_rich_logical_parameter_rows() {
    let range_fields = range_bounds(DataType::Date32);
    let range = StructArray::new(
        range_fields.clone(),
        vec![
            Arc::new(Date32Array::from(vec![Some(0), None, Some(4)])),
            Arc::new(Date32Array::from(vec![Some(2), Some(3), Some(5)])),
        ],
        Some(NullBuffer::from(vec![true, true, false])),
    );
    let range_field = bigquery_typed(
        Field::new("period", DataType::Struct(range_fields), true),
        "RANGE<DATE>",
    );
    let json_field = Field::new("document", DataType::Utf8, false).with_metadata(HashMap::from([(
        "ARROW:extension:name".to_owned(),
        "arrow.json".to_owned(),
    )]));
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![range_field, json_field])),
        vec![
            Arc::new(range),
            Arc::new(StringArray::from(vec!["{\"id\":1}", "null", "{}"])),
        ],
    )
    .unwrap();

    for (row, expected) in [
        json!({"rangeValue": {"start": {"value": "1970-01-01"}, "end": {"value": "1970-01-03"}}}),
        json!({"rangeValue": {"end": {"value": "1970-01-04"}}}),
        json!({}),
    ]
    .into_iter()
    .enumerate()
    {
        let parameters = parameters_for_row(&batch, row, ParameterMode::Named).unwrap();
        assert_eq!(
            json!(ptype(&parameters[0])),
            json!({
                "type": "RANGE", "rangeElementType": {"type": "DATE"}
            })
        );
        assert_eq!(json!(value(&parameters[0])), expected, "row {row}");
        assert_eq!(ptype(&parameters[1]).r#type, "JSON");
    }
    let schema_parameters = parameters_for_schema(batch.schema().as_ref(), ParameterMode::Named).unwrap();
    assert_eq!(ptype(&schema_parameters[0]).r#type, "RANGE");
}

#[test]
fn converts_nested_parameter_rows() {
    let integers = ListArray::from_iter_primitive::<Int64Type, _, _>(vec![Some(vec![Some(1), Some(2), Some(3)]), None]);
    let fixed = FixedSizeListArray::from_iter_primitive::<Int64Type, _, _>(vec![Some(vec![Some(7), Some(8)]), None], 2);
    let labels = Arc::new(StringArray::from(vec!["first", "ignored"])) as ArrayRef;
    let flags = Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(vec![
        Some(vec![Some(4), Some(5)]),
        Some(vec![Some(6)]),
    ])) as ArrayRef;
    let record = StructArray::new(
        vec![
            Arc::new(Field::new("label", DataType::Utf8, false)),
            Arc::new(Field::new("values", flags.data_type().clone(), false)),
        ]
        .into(),
        vec![labels, flags],
        Some(NullBuffer::from(vec![true, false])),
    );
    let columns: Vec<(&str, ArrayRef)> = vec![
        ("integers", Arc::new(integers)),
        ("fixed", Arc::new(fixed)),
        ("record", Arc::new(record)),
    ];
    let batch = RecordBatch::try_from_iter(columns).unwrap();

    let parameters = parameters_for_row(&batch, 0, ParameterMode::Named).unwrap();
    let array_type = json!({"type": "ARRAY", "arrayType": {"type": "INT64"}});
    assert_eq!(json!(ptype(&parameters[0])), array_type);
    assert_eq!(json!(ptype(&parameters[1])), array_type);
    assert_eq!(
        json!(ptype(&parameters[2])),
        json!({
            "type": "STRUCT", "structTypes": [
                {"name": "label", "type": {"type": "STRING"}},
                {"name": "values", "type": array_type}
            ]
        })
    );
    assert_eq!(
        json!(parameters.iter().map(value).collect::<Vec<_>>()),
        json!([
            {"arrayValues": [{"value": "1"}, {"value": "2"}, {"value": "3"}]},
            {"arrayValues": [{"value": "7"}, {"value": "8"}]},
            {"structValues": {
                "label": {"value": "first"},
                "values": {"arrayValues": [{"value": "4"}, {"value": "5"}]}
            }}
        ])
    );
    let nulls = parameters_for_row(&batch, 1, ParameterMode::Named).unwrap();
    assert_eq!(json!(nulls.iter().map(value).collect::<Vec<_>>()), json!([{}, {}, {}]));
}

/// A BigQuery array holds no NULL element, and BigQuery would take one in a parameter for an empty
/// value. Arrow can hold it in the elements, in the values of a dictionary, or in a `NullArray`.
#[test]
fn arrays_reject_null_elements() {
    let list = |values: ArrayRef| {
        let item = Arc::new(Field::new("item", values.data_type().clone(), true));
        col(ListArray::new(item, OffsetBuffer::from_lengths([1, 2]), values, None))
    };
    let dictionary = |values| col(DictionaryArray::<Int8Type>::new(vec![0, 1, 2].into(), values));
    let labels = dictionary(col(StringArray::from(vec![Some("a"), Some("b"), None])));
    let fixed = [Some([Some(1), Some(2)]), Some([Some(3), None])];
    for (column, element) in [
        (list(col(Int64Array::from(vec![Some(1), Some(2), None]))), 1),
        (list(labels.clone()), 1),
        (list(dictionary(labels)), 1),
        (
            col(FixedSizeListArray::from_iter_primitive::<Int64Type, _, _>(fixed, 2)),
            1,
        ),
        (list(col(NullArray::new(3))), 0),
    ] {
        let batch = RecordBatch::try_from_iter([("items", column)]).unwrap();
        assert_eq!(
            parameters_for_row(&batch, 0, ParameterMode::Named).is_ok(),
            element == 1
        );
        let failure = parameters_for_row(&batch, 1, ParameterMode::Named).unwrap_err();
        assert_failure(
            &failure,
            Status::InvalidData,
            &["\"items\"", "at row 1", &format!("element {element} is NULL")],
        );
    }
}

/// A failure inside an array element or a struct field names the parameter's index, the row and
/// the element or field within it, not the child array's position, because a positional binding's
/// field names are arbitrary.
#[test]
fn a_nested_error_names_its_element_and_field() {
    let overflowing = Arc::new(UInt64Array::from(vec![1, 2, 3, u64::MAX])) as ArrayRef;
    let nested_list = ListArray::new(
        Arc::new(Field::new("item", DataType::UInt64, true)),
        OffsetBuffer::from_lengths([1, 3]),
        Arc::clone(&overflowing),
        None,
    );
    let record = StructArray::new(
        vec![Arc::new(Field::new("amount", DataType::UInt64, true))].into(),
        vec![Arc::new(UInt64Array::from(vec![0, u64::MAX]))],
        None,
    );
    let batch = RecordBatch::try_from_iter([
        ("ok", Arc::new(UInt64Array::from(vec![0, 0])) as ArrayRef),
        ("amounts", Arc::new(nested_list)),
        ("record", Arc::new(record)),
    ])
    .unwrap();

    // Element 2 of the second row, not "row 3" of the flattened child array.
    let failure = parameters_for_row(&batch, 1, ParameterMode::Positional).unwrap_err();
    assert_eq!(
        failure.message,
        "bound BigQuery parameter 1 \"amounts\" at row 1, element 2 is an Arrow UInt64 that \
         exceeds BigQuery INT64; bind it as a STRING or NUMERIC parameter instead"
    );

    let without_list = batch.project(&[0, 2]).unwrap();
    let failure = parameters_for_row(&without_list, 1, ParameterMode::Positional).unwrap_err();
    assert!(
        failure
            .message
            .starts_with("bound BigQuery parameter 1 \"record\" at row 1, field \"amount\" is an"),
        "{failure}"
    );
}

#[test]
fn empty_arrays_and_structs_are_not_null() {
    let values = Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(vec![
        Some(Vec::<Option<i64>>::new()),
        None,
    ]));
    let nested = StructArray::new(
        vec![Arc::new(Field::new("values", values.data_type().clone(), true))].into(),
        vec![values.clone()],
        None,
    );
    let empty_records = StructArray::new_empty_fields(2, Some(NullBuffer::from(vec![true, false])));
    let batch = RecordBatch::try_from_iter([
        ("values", values as ArrayRef),
        ("nested", Arc::new(nested) as ArrayRef),
        ("empty_record", Arc::new(empty_records) as ArrayRef),
    ])
    .unwrap();

    for (row, expected) in [
        json!([
            {"value": "[]"}, {"structValues": {"values": {"value": "[]"}}}, {"value": "{}"}
        ]),
        json!([{}, {"structValues": {"values": {}}}, {}]),
    ]
    .into_iter()
    .enumerate()
    {
        let parameters = parameters_for_row(&batch, row, ParameterMode::Named).unwrap();
        assert_eq!(
            json!(parameters.iter().map(value).collect::<Vec<_>>()),
            expected,
            "row {row}"
        );
    }
}

/// Every list layout binds the same ARRAY, and a sliced batch binds the rows it shows. Offsets and
/// dictionary keys keep indexing the whole child of a slice, while fixed-size lists and structs slice
/// their children too. The rows of a view can be in any order.
#[test]
fn each_layout_binds_the_rows_that_a_slice_shows() {
    let item = || Arc::new(Field::new("item", DataType::Int64, true));
    let numbers = |values: [i64; 6]| col(Int64Array::from(values.to_vec()));
    let nulls = || Some(NullBuffer::from(vec![true, true, false]));
    let (in_order, swapped) = (|| numbers([1, 2, 3, 4, 5, 6]), || numbers([3, 4, 1, 2, 5, 6]));
    let list = ListArray::new(item(), OffsetBuffer::from_lengths([2; 3]), in_order(), nulls());
    let labels: DictionaryArray<Int8Type> = vec![Some("a"), Some("b"), None].into_iter().collect();
    let member = vec![Field::new("xs", list.data_type().clone(), true)].into();
    let record = StructArray::new(member, vec![col(list.clone())], nulls());
    let large_list = LargeListArray::new(item(), OffsetBuffer::from_lengths([2; 3]), in_order(), nulls());
    let view = ListViewArray::new(item(), vec![2, 0, 4].into(), vec![2; 3].into(), swapped(), nulls());
    let large_view = LargeListViewArray::new(item(), vec![2, 0, 4].into(), vec![2; 3].into(), swapped(), nulls());
    let batch = RecordBatch::try_from_iter([
        ("labels", col(labels)),
        ("record", col(record)),
        ("list", col(list)),
        ("large_list", col(large_list)),
        ("view", col(view)),
        ("large_view", col(large_view)),
        ("fixed", col(FixedSizeListArray::new(item(), 2, in_order(), nulls()))),
    ])
    .unwrap();

    let bound = |label: &str, first: &str, second: &str| {
        let list = json!({"arrayValues": [{"value": first}, {"value": second}]});
        [json!({"value": label}), json!({"structValues": {"xs": list}}), list]
    };
    let nothing = || json!({});
    let expected = [
        bound("a", "1", "2"),
        bound("b", "3", "4"),
        [nothing(), nothing(), nothing()],
    ];
    for start in 0..batch.num_rows() {
        let sliced = batch.slice(start, batch.num_rows() - start);
        for (row, [label, record, list]) in expected[start..].iter().enumerate() {
            let parameters = parameters_for_row(&sliced, row, ParameterMode::Named).unwrap();
            assert_eq!(
                json!(parameters.iter().map(value).collect::<Vec<_>>()),
                json!([label, record, list, list, list, list, list]),
                "row {row} of the batch sliced at {start}"
            );
        }
    }
}
