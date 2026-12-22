use arrow_array::types::{IntervalMonthDayNanoType, IntervalYearMonthType};
use arrow_array::{Array, BooleanArray, Decimal128Array, Int64Array, TimestampMicrosecondArray};
use arrow_buffer::IntervalMonthDayNano;

use super::*;
use crate::test_support::arrow::decimal_array;

fn field_of(data_type: DataType) -> Field {
    Field::new("value", data_type, true)
}

fn schema_of(data_type: DataType) -> SchemaRef {
    Arc::new(Schema::new(vec![field_of(data_type)]))
}

/// Converts `column` to `target`, after checking that its schema allows that.
fn reshaped(column: ArrayRef, target: &DataType) -> ArrayRef {
    let (session, schema) = (schema_of(column.data_type().clone()), schema_of(target.clone()));
    check_schema(&session, &schema).unwrap();
    let batch = reshape(RecordBatch::try_new(session, vec![column]).unwrap(), &schema).unwrap();
    batch.column(0).clone()
}

#[test]
fn timestamp_zone_labels_preserve_the_logical_type() {
    let zones = [
        (None, false),
        (Some(""), false),
        (Some("UTC"), true),
        (Some("America/New_York"), true),
    ];
    let values = TimestampMicrosecondArray::from(vec![Some(-1), None, Some(1)]);
    for (source_zone, source_zoned) in zones {
        for (target_zone, target_zoned) in zones {
            let source = values.clone().with_timezone_opt(source_zone);
            let expected = values.clone().with_timezone_opt(target_zone);
            if source_zoned == target_zoned {
                let actual = reshaped(Arc::new(source), expected.data_type());
                assert_eq!(actual.as_ref(), &expected as &dyn Array);
            } else {
                let (source, target) = (
                    field_of(source.data_type().clone()),
                    field_of(expected.data_type().clone()),
                );
                assert!(!converts(&source, &target), "{source_zone:?} became {target_zone:?}");
            }
        }
    }
}

/// A batch adopts the canonical schema, metadata included, and copies only what it converts.
#[test]
fn columns_of_the_canonical_type_are_kept() {
    let amount = |data_type| Field::new("amount", data_type, true);
    let id = Field::new("id", DataType::Int64, true);
    let session =
        Schema::new(vec![id.clone(), amount(DataType::Decimal128(10, 2))]).with_metadata([("source", "session")]);
    let target = DataType::Decimal256(20, 2);
    let canonical = Arc::new(Schema::new(vec![id, amount(target.clone())]).with_metadata([("query-id", "job")]));
    check_schema(&session, &canonical).unwrap();

    let ids: ArrayRef = Arc::new(Int64Array::from(vec![1]));
    let amounts = decimal_array(Decimal128Array::from(vec![123_i128]), 10, 2);
    let batch = RecordBatch::try_new(Arc::new(session), vec![ids.clone(), amounts]).unwrap();
    let batch = reshape(batch, &canonical).unwrap();

    assert!(Arc::ptr_eq(batch.schema_ref(), &canonical));
    assert!(Arc::ptr_eq(batch.column(0), &ids));
    assert_eq!(batch.column(1).data_type(), &target);
}

#[test]
fn nested_year_month_intervals_reshape_to_the_canonical_unit() {
    let source = ListArray::from_iter_primitive::<IntervalYearMonthType, _, _>([
        Some(vec![Some(14), None]),
        None,
        Some(vec![Some(-25)]),
    ]);
    let expected = ListArray::from_iter_primitive::<IntervalMonthDayNanoType, _, _>([
        Some(vec![Some(IntervalMonthDayNano::new(14, 0, 0)), None]),
        None,
        Some(vec![Some(IntervalMonthDayNano::new(-25, 0, 0))]),
    ]);
    let actual = reshaped(Arc::new(source), expected.data_type());
    assert_eq!(actual.as_ref(), &expected as &dyn Array);
}

/// Leaf pairs convert only where every value does so exactly; `types::cast` tests the values.
/// Padding fractional digits is exact, as is widening into a parameter-free BIGNUMERIC, whose
/// domain is the whole `i256`. Dropping fractional digits is not exact, and neither is padding past
/// what the target precision can hold; refusing those falls the query back to REST rather than
/// changing a value.
#[test]
fn only_lossless_conversions_are_accepted() {
    let (d128, d256) = (DataType::Decimal128, DataType::Decimal256);
    let year_month = DataType::Interval(IntervalUnit::YearMonth);
    let day_time = DataType::Interval(IntervalUnit::DayTime);
    let month_day_nano = DataType::Interval(IntervalUnit::MonthDayNano);
    for (source, target, accepted) in [
        (d128(10, 2), d128(10, 2), true),
        (d128(10, 2), d128(38, 9), true),
        (d128(10, 2), d128(17, 9), true),
        (d128(10, 2), d128(12, 9), false),
        (d128(38, 9), d128(38, 2), false),
        (d128(10, 2), d256(76, 38), true),
        (d256(38, 38), d256(76, 38), true),
        (d256(50, 0), d256(76, 38), false),
        (d256(10, 2), d128(38, 9), false),
        (year_month, month_day_nano.clone(), true),
        (day_time.clone(), month_day_nano.clone(), true),
        (month_day_nano, day_time, false),
        (DataType::Utf8, DataType::Utf8, true),
        (DataType::Utf8, DataType::Boolean, false),
    ] {
        let (source, target) = (field_of(source), field_of(target));
        assert_eq!(converts(&source, &target), accepted, "{source} to {target}");
    }
}

/// However deep the values are.
#[test]
fn a_failed_conversion_names_its_column() {
    let column: ArrayRef = Arc::new(BooleanArray::from(vec![true]));
    let nested = StructArray::from(vec![(Arc::new(field_of(DataType::Boolean)), column.clone())]);
    let nested_target = DataType::Struct(vec![field_of(DataType::Date32)].into());
    for (column, target) in [(column, DataType::Date32), (Arc::new(nested), nested_target)] {
        let failure = convert(&column, &target, "flag").unwrap_err().to_string();
        assert!(failure.contains("column \"flag\""), "{failure}");
    }
}

#[test]
fn a_refused_schema_names_the_column_and_the_types() {
    let text = schema_of(DataType::Utf8);
    let reason = check_schema(&text, &schema_of(DataType::Boolean)).unwrap_err();
    for part in ["value", "Utf8", "Boolean"] {
        assert!(reason.contains(part), "{reason}");
    }
    let reason = check_schema(&text, &Schema::empty()).unwrap_err();
    assert!(reason.contains("1 columns"), "{reason}");
}

/// A conversion adopts the target's names and nullability at every level. A purely positional one
/// would put values under another name, and a null where none may be would fail a later batch, once
/// REST can no longer read the result.
#[test]
fn names_and_nullability_are_checked_at_every_level() {
    let nestings: [fn(Field) -> Field; 4] = [
        |field| field,
        |field| field_of(DataType::Struct(vec![field].into())),
        |field| field_of(DataType::List(Arc::new(field))),
        |field| field_of(DataType::List(Arc::new(field_of(DataType::Struct(vec![field].into()))))),
    ];
    let same = (DataType::Int64, DataType::Int64);
    let widened = (DataType::Decimal128(10, 2), DataType::Decimal128(38, 9));
    for nest in nestings {
        for (source_type, target_type) in [&same, &widened] {
            for ((source_name, source_nullable), (target_name, target_nullable), accepted) in [
                (("a", true), ("a", true), true),
                (("a", false), ("a", true), true),
                (("a", true), ("a", false), false),
                (("a", true), ("b", true), false),
            ] {
                let source = nest(Field::new(source_name, source_type.clone(), source_nullable));
                let target = nest(Field::new(target_name, target_type.clone(), target_nullable));
                assert_eq!(converts(&source, &target), accepted, "{source} to {target}");
            }
        }
    }
    let one = Field::new("a", DataType::Utf8, true);
    let one = |count| field_of(DataType::Struct(vec![one.clone(); count].into()));
    assert!(!converts(&one(1), &one(2)));
}
