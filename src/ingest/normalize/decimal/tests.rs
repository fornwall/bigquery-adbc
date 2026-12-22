use arrow_array::{Decimal32Array, Decimal64Array, Decimal128Array, Decimal256Array};
use arrow_buffer::NullBuffer;

use super::super::tests::{assert_refused, normalize_to};
use super::*;
use crate::test_support::arrow::decimal_array;

/// 10^`exponent` times `value`.
fn scaled(value: i128, exponent: u32) -> i256 {
    i256::from_i128(value) * i256::from_i128(10).pow_wrapping(exponent)
}

fn numeric(values: Vec<Option<i128>>, precision: u8, scale: i8) -> ArrayRef {
    decimal_array(Decimal128Array::from(values), precision, scale)
}

fn bignumeric(value: i256, precision: u8, scale: i8) -> ArrayRef {
    decimal_array(Decimal256Array::from(vec![Some(value)]), precision, scale)
}

fn plain(data_type: DataType) -> Field {
    Field::new("amount", data_type, true)
}

/// A field with the wire type `data_type` whose column is declared narrower.
fn declared(data_type: DataType, precision: u8, scale: i8) -> Field {
    plain(data_type).with_metadata([
        (metadata::PRECISION.to_owned(), precision.to_string()),
        (metadata::SCALE.to_owned(), scale.to_string()),
    ])
}

const NUMERIC: DataType = DataType::Decimal128(38, 9);
const BIGNUMERIC: DataType = DataType::Decimal256(76, 38);

#[test]
fn decimals_are_rescaled_exactly() {
    let cases: Vec<(ArrayRef, Field, ArrayRef)> = vec![
        (
            numeric(vec![Some(1_230_000_000), None, Some(-99_999_999_990_000_000)], 38, 9),
            plain(DataType::Decimal128(10, 2)),
            numeric(vec![Some(123), None, Some(-9_999_999_999)], 10, 2),
        ),
        (
            numeric(vec![Some(123)], 10, 2),
            declared(NUMERIC, 10, 2),
            numeric(vec![Some(1_230_000_000)], 38, 9),
        ),
        (
            decimal_array(Decimal32Array::from(vec![-12_345]), 7, 3),
            plain(BIGNUMERIC),
            bignumeric(scaled(-12_345, 35), 76, 38),
        ),
        (
            decimal_array(Decimal64Array::from(vec![-12]), 2, -3),
            plain(DataType::Decimal128(5, 0)),
            numeric(vec![Some(-12_000)], 5, 0),
        ),
        (
            bignumeric(scaled(5, 37), 76, 38),
            plain(NUMERIC),
            numeric(vec![Some(500_000_000)], 38, 9),
        ),
        // Zero fits whatever its scale.
        (
            numeric(vec![Some(0)], 1, i8::MIN),
            plain(NUMERIC),
            numeric(vec![Some(0)], 38, 9),
        ),
    ];
    for (column, field, expected) in cases {
        assert_eq!(&normalize_to(column, field).unwrap(), &expected);
    }
}

#[test]
fn decimals_that_do_not_fit_are_refused() {
    let rounded = "with more than 2 fractional digits, which its column's NUMERIC(10, 2) cannot store without rounding";
    let large = "with more integer digits than its column's NUMERIC(10, 2) holds";
    for (value, reason) in [
        (1_234_000_000, rounded),
        (100_000_000_000_000_000, large),
        (-100_000_000_000_000_000, large),
        (i128::MIN, large),
    ] {
        for field in [plain(DataType::Decimal128(10, 2)), declared(NUMERIC, 10, 2)] {
            // The same value behind a NULL is no reason to refuse the column.
            let nulls = NullBuffer::from(vec![true, false, true]);
            let values = Decimal128Array::new(vec![0, value, value].into(), Some(nulls));
            let column = decimal_array(values, 38, 9);
            normalize_to(column.slice(0, 2), field.clone()).unwrap();
            assert_refused(normalize_to(column, field), "amount", 102, reason);
        }
    }

    let refused = |column: ArrayRef, target: DataType, column_type: &str| {
        let reason = format!("with more integer digits than its column's {column_type} holds");
        assert_refused(normalize_to(column, plain(target)), "amount", 100, &reason);
    };
    refused(bignumeric(i256::MAX, 76, 38), NUMERIC, "NUMERIC(38, 9)");
    refused(
        numeric(vec![Some(1_000)], 3, 0),
        DataType::Decimal128(3, 0),
        "NUMERIC(3, 0)",
    );
    refused(numeric(vec![Some(1)], 1, i8::MIN), NUMERIC, "NUMERIC(38, 9)");
    refused(
        bignumeric(scaled(1, 75), 75, 38),
        DataType::Decimal256(75, 38),
        "BIGNUMERIC(75, 38)",
    );
}

/// BIGNUMERIC has part of a 39th integer digit, which BIGNUMERIC(76, 38) does not.
#[test]
fn only_a_plain_bignumeric_holds_every_value() {
    let refusal = "with more integer digits than its column's BIGNUMERIC(76, 38) holds";
    for value in [i256::MIN, scaled(1, 76), i256::MAX] {
        let column = bignumeric(value, 76, 38);
        assert!(Arc::ptr_eq(
            &normalize_to(column.clone(), plain(BIGNUMERIC)).unwrap(),
            &column
        ));
        assert_refused(
            normalize_to(column, declared(BIGNUMERIC, 76, 38)),
            "amount",
            100,
            refusal,
        );
    }
    normalize_to(bignumeric(scaled(9, 75), 76, 38), declared(BIGNUMERIC, 76, 38)).unwrap();

    // A source of another scale can have such values too, up to what 256 bits hold at scale 38.
    let (lowest, highest) = (i256::MIN / scaled(1, 38), i256::MAX / scaled(1, 38));
    for (column, written) in [
        (bignumeric(scaled(2, 38), 76, 0), Some(scaled(2, 76))),
        (bignumeric(highest, 76, 0), Some(highest * scaled(1, 38))),
        (bignumeric(highest + i256::ONE, 76, 0), None),
        (bignumeric(lowest, 76, 0), Some(lowest * scaled(1, 38))),
        (bignumeric(lowest - i256::ONE, 76, 0), None),
        // At scale 38 this is 2^256 times 5^38, which would wrap to zero.
        (bignumeric(i256::ONE << 218, 76, 0), None),
        (bignumeric(scaled(2, 75), 76, 37), Some(scaled(2, 76))),
        (bignumeric(scaled(-2, 75), 76, 37), Some(scaled(-2, 76))),
        (bignumeric(scaled(6, 75), 76, 37), None),
        (bignumeric(scaled(5, 76), 76, 39), Some(scaled(5, 75))),
        (numeric(vec![Some(i128::MAX)], 38, 0), Some(scaled(i128::MAX, 38))),
        (numeric(vec![Some(i128::MAX)], 38, -1), None),
        (numeric(vec![Some(1)], 1, i8::MIN), None),
        (numeric(vec![Some(0)], 1, i8::MIN), Some(i256::ZERO)),
    ] {
        let result = normalize_to(column, plain(BIGNUMERIC));
        match written {
            Some(value) => assert_eq!(&result.unwrap(), &bignumeric(value, 76, 38)),
            None => assert_refused(result, "amount", 100, refusal),
        }
    }
}

#[test]
fn decimals_of_the_same_scale_are_not_copied() {
    for (column, target) in [
        (
            numeric(vec![Some(0), Some(123), None], 38, 2),
            DataType::Decimal128(10, 2),
        ),
        (bignumeric(scaled(1, 2), 76, 2), DataType::Decimal256(10, 2)),
    ] {
        let normalized = normalize_to(column.clone(), plain(target.clone())).unwrap();
        assert_eq!(normalized.data_type(), &target);
        assert!(normalized.to_data().buffers()[0].ptr_eq(&column.to_data().buffers()[0]));
    }
    let column = numeric(vec![Some(1_230_000_000)], 38, 9);
    assert!(Arc::ptr_eq(
        &normalize_to(column.clone(), declared(NUMERIC, 10, 2)).unwrap(),
        &column
    ));
}
