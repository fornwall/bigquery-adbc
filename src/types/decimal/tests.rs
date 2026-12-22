use arrow_schema::DataType::{Decimal32, Decimal64, Decimal128, Decimal256};

use super::*;
use BigQueryType::{BigNumeric, Numeric};

#[test]
fn an_arrow_decimal_takes_the_narrowest_type_or_the_requested_one() {
    for (data_type, requested, expected) in [
        (Decimal32(9, 2), None, Decimal128(9, 2)),
        (Decimal64(18, 0), None, Decimal128(18, 0)),
        (Decimal128(38, 0), None, Decimal256(38, 0)),
        (Decimal128(38, 20), None, Decimal256(38, 20)),
        (Decimal256(38, 9), None, Decimal128(38, 9)),
        (Decimal64(18, -9), None, Decimal128(27, 0)),
        (Decimal256(38, 9), Some(BigNumeric), Decimal256(38, 9)),
    ] {
        assert_eq!(decimal_mapping(&data_type, requested).unwrap(), expected, "{data_type}");
    }
    let refusal = decimal_mapping(&Decimal128(38, 20), Some(Numeric)).unwrap_err();
    assert!(refusal.contains("requested BigQuery NUMERIC"), "{refusal}");
}

#[test]
fn rejects_malformed_arrow_decimals() {
    for data_type in [
        Decimal128(0, 0),
        Decimal32(10, 0),
        Decimal64(18, 19),
        Decimal256(76, 37),
        Decimal128(38, -1),
        // The most digits that a type can describe: 76, and 128 implied zeros.
        Decimal256(76, -128),
    ] {
        assert!(decimal_mapping(&data_type, None).unwrap_err().contains("Arrow decimal"));
    }
}

#[test]
fn a_declared_shape_fits_its_type() {
    for (kind, precision, scale, expected) in [
        (Numeric, 0, 0, Some(Decimal128(38, 9))),
        (Numeric, 9, 9, Some(Decimal128(9, 9))),
        (Numeric, 38, 9, Some(Decimal128(38, 9))),
        (BigNumeric, 0, 0, Some(Decimal256(76, 38))),
        (BigNumeric, 38, 38, Some(Decimal256(38, 38))),
        (Numeric, 0, 1, None),
        (Numeric, 1, 2, None),
        (Numeric, 10, 10, None),
        (Numeric, 31, 1, None),
        (Numeric, 10, -1, None),
        (Numeric, -1, 0, None),
        (BigNumeric, 76, 37, None),
        (BigNumeric, 77, 38, None),
        (BigNumeric, i64::MAX, i64::MIN, None),
        (BigNumeric, i64::MIN, 1, None),
    ] {
        let declared = declared_decimal(kind, precision, scale);
        assert_eq!(declared.ok(), expected, "{kind:?}({precision}, {scale})");
    }
}
