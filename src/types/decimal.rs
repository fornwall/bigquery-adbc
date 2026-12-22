//! NUMERIC and BIGNUMERIC as Arrow decimals: a NUMERIC is always a `Decimal128`, and a BIGNUMERIC
//! a `Decimal256`.

use arrow_schema::{
    DECIMAL32_MAX_PRECISION, DECIMAL64_MAX_PRECISION, DECIMAL128_MAX_PRECISION, DECIMAL256_MAX_PRECISION, DataType,
};

use crate::types::BigQueryType;

pub(crate) const NUMERIC_PRECISION: u8 = 38;
pub(crate) const NUMERIC_SCALE: i8 = 9;
pub(crate) const BIGNUMERIC_PRECISION: u8 = 76;
pub(crate) const BIGNUMERIC_SCALE: i8 = 38;

/// Whether an Arrow decimal type's real value domain is wider than the precision it declares.
///
/// Only a parameter-free BIGNUMERIC's is. Arrow's maximum `Decimal256` precision is 76, but that
/// BigQuery type spans the complete `i256` domain: 39 integer and 38 fractional digits, up to
/// about 5.79e38, where `BIGNUMERIC(76, 38)` stops at 1e38. `validate_decimal_precision` refuses
/// precisions above `DECIMAL256_MAX_PRECISION`, so validators skip the check for that shape rather
/// than reject `i256` values BigQuery stores, and a column of it is declared without parameters.
pub(crate) const fn spans_full_physical_domain(precision: u8, scale: i8) -> bool {
    precision == BIGNUMERIC_PRECISION && scale == BIGNUMERIC_SCALE
}

/// The Arrow type of a NUMERIC or, for any other `kind`, a BIGNUMERIC.
const fn arrow_type(kind: BigQueryType, precision: u8, scale: i8) -> DataType {
    match kind {
        BigQueryType::Numeric => DataType::Decimal128(precision, scale),
        _ => DataType::Decimal256(precision, scale),
    }
}

/// The largest precision and scale of a NUMERIC or, for any other `kind`, a BIGNUMERIC.
const fn largest(kind: BigQueryType) -> (u8, i8) {
    match kind {
        BigQueryType::Numeric => (NUMERIC_PRECISION, NUMERIC_SCALE),
        _ => (BIGNUMERIC_PRECISION, BIGNUMERIC_SCALE),
    }
}

/// Whether `kind` has room for the integer and the fractional digits of a decimal type.
fn holds(kind: BigQueryType, precision: i64, scale: i64) -> bool {
    let (largest_precision, largest_scale) = largest(kind);
    let largest_scale = i64::from(largest_scale);
    (0..=largest_scale).contains(&scale) && precision - scale <= i64::from(largest_precision) - largest_scale
}

/// The Arrow type that holds every value of the Arrow decimal `data_type`, for a column or
/// parameter of the `requested` type, or else of the narrowest that fits.
///
/// Arrow permits negative scales. BigQuery does not, so the implied trailing zeros become part of
/// the integer.
pub(crate) fn decimal_mapping(data_type: &DataType, requested: Option<BigQueryType>) -> Result<DataType, String> {
    let (precision, scale, maximum_precision) = match *data_type {
        DataType::Decimal32(precision, scale) => (precision, scale, DECIMAL32_MAX_PRECISION),
        DataType::Decimal64(precision, scale) => (precision, scale, DECIMAL64_MAX_PRECISION),
        DataType::Decimal128(precision, scale) => (precision, scale, DECIMAL128_MAX_PRECISION),
        DataType::Decimal256(precision, scale) => (precision, scale, DECIMAL256_MAX_PRECISION),
        _ => return Err(format!("Arrow type {data_type} is not a decimal")),
    };
    if precision == 0 || precision > maximum_precision || i16::from(scale) > i16::from(precision) {
        return Err(format!(
            "Arrow decimal type {data_type} has invalid precision or scale for its physical width"
        ));
    }

    // At most 76 + 128 digits.
    let precision = precision + scale.min(0).unsigned_abs();
    let scale = scale.max(0);
    let fits = |kind: &BigQueryType| holds(*kind, precision.into(), scale.into());
    let Some(narrowest) = [BigQueryType::Numeric, BigQueryType::BigNumeric].into_iter().find(fits) else {
        return Err(format!(
            "Arrow decimal type {data_type} exceeds BigQuery NUMERIC (29 integer and 9 fractional digits) and BIGNUMERIC (38 integer and 38 fractional digits)"
        ));
    };
    let kind = requested.unwrap_or(narrowest);
    if !fits(&kind) {
        return Err(format!(
            "Arrow decimal type {data_type} does not fit requested BigQuery {}",
            kind.sql()
        ));
    }
    Ok(arrow_type(kind, precision, scale))
}

/// The Arrow type of a NUMERIC or BIGNUMERIC column that declares `precision` and `scale`, which
/// are both zero for one that declares none.
pub(crate) fn declared_decimal(kind: BigQueryType, precision: i64, scale: i64) -> Result<DataType, String> {
    if precision == 0 && scale == 0 {
        let (precision, scale) = largest(kind);
        return Ok(arrow_type(kind, precision, scale));
    }
    match (u8::try_from(precision), i8::try_from(scale)) {
        (Ok(narrow_precision), Ok(narrow_scale)) if precision >= scale.max(1) && holds(kind, precision, scale) => {
            Ok(arrow_type(kind, narrow_precision, narrow_scale))
        }
        _ => Err(format!(
            "precision {precision} and scale {scale} do not fit {}",
            kind.sql()
        )),
    }
}

#[cfg(test)]
mod tests;
