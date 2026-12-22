//! Storage Write rounds a decimal to the scale of its column, so the driver refuses the values that
//! do not fit the column exactly. The rest are written at the scale of the wire type, which is wider
//! than the column's for the elements of an array.

use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::types::{Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type, DecimalType};
use arrow_array::{Array, ArrayRef, ArrowNativeTypeOp, PrimitiveArray};
use arrow_buffer::i256;
use arrow_schema::{ArrowError, DECIMAL128_MAX_PRECISION, DataType, Field};

use super::Normalized;
use super::values::check;
use crate::metadata;
use crate::types::decimal::{BigQueryDecimalType, spans_full_physical_domain};

pub(super) fn normalize_decimal(column: &ArrayRef, field: &Field) -> Normalized {
    use DataType::{Decimal32, Decimal64, Decimal128, Decimal256};
    fn widened<S: DecimalType<Native: Into<i128>>>(column: &ArrayRef, scale: i8) -> ArrayRef {
        let values = column.as_primitive::<S>().unary::<_, Decimal128Type>(Into::into);
        Arc::new(values.with_data_type(Decimal128(DECIMAL128_MAX_PRECISION, scale)))
    }
    match (column.data_type(), field.data_type()) {
        (&Decimal32(_, scale), _) => normalize_decimal(&widened::<Decimal32Type>(column, scale), field),
        (&Decimal64(_, scale), _) => normalize_decimal(&widened::<Decimal64Type>(column, scale), field),
        (&Decimal128(_, scale), Decimal128(_, _)) => {
            rescale::<Decimal128Type, Decimal128Type>(column, scale, field, |value| value)
        }
        (&Decimal128(_, scale), _) => rescale::<Decimal128Type, Decimal256Type>(column, scale, field, i256::from_i128),
        (&Decimal256(_, scale), Decimal128(_, _)) => {
            rescale::<Decimal256Type, Decimal128Type>(column, scale, field, i256::as_i128)
        }
        (&Decimal256(_, scale), _) => rescale::<Decimal256Type, Decimal256Type>(column, scale, field, |value| value),
        (source, _) => Err(format!("{source} is not a decimal type").into()),
    }
}

fn power_of_ten<N: ArrowNativeTypeOp>(exponent: i16) -> Result<N, ArrowError> {
    N::usize_as(10).pow_checked(exponent.unsigned_abs().into())
}

/// `convert` widens a value, or narrows one that has been found to fit.
fn rescale<S: DecimalType, T: DecimalType>(
    column: &ArrayRef,
    source_scale: i8,
    field: &Field,
    convert: impl Fn(S::Native) -> T::Native,
) -> Normalized {
    let wire = field.data_type();
    let (bigquery_type, wire_precision, wire_scale) = match *wire {
        DataType::Decimal128(precision, scale) => (BigQueryDecimalType::Numeric, precision, scale),
        DataType::Decimal256(precision, scale) => (BigQueryDecimalType::BigNumeric, precision, scale),
        _ => return Err(format!("{} cannot become {wire}", column.data_type()).into()),
    };
    // Schema conversion has checked the declared shape.
    let declared = |key| field.metadata().get(key).and_then(|value| value.parse().ok());
    let declared_precision = declared(metadata::PRECISION);
    let (precision, scale) = match declared_precision {
        Some(precision) => (precision, declared(metadata::SCALE).unwrap_or(0)),
        None => (i16::from(wire_precision), i16::from(wire_scale)),
    };
    let column_type = format_args!("its column's {}({precision}, {scale})", bigquery_type.name());
    let source_scale = i16::from(source_scale);
    let values = column.as_primitive::<S>();

    let change = i16::from(wire_scale) - source_scale;
    // Overflows for a scale far below zero, at which only zeros fit.
    let factor = power_of_ten::<T::Native>(change).unwrap_or_default();

    let reason = format_args!("with more integer digits than {column_type} holds");
    if declared_precision.is_none() && spans_full_physical_domain(wire_precision, wire_scale) {
        // A plain BIGNUMERIC holds more than its precision says: all that fits 256 bits at its scale.
        if change > 0 {
            let [low, high] = [T::Native::MIN_TOTAL_ORDER, T::Native::MAX_TOTAL_ORDER]
                .map(|bound| bound.div_checked(factor).unwrap_or_default());
            let outside = |value| {
                let value = convert(value);
                value.is_lt(low) || value.is_gt(high)
            };
            check(column, values.values(), outside, reason)?;
        }
    } else if let Ok(limit) = power_of_ten::<S::Native>((precision + source_scale - scale).max(0)) {
        // A limit that does not fit the source type is above all of its values.
        let outside = |value: S::Native| value.is_ge(limit) || value.is_le(limit.neg_wrapping());
        check(column, values.values(), outside, reason)?;
    }
    // A power to divide by fits: a scale is at most the 38 or 76 digits of its type.
    if source_scale > scale {
        let unit = power_of_ten::<S::Native>(source_scale - scale)?;
        let fractional = |value: S::Native| !value.mod_wrapping(unit).is_zero();
        let reason =
            format_args!("with more than {scale} fractional digits, which {column_type} cannot store without rounding");
        check(column, values.values(), fractional, reason)?;
    }

    // The values fit now, so only those behind NULLs can wrap.
    let values: PrimitiveArray<T> = if change < 0 {
        let divisor = power_of_ten::<S::Native>(change)?;
        values.unary(|value| convert(value.div_wrapping(divisor)))
    } else if let Some(values) = column.as_primitive_opt::<T>().filter(|_| change == 0) {
        if column.data_type() == wire {
            return Ok(column.clone());
        }
        values.clone()
    } else {
        values.unary(|value| convert(value).mul_wrapping(factor))
    };
    Ok(Arc::new(values.with_data_type(wire.clone())))
}

#[cfg(test)]
mod tests;
