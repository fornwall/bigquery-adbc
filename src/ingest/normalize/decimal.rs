//! Storage Write rounds a decimal to the scale of its column, so the driver refuses the values that
//! do not fit the column exactly. The rest are written at the scale of the wire type, which is wider
//! than the column's for the elements of an array.

use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::types::{Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type, DecimalType};
use arrow_array::{Array, ArrayRef, ArrowNativeTypeOp};
use arrow_buffer::i256;
use arrow_schema::{ArrowError, DataType, Field};

use super::Normalized;
use super::values::check;
use crate::metadata;
use crate::types::BigQueryType;
use crate::types::decimal::spans_full_physical_domain;

pub(super) fn normalize_decimal(column: &ArrayRef, field: &Field) -> Normalized {
    use DataType::{Decimal32, Decimal64, Decimal128, Decimal256};
    fn widened<S, T>(column: &ArrayRef, scale: i8, field: &Field) -> Normalized
    where
        S: DecimalType<Native: Into<T::Native>>,
        T: DecimalType,
    {
        let values = column.as_primitive::<S>().unary::<_, T>(Into::into);
        let data_type = T::TYPE_CONSTRUCTOR(T::MAX_PRECISION, scale);
        normalize_decimal(&(Arc::new(values.with_data_type(data_type)) as ArrayRef), field)
    }
    match (column.data_type(), field.data_type()) {
        (&Decimal32(_, scale), _) => widened::<Decimal32Type, Decimal128Type>(column, scale, field),
        (&Decimal64(_, scale), _) => widened::<Decimal64Type, Decimal128Type>(column, scale, field),
        (&Decimal128(_, scale), Decimal128(_, _)) => rescale::<Decimal128Type>(column, scale, field),
        (&Decimal128(_, scale), _) => widened::<Decimal128Type, Decimal256Type>(column, scale, field),
        (&Decimal256(_, scale), Decimal128(_, _)) => {
            let values = rescale::<Decimal256Type>(column, scale, field)?;
            let values = values
                .as_primitive::<Decimal256Type>()
                .unary::<_, Decimal128Type>(i256::as_i128);
            Ok(Arc::new(values.with_data_type(field.data_type().clone())))
        }
        (&Decimal256(_, scale), _) => rescale::<Decimal256Type>(column, scale, field),
        (source, _) => Err(format!("{source} is not a decimal type").into()),
    }
}

fn power_of_ten<N: ArrowNativeTypeOp>(exponent: i16) -> Result<N, ArrowError> {
    N::usize_as(10).pow_checked(exponent.unsigned_abs().into())
}

/// Brings a column of `T` to the precision and scale of the wire type.
fn rescale<T: DecimalType>(column: &ArrayRef, source_scale: i8, field: &Field) -> Normalized {
    let wire = field.data_type();
    let (kind, wire_precision, wire_scale) = match *wire {
        DataType::Decimal128(precision, scale) => (BigQueryType::Numeric, precision, scale),
        DataType::Decimal256(precision, scale) => (BigQueryType::BigNumeric, precision, scale),
        _ => return Err(format!("{} cannot become {wire}", column.data_type()).into()),
    };
    // Schema conversion has checked the declared shape.
    let declared = |key| field.metadata().get(key).and_then(|value| value.parse().ok());
    let declared_precision = declared(metadata::PRECISION);
    let (precision, scale) = match declared_precision {
        Some(precision) => (precision, declared(metadata::SCALE).unwrap_or(0)),
        None => (i16::from(wire_precision), i16::from(wire_scale)),
    };
    let column_type = format_args!("its column's {}({precision}, {scale})", kind.sql());
    let source_scale = i16::from(source_scale);
    let values = column.as_primitive::<T>();

    let change = i16::from(wire_scale) - source_scale;
    // Overflows for a scale far below zero, at which only zeros fit.
    let factor = power_of_ten::<T::Native>(change).unwrap_or_default();

    let reason = format_args!("with more integer digits than {column_type} holds");
    if declared_precision.is_none() && spans_full_physical_domain(wire_precision, wire_scale) {
        // A plain BIGNUMERIC holds more than its precision says: all that fits 256 bits at its scale.
        if change > 0 {
            let [low, high] = [T::Native::MIN_TOTAL_ORDER, T::Native::MAX_TOTAL_ORDER]
                .map(|bound| bound.div_checked(factor).unwrap_or_default());
            let outside = |value: T::Native| value.is_lt(low) || value.is_gt(high);
            check(column, values.values(), outside, reason)?;
        }
    } else if let Ok(limit) = power_of_ten::<T::Native>((precision + source_scale - scale).max(0)) {
        // A limit that does not fit the source type is above all of its values.
        let outside = |value: T::Native| value.is_ge(limit) || value.is_le(limit.neg_wrapping());
        check(column, values.values(), outside, reason)?;
    }
    // A power to divide by fits: a scale is at most the 38 or 76 digits of its type.
    if source_scale > scale {
        let unit = power_of_ten::<T::Native>(source_scale - scale)?;
        let fractional = |value: T::Native| !value.mod_wrapping(unit).is_zero();
        let reason =
            format_args!("with more than {scale} fractional digits, which {column_type} cannot store without rounding");
        check(column, values.values(), fractional, reason)?;
    }

    // The values fit now, so only those behind NULLs can wrap.
    let data_type = T::TYPE_CONSTRUCTOR(wire_precision, wire_scale);
    let values = match change {
        0 if *column.data_type() == data_type => return Ok(column.clone()),
        0 => values.clone(),
        1.. => values.unary(|value| value.mul_wrapping(factor)),
        _ => {
            let divisor = power_of_ten::<T::Native>(change)?;
            values.unary(|value| value.div_wrapping(divisor))
        }
    };
    Ok(Arc::new(values.with_data_type(data_type)))
}

#[cfg(test)]
mod tests;
