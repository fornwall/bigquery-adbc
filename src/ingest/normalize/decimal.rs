//! Storage Write rounds decimals to the destination scale. Check each value against the column's
//! declared precision and scale before encoding it at the wire scale used for appends and arrays.

use std::sync::Arc;

use adbc_core::error::{Error, Result, Status};
use arrow_array::types::{
    Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type, DecimalType,
};
use arrow_array::{Array, ArrayRef, PrimitiveArray};
use arrow_buffer::i256;
use arrow_schema::{DataType, Field};

use super::downcast_array;
use super::site::ValueSite;
use crate::error::error;
use crate::types::decimal::{BigQueryDecimalType, DecimalMapping, spans_full_physical_domain};
use crate::{BIGQUERY_FIELD_METADATA_PRECISION, BIGQUERY_FIELD_METADATA_SCALE};

#[derive(Clone, Copy)]
pub(super) struct Target {
    wire: DecimalMapping,
    source_scale: i8,
    precision: u8,
    scale: i8,
    bounded: bool,
}

impl Target {
    pub(super) fn for_rescale(source: &DataType, field: &Field) -> Option<Self> {
        let source_scale = decimal_scale(source)?;
        let (bigquery_type, precision, scale) = match *field.data_type() {
            DataType::Decimal128(p, s) => (BigQueryDecimalType::Numeric, p, s),
            DataType::Decimal256(p, s) => (BigQueryDecimalType::BigNumeric, p, s),
            _ => return None,
        };
        let metadata = field.metadata();
        let declared = metadata
            .get(BIGQUERY_FIELD_METADATA_PRECISION)
            .and_then(|value| value.parse().ok())
            .map(|precision| {
                let scale = metadata
                    .get(BIGQUERY_FIELD_METADATA_SCALE)
                    .and_then(|value| value.parse().ok())
                    .unwrap_or(0);
                (precision, scale)
            });
        let (declared_precision, declared_scale) = declared.unwrap_or((precision, scale));
        // An explicit BIGNUMERIC(76, 38) is narrower than plain BIGNUMERIC on the same wire type.
        let full_domain = spans_full_physical_domain(precision, scale);
        if source == field.data_type()
            && (declared_precision, declared_scale) == (precision, scale)
            && !(full_domain && declared.is_some())
        {
            return None;
        }
        Some(Self {
            wire: DecimalMapping {
                bigquery_type,
                precision,
                scale,
            },
            source_scale,
            precision: declared_precision,
            scale: declared_scale,
            bounded: declared.is_some() || !full_domain,
        })
    }

    pub(super) fn rescale(self, column: &ArrayRef, site: &ValueSite<'_>) -> Result<ArrayRef> {
        match self.wire.bigquery_type {
            BigQueryDecimalType::Numeric => {
                rescale_values::<Decimal128Type>(column, self, site, i256::to_i128)
            }
            BigQueryDecimalType::BigNumeric => {
                rescale_values::<Decimal256Type>(column, self, site, Some)
            }
        }
    }
}

impl std::fmt::Display for Target {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "{}({}, {})",
            self.wire.bigquery_type.name(),
            self.precision,
            self.scale
        )
    }
}

fn decimal_scale(data_type: &DataType) -> Option<i8> {
    match data_type {
        DataType::Decimal32(_, scale)
        | DataType::Decimal64(_, scale)
        | DataType::Decimal128(_, scale)
        | DataType::Decimal256(_, scale) => Some(*scale),
        _ => None,
    }
}

/// Why a value does not fit its column.
#[derive(Clone, Copy)]
enum Misfit {
    FractionalDigits,
    IntegerDigits,
}

/// The arithmetic that moves one value from its source scale to the target's, precomputed.
/// A power of ten past `i256` leaves a factor `None`, which only zero survives.
struct Rescale {
    divide: bool,
    factor: Option<i256>,
    bounded_precision: Option<u8>,
    /// Moves a declared-scale value to the written scale.
    widen: Option<i256>,
}

impl Rescale {
    fn new(target: Target) -> Self {
        let power = |exponent: i16| {
            u32::try_from(exponent)
                .ok()
                .and_then(|exponent| i256::from_i128(10).checked_pow(exponent))
        };
        let change = i16::from(target.scale) - i16::from(target.source_scale);
        Self {
            divide: change < 0,
            factor: power(change.abs()),
            bounded_precision: target.bounded.then_some(target.precision),
            widen: power(i16::from(target.wire.scale) - i16::from(target.scale)),
        }
    }

    fn apply(&self, value: i256) -> std::result::Result<i256, Misfit> {
        if value == i256::ZERO {
            return Ok(value);
        }
        let value = if self.divide {
            let divisor = self.factor.ok_or(Misfit::FractionalDigits)?;
            let (quotient, remainder) = value
                .checked_div_rem(divisor)
                .ok_or(Misfit::IntegerDigits)?;
            if remainder != i256::ZERO {
                return Err(Misfit::FractionalDigits);
            }
            quotient
        } else {
            self.factor
                .and_then(|factor| value.checked_mul(factor))
                .ok_or(Misfit::IntegerDigits)?
        };
        if let Some(precision) = self.bounded_precision
            && !Decimal256Type::is_valid_decimal_precision(value, precision)
        {
            return Err(Misfit::IntegerDigits);
        }
        self.widen
            .and_then(|widen| value.checked_mul(widen))
            .ok_or(Misfit::IntegerDigits)
    }
}

/// Rescales every valid value of `column` into `T`; null slots, whose payloads are arbitrary,
/// are left alone. A failure is located by scanning again for the first value that fails.
fn rescale_values<T>(
    column: &ArrayRef,
    target: Target,
    site: &ValueSite<'_>,
    narrow: impl Fn(i256) -> Option<T::Native>,
) -> Result<ArrayRef>
where
    T: DecimalType,
    i256: From<T::Native>,
{
    let (precision, scale) = (target.wire.precision, target.wire.scale);
    let rescale = Rescale::new(target);
    let failed = |index, misfit| misfit_error(misfit, target, site, index);
    let convert = |value: i256| {
        rescale
            .apply(value)
            .and_then(|value| narrow(value).ok_or(Misfit::IntegerDigits))
    };
    // With unchanged width and scale, validation can reuse the input buffers.
    if target.source_scale == scale
        && let Some(array) = column.as_any().downcast_ref::<PrimitiveArray<T>>()
    {
        for (index, value) in array.iter().enumerate() {
            if let Some(value) = value {
                rescale
                    .apply(value.into())
                    .map_err(|misfit| failed(index, misfit))?;
            }
        }
        if array.precision() == precision {
            return Ok(column.clone());
        }
        return decimal_array(array.clone(), precision, scale, site);
    }
    let values = match column.data_type() {
        DataType::Decimal32(_, _) => {
            convert_each::<Decimal32Type, T>(column, site, failed, convert)
        }
        DataType::Decimal64(_, _) => {
            convert_each::<Decimal64Type, T>(column, site, failed, convert)
        }
        DataType::Decimal128(_, _) => {
            convert_each::<Decimal128Type, T>(column, site, failed, convert)
        }
        _ => convert_each::<Decimal256Type, T>(column, site, failed, convert),
    }?;
    decimal_array(values, precision, scale, site)
}

fn decimal_array<T: DecimalType>(
    values: PrimitiveArray<T>,
    precision: u8,
    scale: i8,
    site: &ValueSite<'_>,
) -> Result<ArrayRef> {
    values
        .with_precision_and_scale(precision, scale)
        .map(|values| Arc::new(values) as ArrayRef)
        .map_err(|source| {
            error(
                format!(
                    "failed to normalize BigQuery ingest decimal field {:?}: {source}",
                    site.name()
                ),
                Status::InvalidData,
            )
        })
}

fn convert_each<S, T>(
    column: &ArrayRef,
    site: &ValueSite<'_>,
    failed: impl Fn(usize, Misfit) -> Error,
    convert: impl Fn(i256) -> std::result::Result<T::Native, Misfit>,
) -> Result<PrimitiveArray<T>>
where
    S: DecimalType,
    T: DecimalType,
    i256: From<S::Native>,
{
    let array = downcast_array::<PrimitiveArray<S>>(column, site.name())?;
    let convert = |value: S::Native| convert(value.into());
    array.try_unary::<_, T, _>(&convert).map_err(|misfit| {
        let index = (0..array.len())
            .find(|&index| array.is_valid(index) && convert(array.value(index)).is_err())
            .unwrap_or_default();
        failed(index, misfit)
    })
}

fn misfit_error(misfit: Misfit, target: Target, site: &ValueSite<'_>, index: usize) -> Error {
    let (name, row) = (site.name(), site.row(index));
    let reason = match misfit {
        Misfit::FractionalDigits => format!(
            "more than {} fractional digits, which its column's {target} cannot store without \
             rounding",
            target.scale
        ),
        Misfit::IntegerDigits => format!("more integer digits than its column's {target} holds"),
    };
    error(
        format!("Arrow decimal ingest field {name:?} holds a value at row {row} with {reason}"),
        Status::InvalidData,
    )
}

#[cfg(test)]
mod tests;
