//! Storage Write rounds decimals to the destination scale. Check each value against the column's
//! declared precision and scale before encoding it at the wire scale used for appends and arrays.

use std::sync::Arc;

use adbc_core::error::{Error, Result};
use arrow_array::types::{Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type, DecimalType};
use arrow_array::{Array, ArrayRef, PrimitiveArray};
use arrow_buffer::i256;
use arrow_schema::{DataType, Field};

use super::downcast_array;
use super::site::ValueSite;
use crate::error::invalid_data;
use crate::metadata;
use crate::types::decimal::{BigQueryDecimalType, spans_full_physical_domain};

/// The shape a decimal column's values must fit exactly, and the arithmetic that checks them
/// against it and takes them to the shape they are written in.
pub(super) struct Target {
    bigquery_type: BigQueryDecimalType,
    /// The column's declared precision and scale.
    precision: u8,
    scale: i8,
    /// Whether `precision` limits the values; plain BIGNUMERIC spans all of `i256`.
    bounded: bool,
    to_declared: PowerOfTen,
    to_wire: PowerOfTen,
}

impl Target {
    /// The target of `field` for values of type `source`, `None` for a type that is not a decimal
    /// and for values that need only the check of their own precision.
    pub(super) fn for_rescale(source: &DataType, field: &Field) -> Option<Self> {
        let source_scale = decimal_scale(source)?;
        let (bigquery_type, precision, scale) = match *field.data_type() {
            DataType::Decimal128(p, s) => (BigQueryDecimalType::Numeric, p, s),
            DataType::Decimal256(p, s) => (BigQueryDecimalType::BigNumeric, p, s),
            _ => return None,
        };
        // Schema normalization has checked the declared shape.
        let metadata = field.metadata();
        let declared = metadata
            .get(metadata::PRECISION)
            .and_then(|value| value.parse().ok())
            .map(|precision| {
                let scale = metadata
                    .get(metadata::SCALE)
                    .and_then(|value| value.parse().ok())
                    .unwrap_or(0);
                (precision, scale)
            });
        // An explicit BIGNUMERIC(76, 38) is narrower than plain BIGNUMERIC on the same wire type.
        let full_domain = spans_full_physical_domain(precision, scale);
        if source == field.data_type() && declared.is_none_or(|declared| declared == (precision, scale) && !full_domain)
        {
            return None;
        }
        let (declared_precision, declared_scale) = declared.unwrap_or((precision, scale));
        Some(Self {
            bigquery_type,
            precision: declared_precision,
            scale: declared_scale,
            bounded: declared.is_some() || !full_domain,
            to_declared: PowerOfTen::between(source_scale, declared_scale),
            to_wire: PowerOfTen::between(declared_scale, scale),
        })
    }

    /// Converts `column` to `wire`, the data type of the field this target was made for.
    pub(super) fn rescale(&self, column: &ArrayRef, wire: &DataType, site: &ValueSite<'_>) -> Result<ArrayRef> {
        match self.bigquery_type {
            BigQueryDecimalType::Numeric => self.rescale_to::<Decimal128Type>(column, wire, site, i256::to_i128),
            BigQueryDecimalType::BigNumeric => self.rescale_to::<Decimal256Type>(column, wire, site, Some),
        }
    }

    /// `value` at the declared scale, if it fits the declared shape.
    fn declared(&self, value: i256) -> std::result::Result<i256, Misfit> {
        let value = self.to_declared.scale(value)?;
        if self.bounded && !Decimal256Type::is_valid_decimal_precision(value, self.precision) {
            return Err(Misfit::IntegerDigits);
        }
        Ok(value)
    }
}

impl std::fmt::Display for Target {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "{}({}, {})",
            self.bigquery_type.name(),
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

/// An exact change of scale. A power of ten past `i256` is `None`, which only zero survives.
enum PowerOfTen {
    Unchanged,
    Multiply(Option<i256>),
    Divide(Option<i256>),
}

impl PowerOfTen {
    fn between(from: i8, to: i8) -> Self {
        let change = i16::from(to) - i16::from(from);
        let power = i256::from_i128(10).checked_pow(change.unsigned_abs().into());
        match change {
            0 => Self::Unchanged,
            1.. => Self::Multiply(power),
            _ => Self::Divide(power),
        }
    }

    #[inline]
    fn scale(&self, value: i256) -> std::result::Result<i256, Misfit> {
        match self {
            Self::Unchanged => Ok(value),
            Self::Multiply(Some(factor)) => value.checked_mul(*factor).ok_or(Misfit::IntegerDigits),
            Self::Divide(Some(divisor)) => match value.checked_div_rem(*divisor) {
                Some((quotient, i256::ZERO)) => Ok(quotient),
                _ => Err(Misfit::FractionalDigits),
            },
            Self::Multiply(None) | Self::Divide(None) if value == i256::ZERO => Ok(value),
            Self::Multiply(None) => Err(Misfit::IntegerDigits),
            Self::Divide(None) => Err(Misfit::FractionalDigits),
        }
    }
}

impl Target {
    /// Rescales every valid value of `column` into `T`; null slots, whose payloads are arbitrary,
    /// are left alone.
    fn rescale_to<T>(
        &self,
        column: &ArrayRef,
        wire: &DataType,
        site: &ValueSite<'_>,
        narrow: impl Fn(i256) -> Option<T::Native>,
    ) -> Result<ArrayRef>
    where
        T: DecimalType,
        i256: From<T::Native>,
    {
        // With unchanged width and scale the values are written as they are, once they fit.
        if decimal_scale(column.data_type()) == decimal_scale(wire)
            && let Some(array) = column.as_any().downcast_ref::<PrimitiveArray<T>>()
        {
            for (index, value) in array.iter().enumerate() {
                if let Some(value) = value {
                    self.declared(value.into())
                        .map_err(|misfit| self.misfit_error(misfit, site, index))?;
                }
            }
            if column.data_type() == wire {
                return Ok(column.clone());
            }
            return Ok(Arc::new(array.clone().with_data_type(wire.clone())));
        }
        let convert = |value| {
            let value = self.to_wire.scale(self.declared(value)?)?;
            narrow(value).ok_or(Misfit::IntegerDigits)
        };
        let values = match column.data_type() {
            DataType::Decimal32(_, _) => self.convert_each::<Decimal32Type, T>(column, site, convert),
            DataType::Decimal64(_, _) => self.convert_each::<Decimal64Type, T>(column, site, convert),
            DataType::Decimal128(_, _) => self.convert_each::<Decimal128Type, T>(column, site, convert),
            _ => self.convert_each::<Decimal256Type, T>(column, site, convert),
        }?;
        Ok(Arc::new(values.with_data_type(wire.clone())))
    }

    /// A failure is located by scanning again for the first value that fails.
    fn convert_each<S, T>(
        &self,
        column: &ArrayRef,
        site: &ValueSite<'_>,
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
            self.misfit_error(misfit, site, index)
        })
    }

    fn misfit_error(&self, misfit: Misfit, site: &ValueSite<'_>, index: usize) -> Error {
        let (name, row) = (site.name(), site.row(index));
        let reason = match misfit {
            Misfit::FractionalDigits => format!(
                "more than {} fractional digits, which its column's {self} cannot store without \
                 rounding",
                self.scale
            ),
            Misfit::IntegerDigits => format!("more integer digits than its column's {self} holds"),
        };
        invalid_data(format!(
            "Arrow decimal ingest field {name:?} holds a value at row {row} with {reason}"
        ))
    }
}

#[cfg(test)]
mod tests;
