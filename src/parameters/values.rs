//! One bound row's values, in the text that BigQuery takes for query parameters.

use arrow_array::cast::AsArray as _;
use arrow_array::types::{
    Date32Type, Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type, DecimalType, Float64Type, Int64Type,
    IntervalMonthDayNanoType, Time64MicrosecondType, TimestampMicrosecondType, UInt64Type,
};
use arrow_array::{Array, ArrayRef, ListLikeArray};
use arrow_schema::{DataType, TimeUnit};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;

use crate::rest::model::{QueryParameterType, QueryParameterValue, RangeValue};
use crate::types::cast::cast_array;
use crate::types::decimal::spans_full_physical_domain;
use crate::types::temporal::{MICROSECONDS_PER_DAY, civil_from_days, interval_holds};
use crate::types::{canonical_scalar_data_type, timestamp_is_zoned, values_buffer};

/// The error follows the name of the parameter: the path to a value inside it, if it is nested, and
/// what is wrong with that value, which the error must not contain.
type Rendered<T> = Result<T, String>;

/// The plan derives a type from the same schema for every array, so this is never seen.
const UNPLANNED: &str = " does not have the type of its field";

fn text(value: impl Into<String>) -> QueryParameterValue {
    QueryParameterValue {
        value: Some(value.into()),
        ..Default::default()
    }
}

/// Renders row `row` of `array` as a value of `parameter_type`, the type the plan derived from the
/// array's field, which decides what a nested value is: a RANGE and a STRUCT share an Arrow layout.
/// A NULL is the default value.
pub(super) fn parameter_value(
    parameter_type: &QueryParameterType,
    array: &ArrayRef,
    row: usize,
) -> Rendered<QueryParameterValue> {
    // A NullArray has no validity buffer to say that its rows are NULL.
    if array.is_null(row) || array.data_type().is_null() {
        return Ok(QueryParameterValue::default());
    }
    let list: &dyn ListLikeArray = match array.data_type() {
        DataType::List(_) => array.as_list::<i32>(),
        DataType::LargeList(_) => array.as_list::<i64>(),
        DataType::ListView(_) => array.as_list_view::<i32>(),
        DataType::LargeListView(_) => array.as_list_view::<i64>(),
        DataType::FixedSizeList(_, _) => array.as_fixed_size_list(),
        DataType::Dictionary(_, value_type) => {
            return parameter_value(parameter_type, &cast(&array.slice(row, 1), value_type)?, 0);
        }
        DataType::Struct(_) => return struct_value(parameter_type, array, row),
        _ => return scalar_value(&array.slice(row, 1)).map(text),
    };
    let elements = list.element_range(row);
    if elements.is_empty() {
        // BigQuery takes an empty `arrayValues` or `structValues` for an absent one, which means
        // NULL. A scalar value beside a composite type is what makes it empty instead.
        return Ok(text("[]"));
    }
    let element_type = parameter_type.array_type.as_deref().ok_or(UNPLANNED)?;
    let element = |(index, position)| match parameter_value(element_type, list.values(), position) {
        // Checked on the converted value, so a dictionary entry pointing at NULL is caught too.
        Ok(value) if value == QueryParameterValue::default() => Err(format!(
            ", element {index} is NULL; a BigQuery array cannot contain NULL"
        )),
        value => value.map_err(|failure| format!(", element {index}{failure}")),
    };
    Ok(QueryParameterValue {
        array_values: elements.enumerate().map(element).collect::<Result<_, _>>()?,
        ..Default::default()
    })
}

fn struct_value(parameter_type: &QueryParameterType, array: &ArrayRef, row: usize) -> Rendered<QueryParameterValue> {
    let array = array.as_struct();
    let field = |name: &str, field_type: Option<&QueryParameterType>, column| {
        parameter_value(field_type.ok_or(UNPLANNED)?, column, row)
            .map_err(|failure| format!(", field {name:?}{failure}"))
    };
    if let Some(element_type) = parameter_type.range_element_type.as_deref() {
        let [start, end] = array.columns() else {
            return Err(UNPLANNED.to_owned());
        };
        // An absent bound is unbounded, as a NULL one is.
        let bound = |name, column| {
            let value = field(name, Some(element_type), column)?;
            Ok::<_, String>((value != QueryParameterValue::default()).then(|| Box::new(value)))
        };
        return Ok(QueryParameterValue {
            range_value: Some(Box::new(RangeValue {
                start: bound("start", start)?,
                end: bound("end", end)?,
            })),
            ..Default::default()
        });
    }
    if array.num_columns() == 0 {
        // As for an empty array.
        return Ok(text("{}"));
    }
    let members = array.columns().iter().zip(&parameter_type.struct_types);
    Ok(QueryParameterValue {
        struct_values: members
            .map(|(column, member)| {
                Ok((
                    member.name.clone(),
                    field(&member.name, member.r#type.as_deref(), column)?,
                ))
            })
            .collect::<Rendered<_>>()?,
        ..Default::default()
    })
}

fn cast(array: &ArrayRef, data_type: &DataType) -> Rendered<ArrayRef> {
    cast_array(array, data_type)
        .map_err(|reason| format!(" is an Arrow {} that BigQuery cannot hold: {reason}", array.data_type()))
}

/// Renders the only value of `array`, which is not NULL.
fn scalar_value(array: &ArrayRef) -> Rendered<String> {
    let data_type = array.data_type();
    let canonical = match data_type {
        DataType::UInt64 => {
            return i64::try_from(array.as_primitive::<UInt64Type>().value(0))
                .map(|value| value.to_string())
                .map_err(|_| {
                    " is an Arrow UInt64 that exceeds BigQuery INT64; bind it as a STRING or NUMERIC parameter instead"
                        .to_owned()
                });
        }
        DataType::Decimal32(_, _) => return decimal_value::<Decimal32Type>(array),
        DataType::Decimal64(_, _) => return decimal_value::<Decimal64Type>(array),
        DataType::Decimal128(_, _) => return decimal_value::<Decimal128Type>(array),
        DataType::Decimal256(_, _) => return decimal_value::<Decimal256Type>(array),
        // BigQuery does not move hours into the days of an INTERVAL, so all of it is time.
        DataType::Duration(unit) => {
            let value = *values_buffer(array).typed_data::<i64>().first().ok_or(UNPLANNED)?;
            // What saturates is far outside an INTERVAL.
            let micros = match unit {
                TimeUnit::Second => value.saturating_mul(1_000_000),
                TimeUnit::Millisecond => value.saturating_mul(1_000),
                TimeUnit::Microsecond => value,
                TimeUnit::Nanosecond => value / 1_000,
            };
            return format_interval(0, 0, micros);
        }
        data_type => canonical_scalar_data_type(data_type).ok_or(UNPLANNED)?,
    };
    let array = cast(array, &canonical)?;
    match canonical {
        DataType::Boolean => Ok(array.as_boolean().value(0).to_string()),
        DataType::Int64 => Ok(array.as_primitive::<Int64Type>().value(0).to_string()),
        DataType::Float64 => Ok(match array.as_primitive::<Float64Type>().value(0) {
            f64::INFINITY => "Infinity".to_owned(),
            f64::NEG_INFINITY => "-Infinity".to_owned(),
            value => value.to_string(),
        }),
        DataType::Utf8 => Ok(array.as_string::<i32>().value(0).to_owned()),
        DataType::Binary => Ok(BASE64.encode(array.as_binary::<i32>().value(0))),
        DataType::Date32 => format_date(array.as_primitive::<Date32Type>().value(0).into()),
        DataType::Time64(_) => format_time(array.as_primitive::<Time64MicrosecondType>().value(0)),
        DataType::Timestamp(_, timezone) => {
            let micros = array.as_primitive::<TimestampMicrosecondType>().value(0);
            let date = format_date(micros.div_euclid(MICROSECONDS_PER_DAY))?;
            let time = format_time(micros.rem_euclid(MICROSECONDS_PER_DAY))?;
            let zone = if timestamp_is_zoned(timezone.as_deref()) {
                "Z"
            } else {
                ""
            };
            Ok(format!("{date}T{time}{zone}"))
        }
        DataType::Interval(_) => {
            let value = array.as_primitive::<IntervalMonthDayNanoType>().value(0);
            format_interval(value.months, value.days, value.nanoseconds / 1_000)
        }
        _ => Err(UNPLANNED.to_owned()),
    }
}

fn decimal_value<T: DecimalType>(array: &ArrayRef) -> Rendered<String> {
    let array = array.as_primitive::<T>();
    let (precision, scale) = (array.precision(), array.scale());
    if !spans_full_physical_domain(precision, scale)
        && T::validate_decimal_precision(array.value(0), precision, scale).is_err()
    {
        return Err(format!(
            " is an Arrow {} outside its declared precision {precision}",
            T::PREFIX
        ));
    }
    Ok(array.value_as_string(0))
}

fn format_date(days: i64) -> Rendered<String> {
    let (year, month, day) = civil_from_days(days);
    if !(1..=9_999).contains(&year) {
        return Err(" is outside BigQuery's supported year range 1 to 9999".to_owned());
    }
    Ok(format!("{year:04}-{month:02}-{day:02}"))
}

/// `micros` as hours, minutes, seconds and the `.ffffff` tail of a TIME, DATETIME or INTERVAL,
/// which a whole second omits.
fn clock_parts(micros: u64) -> (u64, u64, u64, String) {
    let fraction = match micros % 1_000_000 {
        0 => String::new(),
        fraction => format!(".{fraction:06}"),
    };
    (
        micros / 3_600_000_000,
        micros / 60_000_000 % 60,
        micros / 1_000_000 % 60,
        fraction,
    )
}

fn format_time(micros: i64) -> Rendered<String> {
    if !(0..MICROSECONDS_PER_DAY).contains(&micros) {
        return Err(" is a time outside a day".to_owned());
    }
    let (hours, minutes, seconds, fraction) = clock_parts(micros.unsigned_abs());
    Ok(format!("{hours:02}:{minutes:02}:{seconds:02}{fraction}"))
}

/// GoogleSQL's canonical interval is `[sign]Y-M [sign]D [sign]H:M:S[.F]`, where each sign governs its
/// whole group: ZetaSQL prints -1 microsecond as `0-0 0 -0:0:0.000001`.
fn format_interval(months: i32, days: i32, micros: i64) -> Rendered<String> {
    if !interval_holds(months, days, micros) {
        return Err(
            " is outside BigQuery's INTERVAL, which holds 120000 months, 3660000 days and 87840000 hours".to_owned(),
        );
    }
    let sign = |negative| if negative { "-" } else { "" };
    let (hours, minutes, seconds, fraction) = clock_parts(micros.unsigned_abs());
    let (month_sign, time_sign) = (sign(months < 0), sign(micros < 0));
    let months = months.unsigned_abs();
    Ok(format!(
        "{month_sign}{}-{} {days} {time_sign}{hours}:{minutes}:{seconds}{fraction}",
        months / 12,
        months % 12,
    ))
}
