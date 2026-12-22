//! The value parsers: BigQuery's text for a scalar, into the value Arrow stores. `None` means that
//! the text is malformed or outside the type's range.

use arrow_array::ArrowNativeTypeOp;
use arrow_array::types::{Decimal128Type, DecimalType as _};
use arrow_buffer::{IntervalMonthDayNano, i256};

use crate::types::decimal::{BIGNUMERIC_SCALE, NUMERIC_PRECISION, NUMERIC_SCALE};
use crate::types::temporal::{MICROSECONDS_PER_DAY, SECONDS_PER_DAY, days_from_civil};

/// Splits `text` around the first `separator`.
fn split_byte(text: &[u8], separator: u8) -> Option<(&[u8], &[u8])> {
    let index = text.iter().position(|&byte| byte == separator)?;
    let (head, tail) = text.split_at_checked(index)?;
    Some((head, tail.get(1..)?))
}

/// Splits an optional sign off `text`, answering whether it was a `-`.
fn split_sign(text: &[u8]) -> (bool, &[u8]) {
    match text {
        [b'-', unsigned @ ..] => (true, unsigned),
        [b'+', unsigned @ ..] => (false, unsigned),
        _ => (false, text),
    }
}

fn with_sign(negative: bool, magnitude: i64) -> i64 {
    if negative { -magnitude } else { magnitude }
}

/// Parses what `str::parse::<i64>` does.
pub(super) fn parse_integer(text: &[u8]) -> Option<i64> {
    let (negative, digits) = split_sign(text);
    if digits.is_empty() {
        return None;
    }
    // Accumulated below zero, where `i64` reaches one further than above it.
    let mut parsed = 0_i64;
    for byte in digits {
        let digit = byte.wrapping_sub(b'0');
        if digit > 9 {
            return None;
        }
        parsed = parsed.checked_mul(10)?.checked_sub(digit.into())?;
    }
    if negative { Some(parsed) } else { parsed.checked_neg() }
}

/// Parses a number without a sign.
fn parse_digits(text: &[u8]) -> Option<i64> {
    text.first()?.is_ascii_digit().then(|| parse_integer(text))?
}

pub(super) fn parse_float(text: &[u8]) -> Option<f64> {
    std::str::from_utf8(text).ok()?.parse().ok()
}

pub(super) fn parse_boolean(text: &[u8]) -> Option<bool> {
    match text {
        b"true" => Some(true),
        b"false" => Some(false),
        _ => None,
    }
}

/// `0001-01-01T00:00:00Z` to `9999-12-31T23:59:59.999999Z` in microseconds since the epoch.
const TIMESTAMP_RANGE: std::ops::RangeInclusive<i64> = -62_135_596_800_000_000..=253_402_300_799_999_999;

/// Parses the microseconds since the epoch that `useInt64Timestamp` requests.
pub(super) fn parse_timestamp(text: &[u8]) -> Option<i64> {
    parse_integer(text).filter(|micros| TIMESTAMP_RANGE.contains(micros))
}

/// Parses `YYYY-MM-DD` into days since the epoch.
pub(super) fn parse_date(text: &[u8]) -> Option<i32> {
    let [year @ .., b'-', month_tens, month_ones, b'-', day_tens, day_ones] = text else {
        return None;
    };
    let year = parse_digits(year).filter(|&parsed| year.len() == 4 && parsed > 0)?;
    let month = parse_digits(&[*month_tens, *month_ones])?;
    let day = parse_digits(&[*day_tens, *day_ones])?;
    let days_in_month = match month {
        2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        1..=12 => 31,
        _ => return None,
    };
    if !(1..=days_in_month).contains(&day) {
        return None;
    }
    i32::try_from(days_from_civil(year, month, day)).ok()
}

/// Parses `H:M:S[.F]` into seconds and nanoseconds. Only an INTERVAL has more than 23 hours.
fn parse_clock(text: &[u8]) -> Option<(i64, i64)> {
    let (clock, fraction) = split_byte(text, b'.').unwrap_or((text, b""));
    let (hours, rest) = split_byte(clock, b':')?;
    let (minutes, seconds) = split_byte(rest, b':')?;
    let (minutes, seconds) = (parse_digits(minutes)?, parse_digits(seconds)?);
    if minutes > 59 || seconds > 59 {
        return None;
    }
    let seconds = parse_digits(hours)?
        .checked_mul(3_600)?
        .checked_add(minutes * 60 + seconds)?;
    let mut nanoseconds = 0;
    // Digits past the ninth add nothing.
    let mut unit = 100_000_000;
    for byte in fraction {
        let digit = byte.wrapping_sub(b'0');
        if digit > 9 {
            return None;
        }
        nanoseconds += i64::from(digit) * unit;
        unit /= 10;
    }
    Some((seconds, nanoseconds))
}

/// Parses `H:M:S[.F]` into microseconds since midnight.
pub(super) fn parse_time(text: &[u8]) -> Option<i64> {
    let (seconds, nanoseconds) = parse_clock(text)?;
    (seconds < SECONDS_PER_DAY).then_some(seconds * 1_000_000 + nanoseconds / 1_000)
}

/// Parses `YYYY-MM-DDTH:M:S[.F]` into microseconds since the epoch.
pub(super) fn parse_datetime(text: &[u8]) -> Option<i64> {
    let (date, time) = split_byte(text, b'T')?;
    Some(i64::from(parse_date(date)?) * MICROSECONDS_PER_DAY + parse_time(time)?)
}

/// Parses `[-]Y-M [-]D [-]H:M:S[.F]`. BigQuery puts a timestamp difference in the hours, never in
/// days: `TIMESTAMP '2020-02-01' - TIMESTAMP '2020-01-01'` is `0-0 0 744:0:0`.
pub(super) fn parse_interval(text: &[u8]) -> Option<IntervalMonthDayNano> {
    let (months, rest) = split_byte(text, b' ')?;
    let (days, time) = split_byte(rest, b' ')?;

    let (negative, months) = split_sign(months);
    let (years, months) = split_byte(months, b'-')?;
    let months = parse_digits(years)?
        .checked_mul(12)?
        .checked_add(parse_digits(months)?)?;
    let months = with_sign(negative, months);

    let (negative, time) = split_sign(time);
    let (seconds, nanoseconds) = parse_clock(time)?;
    let nanoseconds = seconds.checked_mul(1_000_000_000)?.checked_add(nanoseconds)?;

    Some(IntervalMonthDayNano::new(
        i32::try_from(months).ok()?,
        i32::try_from(parse_integer(days)?).ok()?,
        with_sign(negative, nanoseconds),
    ))
}

pub(super) fn parse_numeric(text: &[u8]) -> Option<i128> {
    parse_decimal(text, NUMERIC_SCALE)
        .filter(|&value| Decimal128Type::is_valid_decimal_precision(value, NUMERIC_PRECISION))
}

/// Parses a BIGNUMERIC, whose range is that of `i256`.
pub(super) fn parse_bignumeric(text: &[u8]) -> Option<i256> {
    parse_decimal(text, BIGNUMERIC_SCALE)
}

/// Parses a decimal with an optional exponent into an integer scaled by `10^scale`, which must be
/// exact.
fn parse_decimal<T: ArrowNativeTypeOp + From<i64>>(text: &[u8], scale: i8) -> Option<T> {
    /// The largest power of ten that a chunk can be multiplied with.
    const CHUNK: i64 = 10_i64.pow(18);

    let (negative, text) = split_sign(text.trim_ascii());
    let (coefficient, exponent) = match text.iter().position(|byte| matches!(byte, b'e' | b'E')) {
        Some(index) => (text.get(..index)?, parse_integer(text.get(index + 1..)?)?),
        None => (text, 0),
    };
    let (whole, fraction) = split_byte(coefficient, b'.').unwrap_or((coefficient, b""));
    // How many digits the scaled integer has, the leading zeros of `text` included.
    let length = i64::try_from(whole.len())
        .ok()?
        .checked_add(exponent)?
        .checked_add(scale.into())?;
    if (whole.is_empty() && fraction.is_empty()) || length > 1_000 {
        return None;
    }

    // Eighteen digits at a time are added to the wide value, whose arithmetic is slow. A negative
    // one accumulates below zero, since `i256::MIN` has no magnitude.
    let (mut value, mut chunk, mut power) = (T::ZERO, 0_i64, 1_i64);
    let add_chunk = |value: T, chunk: i64, power: i64| {
        value
            .mul_checked(power.into())
            .and_then(|value| value.add_checked(with_sign(negative, chunk).into()))
            .ok()
    };
    let mut digits = whole.iter().chain(fraction).map(|byte| byte.wrapping_sub(b'0'));
    for _ in 0..length {
        // A text with fewer digits continues with zeros.
        let digit = digits.next().unwrap_or(0);
        if digit > 9 {
            return None;
        }
        if power == CHUNK {
            value = add_chunk(value, chunk, power)?;
            (chunk, power) = (0, 1);
        }
        chunk = chunk * 10 + i64::from(digit);
        power *= 10;
    }
    // Digits past the scale must be zeros.
    if digits.any(|digit| digit != 0) {
        return None;
    }
    add_chunk(value, chunk, power)
}

#[cfg(test)]
mod tests;
