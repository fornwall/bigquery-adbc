//! The value parsers: BigQuery's text for a scalar, into the value Arrow stores. `None` means that
//! the text is malformed or outside the type's range.

use arrow_array::ArrowNativeTypeOp;
use arrow_array::types::{Decimal128Type, DecimalType as _};
use arrow_buffer::{IntervalMonthDayNano, i256};

use crate::types::decimal::{BIGNUMERIC_SCALE, NUMERIC_PRECISION, NUMERIC_SCALE};
use crate::types::temporal::{MICROSECONDS_PER_DAY, SECONDS_PER_DAY, days_from_civil};

/// Splits `text` around the first `separator`.
#[inline]
fn split_byte(text: &[u8], separator: u8) -> Option<(&[u8], &[u8])> {
    let index = text.iter().position(|&byte| byte == separator)?;
    let (head, tail) = text.split_at_checked(index)?;
    Some((head, tail.get(1..)?))
}

/// Splits an optional sign off `text`, answering whether it was a `-`.
#[inline]
fn split_sign(text: &[u8]) -> (bool, &[u8]) {
    match text {
        [b'-', unsigned @ ..] => (true, unsigned),
        [b'+', unsigned @ ..] => (false, unsigned),
        _ => (false, text),
    }
}

#[inline]
fn with_sign(negative: bool, magnitude: i64) -> i64 {
    if negative { -magnitude } else { magnitude }
}

/// The most digits that always fit an `i64`.
const CHUNK: usize = 18;

#[expect(clippy::indexing_slicing, reason = "it runs in the compiler")]
const POWERS_OF_TEN: [i64; CHUNK + 1] = {
    let mut powers = [1; CHUNK + 1];
    let mut exponent = 1;
    while exponent <= CHUNK {
        powers[exponent] = powers[exponent - 1] * 10;
        exponent += 1;
    }
    powers
};

#[inline]
fn digit(byte: u8) -> Option<i64> {
    let digit = byte.wrapping_sub(b'0');
    (digit <= 9).then_some(digit.into())
}

const fn bytes(byte: u8) -> u64 {
    u64::from_le_bytes([byte; 8])
}

/// The number that eight digits spell.
#[inline]
fn eight_digits(digits: [u8; 8]) -> Option<i64> {
    let digits = u64::from_le_bytes(digits) ^ bytes(b'0');
    // Adding this to a byte above 9 reaches its highest bit.
    if (digits | digits.wrapping_add(bytes(0x76))) & bytes(0x80) != 0 {
        return None;
    }
    // Neighbors become numbers of two, four and eight digits, each in the bytes of its first digit.
    let pairs = digits.wrapping_mul(10).wrapping_add(digits >> 8) & 0x00ff_00ff_00ff_00ff;
    let fours = pairs.wrapping_mul(100).wrapping_add(pairs >> 16) & 0x0000_ffff_0000_ffff;
    let eight = fours.wrapping_mul(10_000).wrapping_add(fours >> 32) & 0xffff_ffff;
    Some(eight.cast_signed())
}

/// Parses at most [`CHUNK`] digits, without a sign.
#[inline]
fn parse_digits(text: &[u8]) -> Option<i64> {
    if !(1..=CHUNK).contains(&text.len()) {
        return None;
    }
    let (words, rest) = text.as_chunks::<8>();
    let mut number = 0_i64;
    for word in words {
        number = number.wrapping_mul(100_000_000).wrapping_add(eight_digits(*word)?);
    }
    for byte in rest {
        number = number.wrapping_mul(10).wrapping_add(digit(*byte)?);
    }
    Some(number)
}

/// Parses what `str::parse::<i64>` does.
#[optimize(speed)]
pub(super) fn parse_integer(text: &[u8]) -> Option<i64> {
    let (negative, digits) = split_sign(text);
    match digits.split_at_checked(CHUNK) {
        Some((chunk, rest)) if !rest.is_empty() => parse_long_integer(negative, chunk, rest),
        _ => Some(with_sign(negative, parse_digits(digits)?)),
    }
}

/// Parses more digits than a [`CHUNK`]. Inlined, it would slow down the shorter numbers.
#[inline(never)]
#[optimize(speed)]
fn parse_long_integer(negative: bool, chunk: &[u8], rest: &[u8]) -> Option<i64> {
    // The rest is added below zero, where `i64` reaches one further than above it.
    let mut number = -parse_digits(chunk)?;
    for byte in rest {
        number = number.checked_mul(10)?.checked_sub(digit(*byte)?)?;
    }
    if negative { Some(number) } else { number.checked_neg() }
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

/// Parses three numbers of two digits with a `separator` between them, such as `12:34:56`.
#[inline]
fn parse_pairs(text: [u8; 8], separator: u8) -> Option<[i64; 3]> {
    const LIMITS: u64 = u64::from_le_bytes([0x76, 0x76, 0x7f, 0x76, 0x76, 0x7f, 0x76, 0x76]);
    let zeros = u64::from_le_bytes([b'0', b'0', separator, b'0', b'0', separator, b'0', b'0']);
    // As in `eight_digits`, but separators become zero and must be.
    let digits = u64::from_le_bytes(text) ^ zeros;
    if (digits | digits.wrapping_add(LIMITS)) & bytes(0x80) != 0 {
        return None;
    }
    let pairs = digits.wrapping_mul(10).wrapping_add(digits >> 8);
    let [first, _, _, second, _, _, third, _] = pairs.to_le_bytes();
    Some([first, second, third].map(i64::from))
}

/// Parses `YYYY-MM-DD` into days since the epoch.
#[optimize(speed)]
pub(super) fn parse_date(text: &[u8]) -> Option<i32> {
    let (century, date) = text.split_first_chunk::<2>()?;
    let [year, month, day] = parse_pairs(date.try_into().ok()?, b'-')?;
    let year = parse_digits(century)? * 100 + year;
    let days_in_month = match month {
        2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        1..=12 => 31,
        _ => return None,
    };
    if year == 0 || !(1..=days_in_month).contains(&day) {
        return None;
    }
    i32::try_from(days_from_civil(year, month, day)).ok()
}

/// Parses `H:M:S[.F]` into seconds and nanoseconds. Only an INTERVAL has more than 23 hours.
#[optimize(speed)]
fn parse_clock(text: &[u8]) -> Option<(i64, i64)> {
    // How BigQuery sends a TIME, a DATETIME and the time of most intervals.
    let padded = |(clock, rest): (&[u8; 8], _)| Some((parse_pairs(*clock, b':')?, rest));
    let ([hours, minutes, seconds], rest) = match text.split_first_chunk().and_then(padded) {
        Some(padded) => padded,
        None => parse_unpadded_clock(text)?,
    };
    if minutes > 59 || seconds > 59 {
        return None;
    }
    let seconds = hours.checked_mul(3_600)?.checked_add(minutes * 60 + seconds)?;
    let nanoseconds = match rest {
        [] | [b'.'] => 0,
        // Digits past the ninth add nothing.
        [b'.', fraction @ ..] => {
            let (fraction, excess) = fraction.split_at(fraction.len().min(9));
            if !excess.iter().all(u8::is_ascii_digit) {
                return None;
            }
            parse_digits(fraction)? * POWERS_OF_TEN.get(9 - fraction.len())?
        }
        _ => return None,
    };
    Some((seconds, nanoseconds))
}

fn parse_unpadded_clock(text: &[u8]) -> Option<([i64; 3], &[u8])> {
    let (hours, rest) = split_byte(text, b':')?;
    let (minutes, rest) = split_byte(rest, b':')?;
    let end = rest.iter().position(|&byte| byte == b'.').unwrap_or(rest.len());
    let (seconds, rest) = rest.split_at_checked(end)?;
    Some((
        [parse_digits(hours)?, parse_digits(minutes)?, parse_digits(seconds)?],
        rest,
    ))
}

/// Parses `H:M:S[.F]` into microseconds since midnight.
pub(super) fn parse_time(text: &[u8]) -> Option<i64> {
    let (seconds, nanoseconds) = parse_clock(text)?;
    (seconds < SECONDS_PER_DAY).then(|| seconds * 1_000_000 + nanoseconds / 1_000)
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
    let (negative, text) = split_sign(text.trim_ascii());
    let mut value = T::ZERO;
    // A negative value accumulates below zero, since `i256::MIN` has no magnitude.
    read_scaled(text, scale, &mut |power, chunk| {
        let chunk = with_sign(negative, chunk).into();
        value = value
            .mul_checked(power.into())
            .and_then(|value| value.add_checked(chunk))
            .ok()?;
        Some(())
    })?;
    Some(value)
}

/// Reads the integer that [`parse_decimal`] returns, without its sign, as few chunks. Each call of
/// `append` multiplies the integer by a power of ten and adds a number below that power.
#[optimize(speed)]
fn read_scaled(text: &[u8], scale: i8, append: &mut dyn FnMut(i64, i64) -> Option<()>) -> Option<()> {
    let digits_end = |text: &[u8]| {
        text.iter()
            .position(|byte| !byte.is_ascii_digit())
            .unwrap_or(text.len())
    };
    let (whole, mut rest) = text.split_at_checked(digits_end(text))?;
    let mut fraction = &[][..];
    if let [b'.', decimals @ ..] = rest {
        (fraction, rest) = decimals.split_at_checked(digits_end(decimals))?;
    }
    let exponent = match rest {
        [] => 0,
        [b'e' | b'E', exponent @ ..] => parse_integer(exponent)?,
        _ => return None,
    };
    // How many digits the integer has, the leading zeros of `text` included.
    let length = i64::try_from(whole.len())
        .ok()?
        .checked_add(exponent)?
        .checked_add(scale.into())?;
    if (whole.is_empty() && fraction.is_empty()) || length > 1_000 {
        return None;
    }
    let length = usize::try_from(length).unwrap_or(0);

    let (mut digits, mut number, mut missing) = (0, 0_i64, length);
    for part in [whole, fraction] {
        let (part, excess) = part.split_at(part.len().min(missing));
        // Digits past the scale must be zeros.
        if excess.iter().any(|&digit| digit != b'0') {
            return None;
        }
        missing -= part.len();
        for chunk in part.chunks(CHUNK) {
            if digits + chunk.len() > CHUNK {
                append(*POWERS_OF_TEN.get(digits)?, number)?;
                (digits, number) = (0, 0);
            }
            digits += chunk.len();
            number = number * POWERS_OF_TEN.get(chunk.len())? + parse_digits(chunk)?;
        }
    }
    // A text with fewer digits continues with zeros.
    loop {
        let zeros = missing.min(CHUNK - digits);
        append(*POWERS_OF_TEN.get(digits + zeros)?, number * POWERS_OF_TEN.get(zeros)?)?;
        missing -= zeros;
        if missing == 0 {
            return Some(());
        }
        (digits, number) = (0, 0);
    }
}

#[cfg(test)]
mod tests;
