//! Durations in Go's syntax, which the options and metadata of the Go driver use.

use std::time::Duration;

use adbc_core::error::Result;

use crate::error::invalid_argument;

pub(crate) fn parse_impersonation_lifetime(key: &str, value: &str) -> Result<Duration> {
    parse_nanoseconds(value)
        .filter(|nanoseconds| (1..=12 * 3_600_000_000_000).contains(nanoseconds))
        .map(Duration::from_nanos)
        .ok_or_else(|| {
            invalid_argument(format!(
                "BigQuery option {key} must be a Go duration such as 30m or 1h30m, greater than zero and at most \
                 12 hours; above 1 hour, the organization policy \
                 constraints/iam.allowServiceAccountCredentialLifetimeExtension must allow the target service account"
            ))
        })
}

/// Reads a positive Go duration. Unlike Go, it refuses a fraction of a nanosecond, so that what it
/// accepts is formatted as the same duration again.
fn parse_nanoseconds(value: &str) -> Option<u64> {
    let mut remaining = value.trim_prefix('+');
    let mut total = 0_u128;
    while !remaining.is_empty() {
        let number_end = remaining.find(|character: char| !character.is_ascii_digit() && character != '.')?;
        let (number, rest) = remaining.split_at(number_end);
        let (rest, unit) = [
            ("ns", 1_u128),
            ("us", 1_000),
            ("µs", 1_000),
            ("μs", 1_000),
            ("ms", 1_000_000),
            ("s", 1_000_000_000),
            ("m", 60_000_000_000),
            ("h", 3_600_000_000_000),
        ]
        .into_iter()
        .find_map(|(name, unit)| Some((rest.strip_prefix(name)?, unit)))?;
        remaining = rest;

        let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
        // Any number of zeros can follow, which must not overflow the denominator.
        let fraction = fraction.trim_end_matches('0');
        let digits = format!("{whole}{fraction}").parse::<u128>().ok()?;
        let denominator = 10_u128.checked_pow(fraction.len().try_into().ok()?)?;
        let numerator = digits.checked_mul(unit)?;
        if numerator % denominator != 0 {
            return None;
        }
        total = total.checked_add(numerator / denominator)?;
    }
    total.try_into().ok()
}

/// Formats a duration as Go does, but one below a second as a fraction of it: `0.5s`, not `500ms`.
pub(crate) fn format_go_duration(duration: Duration) -> String {
    let seconds = duration.as_secs();
    let mut formatted = match seconds {
        3_600.. => format!("{}h{}m{}", seconds / 3_600, seconds % 3_600 / 60, seconds % 60),
        60.. => format!("{}m{}", seconds / 60, seconds % 60),
        _ => seconds.to_string(),
    };
    let nanoseconds = duration.subsec_nanos();
    if nanoseconds != 0 {
        formatted = format!("{formatted}.{nanoseconds:09}");
        formatted.truncate(formatted.trim_end_matches('0').len());
    }
    formatted.push('s');
    formatted
}

#[cfg(test)]
mod tests;
