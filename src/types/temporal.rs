//! Shared temporal conversions: BigQuery's microsecond precision and the civil calendar.

/// GoogleSQL has no leap seconds, so every day is exactly this long.
pub(crate) const SECONDS_PER_DAY: i64 = 86_400;
pub(crate) const MILLISECONDS_PER_DAY: i64 = SECONDS_PER_DAY * 1_000;
pub(crate) const MICROSECONDS_PER_DAY: i64 = MILLISECONDS_PER_DAY * 1_000;
pub(crate) const NANOSECONDS_PER_DAY: i64 = MICROSECONDS_PER_DAY * 1_000;

/// Removes the sub-microsecond part of an amount of time, rounding towards zero.
#[inline]
pub(crate) const fn truncate_to_microsecond_precision(nanoseconds: i64) -> i64 {
    nanoseconds / 1_000 * 1_000
}

/// Whether an INTERVAL can have these parts, each of which is at most 10,000 years.
///
/// BigQuery documents the time as up to ±316,224,000,000.999999 seconds, but refuses anything past
/// the round number of 87,840,000 hours (observed): it accepts `INTERVAL '0-0 0 87840000:0:0'` and
/// not `INTERVAL '0-0 0 87840000:0:0.000001'`. No Arrow interval has as long a time, only a duration.
pub(crate) const fn interval_holds(months: i32, days: i32, micros: i64) -> bool {
    months.unsigned_abs() <= 120_000
        && days.unsigned_abs() <= 3_660_000
        && micros.unsigned_abs() <= 316_224_000_000_000_000
}

/// The civil (proleptic Gregorian) date of a count of days since the Unix epoch, as
/// `(year, month, day)`: Howard Hinnant's conversion, the inverse of [`days_from_civil`].
pub(crate) fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let shifted = days + 719_468;
    let era = shifted.div_euclid(146_097);
    let day_of_era = shifted.rem_euclid(146_097);
    let year_of_era = (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let mut year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted_month = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * shifted_month + 2) / 5 + 1;
    let month = shifted_month + if shifted_month < 10 { 3 } else { -9 };
    year += i64::from(month <= 2);
    (year, month, day)
}

/// Unix epoch milliseconds as RFC 3339 UTC, such as `2000-02-29T12:34:56.789Z`. A whole second
/// omits its `.000` unless `always_millis`.
pub(crate) fn format_epoch_millis(epoch_ms: i64, always_millis: bool) -> String {
    let seconds = epoch_ms.div_euclid(1_000);
    let millis = epoch_ms.rem_euclid(1_000);
    let (year, month, day) = civil_from_days(seconds.div_euclid(SECONDS_PER_DAY));
    let second_of_day = seconds.rem_euclid(SECONDS_PER_DAY);
    let (hour, minute, second) = (second_of_day / 3_600, second_of_day % 3_600 / 60, second_of_day % 60);
    let date_time = format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}");
    if always_millis || millis != 0 {
        format!("{date_time}.{millis:03}Z")
    } else {
        format!("{date_time}Z")
    }
}

/// The count of days since the Unix epoch of a civil (proleptic Gregorian) date.
pub(crate) fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = year - i64::from(month <= 2);
    let era = year.div_euclid(400);
    let year_of_era = year.rem_euclid(400);
    let shifted_month = month + if month > 2 { -3 } else { 9 };
    let day_of_year = (153 * shifted_month + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

#[cfg(test)]
mod tests;
