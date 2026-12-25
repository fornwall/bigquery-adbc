use super::*;

#[test]
fn epoch_milliseconds_format_as_rfc3339() {
    for (epoch_ms, expected) in [
        (0_i64, "1970-01-01T00:00:00Z"),
        (1_767_225_600_000, "2026-01-01T00:00:00Z"),
        (951_827_696_789, "2000-02-29T12:34:56.789Z"),
    ] {
        assert_eq!(format_epoch_millis(epoch_ms, false), expected, "{epoch_ms}");
    }
}

#[test]
fn amounts_of_time_truncate_towards_zero() {
    for (nanoseconds, truncated) in [(1_999, 1_000), (999, 0), (-999, 0), (-1_000, -1_000), (-1_999, -1_000)] {
        assert_eq!(truncate_to_microsecond_precision(nanoseconds), truncated);
    }
}

#[test]
fn interval_bounds_are_inclusive() {
    const HOURS: i64 = 87_840_000 * 3_600_000_000;
    assert!(interval_holds(120_000, 3_660_000, HOURS) && interval_holds(-120_000, -3_660_000, -HOURS));
    for (months, days, micros) in [
        (120_001, 0, 0),
        (i32::MIN, 0, 0),
        (0, -3_660_001, 0),
        (0, 0, HOURS + 1),
        (0, 0, i64::MIN),
    ] {
        assert!(!interval_holds(months, days, micros), "{months} {days} {micros}");
    }
}

#[test]
fn civil_conversions_are_inverses() {
    for (days, year, month, day) in [
        (0, 1970, 1, 1),
        (-1, 1969, 12, 31),
        (11_016, 2000, 2, 29),
        (11_017, 2000, 3, 1),
        (-719_162, 1, 1, 1),
        (2_932_896, 9999, 12, 31),
    ] {
        assert_eq!(civil_from_days(days), (year, month, day));
        assert_eq!(days_from_civil(year, month, day), days);
    }
    // Every DATE.
    for days in -719_162..=2_932_896 {
        let (year, month, day) = civil_from_days(days);
        assert_eq!(days_from_civil(year, month, day), days);
    }
    // A day that no DATE can be has a year that shows it.
    for (days, date) in [
        (-1_000_000, (-768, 2, 4)),
        (-719_163, (0, 12, 31)),
        (2_932_897, (10_000, 1, 1)),
    ] {
        assert_eq!(civil_from_days(days), date);
    }
}
