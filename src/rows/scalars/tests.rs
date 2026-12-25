use std::fmt::Debug;

use super::*;

/// Asserts what `parse` makes of each text, `None` for a refusal.
fn check<T: Debug + PartialEq + Copy>(parse: fn(&[u8]) -> Option<T>, valid: &[(&str, T)], malformed: &[&str]) {
    for (text, value) in valid {
        assert_eq!(parse(text.as_bytes()), Some(*value), "{text:?}");
    }
    for text in malformed {
        assert_eq!(parse(text.as_bytes()), None, "{text:?}");
    }
}

#[test]
fn parses_integers_floats_and_booleans() {
    check(
        parse_integer,
        &[
            ("0", 0),
            ("-0", 0),
            ("+42", 42),
            ("999999999999999999", 999_999_999_999_999_999),
            ("9223372036854775807", i64::MAX),
            ("-9223372036854775808", i64::MIN),
            ("0009223372036854775807", i64::MAX),
        ],
        &[
            "",
            "-",
            "+",
            "+-1",
            " 1",
            "1 ",
            "1.0",
            "1e9",
            "9223372036854775808",
            "-9223372036854775809",
            "99999999999999999999999999",
            "\u{0}1",
            "1\u{0}",
            "１",
        ],
    );
    check(
        parse_float,
        &[
            ("-1.5e3", -1_500.0),
            ("Infinity", f64::INFINITY),
            ("-Infinity", f64::NEG_INFINITY),
        ],
        &["", " 1", "1,5"],
    );
    assert!(parse_float(b"NaN").unwrap().is_nan());
    assert!(parse_float(b"-0").unwrap().is_sign_negative());
    check(
        parse_boolean,
        &[("true", true), ("false", false)],
        &["", "True", "1", " true"],
    );
}

/// The malformed spellings include ones whose delimiter position holds part of a multi-byte
/// character or a NUL, since the parsers split on raw bytes.
#[test]
fn parses_only_bigquerys_temporal_spellings() {
    check(
        parse_date,
        &[
            ("1970-01-01", 0),
            ("2000-02-29", 11_016),
            ("1969-12-31", -1),
            ("0001-01-01", -719_162),
            ("9999-12-31", 2_932_896),
        ],
        &[
            "",
            "2021-02-29",
            "1900-02-29",
            "2021-04-31",
            "2021-13-01",
            "2021-00-01",
            "2021-01-00",
            "2021-01-32",
            "0000-01-01",
            "2021-1-1",
            "2021-01-1",
            "21-01-01",
            "12021-01-01",
            "2021/01/01",
            "2021-01-01T00:00:00",
            "2021-01-01 ",
            "+021-01-01",
            "-021-01-01",
            "2021\u{2013}01-01",
            "2021-01\u{2013}01",
            "2021-01-0\u{0}",
        ],
    );
    check(
        parse_time,
        &[
            ("00:00:00", 0),
            ("12:34:56", 45_296_000_000),
            ("23:59:59.999999", 86_399_999_999),
            // A shorter fraction scales up. A longer one is cut to microseconds, not rounded.
            ("00:00:00.5", 500_000),
            ("00:00:00.0000005", 0),
            ("00:00:00.1234567899", 123_456),
            ("00:00:00.000000000000000000000001", 0),
            ("1:2:3", 3_723_000_000),
        ],
        &[
            "",
            "12:34",
            "12:34:56:78",
            "12-34-56",
            "-1:00:00",
            "00:00:00.12a",
            "12\u{a0}34:56",
            "12:34\u{a0}56",
            "12:34:5\u{0}",
            "12:34:56.78\u{0}",
            "24:00:00",
            "23:60:00",
            "23:59:60",
            // Its microseconds overflow, and in the next one already its seconds.
            "2562047788015215:30:00",
            "9223372036854775807:0:0",
        ],
    );
    check(
        parse_datetime,
        &[
            ("1970-01-01T00:00:00", 0),
            ("2020-07-02T12:34:56.789012", 1_593_693_296_789_012),
            ("1969-12-31T23:59:59.999999", -1),
        ],
        &[
            "",
            "2020-07-02",
            "2020-07-02 12:34:56",
            "2020-07-02T12:34",
            "2020-02-30T00:00:00",
            "2020-07-02T24:00:00",
            "2020-07-02T2562047788015215:30:00",
        ],
    );
    check(
        parse_timestamp,
        &[
            ("0", 0),
            ("1593676800123456", 1_593_676_800_123_456),
            ("-62135596800000000", *TIMESTAMP_RANGE.start()),
            ("253402300799999999", *TIMESTAMP_RANGE.end()),
        ],
        &["", "1.5", "1e9", "253402300800000000", "-62135596800000001"],
    );
    let bounds = ["0001-01-01T00:00:00", "9999-12-31T23:59:59.999999"].map(|text| parse_datetime(text.as_bytes()));
    assert_eq!(bounds, [Some(*TIMESTAMP_RANGE.start()), Some(*TIMESTAMP_RANGE.end())]);
}

#[test]
fn parses_every_interval_arrow_can_hold() {
    const HOUR: i64 = 3_600 * 1_000_000_000;
    let interval = IntervalMonthDayNano::new;
    check(
        parse_interval,
        &[
            ("0-0 0 0:00:00", interval(0, 0, 0)),
            ("1-2 3 4:05:06.789123456", interval(14, 3, 14_706_789_123_456)),
            // Each part has its own sign.
            ("-1-2 3 -4:5:6.123", interval(-14, 3, -14_706_123_000_000)),
            ("1-2 -3 4:5:6", interval(14, -3, 14_706_000_000_000)),
            ("0-0 0 744:0:0", interval(0, 0, 744 * HOUR)),
            ("0-0 0 2562047:47:16.854775807", interval(0, 0, i64::MAX)),
        ],
        &[
            "",
            "1-2 3",
            "1-2 3 4:5:6 7",
            "1 3 4:5:6",
            "1-2 3 4:5",
            "1-2 3 4:5:x",
            "1-2 x 4:5:6",
            "1-2 3 -4:-5:6",
            "1-+2 3 4:5:6",
            // BigQuery's range is wider than Arrow's. The last two are the largest difference of two
            // timestamps and one whose hours alone overflow.
            "200000000-0 0 0:0:0",
            "0-0 -3000000000 0:0:0",
            "0-0 0 2562047:47:16.854775808",
            "0-0 0 87649415:59:59.999999",
            "0-0 0 9223372036854775807:0:0",
        ],
    );
}

const MALFORMED_DECIMALS: [&str; 22] = [
    "",
    " ",
    ".",
    "-",
    "+",
    "-.",
    "NaN",
    "Infinity",
    "-Infinity",
    "1.2.3",
    "1e",
    "1e+",
    "1E-",
    "1 2",
    "0x10",
    "１",
    "1,5",
    "\u{a0}1.5",
    "1.5\u{a0}",
    "1E9223372036854775807",
    "1E-9223372036854775808",
    "1E100000",
];

#[test]
fn parses_numeric_at_its_arrow_scale() {
    let largest = 10_i128.pow(38) - 1;
    check(
        parse_numeric,
        &[
            ("123.456", 123_456_000_000),
            ("-1.2e2", -120_000_000_000),
            ("0.000001E6", 1_000_000_000),
            ("-0", 0),
            (".5", 500_000_000),
            ("  +1.5  ", 1_500_000_000),
            // Digits past the scale must be zeros.
            ("1.2300000000", 1_230_000_000),
            ("123000000000e-12", 123_000_000),
            ("1E21", 10_i128.pow(30)),
            ("99999999999999999999999999999.999999999", largest),
            ("-0000000000000000000099999999999999999999999999999.999999999", -largest),
        ],
        &[
            "1.2300000001",
            "1e-10",
            "100000000000000000000000000000",
            "1E2147483647",
        ],
    );
    check(parse_numeric, &[], &MALFORMED_DECIMALS);
}

/// BIGNUMERIC reaches one digit further than the precision of 76 that its Arrow type declares.
#[test]
fn parses_bignumeric_across_its_whole_range() {
    let power = |exponent| i256::from_i128(10).checked_pow(exponent).unwrap();
    check(
        parse_bignumeric,
        &[
            ("-1.5", i256::from_i128(-15).wrapping_mul(power(37))),
            ("1e38", power(76)),
            (
                "578960446186580977117854925043439539266.34992332820282019728792003956564819967",
                i256::MAX,
            ),
            (
                "-5.7896044618658097711785492504343953926634992332820282019728792003956564819968E+38",
                i256::MIN,
            ),
        ],
        &[
            "578960446186580977117854925043439539266.34992332820282019728792003956564819968",
            "-578960446186580977117854925043439539266.34992332820282019728792003956564819969",
            "1e39",
            "1e-39",
        ],
    );
    check(parse_bignumeric, &[], &MALFORMED_DECIMALS);
}

/// The digits accumulate in chunks, whose boundaries must not show. An exponent of minus the scale
/// spells the unscaled integer.
#[test]
fn accumulates_decimals_across_chunk_boundaries() {
    let mut expected = i256::ZERO;
    for digits in 1..=76 {
        expected = expected.wrapping_mul(i256::from_i128(10)) + i256::from_i128(9);
        let nines = "9".repeat(digits);
        let parsed = parse_bignumeric(format!("-{nines}E-38").as_bytes());
        assert_eq!(parsed, Some(expected.wrapping_neg()), "{digits}");
        if digits <= 38 {
            let parsed = parse_numeric(format!("{nines}E-9").as_bytes());
            assert_eq!(parsed, expected.to_i128(), "{digits}");
        }
    }
}
