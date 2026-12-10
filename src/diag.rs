//! Opt-in operator diagnostics on standard error.
//!
//! Some events have no ADBC caller to report to, such as a Storage Read fallback, a failed
//! background cancel or a retried request. They are written here only when the process sets
//! [`LOG_LEVEL`] (the variable and values the Go driver reads), which is read once per process.
//! Each event is one `TIMESTAMP [bigquery-adbc] LEVEL message` line, with a UTC timestamp at
//! millisecond precision. A site whose service error text could echo SQL, such as a failed job
//! cancel, reports only the status.
//!
//! This is not a `tracing` subscriber: the driver's `tracing` is private to the shared library,
//! and raising its compile-time cap would link every dependency's events too (see
//! `docs/BINARY-SIZE.md`).

use std::fmt::Arguments;
use std::io::Write as _;
use std::sync::OnceLock;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::types::temporal::format_epoch_millis;

/// The environment variable selecting the most verbose level written.
const LOG_LEVEL: &str = "ADBC_DRIVER_BIGQUERY_LOG_LEVEL";

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Level {
    Error,
    Warn,
    Info,
    Debug,
}

impl Level {
    fn name(self) -> &'static str {
        match self {
            Self::Error => "ERROR",
            Self::Warn => "WARN",
            Self::Info => "INFO",
            Self::Debug => "DEBUG",
        }
    }
}

/// The configured level, or `None` when diagnostics are off.
static CONFIGURED: OnceLock<Option<Level>> = OnceLock::new();

/// Read [`LOG_LEVEL`] at startup, so an unrecognized value is reported even if no event follows.
pub(crate) fn init() {
    configured();
}

fn configured() -> Option<Level> {
    *CONFIGURED.get_or_init(|| {
        let value = std::env::var_os(LOG_LEVEL)?;
        let parsed = value.to_str().and_then(parse);
        if parsed.is_none() && !value.is_empty() {
            write_line(format_args!(
                "WARN ignoring {LOG_LEVEL}={}: expected debug, info, warn or error",
                value.to_string_lossy()
            ));
        }
        parsed
    })
}

/// A [`LOG_LEVEL`] value, case-insensitively; `warning` is accepted as Go accepts it.
fn parse(value: &str) -> Option<Level> {
    [
        ("error", Level::Error),
        ("warn", Level::Warn),
        ("warning", Level::Warn),
        ("info", Level::Info),
        ("debug", Level::Debug),
    ]
    .into_iter()
    .find_map(|(name, level)| value.eq_ignore_ascii_case(name).then_some(level))
}

/// Whether events at `level` are written: one atomic load once the variable has been read.
pub(crate) fn enabled(level: Level) -> bool {
    configured().is_some_and(|configured| level <= configured)
}

/// Writes one event line. Call through [`diag!`], which checks [`enabled`] first.
pub(crate) fn write(level: Level, message: Arguments<'_>) {
    write_line(format_args!("{} {message}", level.name()));
}

/// Format the whole line first so one write keeps it intact among other threads' output. Write
/// failures are ignored; diagnostics must never fail the operation they describe.
fn write_line(line: Arguments<'_>) {
    let _ = std::io::stderr().write_all(format_line(SystemTime::now(), line).as_bytes());
}

fn format_line(timestamp: SystemTime, line: Arguments<'_>) -> String {
    // Diagnostics must not panic even if the system clock exceeds i64 epoch milliseconds.
    let millis = match timestamp.duration_since(UNIX_EPOCH) {
        Ok(elapsed) => i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX),
        Err(before) => -i64::try_from(before.duration().as_nanos().div_ceil(1_000_000)).unwrap_or(i64::MAX),
    };
    format!("{} [bigquery-adbc] {line}\n", format_epoch_millis(millis, true))
}

/// Writes a diagnostic event: `diag!(Warn, "format {}", args)`.
macro_rules! diag {
    ($level:ident, $($message:tt)+) => {
        if $crate::diag::enabled($crate::diag::Level::$level) {
            $crate::diag::write($crate::diag::Level::$level, format_args!($($message)+));
        }
    };
}

pub(crate) use diag;

#[cfg(test)]
mod tests {
    use std::time::{Duration, UNIX_EPOCH};

    use super::{LOG_LEVEL, Level, format_line, parse};

    /// The variable is read once per process, so two tests that read a result each way, and one that
    /// replays an append, run in a process of their own per value. The dbt suite looks for the first
    /// two events. The last leaves out the service's message, which quotes a row.
    #[test]
    fn the_variable_selects_the_events_written() {
        const PAGES: &str = "DEBUG fetching further REST pages of BigQuery job project:US.paged-diag";
        const STORAGE: &str = "DEBUG reading BigQuery job project:US.storage-diag through Storage Read";
        const REPLAY: &str = "DEBUG replaying BigQuery ingest appends to \
                              projects/project/datasets/dataset/tables/events from stream offset 2, after ABORTED";
        const IGNORED: &str = "WARN ignoring ADBC_DRIVER_BIGQUERY_LOG_LEVEL=loud: expected debug, info, warn or error";
        for (value, expected) in [
            // Once per result, however many pages follow. The other test reads two results.
            (Some("debug"), &[PAGES, STORAGE, STORAGE, REPLAY][..]),
            (Some("info"), &[]),
            (Some("loud"), &[IGNORED]),
            (Some(""), &[]),
            (None, &[]),
        ] {
            let mut child = std::process::Command::new(std::env::current_exe().unwrap());
            child.env_remove(LOG_LEVEL).args([
                "--exact",
                "ingest::tests::a_transient_refusal_is_replayed_once",
                "query::reader::tests::a_result_is_read_over_further_rest_pages",
                "query::reader::tests::a_storage_read_reads_the_table_as_the_job_left_it",
            ]);
            if let Some(value) = value {
                child.env(LOG_LEVEL, value);
            }
            let output = child.output().unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(output.status.success() && stdout.contains("3 passed"), "{stdout}");
            let stderr = String::from_utf8(output.stderr).unwrap();
            let mut events: Vec<_> = stderr
                .lines()
                .filter_map(|line| Some(line.split_once(" [bigquery-adbc] ")?.1))
                .collect();
            events.sort_unstable();
            assert_eq!(events, expected, "{value:?}");
        }
    }

    #[test]
    fn event_lines_carry_the_utc_time_and_driver_name() {
        for (timestamp, expected) in [
            (UNIX_EPOCH, "1970-01-01T00:00:00.000Z"),
            (
                UNIX_EPOCH + Duration::from_millis(951_827_696_789),
                "2000-02-29T12:34:56.789Z",
            ),
            (
                UNIX_EPOCH + Duration::from_millis(1_767_225_599_999),
                "2025-12-31T23:59:59.999Z",
            ),
            (
                UNIX_EPOCH + Duration::from_millis(1_767_225_600_000),
                "2026-01-01T00:00:00.000Z",
            ),
            (
                // Windows SystemTime cannot represent a one-nanosecond offset.
                UNIX_EPOCH - Duration::from_micros(1),
                "1969-12-31T23:59:59.999Z",
            ),
        ] {
            assert_eq!(
                format_line(timestamp, format_args!("WARN retrying job {}", "job-1")),
                format!("{expected} [bigquery-adbc] WARN retrying job job-1\n"),
            );
        }
    }

    #[test]
    fn parses_the_go_driver_values() {
        for (value, level) in [
            ("debug", Level::Debug),
            ("INFO", Level::Info),
            ("warn", Level::Warn),
            ("Warning", Level::Warn),
            ("error", Level::Error),
        ] {
            assert_eq!(parse(value), Some(level), "{value}");
        }
        for value in ["", "off", "trace", "warn ", "2"] {
            assert_eq!(parse(value), None, "{value}");
        }
        // `enabled` admits a level and everything more severe.
        assert!(Level::Error < Level::Warn && Level::Warn < Level::Info && Level::Info < Level::Debug);
    }
}
