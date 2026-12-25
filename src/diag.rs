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
use std::time::UNIX_EPOCH;

use crate::types::temporal::format_epoch_millis;

/// The environment variable selecting the most verbose level written.
const LOG_LEVEL: &str = "ADBC_DRIVER_BIGQUERY_LOG_LEVEL";

/// The levels the driver has events at, by increasing verbosity.
#[derive(Clone, Copy, PartialEq, PartialOrd)]
pub(crate) enum Level {
    Warn,
    Debug,
}

/// The most verbose level written, or `None` for no events. The driver reads it at startup, so that
/// an unrecognized value is reported even if no event follows.
pub(crate) fn configured() -> Option<Level> {
    static CONFIGURED: OnceLock<Option<Level>> = OnceLock::new();
    *CONFIGURED.get_or_init(|| {
        let value = std::env::var_os(LOG_LEVEL)?;
        let value = value.to_string_lossy();
        match value.to_ascii_lowercase().as_str() {
            "debug" => Some(Level::Debug),
            "info" | "warn" | "warning" => Some(Level::Warn),
            "error" | "" => None,
            _ => {
                write(
                    Level::Warn,
                    format_args!("ignoring {LOG_LEVEL}={value}: expected debug, info, warn or error"),
                );
                None
            }
        }
    })
}

/// Writes one event line. Call through [`diag!`], which checks the level first.
///
/// The line is formatted first so that one write keeps it intact among other threads' output. Write
/// failures are ignored; diagnostics must never fail the operation they describe.
pub(crate) fn write(level: Level, message: Arguments<'_>) {
    let level = match level {
        Level::Warn => "WARN",
        Level::Debug => "DEBUG",
    };
    let millis = UNIX_EPOCH.elapsed().map_or(0, |elapsed| elapsed.as_millis());
    let timestamp = format_epoch_millis(i64::try_from(millis).unwrap_or(i64::MAX), true);
    let line = format!("{timestamp} [bigquery-adbc] {level} {message}\n");
    let _ = std::io::stderr().write_all(line.as_bytes());
}

/// Writes a diagnostic event: `diag!(Warn, "format {}", args)`.
macro_rules! diag {
    ($level:ident, $($message:tt)+) => {
        if $crate::diag::configured() >= Some($crate::diag::Level::$level) {
            $crate::diag::write($crate::diag::Level::$level, format_args!($($message)+));
        }
    };
}

pub(crate) use diag;

#[cfg(test)]
mod tests {
    use super::LOG_LEVEL;

    /// The variable is read once per process, so two tests that read a result each way, one that
    /// replays an append and one that lists datasets run in a process of their own per value. The dbt
    /// suite looks for the first two events. The third leaves out the service's message, which quotes
    /// a row.
    #[test]
    fn the_variable_selects_the_events_written() {
        const PAGES: &str = "DEBUG fetching further REST pages of BigQuery job project:US.paged-diag";
        const STORAGE: &str = "DEBUG reading BigQuery job project:US.storage-diag through Storage Read";
        const REPLAY: &str = "DEBUG replaying BigQuery ingest appends to \
                              projects/project/datasets/dataset/tables/events from stream offset 2, after ABORTED";
        // Once per listing, although two of its three pages name a location.
        const INCOMPLETE: &str = "WARN a listing of BigQuery project test-project lacks the datasets in \
                                  europe-west5, asia-south2, which could not be reached";
        const IGNORED: &str = "WARN ignoring ADBC_DRIVER_BIGQUERY_LOG_LEVEL=loud: expected debug, info, warn or error";
        for (value, expected) in [
            // Once per result, however many pages follow. The other test reads two results.
            (Some("debug"), &[PAGES, STORAGE, STORAGE, REPLAY, INCOMPLETE][..]),
            (Some("INFO"), &[INCOMPLETE]),
            (Some("error"), &[]),
            (Some("loud"), &[IGNORED]),
            (None, &[]),
        ] {
            let mut child = std::process::Command::new(std::env::current_exe().unwrap());
            child.env_remove(LOG_LEVEL).args([
                "--exact",
                "connection::tests::table_metadata::listings_follow_every_page_token",
                "ingest::tests::a_transient_refusal_is_replayed_once",
                "query::reader::tests::a_result_is_read_over_further_rest_pages",
                "query::reader::tests::a_storage_read_reads_the_table_as_the_job_left_it",
            ]);
            if let Some(value) = value {
                child.env(LOG_LEVEL, value);
            }
            let output = child.output().unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(output.status.success() && stdout.contains("4 passed"), "{stdout}");
            let stderr = String::from_utf8(output.stderr).unwrap();
            let mut events = Vec::new();
            for line in stderr.lines() {
                let Some((timestamp, event)) = line.split_once(" [bigquery-adbc] ") else {
                    continue;
                };
                assert_eq!(timestamp.len(), "2026-01-01T00:00:00.000Z".len(), "{line}");
                events.push(event);
            }
            events.sort_unstable();
            assert_eq!(events, expected, "{value:?}");
        }
    }
}
