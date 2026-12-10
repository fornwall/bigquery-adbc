//! An [Arrow Database Connectivity (ADBC)](https://arrow.apache.org/adbc/) driver for Google BigQuery.
//!
//! Programs normally load the driver as a shared library, through an ADBC driver manager, from
//! Python, dbt, DuckDB, C and other languages. The [guides] cover that use.
//!
//! The Rust interface is the traits of [`adbc_core`] and nothing more. It suits programs that are
//! written against those traits. To query BigQuery from Rust, Google's own client library,
//! [google-cloud-bigquery](https://docs.rs/google-cloud-bigquery), is a better choice.
//!
//! ```no_run
//! use adbc_driver_bigquery::BigQueryDriver;
//! use adbc_driver_bigquery::adbc_core::{Connection, Database, Driver, Optionable, Statement};
//! use adbc_driver_bigquery::options::{BigQueryDatabaseOption, BigQueryStatementOption, QueryPriority};
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let mut driver = BigQueryDriver::try_new()?;
//! let database = driver.new_database_with_opts([
//!     (BigQueryDatabaseOption::ProjectId.into(), "my-project".into()),
//!     (BigQueryDatabaseOption::DatasetId.into(), "my_dataset".into()),
//! ])?;
//! let mut connection = database.new_connection()?;
//! let mut statement = connection.new_statement()?;
//! statement.set_option(BigQueryStatementOption::Priority.into(), QueryPriority::Batch.into())?;
//! statement.set_sql_query("SELECT name FROM people")?;
//! for batch in statement.execute()? {
//!     println!("{:?}", batch?.columns());
//! }
//! # Ok(())
//! # }
//! ```
//!
//! The standard ADBC options are in [`adbc_core::options`], and BigQuery's own in [`options`].
//! Without credential options the driver uses Application Default Credentials. [`metadata`] has the
//! keys of the Arrow metadata that describes columns and jobs.
//!
//! # Blocking
//!
//! Every call blocks, and so does reading a result. In async code, use Tokio's `spawn_blocking`. Calls
//! also work on a thread of a multi-threaded Tokio runtime, but on a current-thread runtime they
//! panic. Inside any Tokio runtime, dropping a connection with an open transaction rolls it back in
//! the background.
//!
//! After `fork`, a blocking call on an object inherited from the parent process panics. Open a new
//! database in the child.
//!
//! # Features
//!
//! `ffi`, on by default, adds the C entry points `AdbcDriverBigqueryInit` and `AdbcDriverInit`, and
//! turns off the `log` and `tracing` crates in release builds, for the whole program. Programs that use
//! the traits should set `default-features = false`.
//!
//! [guides]: https://github.com/fornwall/bigquery-adbc/blob/main/docs/REFERENCE.md

// Proving the Storage Read pipeline's outermost spawned future `Send` overflows the default
// 128-step limit, which is a `future_incompatible` warning slated to become an error
// (<https://github.com/rust-lang/rust/issues/159228>).
#![recursion_limit = "256"]
#![deny(unsafe_code)]
#![cfg_attr(not(feature = "ffi"), forbid(unsafe_code))]

// ADBC objects.
mod connection;
mod driver;
mod statement;
mod transaction;

// C ABI export.
#[cfg(feature = "ffi")]
#[allow(unsafe_code, reason = "the C ABI export layer is the one place unsafe is permitted")]
mod ffi;

// Options, configuration and errors.
mod config;
mod diag;
mod duration;
mod error;
pub mod options;

// Service transport and wire codecs.
mod arrow_ipc_bigquery;
mod cancellation;
mod clients;
mod rest;
mod runtime;

// Query execution and results.
mod parameters;
mod pipeline;
mod query;
mod rows;
#[allow(dead_code, unused_imports, reason = "Storage Read and Write do not use it yet")]
mod storage_api;
mod storage_read;

// Bulk ingest.
mod ingest;

// BigQuery types and metadata.
mod identifiers;
pub mod metadata;
mod types;

// dbt operations.
mod dbt;

// Developer-only.
#[cfg(feature = "internals")]
pub mod internals;
#[cfg(any(test, feature = "python-option-codegen"))]
#[doc(hidden)]
pub mod python_options;
#[cfg(test)]
mod test_support;

pub use connection::BigQueryConnection;
pub use driver::{BigQueryDatabase, BigQueryDriver};
pub use statement::BigQueryStatement;

// The crates whose types appear in this API, so that callers use the versions it was built with.
pub use {adbc_core, arrow_array, arrow_schema};

/// Locks `mutex`, recovering the guard a panicking holder poisoned. Only for state that every
/// critical section leaves whole, so a panic cannot have exposed a half-made update.
fn lock<T: ?Sized>(mutex: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}
