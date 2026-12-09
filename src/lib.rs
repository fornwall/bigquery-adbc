//! A Google BigQuery client that returns query results as [Apache Arrow](https://arrow.apache.org)
//! and writes Arrow data to tables. It is an [Arrow Database Connectivity (ADBC)][ADBC] driver, so it
//! also implements the [`adbc_core`] traits.
//!
//! ```no_run
//! use adbc_driver_bigquery::BigQueryDatabase;
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let connection = BigQueryDatabase::open("bigquery:///my-project")?.connect()?;
//! for batch in connection.query("SELECT 1 AS n")? {
//!     println!("{:?}", batch?.columns());
//! }
//! # Ok(())
//! # }
//! ```
//!
//! [`BigQueryDatabase`] holds the configuration and the network connections, and
//! [`BigQueryConnection`] runs SQL:
//!
//! - [`query`](BigQueryConnection::query) returns rows, and
//!   [`execute`](BigQueryConnection::execute) the number of rows a statement changed.
//! - [`query_with`](BigQueryConnection::query_with) and
//!   [`execute_with`](BigQueryConnection::execute_with) bind parameters.
//! - [`ingest`](BigQueryConnection::ingest) writes Arrow batches to a table.
//!
//! The Arrow and ADBC types in this API come from the crates re-exported here as [`arrow_array`],
//! [`arrow_schema`] and [`adbc_core`].
//!
//! # Authentication
//!
//! By default the driver uses [Application Default Credentials][ADC]: what
//! `gcloud auth application-default login` stored, the file `GOOGLE_APPLICATION_CREDENTIALS` names,
//! or the service account of the machine. [`BigQueryDatabase::builder`] selects anything else.
//!
//! ```no_run
//! use adbc_driver_bigquery::BigQueryDatabase;
//! use adbc_driver_bigquery::options::BigQueryDatabaseOption;
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let database = BigQueryDatabase::builder()
//!     .project("my-project")
//!     .credentials_file("service-account.json")
//!     .option(
//!         BigQueryDatabaseOption::ImpersonationTargetPrincipal,
//!         "reader@my-project.iam.gserviceaccount.com",
//!     )
//!     .open()?;
//! # Ok(())
//! # }
//! ```
//!
//! [`AuthenticationType`](options::AuthenticationType) lists the alternatives, which include OAuth
//! user credentials, Workload Identity Federation and, for an emulator, none.
//!
//! # Parameters
//!
//! Parameters are the columns of a [`RecordBatch`](arrow_array::RecordBatch). Each fills the
//! placeholder with its name, and the statement runs once for each row.
//!
//! ```no_run
//! use adbc_driver_bigquery::arrow_array::record_batch;
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! # let connection = adbc_driver_bigquery::BigQueryDatabase::open("bigquery:///my-project")?.connect()?;
//! let parameters = record_batch!(("city", Utf8, ["Lund"]), ("age", Int64, [18]))?;
//! let sql = "SELECT name FROM my_dataset.people WHERE city = @city AND age >= @age";
//! for batch in connection.query_with(sql, parameters)? {
//!     println!("{:?}", batch?.columns());
//! }
//! # Ok(())
//! # }
//! ```
//!
//! A column's Arrow type decides its BigQuery type. [`metadata::TYPE`] chooses another, such as
//! `JSON` for a string.
//!
//! # Ingest
//!
//! [`ingest`](BigQueryConnection::ingest) takes any [`RecordBatchReader`], so it can copy a query
//! result, or write batches that are already in memory:
//!
//! ```no_run
//! use adbc_driver_bigquery::arrow_array::{RecordBatchIterator, record_batch};
//! use adbc_driver_bigquery::options::IngestMode;
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! # let connection = adbc_driver_bigquery::BigQueryDatabase::open("bigquery:///my-project")?.connect()?;
//! let batch = record_batch!(("name", Utf8, ["Ada", "Alan"]), ("age", Int64, [36, 41]))?;
//! let schema = batch.schema();
//! let batches = RecordBatchIterator::new([Ok(batch)], schema);
//! let rows = connection.ingest("my_dataset.people", batches, IngestMode::CreateAppend)?;
//! # Ok(())
//! # }
//! ```
//!
//! # Transactions
//!
//! Each statement commits on its own until autocommit is disabled. Then statements join a
//! transaction, which runs in a BigQuery session.
//!
//! ```no_run
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! # let mut connection = adbc_driver_bigquery::BigQueryDatabase::open("bigquery:///my-project")?.connect()?;
//! connection.set_autocommit(false)?;
//! connection.execute("UPDATE my_dataset.accounts SET balance = balance - 10 WHERE id = 1")?;
//! connection.execute("UPDATE my_dataset.accounts SET balance = balance + 10 WHERE id = 2")?;
//! connection.commit()?;
//! # Ok(())
//! # }
//! ```
//!
//! Dropping the connection rolls back what was not committed. BigQuery does not allow changes to the
//! schema of permanent tables in a transaction, and [`ingest`](BigQueryConnection::ingest) cannot be
//! part of one.
//!
//! # Job metadata
//!
//! The schema of a result carries the ID and statistics of its job, under the keys in [`metadata`].
//!
//! ```no_run
//! use adbc_driver_bigquery::metadata;
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! # let connection = adbc_driver_bigquery::BigQueryDatabase::open("bigquery:///my-project")?.connect()?;
//! let schema = connection.query("SELECT name FROM my_dataset.people")?.schema();
//! println!("job {:?}", schema.metadata().get(metadata::QUERY_ID));
//! println!("{:?} bytes billed", schema.metadata().get(metadata::TOTAL_BYTES_BILLED));
//! # Ok(())
//! # }
//! ```
//!
//! # Statement options and the ADBC traits
//!
//! The methods above cover common use of the ADBC interface. Its traits reach the rest: options for
//! one statement, such as those in [`BigQueryStatementOption`](options::BigQueryStatementOption),
//! listing datasets, tables and columns, reading a result in partitions, and cancelling from another
//! thread.
//!
//! ```no_run
//! use adbc_driver_bigquery::adbc_core::{Connection, Optionable, Statement};
//! use adbc_driver_bigquery::options::{BigQueryStatementOption, QueryPriority};
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! # let mut connection = adbc_driver_bigquery::BigQueryDatabase::open("bigquery:///my-project")?.connect()?;
//! let mut statement = connection.new_statement()?;
//! statement.set_option(BigQueryStatementOption::Priority.into(), QueryPriority::Batch.into())?;
//! statement.set_option(BigQueryStatementOption::MaximumBytesBilled.into(), 1_000_000_000.into())?;
//! statement.set_sql_query("SELECT name FROM my_dataset.people")?;
//! let reader = statement.execute()?;
//! # Ok(())
//! # }
//! ```
//!
//! # Blocking and async code
//!
//! Every call blocks until BigQuery answers, and so does reading a result. The driver does its
//! network I/O on threads of its own.
//!
//! In async code, make the calls and read the results inside Tokio's `spawn_blocking`. They also work
//! directly on a thread of a multi-threaded Tokio runtime, whose other tasks move to other threads
//! meanwhile. On a current-thread runtime they panic.
//!
//! # Errors
//!
//! Calls return [`adbc_core::error::Error`]. Its `status` gives the kind of failure, and its message
//! ends with a link to the job if one failed. Iterating a result returns an
//! [`ArrowError`](arrow_schema::ArrowError).
//!
//! # Features
//!
//! `ffi`, on by default, is for building the driver as a C library. It exports the ADBC entry points
//! `AdbcDriverBigqueryInit` and `AdbcDriverInit`, and turns off the `log` and `tracing` crates in
//! release builds, for the whole program. Rust programs should disable it:
//!
//! ```toml
//! [dependencies]
//! bigquery-adbc = { version = "0.8", default-features = false }
//! ```
//!
//! The [driver documentation] has more on type mappings, options and errors.
//!
//! [ADBC]: https://arrow.apache.org/adbc/
//! [ADC]: https://cloud.google.com/docs/authentication/application-default-credentials
//! [driver documentation]: https://github.com/fornwall/bigquery-adbc/blob/main/docs/REFERENCE.md
//! [`RecordBatchReader`]: arrow_array::RecordBatchReader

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
#[cfg(feature = "benchmark")]
pub mod benchmark;
#[cfg(feature = "fuzz-shim")]
pub mod fuzz_shim;
#[cfg(any(test, feature = "python-option-codegen"))]
#[doc(hidden)]
pub mod python_options;
#[cfg(test)]
mod test_support;

pub use connection::BigQueryConnection;
pub use driver::{BigQueryDatabase, BigQueryDatabaseBuilder, BigQueryDriver};
pub use statement::BigQueryStatement;

// The crates whose types appear in this API, so that callers use the versions it was built with.
pub use {adbc_core, arrow_array, arrow_schema};

/// Locks `mutex`, recovering the guard a panicking holder poisoned. Only for state that every
/// critical section leaves whole, so a panic cannot have exposed a half-made update.
fn lock<T: ?Sized>(mutex: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}
