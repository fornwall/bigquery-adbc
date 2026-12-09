# Documentation

Start with the [README](../README.md) to install the driver and run a first query. The examples on
these pages use Python. The options, rules and errors are the same from every language.

| Page | Read it to |
| --- | --- |
| [Connecting and authenticating](AUTHENTICATION.md) | Choose a project and credentials, impersonate a service account, or use an emulator |
| [Queries and results](QUERIES.md) | Limit cost, do a dry run, write to a table, cancel, or read large results faster |
| [Query parameters](PARAMETERS.md) | Pass values to a query |
| [Bulk ingest](INGEST.md) | Load Arrow data into a table |
| [Types](TYPES.md) | See how BigQuery and Arrow types correspond |
| [Datasets, tables and statistics](METADATA.md) | List objects, describe a table, or get row counts |
| [Transactions](TRANSACTIONS.md) | Commit or roll back several statements together |
| [Errors and troubleshooting](ERRORS.md) | Understand an error, decide whether to retry, or turn on logging |
| [Option reference](OPTIONS.md) | Look up an option |
| [Using the C library](NATIVE.md) | Load the driver from C, C++ or another language |
| [Rust API](#rust-api) | Use the driver as a crate |
| [Limitations](LIMITATIONS.md) | Find out what does not work or has not been tested |

There are separate pages for [dbt](DBT.md) and [DuckDB](DUCKDB.md), for people who know the
[Go driver](GO-DRIVER-COMPARISON.md), and about [performance](PERFORMANCE.md). To work on the driver
itself, see [contributing](../CONTRIBUTING.md) and the [architecture](ARCHITECTURE.md).

## Terms

- **ADBC** (Arrow Database Connectivity) is a database API that exchanges data in the
  [Apache Arrow](https://arrow.apache.org/) format. A *database* object holds the configuration, a
  *connection* belongs to a database, and a *statement* runs queries on a connection. In Python's
  DB-API, each cursor has a statement.
- **ADC** (Application Default Credentials) are the credentials that Google's tools and libraries
  find by themselves on your machine or in Google Cloud.
- **Catalog** and **schema** are ADBC's words for a BigQuery project and dataset.
- **GoogleSQL** is BigQuery's SQL dialect. The driver does not support the older Legacy SQL.
- **Job** is BigQuery's record of a query or other operation. It has an ID, a location and a page in
  the Google Cloud console.
- **Storage Read** and **Storage Write** are BigQuery's APIs for moving large amounts of data. The
  driver uses the first for large results and the second for bulk ingest.

## Rust API

Releases from 0.8.0 publish the crate to [crates.io](https://crates.io/crates/bigquery-adbc). Its
API is unstable, and a minor release may break it. The
[crate documentation](https://docs.rs/bigquery-adbc) describes it with examples.

`BigQueryDatabase::open` and `BigQueryDatabase::builder` open a database, and the methods of
`BigQueryConnection` run SQL, bind named parameters, ingest batches and control transactions. They
use the same implementation as the `adbc_core` traits, so the other pages apply to them too. Use the
traits for statement options, listings and cancellation. The option keys and values are enums in the
`options` module, and the schema metadata keys constants in `metadata`. The crate re-exports
`adbc_core`, `arrow_array` and `arrow_schema` in the versions it uses.

Rust programs should disable the default features, which add the C ABI and, through Cargo's feature
unification, compile `log` and `tracing` events out of the whole program's release builds. The
ASCII-only `idna_adapter` pin applies to the whole program either way.

The API is synchronous. From async code use `spawn_blocking` or a multithreaded Tokio runtime.
A blocking call in a current-thread runtime panics. When called within Tokio, remote cancellation
runs in the background and its failures appear only in the [log](ERRORS.md#logging).
