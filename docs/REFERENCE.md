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

The driver does not target Rust programs that just want to query BigQuery: Google's own
[client library](https://docs.rs/google-cloud-bigquery) serves them better. The crate implements the
[adbc_core](https://docs.rs/adbc_core) traits, for programs written against those, and adds only enums
of the option names and values and constants for the metadata keys. The
[crate documentation](https://docs.rs/bigquery-adbc) has an example and describes use with Tokio. A
minor release may break the Rust interface.

Set `default-features = false` to leave out the C interface, which also turns off the `log` and
`tracing` crates in release builds of the whole program. With or without it, the driver pins
`idna_adapter` to a version that supports only ASCII host names.
