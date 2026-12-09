# Changelog

Release notes for bigquery-adbc. The project is experimental and releases may break compatibility.

## [Unreleased]

- Patched dbt tracks dbt main at `27e9c3d174`. With `BIGQUERY_ADBC_USE_DBT_DRIVER=1` it selects
  dbt's Foundry BigQuery driver unless `DBT_ADBC_BIGQUERY_USE_FOUNDRY=0` is set, as stock dbt now
  does.
- TLS uses aws-lc-rs in place of *ring*, which rustls deprecated, and prefers the post-quantum
  `X25519MLKEM768` key exchange, as the Go driver does. Rust programs that link the crate still keep
  a rustls provider they install first.
- User credentials from Application Default Credentials or a JSON document no longer request the
  scopes in `bigquery.impersonate.scopes`. dbt sends them on every connection, so a dbt profile
  without `scopes` failed with an ordinary `gcloud auth application-default login`. When a token
  service refuses configured scopes, the error lists them.

## [0.8.0] - 2026-11-30

- A `bigquery://` URI whose user information lacks its `@host`, such as
  `bigquery://user:password/project`, is refused without quoting the password. URI endpoint errors
  no longer quote a port, or an authority or bracketed host containing a colon.
- `bigquery.skip_hidden_datasets` and `bigquery.skip_query_result_tables`, as in the Go driver,
  leave hidden datasets or cached query results out of `GetObjects` and `GetStatistics`. Skipped
  query results cost no metadata request. A database value is each new connection's default.
- Releases publish the Rust crate to [crates.io](https://crates.io/crates/bigquery-adbc).
- Intel Macs are no longer supported. Releases have no x86-64 macOS wheels, native archives or dbt
  builds, and the dbt installer refuses Intel Macs.
- If a script or unverified query may have ended a manual transaction, further SQL requires an
  explicit commit, rollback or change to autocommit.
- Confirmed failed jobs expose `adbc.bigquery.job.error_reason` for dbt retries. An unverified
  result leaves the job verdict unset.
- Failed bulk ingests and manual-transaction `BEGIN`, `COMMIT` or `ROLLBACK` statements that name
  a BigQuery job end with its console link, after what the driver says about the target's rows or
  the transaction and its session.
- When a job submitted without a location is found by listing jobs but cannot be fetched, the
  error names the job with its location, as the console link already did.
- A rejected `bigquery.auth.external_account.impersonation_url` names the key it was set under,
  including its `adbc.bigquery.sql.*` alias, as every other option rejection does.
- Each Storage Read result gets its own connection, so a paused reader cannot block another.
  REST result downloads can exceed 60 seconds while data continues arriving.
- A bound Arrow C stream whose producer releases it or clears its `get_next` callback while the
  driver reads it fails that read instead of panicking and invalidating the statement. One
  released by a failing `get_schema` or `get_next` is not asked for its last error.
- Authorized-view grants recognize the same view by numeric or canonical project ID, and reading
  the option back uses fewer allocations. Numeric view IDs require `bigquery.tables.list` on the
  view's dataset.
- Empty bytes clear `adbc.bigquery.ingest.csv_schema`, as an empty value clears every other dbt
  option, instead of failing to decode as Arrow IPC.
- A dbt bigframes notebook job whose Vertex AI `jobState` is `null` keeps being polled, as one
  without a state is, instead of failing as an unrecognized state.
- A dbt bigframes notebook whose create operation is not nested under a notebook execution job
  fails with `INVALID_DATA` instead of polling the operation's parent, which could wait forever
  without a `pooling_timeout`.
- A dbt bigframes notebook whose create operation finishes failed after `pooling_timeout` reports
  that failure, as a Dataproc submission does, instead of asking Vertex AI to cancel the finished
  operation and appending the failed cancellation.
- Release builds optimize for size. On x86-64 Linux the library shrank 21.5% and the local
  wide-row REST decode benchmark took 70% longer. [Build and measurements](https://github.com/fornwall/bigquery-adbc/blob/main/docs/BINARY-SIZE.md#release-optimization-level).
- macOS wheels, native libraries and patched dbt builds require macOS 12 or later, up from 10.12
  on Intel and 11 on Apple silicon.
- Native and patched dbt archives no longer include `licenses/manifest.json`.
  `licenses/THIRD_PARTY_LICENSES.txt` still lists each dependency with its license and source.
- Patched dbt tracks dbt main at `2aaa2a3316` and preserves nested column descriptions and policy
  tags in `persist_docs`. An unknown BigQuery table type fails relation listing instead of
  panicking.
- Patched dbt reruns a statement, seed or copy whose job failed with a transient
  `adbc.bigquery.job.error_reason`, up to `job_retries` times.
- The Storage Read LZ4 decoder uses `lz4_flex` 0.14.2, which no longer computes an
  out-of-bounds pointer when a match ends exactly at the end of the output.
- The driver uses the published ADBC 0.25.0, Arrow 60.2.0, Google Cloud BigQuery 0.20.0, auth
  1.19.0 and GAX 1.15.0 crates. Rust dependents use `adbc_core` 0.25.0 and no longer need Arrow
  `[patch.crates-io]` entries.
- Building from source requires Rust 1.100.1. Development and validation use ADBC release 25 and
  Python driver manager 1.13.0.

## [0.7.0] - 2026-11-11

- Recover jobs after ambiguous submissions and distinguish requests BigQuery refused from jobs
  that may still be running. Cancellation stops retries of unsent statements.
- Report malformed Storage Read schemas as `INVALID_DATA`, conflicting scalar type annotations
  as `INVALID_ARGUMENT`, and incompatible all-null composite appends as `ALREADY_EXISTS`.
- dbt copy dry runs return `NOT_IMPLEMENTED`. Rejected seed uploads report a `not_created` verdict.
- The dbt installer verifies its download before creating directories and prints manual `PATH`
  instructions if the shell is unknown.

## [0.6.0] - 2026-11-11

- Added four-part BigLake Iceberg table names for query destinations, dbt copies and authorized views.
- Reduced startup work for manual transactions and sequential connections, Python imports, C API
  calls, decimal decoding and dictionary ingestion.
- Restricted URI-supplied credential files and external-account sources, bounded credential file
  reads, and required ASCII or Punycode endpoint hosts. Credentials can recover from a refused
  token exchange without reopening the database.
- Large escaped REST rows fit within the response buffer. Storage Read partitions use the table
  snapshot at job completion. Cancellation respects completed and unsubmitted jobs.
- Improved retry and outcome reporting for queries, seeds, copies and Storage Write. Mutating dbt
  operations honor dry-run mode. Parameter and ingest errors identify the field or input row.
- Fixed C handle behavior after fork, concurrent connection initialization and stream error
  lifetimes. Hardened archive permissions and dbt installer argument handling.

## [0.5.0] - 2026-11-09

- Added Windows x86-64 builds of patched dbt and a Linux/macOS installer. The executable is
  `dbt-bigquery-adbc` and supports `system update`. Set `BIGQUERY_ADBC_USE_DBT_DRIVER=1`
  to select dbt's own driver.
- Ingest errors report row positions across the entire input stream.

## [0.4.0] - 2026-11-07

- Added patched dbt builds. Release binaries download and verify the matching BigQuery driver
  on first use.

## [0.3.0] - 2026-11-07

- Includes the changes from the unpublished 0.2.0 tag.
- Added the `bigquery.job.verdict` error detail. Job recovery and transaction control distinguish
  confirmed failures from unknown outcomes.
- Added bounded waits and recovery for stalled credentials, Storage Read, Storage Write and
  Python-model jobs. Improved cancellation of unfinished jobs and session cleanup.
- Fixed inherited handles after fork, concurrent authorized-view updates, repeated stream error
  access and GoogleSQL comments terminated by a carriage return.

## [0.2.0] - 2026-11-06

- Added native release archives, a driver manifest and runnable C, Python and Rust examples.
- Improved partition validation, REST redirect handling, query metadata and cancellation.
- Fixed decimal, RANGE and repeated-field handling, ingest request sizing and retries, metadata
  discovery and bound stored-procedure results.

## [0.1.1] - 2026-11-05

- Fixed license file placement in the Python source distribution.

## [0.1.0] - 2026-11-04

- First public release. Python wheels cover Linux x86-64 and AArch64, macOS x86-64 and arm64,
  and Windows x86-64.

[Unreleased]: https://github.com/fornwall/bigquery-adbc/compare/v0.8.0...HEAD
[0.8.0]: https://github.com/fornwall/bigquery-adbc/compare/v0.7.0...v0.8.0
[0.7.0]: https://github.com/fornwall/bigquery-adbc/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/fornwall/bigquery-adbc/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/fornwall/bigquery-adbc/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/fornwall/bigquery-adbc/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/fornwall/bigquery-adbc/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/fornwall/bigquery-adbc/compare/v0.1.1...v0.2.0
[0.1.1]: https://github.com/fornwall/bigquery-adbc/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/fornwall/bigquery-adbc/tree/v0.1.0
