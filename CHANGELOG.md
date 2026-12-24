# Changelog

Release notes for bigquery-adbc. The project is experimental and releases may break compatibility.

## [Unreleased]

### Platforms and requirements

- Building from source requires Rust 1.101.0.

## [0.10.0] - 2026-12-22

### Breaking changes

- Partition descriptors have a new format, and a descriptor from an earlier version is refused.
  Machines that divide the partitions of a query need the same driver version.

### Changed

- Reading results takes less CPU time. Over REST it takes a third to a half of what it did,
  depending on the columns. Decoding nested columns from Storage Read takes 16% to 33% fewer
  instructions, depending on how much of the data is compressed.
- Decoding table metadata takes 58% fewer instructions for a table of 1,000 columns, and 77% fewer
  for a list of 1,000 tables.
- Bulk ingest takes 27% to 76% fewer instructions to convert decimals, and 31% to 68% fewer to encode
  large batches.
- The first database that a process opens is ready in about 1 ms instead of about 24 ms. AWS-LC takes
  the seeds of its random numbers from the operating system, and no longer times the CPU for them.
- The library is 373 KB, or 6%, smaller on x86-64 Linux.
- Bulk ingest checks a decimal only against the precision and scale of its column. It used to refuse
  a value beyond the precision of its Arrow type even if the column could store it, such as the
  largest `BIGNUMERIC` values.
- Cancelling a connection ends its open metadata streams, such as an unread `GetObjects` result, with
  `ECANCELED`, as ADBC specifies. They used to accept the cancel and stay readable.
- Token requests no longer follow redirects, which could send a refresh token to a host that the
  driver had not checked.
- A credential document whose `universe_domain` is not `googleapis.com` is refused unless
  `bigquery.allow_untrusted_endpoint` is set, and not only with impersonation options.
- An answer without the `Metadata-Flavor: Google` header, which Google's metadata servers send, is not
  accepted as one from a metadata server.
- If the token service does not answer, Application Default Credentials from a file fail with a
  temporary `IO` error, which the driver retries, and not with a message that there are none.
- If a submission to Dataproc or Vertex AI fails and `adbc.bigquery.dataproc.pooling_timeout` leaves
  no time for another attempt, the service's failure is returned at once. The driver used to wait
  for the timeout and report that instead. A Dataproc submission whose answer cannot be read is sent
  once more, and not four times.
- A query whose submission was lost is looked for five times instead of three, and a submission or
  change that never left the machine is sent again.
- A result whose Storage Read schema does not decode is read over REST, with a warning, instead of
  failing.
- A query refused because `bigquery.auth.access_token` has expired leaves an open transaction open, as
  other refusals do. The driver used to call the state of the transaction unknown.
- A duration below a second reads back as a fraction, such as `0.5s` instead of `500ms`. This applies
  to `bigquery.impersonate.lifetime` and to the partition expiration in the metadata of a table's
  schema.
- Errors say more:
  - An unknown option gets a suggestion if it resembles a standard ADBC option too, and otherwise a
    link to the list of options.
  - When IAM refuses a token for the service account that a credential document impersonates, the
    error gives IAM's reason, as it does with `bigquery.impersonate.target_principal`.
  - A credential document without a required field is refused with the name of that field.
  - A query or Python model may have run even if the driver cannot read the answer to its submission,
    or finds no job in it. The error now always says so.
  - `bigquery.error.reason` is also set when a Google API gives its reason only as
    `google.rpc.ErrorInfo`.
  - Bulk ingest refuses a value in the same words for every type: `BigQuery ingest field "day" holds
    a value at row 4 outside BigQuery's calendar, years 1 to 9999`. The error for a result value that
    cannot be decoded also names the row before the column.
  - The error for table or dataset metadata that cannot be decoded names the field.
- C: the errno of a failed read from a result stream always follows its ADBC status. Two kinds of
  Arrow errors had `ENOSYS` and `ENOMEM`, and now have `ENOTSUP` and `EIO`.
- dbt: a seed column declared as `NUMERIC(0)` or `BIGNUMERIC(0)` is refused with `NOT_IMPLEMENTED`,
  as `STRING(0)` is, and not with `INVALID_ARGUMENT`.
- dbt: the installer prints errors to standard error.
- Patched dbt is built from dbt main at `29aea7609f`, and with the latest versions of its
  dependencies.
- Native archives for Linux and macOS unpack into directories that can be opened. Only root could open
  them, and the macOS archive did not unpack completely.
- The license notices no longer list optional dependencies that the driver does not use.

## [0.9.0] - 2026-12-10

### Breaking changes

- `GetObjects` and `GetTableTypes` spell a materialized view `MATERIALIZED VIEW`, as
  `INFORMATION_SCHEMA.TABLES`, the JDBC driver and the Go driver do, instead of `MATERIALIZED_VIEW`.
  A type filter accepts both spellings, and `BASE TABLE` for `TABLE`. dbt accepts both spellings.
  `GetTableSchema` keeps `MATERIALIZED_VIEW` in its `Type` metadata.

### Platforms and requirements

- Windows on ARM64 has wheels and a native archive. PyArrow publishes no wheels for it, so the
  `dbapi` and `pandas` extras do not install there; the low-level `bigquery_adbc.connect()` API
  works. dbt has no Windows ARM64 build.

### Changed

- The AArch64 Linux library is 64 KiB smaller, as AWS-LC's C code is built without unwind tables,
  as on x86-64.

## [0.8.0] - 2026-12-10

### Breaking changes

- Rust: option keys and values are in the new `options` module and Arrow metadata keys in the new
  `metadata` module, with shorter names such as `options::QueryPriority` and `metadata::QUERY_ID`.
  `options::ParameterMode` and `metadata::TYPE` are new. The constant for the job-level copy of the
  processed byte count is gone, though results still carry its key.
- Rust and Python: the `BulkIngestMethod` enum, which had a single value, is removed. The
  `bigquery.bulk_ingest.method` option still accepts `storage_write`.
- Rust: `from_name` and `as_str` on the option enums are no longer public. Convert a key or value to
  its `adbc_core` type with `.into()`.
- Python: `connect` raises `ValueError` if `uri` is given both as an argument and in `db_kwargs`,
  even if the two are equal. `driver` or `entrypoint` in `db_kwargs` raises `TypeError` instead of
  `ValueError`.
- C: an option value of the wrong type that is set before `AdbcDatabaseInit` or `AdbcConnectionInit`
  is refused by that call instead of by `SetOption`. To correct it, set the option again under the
  same name, not under an alias. Reading an option before that call returns a `NOT_FOUND` error that
  no longer names the option.
- C: a call with an invalid argument on a released handle can return `INVALID_ARGUMENT` instead of
  `INVALID_STATE`.

### Platforms and requirements

- Intel Macs are no longer supported by the wheels, native archives, dbt builds and dbt installer.
- macOS wheels, native libraries and patched dbt builds require macOS 12 or later, up from 10.12 on
  Intel and 11 on Apple silicon.
- Building from source requires Rust 1.100.1.
- Rust programs use `adbc_core` 0.25.0 and no longer need `[patch.crates-io]` entries for Arrow. The
  driver uses the published ADBC 0.25.0, Arrow 60.2.0, Google Cloud auth 1.19.0 and GAX 1.15.0
  crates, and its own client for the BigQuery Storage APIs in place of the `google-cloud-bigquery`
  crate. Development and validation use ADBC release 25 and Python driver manager 1.13.0.
- TLS uses aws-lc-rs in place of *ring*, which rustls deprecated, and prefers the post-quantum
  `X25519MLKEM768` key exchange. A rustls provider that a Rust program installs first is still used.

### Added

- Releases publish the Rust crate to [crates.io](https://crates.io/crates/bigquery-adbc).
- `bigquery.skip_hidden_datasets` and `bigquery.skip_query_result_tables` leave hidden datasets or
  cached query results out of `GetObjects` and `GetStatistics`, as in the Go driver. A skipped query
  result costs no metadata request. A value set on the database is the default for its connections.
- A confirmed failed job carries its final reason in the `adbc.bigquery.job.error_reason` error
  detail, which dbt uses to decide on a retry. A result the driver could not verify leaves the job
  verdict unset.
- Python: both `connect` functions accept `project`, `dataset`, `location` and `credentials_file`,
  so that an ordinary connection needs no URI or option names.
- Rust: the crate re-exports `adbc_core`, `arrow_array` and `arrow_schema`, so a program no longer
  has to depend on matching versions itself.

### Fixed

- If BigQuery refuses to commit a bulk ingest after an earlier attempt got no answer, the error says
  that the outcome is unknown. It used to say that no rows were written and that the ingest could be
  retried, but a retry could have written every row twice.
- DML that succeeded is no longer reported as failed when reading its results is denied.
- With credentials of another universe, such as a sovereign cloud, and no
  `bigquery.storage_endpoint`, bulk ingest and its dry run are refused before the table is created
  or replaced. A `replace` could lose the old rows first. Large results are read over REST instead
  of failing. The `GOOGLE_CLOUD_UNIVERSE_DOMAIN` environment variable no longer has an effect.
- Storage Read and bulk ingest follow `HTTPS_PROXY`, `NO_PROXY` and the system's proxy settings, as
  other requests do. They always connected directly, which fails on a network that requires a proxy.
  Endpoints with `http://` and private Google API hosts, such as `restricted.googleapis.com`, are
  still reached directly.
- If the Storage endpoint answers with an HTTP 403 or 404 page, as it can behind a firewall, large
  results are read over REST instead of failing.
- When Google refuses the configured OAuth scopes, the error lists them.
- `GetStatistics` could report an old row count or modification time as exact for seconds, or more
  than a minute, after a write. Every statistic is now marked as approximate, and the row count is
  always a floating-point value, as ADBC requires. DuckDB can use such counts to plan queries.
- Ingest refuses `BIGQUERY:precision=0`. It used to create a plain `NUMERIC` column and then reject
  every value but zero.
- With a target principal, `bigquery.impersonate.scopes` no longer restricts the `external_account`
  token that impersonates it.
- An empty `GOOGLE_APPLICATION_CREDENTIALS` or `GOOGLE_CLOUD_QUOTA_PROJECT` counts as unset, and a
  malformed quota project in the latter is ignored. If an Application Default Credentials file
  cannot be used, the error says why, such as where its JSON is invalid.
- C: bound string and binary columns whose offsets or buffer lengths are misaligned are accepted, as
  the Arrow C data interface allows.
- Rust: a program that uses the crate with `default-features = false` keeps its own `log` and
  `tracing` output in release builds. Only the `ffi` feature turns them off.
- A `bigquery://` URI whose user information lacks its `@host`, such as
  `bigquery://user:password/project`, is refused without quoting the password. URI endpoint errors
  no longer quote a port, or an authority or bracketed host that contains a colon.
- A rejected `bigquery.auth.external_account.impersonation_url` is reported under the key it was set
  with, including its `adbc.bigquery.sql.*` alias.
- If the producer of a bound Arrow C stream releases it, or clears its `get_next` callback, while
  the driver reads it, the read fails instead of invalidating the statement. A stream released by a
  failing callback is not asked for its last error.
- The Storage Read LZ4 decoder uses `lz4_flex` 0.14.2, which no longer computes an out-of-bounds
  pointer when a match ends exactly at the end of the output.

### Changed

- Most results that do not fit in their first page arrive sooner. That page has at most 10,000 rows,
  or 1,000 if a job already exists, instead of 100,000. BigQuery writes it as JSON, which is slow,
  and Storage Read then reads the same rows again. Reading 100,001 rows of text from a finished job
  took 2.8 s instead of 34 s. Results that just miss the smaller page, or have narrow rows, can take
  up to about 1.5 s longer. With Storage Read turned off, results larger than the first page took up
  to 0.7 s longer. See the
  [measurements](https://github.com/fornwall/bigquery-adbc/blob/main/docs/PERFORMANCE.md#first-page).
- Release builds optimize for size. The x86-64 Linux library is 32% smaller than in 0.7.0, 5.8 MB
  instead of 8.6 MB. Decoding a batch takes about 40% more CPU time for REST pages and 25% more for
  nested Storage Read data than at the default optimization level, or 1.6 ms for 16 REST columns.
  A TLS handshake takes up to 0.1 ms longer and signing a service account token 0.17 ms. See the
  [measurements](https://github.com/fornwall/bigquery-adbc/blob/main/docs/BINARY-SIZE.md).
- Each Storage Read result has its own connection, so a paused reader cannot block another. A REST
  result download can take longer than 60 seconds while data keeps arriving.
- If a statement may have ended a manual transaction, as a script or a query with an unknown outcome
  can, or may still be running, further SQL is refused until you commit, roll back or change
  autocommit. Other failed statements leave the transaction usable.
- The error of a failed bulk ingest, `BEGIN`, `COMMIT` or `ROLLBACK` that names a BigQuery job ends
  with the job's console link.
- If a job submitted without a location is found by listing jobs but cannot be fetched, the error
  names its location.
- Storage Read and bulk ingest survive an outage of about a minute instead of a few seconds. A read
  that receives no more data fails after at most about 8 minutes instead of 62.
- If you cancel a bulk ingest while it finishes its upload, the call takes at most about 10 seconds
  to return, instead of a minute. A commit that was already sent is still awaited, but not repeated,
  unless a `replace` has already emptied the table.
- If you cancel while a job is being submitted, the submission finishes in the background and the
  driver then cancels the job, whatever kind of job it is. If the program exits right after the
  cancellation, the job can keep running.
- If a job may have been created but cannot be found, the error reports how BigQuery answered the
  submission instead of why the search failed.
- A statement whose session ends right after `BEGIN` fails and says that it did not run, instead of
  being run again in a new session.
- The error of a cancelled metadata request no longer includes the failure it was retrying.
- The error of a failed job starts with "BigQuery query execution failed" or "BigQuery dry run
  failed", whichever ADBC call ran it.
- If the metadata of an Arrow list and its item disagree on the decimal type or maximum length, the
  item's wins instead of failing. An unknown decimal type returns `NOT_IMPLEMENTED`.
- The delays before a statement is run again after a temporary job failure are random, up to 1, 4
  and 8 seconds, so that statements that failed together are not repeated together.
- Credentials that a connection URI leaves out, or that its `OAuthType` does not use, are reported
  when a connection opens instead of when the URI is set, so an option can supply a missing secret.
  The error names the URI parameter and the option. An empty parameter counts as unset, even if it
  is repeated or has no `=`.
- Application Default Credentials files can be at most 1 MiB, like other credential files. The path
  of a credential file is no longer limited to 4,096 bytes.
- Endpoint options read back normalized, with a lowercase host and no default port. Token URLs that
  are malformed, have an impossible host such as `a,b`, or contain user information, even empty as
  in `https://@host`, are refused when they are set.
- Errors from Storage Read and bulk ingest include BigQuery's `StorageError` as a
  [detail](https://github.com/fornwall/bigquery-adbc/blob/main/docs/ERRORS.md#details), and their
  status takes it into account. Errors about rejected rows no longer repeat `FIELDS_ERROR`, the only
  code there is.
- Bulk ingest requests carry the driver's user agent and `bigquery.user_agent`, as others do.
- `GetInfo` reports `v2`, the version of the BigQuery API, as the vendor version instead of the
  version of a Google library.
- C: the error for malformed bound data says "bind schema is invalid", "bind values are invalid" or
  "bound stream returned an invalid batch".
- C: a panic while reading a result stream returns `EIO` instead of `EINVAL`.
- Native and patched dbt archives no longer include `licenses/manifest.json`.
  `licenses/THIRD_PARTY_LICENSES.txt` still lists each dependency with its license and source.

### dbt

- Patched dbt is built from dbt main at `27e9c3d174`. It preserves nested column descriptions and
  policy tags in `persist_docs`, and an unknown BigQuery table type fails relation listing instead
  of panicking. With `BIGQUERY_ADBC_USE_DBT_DRIVER=1` it selects dbt's Foundry BigQuery driver, as
  stock dbt does, unless `DBT_ADBC_BIGQUERY_USE_FOUNDRY=0` is also set.
- Patched dbt reruns a statement, seed or copy whose job failed with a transient
  `adbc.bigquery.job.error_reason`, up to `job_retries` times.
- A dbt profile without `scopes` works with an ordinary `gcloud auth application-default login`.
  User credentials from Application Default Credentials or a JSON document no longer request the
  scopes in `bigquery.impersonate.scopes`, which dbt sends on every connection.
- Uploading a dbt seed needs about 35 KB/s instead of 60 KB/s. On Linux, the upload also no longer
  fails after 30 seconds if a proxy takes the data slowly or pauses.
- A BigQuery DataFrames notebook without a service account set for it runs as the one that the
  Application Default Credentials file names, which is a key's own account or the one that the file
  impersonates. Other JSON credentials already worked this way.
- Authorized-view grants recognize the same view by numeric or canonical project ID. A numeric view
  ID requires `bigquery.tables.list` on the view's dataset. Reading the option back uses fewer
  allocations.
- Empty bytes clear `adbc.bigquery.ingest.csv_schema` instead of failing.
- A bigframes notebook job whose Vertex AI `jobState` is `null` keeps being polled instead of
  failing as an unrecognized state.
- A bigframes notebook whose create operation does not belong to a notebook execution job fails with
  `INVALID_DATA` instead of possibly waiting forever.
- A bigframes notebook whose create operation finishes failed after `pooling_timeout` reports that
  failure instead of trying to cancel it.
- The dbt installer no longer takes `--package`, which accepted only `dbt`, and cannot install
  release 0.4.0, whose program had another name.

## [0.7.0] - 2026-11-11

- Recover jobs after ambiguous submissions and distinguish requests BigQuery refused from jobs that
  may still be running. Cancellation stops retries of unsent statements.
- Report malformed Storage Read schemas as `INVALID_DATA`, conflicting scalar type annotations as
  `INVALID_ARGUMENT`, and incompatible all-null composite appends as `ALREADY_EXISTS`.
- dbt copy dry runs return `NOT_IMPLEMENTED`. Rejected seed uploads report a `not_created` verdict.
- The dbt installer verifies its download before creating directories and prints manual `PATH`
  instructions if the shell is unknown.

## [0.6.0] - 2026-11-11

- Added four-part BigLake Iceberg table names for query destinations, dbt copies and authorized
  views.
- Reduced startup work for manual transactions and sequential connections, Python imports, C API
  calls, decimal decoding and dictionary ingestion.
- Restricted URI-supplied credential files and external-account sources, bounded credential file
  reads, and required ASCII or Punycode endpoint hosts. Credentials can recover from a refused token
  exchange without reopening the database.
- Large escaped REST rows fit within the response buffer. Storage Read partitions use the table
  snapshot at job completion. Cancellation respects completed and unsubmitted jobs.
- Improved retry and outcome reporting for queries, seeds, copies and Storage Write. Mutating dbt
  operations honor dry-run mode. Parameter and ingest errors identify the field or input row.
- Fixed C handle behavior after fork, concurrent connection initialization and stream error
  lifetimes. Hardened archive permissions and dbt installer argument handling.

## [0.5.0] - 2026-11-09

- Added Windows x86-64 builds of patched dbt and a Linux/macOS installer. The executable is
  `dbt-bigquery-adbc` and supports `system update`. Set `BIGQUERY_ADBC_USE_DBT_DRIVER=1` to select
  dbt's own driver.
- Ingest errors report row positions across the entire input stream.

## [0.4.0] - 2026-11-07

- Added patched dbt builds. Release binaries download and verify the matching BigQuery driver on
  first use.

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

- First public release. Python wheels cover Linux x86-64 and AArch64, macOS x86-64 and arm64, and
  Windows x86-64.

[Unreleased]: https://github.com/fornwall/bigquery-adbc/compare/v0.10.0...HEAD
[0.10.0]: https://github.com/fornwall/bigquery-adbc/compare/v0.9.0...v0.10.0
[0.9.0]: https://github.com/fornwall/bigquery-adbc/compare/v0.8.0...v0.9.0
[0.8.0]: https://github.com/fornwall/bigquery-adbc/compare/v0.7.0...v0.8.0
[0.7.0]: https://github.com/fornwall/bigquery-adbc/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/fornwall/bigquery-adbc/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/fornwall/bigquery-adbc/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/fornwall/bigquery-adbc/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/fornwall/bigquery-adbc/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/fornwall/bigquery-adbc/compare/v0.1.1...v0.2.0
[0.1.1]: https://github.com/fornwall/bigquery-adbc/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/fornwall/bigquery-adbc/tree/v0.1.0
