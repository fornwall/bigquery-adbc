# Changelog

Release notes for bigquery-adbc. The project is experimental and releases may break compatibility.

## [Unreleased]

## [0.12.0] - 2026-12-29

### Added

- `adbc.bigquery.copy_table.source` accepts several tables separated by commas, which one job copies
  together. dbt sends them for a `copy` model with several sources.
- `bigquery.query.job_creation_timeout` is accepted and has no effect, because the driver has its own
  time limit and retries for submitting a job. Newer versions of dbt set it in projects with the flag
  `bigquery_enforce_job_config`.
- `bigquery.auth_type` accepts `access_token`, the Go driver's name for `temporary_access_token`.

### Changed

- Patched dbt is built from dbt main at `b0c589603a`, and with the latest versions of its
  dependencies. `copy` models work, which failed in dbt itself before, and a BigQuery profile no
  longer needs a dataset.
- A proxy that asks for a user name and password, or refuses them, gives `UNAUTHENTICATED` at once,
  and the error says where to set them. It used to be `IO` after several attempts.

### Fixed

- Connecting fails if reading the credential file takes longer than 30 seconds, for example because
  it is a pipe that nobody writes to. The driver used to wait for ever.
- If the answer to emptying or replacing the table of a `replace` ingest is lost, and BigQuery
  refuses the repeated statement, the error says that the previous rows may be gone.

## [0.11.0] - 2026-12-25

### Breaking changes

- The URL that exchanges the token of an external account must be on a host of Google's Security Token
  Service, such as `sts.googleapis.com`, and an impersonation URL on one of IAM Credentials. Any other
  host needs `bigquery.allow_untrusted_endpoint`. The driver used to accept all of `googleapis.com`, so
  a credential document in a connection URI could make it upload a local file to a Cloud Storage
  bucket. Application Default Credentials may still name any host.
- The option `adbc.bigquery.notebook_execute_job.service_account` is gone. No version of dbt sets
  it. A notebook still runs as the service account that the credentials name.
- `adbc.bigquery.create_batch.batch_yml` takes only the
  [form of YAML that dbt writes](https://github.com/fornwall/bigquery-adbc/blob/main/docs/DBT.md#python-models).
  It used to take any YAML, for which the library contained a general parser.
- `adbc.bigquery.dataproc.pooling_timeout` refuses an empty string with `INVALID_ARGUMENT`. It used
  to count as zero. dbt sends a number.

### Platforms and requirements

- Building from source requires Rust 1.101.0.

### Changed

- Closing a connection, or turning autocommit on, no longer waits for BigQuery to end the session of
  its transactions. It still waits for the commit, or for the rollback of a transaction that ran more
  than `SELECT` statements.
- Bulk ingest of dictionary columns, such as the categories of pandas, takes 2% to 28% fewer CPU
  instructions.
- Decoding results that are read over REST takes 50% to 70% less CPU time, depending on the columns.
  1,000 rows with 16 columns of integers and strings take 0.3 ms instead of 1 ms.
- Large results that are read one after another use the same Storage Read connection. This saves two
  round trips and about 15 million CPU instructions for each result. If the connection does not
  answer within 5 s, the driver opens another one.
- The released library is 770 KB, or 14%, smaller on x86-64 Linux. Most of that is because the driver
  gets access tokens itself, without Google's library for Rust.
- The access token of an open database that nobody uses is no longer renewed.
- The first query of each further database in a process takes about 45 ms less with the credentials of
  a user. Its token request uses a connection that is still open.

### Fixed

- If someone else cancels the job of a query, the error has the `failed` verdict of other failed jobs,
  and an open transaction stays open. The driver used to call the state of the transaction unknown.
- When BigQuery refuses a query because a table already exists, an open transaction stays open. A
  dbt table copy and a query with a destination table return `ALREADY_EXISTS` with the verdict
  `not_created`. The driver used to call all of these outcomes unknown.
- A query whose submission is interrupted for more than ten minutes, for example because the machine
  slept, returns an error. The driver used to send it again, which could run it twice.
- If a finished query comes with errors or warnings and the driver cannot check whether the query
  failed, the message says so. It used to say that the query failed.
- Reading a partition fails after a few retries if BigQuery cannot be reached. The driver used to try
  for ten minutes.
- If the driver cannot find out how a query, dbt seed or table copy that BigQuery accepted ended, the
  error says to check the job before running it again.
- If BigQuery accepted the statement with which a `replace` ingest empties or replaces its table, but
  the driver cannot find out how it ended, the error says that the old rows may be gone. It no longer
  says so if BigQuery reports that the statement failed.
- A cancelled query is not sent again. After a broken connection the driver used to send it once more
  to find its job, which started the query if BigQuery had never received it.
- After you cancel a statement, a commit, a rollback or a close waits until BigQuery has stopped it.
  BigQuery refused them while the statement still ran, and the transaction then kept its tables locked
  until its session expired. A statement that reached BigQuery after a rollback was even committed.
- A new query on a statement, or a Python cursor, no longer runs once for each row that a dry run,
  `ExecuteSchema` or an ingest refused inside a transaction left bound. An `INSERT` could write its
  rows many times.
- When BigQuery refuses the call that commits a bulk ingest, the error says that no rows were written.
  It used to say that this was unknown.
- A Storage Read or Storage Write call that BigQuery ends with `CANCELLED` is repeated, as Google's
  clients do. The query or ingest used to fail as if you had cancelled it.
- Processes restored from one snapshot, as with AWS Lambda SnapStart, give their queries different
  IDs. The IDs could be the same, and BigQuery then ran only the first of two equal statements.
- A dbt seed no longer fails after one temporary error from BigQuery or one broken connection during
  its upload. The driver sends the file again with the same job ID, unless the file has changed.
- If BigQuery cannot reach a location, `GetObjects` and `GetStatistics` lack the datasets there. The
  log now names the location. The driver used to say nothing.
- Opening a database returns an error if the system does not let the driver start all of its threads,
  for example at the limit of a container. It used to hang.
- If the system refuses a thread later, for example while the driver reads a large result, the error
  says so. It used to call this a defect of the driver.
- On Linux, a C or C++ program no longer dies of `SIGPIPE` when a server closes a connection to which
  the driver is still writing, for example because it refuses a long query early.
- A bulk ingest whose rows BigQuery has stopped taking no longer blocks the other ingests on its
  database, which shared its connection. It used to block them even after it was cancelled.
- If BigQuery refuses a Storage Read or Storage Write call for a minute, the error gives its reason.
  It sometimes said that BigQuery did not answer.
- A connection works again right after the machine wakes from sleep. The driver used to go on with an
  access token that had expired meanwhile, for up to an hour.
- After a temporary failure of Google's token service, the driver repeats the request for a token, as
  it does its other requests. It used to keep the failure for ten seconds, so that its repetitions
  failed too.
- The driver heeds the `quota_project_id` of a service account key and of an external account, and the
  `token_lifetime_seconds` of an external account. It used to ignore them.
- An empty `quota_project_id` or `universe_domain` in a credential document counts as missing.
- Service account keys work on a machine whose clock is off by up to five minutes. If the clock was
  further ahead, they work as soon as it is set right. It used to take up to an hour.
- A refresh token is sent as a form, as OAuth specifies. It was sent as JSON, which token services
  other than Google's can refuse.
- If Google's IAM API is unavailable, impersonation fails with `IO`, since it can work later. It used
  to fail with `UNAUTHENTICATED`.
- An executable that supplies the token of an external account gets the environment variables that
  Google specifies, and may leave a process behind. If it fails or takes too long, the driver does not
  run it again for the same query, which fails with `UNAUTHENTICATED` and not `IO`.
- A file with the token of an external account may end with a newline.
- Without credentials, and on a network where the metadata server of Google Cloud does not answer, the
  error comes after 10 seconds instead of 30.
- On Google Cloud, a query waits a few seconds if the metadata server refuses or drops connections, as
  it can on a new GKE pod. It used to fail as if there were no credentials.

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
  `INFORMATION_SCHEMA.TABLES` does, instead of `MATERIALIZED_VIEW`. A type filter accepts both.
  `GetTableSchema` keeps `MATERIALIZED_VIEW` in its `Type` metadata.

### Platforms and requirements

- Windows on ARM64 has wheels and a native archive, but no dbt build. PyArrow publishes no wheels for
  it, so the `dbapi` and `pandas` extras do not install there. The low-level
  `bigquery_adbc.connect()` works.

### Changed

- The AArch64 Linux library is 64 KiB smaller.

## [0.8.0] - 2026-12-10

### Breaking changes

- Rust: option keys and values are in the new `options` module and Arrow metadata keys in the new
  `metadata` module, with shorter names such as `options::QueryPriority` and `metadata::QUERY_ID`.
  The constant for the job-level copy of the processed byte count is gone.
- Rust and Python: the `BulkIngestMethod` enum, which had a single value, is removed.
- Rust: `from_name` and `as_str` on the option enums are no longer public. Convert a key or value to
  its `adbc_core` type with `.into()`.
- Python: `connect` raises `ValueError` if `uri` is given both as an argument and in `db_kwargs`,
  even if the two are equal. `driver` or `entrypoint` in `db_kwargs` raises `TypeError` instead of
  `ValueError`.
- C: an option value of the wrong type that is set before `AdbcDatabaseInit` or `AdbcConnectionInit`
  is refused by that call instead of by `SetOption`. To correct it, set the option again under the
  same name, not under an alias.
- C: a call with an invalid argument on a released handle can return `INVALID_ARGUMENT` instead of
  `INVALID_STATE`.
- The dbt installer no longer takes `--package`, which accepted only `dbt`, and cannot install
  release 0.4.0, whose program had another name.

### Platforms and requirements

- Intel Macs are no longer supported, and macOS 12 or later is required.
- Building from source requires Rust 1.100.1.
- Rust programs use `adbc_core` 0.25.0 and Arrow 60.2.0, and no longer need `[patch.crates-io]`
  entries for Arrow.
- TLS uses aws-lc-rs in place of *ring* and prefers the post-quantum `X25519MLKEM768` key exchange. A
  rustls provider that a Rust program installs first is still used.

### Added

- Releases publish the Rust crate to [crates.io](https://crates.io/crates/bigquery-adbc). It
  re-exports `adbc_core`, `arrow_array` and `arrow_schema`.
- `bigquery.skip_hidden_datasets` and `bigquery.skip_query_result_tables` leave hidden datasets or
  cached query results out of `GetObjects` and `GetStatistics`.
- The error detail `adbc.bigquery.job.error_reason` gives the final reason of a job that certainly
  failed.
- Python: both `connect` functions accept `project`, `dataset`, `location` and `credentials_file`.

### Fixed

- If BigQuery refuses to commit a bulk ingest after an earlier attempt got no answer, the error says
  that the outcome is unknown. It used to say that the ingest could be retried, which could have
  written every row twice.
- DML that succeeded is no longer reported as failed when reading its results is denied.
- With credentials of another universe, such as a sovereign cloud, and no
  `bigquery.storage_endpoint`, bulk ingest is refused before it creates or replaces the table, and
  large results are read over REST. The `GOOGLE_CLOUD_UNIVERSE_DOMAIN` environment variable no longer
  has an effect.
- Storage Read and bulk ingest follow `HTTPS_PROXY`, `NO_PROXY` and the system's proxy settings.
- If the Storage endpoint answers with an HTTP 403 or 404 page, as it can behind a firewall, large
  results are read over REST instead of failing.
- `GetStatistics` marks every statistic as approximate, and the row count is always a floating-point
  value. It could report an old count as exact for more than a minute after a write.
- Ingest refuses `BIGQUERY:precision=0`. It used to create a plain `NUMERIC` column and then reject
  every value but zero.
- With a target principal, `bigquery.impersonate.scopes` no longer restricts the `external_account`
  token that impersonates it.
- An empty `GOOGLE_APPLICATION_CREDENTIALS` or `GOOGLE_CLOUD_QUOTA_PROJECT` counts as unset, and a
  malformed quota project in the latter is ignored.
- Errors for a malformed `bigquery://` URI no longer quote a password.
- C: string and binary columns with misaligned offsets can be bound, as the Arrow C data interface
  allows. If the producer of a bound stream releases it during a read, the read fails and the
  statement stays valid.
- Rust: a program that uses the crate with `default-features = false` keeps its own `log` and
  `tracing` output in release builds.

### Changed

- Most results that do not fit in their first page arrive sooner. That page has at most 10,000 rows,
  or 1,000 if a job already exists, instead of 100,000. Reading 100,001 rows of text from a finished
  job took 2.8 s instead of 34 s, but results that just miss the smaller page can take up to about
  1.5 s longer. See the
  [measurements](https://github.com/fornwall/bigquery-adbc/blob/main/docs/PERFORMANCE.md#first-page).
- Release builds optimize for size. The x86-64 Linux library is 5.8 MB instead of 8.6 MB, and
  decoding a batch takes 25% to 40% more CPU time. See the
  [measurements](https://github.com/fornwall/bigquery-adbc/blob/main/docs/BINARY-SIZE.md).
- Each Storage Read result has its own connection, so a paused reader cannot block another. A REST
  result download can take longer than 60 seconds while data keeps arriving.
- If a statement may have ended a manual transaction, or may still be running, further SQL is refused
  until you commit, roll back or change autocommit. Other failed statements leave the transaction
  usable.
- Storage Read and bulk ingest survive an outage of about a minute instead of a few seconds. A read
  that receives no more data fails after at most about 8 minutes instead of 62.
- If you cancel while a job is being submitted, the driver cancels the job once the submission ends.
  If the program exits right after the cancellation, the job can keep running.
- Cancelling a bulk ingest while it finishes its upload takes at most about 10 seconds instead of a
  minute.
- If the metadata of an Arrow list and its item disagree on the decimal type or maximum length, the
  item's wins instead of failing. An unknown decimal type returns `NOT_IMPLEMENTED`.
- Credentials that a connection URI leaves out, or that its `OAuthType` does not use, are reported
  when a connection opens instead of when the URI is set, so an option can supply a missing secret.
- Application Default Credentials files can be at most 1 MiB, like other credential files.
- Endpoint options read back with a lowercase host and no default port, and malformed token URLs are
  refused when they are set.
- Errors from Storage Read and bulk ingest include BigQuery's `StorageError` as a
  [detail](https://github.com/fornwall/bigquery-adbc/blob/main/docs/ERRORS.md#details).
- `GetInfo` reports `v2`, the version of the BigQuery API, as the vendor version.
- C: a panic while reading a result stream returns `EIO` instead of `EINVAL`.
- Native and patched dbt archives no longer include `licenses/manifest.json`.

### dbt

- Patched dbt is built from dbt main at `27e9c3d174`. It keeps nested column descriptions and policy
  tags in `persist_docs`. With `BIGQUERY_ADBC_USE_DBT_DRIVER=1` it selects dbt's Foundry BigQuery
  driver, as standard dbt does, unless `DBT_ADBC_BIGQUERY_USE_FOUNDRY=0` is also set.
- Patched dbt runs a statement, seed or copy again if its job failed for a temporary reason, up to
  `job_retries` times.
- A profile without `scopes` works with an ordinary `gcloud auth application-default login`.
- Uploading a seed needs about 35 KB/s instead of 60 KB/s. On Linux, the upload also no longer fails
  after 30 seconds if a proxy takes the data slowly.
- A BigQuery DataFrames notebook without a service account set for it runs as the one that the
  Application Default Credentials file names.
- Authorized-view grants recognize the same view by numeric or canonical project ID. A numeric view
  ID requires `bigquery.tables.list` on the view's dataset.
- Empty bytes clear `adbc.bigquery.ingest.csv_schema` instead of failing.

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

[Unreleased]: https://github.com/fornwall/bigquery-adbc/compare/v0.12.0...HEAD
[0.12.0]: https://github.com/fornwall/bigquery-adbc/compare/v0.11.0...v0.12.0
[0.11.0]: https://github.com/fornwall/bigquery-adbc/compare/v0.10.0...v0.11.0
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
