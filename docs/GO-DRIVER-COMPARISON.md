# Differences from the Go driver

The [Go driver](https://github.com/adbc-drivers/bigquery/tree/main/go) from ADBC Driver Foundry is
the other ADBC driver for BigQuery. This page is for choosing between them, or for moving a program
to this one. Both accept mostly the same options.

dbt uses [its own fork](https://github.com/dbt-labs/bigquery-adbc) of the Go driver, with extra
operations that this driver [also implements](DBT.md). The tables mention the fork where it differs,
and describe the Go driver in its default mode, in which every query creates a job.

## Choosing

Reasons to choose the Go driver:

- It is the reference implementation. This driver is [experimental](../README.md).
- It can ingest with Parquet load jobs.
- It supports Legacy SQL.
- It can return small results as Arrow without creating a job, and read large ones without
  permission to create read sessions.
- It can split one result into several partitions, for reading on several machines.

Reasons to choose this driver:

- A short query takes a single request and needs no job.
- It supports dry runs of an ingest, parameter type discovery and progress.
- It has options for job labels, reservations and workload identity federation.
- It binds and ingests more Arrow types, such as intervals, small integers and all decimal widths.
- Errors have structured details, and transient failures are retried with protection against running
  a statement twice.

## What to change when migrating

| If you | Then |
| --- | --- |
| Ingest inside a transaction | Turn autocommit on first, or the ingest returns `INVALID_STATE`. The Go driver writes outside the transaction, where a rollback does not reach. |
| Choose an ingest method or compression | Remove `bigquery.bulk_ingest.compression` and the method `load`. Both are refused. |
| Ingest `UInt64` | Cast to `Int64` or a decimal first. |
| Use Legacy SQL, or `max_billing_tier` | Port the query to GoogleSQL and use `max_bytes_billed`. |
| Set `result_buffer_size`, a job creation mode, a result format or Arrow compression | Remove them. The driver decides these itself. |
| Set credentials or a user agent on a connection | Set them on the database. |
| Set `bigquery.auth_type` to `access_token` | Write `temporary_access_token`. The token's option is the same. |
| Write booleans as `1`, `0`, `t` or `f` | Write `true` or `false`. |
| Read credentials back from options | Keep them elsewhere. Neither driver returns a secret. Any other option that is not set returns `NOT_FOUND`, where the Go driver can return an empty string. |
| Use a Storage, OAuth or other endpoint outside Google | Set `bigquery.allow_untrusted_endpoint=true`. See [where credentials may be sent](AUTHENTICATION.md#where-credentials-may-be-sent). |
| Use an emulator over HTTP | Write `http://` in the endpoint. A bare host means HTTPS here. For a Storage host, the Go driver uses plaintext with anonymous authentication, and the fork always does. |
| Branch on error statuses | Check the [table below](#errors). |
| Rely on case-insensitive metadata filters | Match the case. |
| Expect constraints when listing tables | Set `bigquery.get_objects.skip_table_metadata=false`. The default saves a request for each table. |
| Run statements again with the same parameters | Bind them again, or the driver returns `INVALID_STATE`. The Go driver can reuse the last row after a bound `ExecuteUpdate`. |

Option names that start with `adbc.bigquery.sql.`
[keep working](OPTIONS.md#names-from-other-drivers).

## Queries and results

| Topic | This driver | Go driver |
| --- | --- | --- |
| Submission | `jobs.query`, without a job for a short query. A result that fits the first page stays on REST. | `jobs.insert`, then Storage Read for every result. |
| Optional-job mode | Not an option. Both ways of reading have the same schema, with collation. | Offers inline Arrow and streams that need no session permission. Inline results can have an inferred schema and other job metadata, and fail on columns with a collation. |
| Order of rows | Kept, unless you ask for [parallel reading](QUERIES.md#order-and-parallelism). | Kept if it finds `ORDER BY` in the SQL, which can miss valid clauses. |
| Storage Read not permitted or not applicable | Falls back to REST. | Returns the error. |
| Storage Read connections | One for each result that is being read, shared by its streams. | One for all results of a connection, including paused ones. |
| Scripts | Returns the script's own result. | Follows child jobs. Some scripts that end in DML, DDL or `ASSERT` hang, or return nothing in the fork. |
| [Partitioned execution](QUERIES.md#partitioned-results) | One partition for each parameter row, so one for an ordinary query. It names the job and keeps the statement's read options. | Splits a result into up to four partitions, or as many as `bigquery.query.partitions.max_streams` allows, which name streams of a read session. Parameters are refused, an empty result has no partitions, and the common schema lacks `BIGQUERY:type`. |
| Lost or failed requests | Retried with the same ID. Lost jobs are looked up, and [some failed ones](QUERIES.md#retries-and-timeouts) run again. | Duplicate or lost submissions are errors. The fork finds the job of a duplicate submission, and can return the job ID after a time limit so that the client can submit it again. |
| Waiting for a job | Gives up after ten minutes in which every poll failed. | Polls until cancelled. |
| Slow downloads | Continue while data arrives. A stalled stream is reopened. | Left to Google's Go library. |
| Cancelling during submission | [Cancels the job](QUERIES.md#cancelling) after the submission, in the background. | Aborts the request and polls for the job ID it chose. |
| Row counts | `-1` for DDL, dry runs and destination tables. | `0` for DDL. A dry run or destination table can report bytes processed or the table's size. |
| Job statistics | Left out if BigQuery did not report them. | Zero if missing. |
| `SELECT` into a destination table | Returns the schema without rows. | Returns the table's rows. |
| Progress | Reports bytes processed. | `NOT_FOUND` |
| Arrow decoding | Its own decoder. Types it cannot read can fall back to REST. | Arrow Go |

## Parameters

| Topic | This driver | Go driver |
| --- | --- | --- |
| `JSON`, `GEOGRAPHY`, `RANGE` and typed NULL | Bound as annotated with [`BIGQUERY:type`](TYPES.md#choosing-a-bigquery-type). | Bound as `STRING`, `STRUCT` and `STRING` NULL. |
| Intervals and durations | Supported | Refused |
| Decimals | All four widths and negative scales. Precision and scale choose the type. | The width in bits chooses the type, and values may be rounded. |
| Arrays and structs | Empty and NULL ones work. NULL elements and arrays of arrays are refused before sending. | Empty arrays work. Empty structs fail, and NULL arrays and structs are `NOT_IMPLEMENTED`. NULL elements and arrays of arrays are left to BigQuery. |
| `UInt64` above the `INT64` range | Refused before sending | Left to BigQuery |
| `Float16`, `Float32` | Converted to the exact value | Converted through the shortest decimal text |
| Several parameter rows | Results stream in order. DML, DDL and destination queries finish every row first. `execute` reads the binding until it knows whether a second row follows. | Results stream in order. DML and DDL finish every row first, but a destination query runs its later rows only as results are read. |
| Parameter types | Can be [discovered](PARAMETERS.md#binding-again). `adbc.statement.bind_by_name` is supported. | `NOT_IMPLEMENTED` for both |
| Dry run with parameters | Keeps the binding | Uses it up |
| New SQL after `ExecuteSchema` with bound rows | Runs once, without the rows | Runs once for each row |
| `ExecuteSchema` with `?` and no binding | Works | BigQuery refuses it |
| Executing `?` without a binding | BigQuery's error, with a hint to bind | BigQuery's error alone |

## Bulk ingest

| Topic | This driver | Go driver |
| --- | --- | --- |
| Method | Storage Write, uncompressed | Parquet load jobs, or Storage Write, always compressed with ZSTD |
| Batches | Split to fit BigQuery's request limit | One request for each batch |
| Failures | Resumes an interrupted upload without duplicating rows, and checks the commit | Retries some not-found errors. Up to version 1.17.0, and in the fork, a commit that fails or that BigQuery refuses is reported as success. |
| Schema mismatch on append | `ALREADY_EXISTS` before sending. Also checks decimal precision and text length. | Depends on the error the service returns |
| Order of work | Checks the configuration and the first rows before touching the table | Prepares the table first, so a failed ingest may have changed it |
| `replace` | [One statement](INGEST.md#modes), which needs permission to run jobs | Deletes the table, then creates it. A failure in between leaves no table. |
| `create_append` or `replace` while another writer creates the table | Uses that table | Fails with the conflict |
| Views, external tables and snapshots | Refused | `replace` can delete them |
| Intervals and `Date64` | Converted. `Date64` values must be whole days. | Cannot create such columns. Storage Write sends values unconverted, and a load can truncate `Date64`. |
| Creating columns from [`BIGQUERY:type`](TYPES.md#choosing-a-bigquery-type) | Used, with precision, scale and length | Ignored. The fork uses it, but without precision, scale or length. |
| Small integers and floats | Widened | Cannot create columns from `Int8`, unsigned integers or `Float16` |
| Arrays of decimals | Correct | Storage Write can silently change the values |
| Arrays of timestamps | Refused before writing | Storage Write fails after creating the table |
| Rejected rows | Reports their positions | Reports the status only |
| Dry run | Checks target and schema, and writes nothing | Writes the data |
| Credentials | As configured, with quota project, impersonation and endpoint | The same, but Storage Write refuses access tokens |
| Ingest target options | Can be read. Invalid names are refused when set. A SQL query clears them all. | Cannot be read. Invalid names fail when writing. A query clears only the table. |
| `ExecutePartitions` on an ingest | Runs the ingest and returns no partitions | `INVALID_STATE` |

## Transactions

| Topic | This driver | Go driver |
| --- | --- | --- |
| Start | With the first statement that needs it | Immediately after the previous commit or rollback |
| Session | Created with the first `BEGIN`, in the default dataset's location if known | Created separately |
| `COMMIT` or `ROLLBACK` in SQL | [Recognized](TRANSACTIONS.md#when-something-fails) | Undefined when mixed with ADBC's calls |
| Isolation level | Accepts default and snapshot | Refuses the option |
| Commit or rollback while a cancelled statement still runs | [Waits](TRANSACTIONS.md#cancelling-and-closing) until BigQuery has stopped it | Returns BigQuery's refusal, and can be repeated |
| Closing a connection | Rolls back and ends the session. Remaining statements fail. | Leaves the session to expire |
| `create_session` with autocommit off | `INVALID_STATE` before any request | HTTP 400 from BigQuery |
| Setting autocommit to its current value | Does nothing | `INVALID_STATE` |

## Errors

Both drivers link to a failed job in the console. This one adds
[structured details](ERRORS.md#details) and SQLSTATE.

| Condition | This driver | Go driver |
| --- | --- | --- |
| Backend error, rate limit or quota | `IO` | `INTERNAL` |
| `tableUnavailable` | `IO` | `NOT_FOUND` |
| `resourceInUse` | `INVALID_STATE` | `INTERNAL` |
| Job stopped at its timeout | `TIMEOUT` | `CANCELLED` |
| HTTP 401 | `UNAUTHENTICATED` | `UNAUTHORIZED` |
| HTTP 403 without a known reason | `UNAUTHORIZED` | Depends on the call |
| Temporary network or token failure | `IO` | Depends on the call, except for user OAuth network failures |
| gRPC `OUT_OF_RANGE` | `INVALID_STATE`, or `INVALID_DATA` for an unreadable value | `INVALID_ARGUMENT` |

[Logging](ERRORS.md#logging) is off by default here, and is configured once per process. The Go
driver logs errors by default, reads the level for each database, and can also write JSON, a
temporary file or to a custom logger.

## Metadata

| Topic | This driver | Go driver |
| --- | --- | --- |
| Project | Optional when connecting. A catalog filter can name another project. | Required. Lists that project only. |
| Filters | An empty list of table types matches nothing. An exact name is looked up directly. | An empty list means any type. Lists all datasets. |
| `disable_wildcards` | Supported, as in the fork | Not supported |
| Parallel table requests | 16 | 8 |
| Objects deleted or denied during a listing | Skipped. Other refusals fail the call. | An unexplained 403 for a table fails the call. With `skip_table_metadata`, the fork fails if a dataset is deleted while its tables are listed. |
| Locations that BigQuery cannot reach during a listing | Their datasets are missing, and the log names the locations | Their datasets are missing without a trace |
| View without a usable schema | `GetTableSchema` returns an error | Returns an empty schema |
| Column types | GoogleSQL names. Repeated columns are not nullable, and XDBC fields that do not apply are null. | REST names. Repeated columns are nullable, and XDBC fields have placeholders. |
| Spelling of table types | `MATERIALIZED VIEW`. Filters also accept `MATERIALIZED_VIEW`, and `BASE TABLE` for `TABLE`. | The same |
| Unknown table types | Reported as `TABLE` | Passed through, which dbt cannot handle |
| Table metadata | [The table's definition](METADATA.md#describing-a-table), under dbt's keys, without absent values | Also storage sizes, with other names, defaults and policy tag spelling |
| Statistics | From table metadata, hidden datasets included | From partition statistics, without hidden datasets. Adds total billable bytes. |
| `skip_hidden_datasets`, `skip_query_result_tables` | Apply to `GetObjects` and `GetStatistics` | Apply to `GetObjects` only |
| Retries | Limited, and for a table creation only if it was certainly refused | Some failures are retried until cancelled |
| `GetInfo` | Answers XDBC codes and leaves unknown ones out. An empty list returns no rows. Terms are `dataset` and `project`, the vendor's Arrow version is null and its version is that of the BigQuery API, `v2`. | Answers fewer codes, with null rows for unknown ones. An empty list returns every code. Terms are `Dataset` and `Project`, the Arrow version is a placeholder and the vendor's version that of the Go client library. |

## Configuration and authentication

| Topic | This driver | Go driver |
| --- | --- | --- |
| Changing catalog or schema | Checked first. Existing statements follow, unless they set their own. Clearing the catalog restores the configured project. | The catalog is not checked, the schema changes before its check ends, and statements keep their first values |
| URI | Resets earlier configuration, and refuses repeated and unused parameters. Credential sources are [restricted](AUTHENTICATION.md#where-credentials-may-be-sent). | Keeps some earlier settings, uses the first of repeated parameters, and tolerates unused ones and extra path segments |
| Option keys and values | Ignore ASCII case | Must match exactly |
| Domain-scoped projects and four-part names | Both work | `example.com:p.d.t` is read as project `example`, except in the fork |
| The fork's endpoint names | Accepted | Refused |
| OAuth scopes | Can be set for the credentials themselves | Fixed |
| Scopes without a target principal | [Apply to the credentials](AUTHENTICATION.md#authentication-scopes), except user credentials from ADC or JSON | Need a target. The fork applies them to the credentials, and Go's library drops them when it refreshes those user credentials. |
| Impersonated tokens | Always refreshed | Not refreshed if a lifetime is set |
| Impersonation source and quota project | As configured. Unused credentials and anonymous impersonation are refused. | As configured. Unused credentials are ignored, and impersonation with an access token or without credentials is refused. |
| Acting as a Google Workspace user | Not supported. `bigquery.impersonate.subject` returns `NOT_IMPLEMENTED`. | `bigquery.impersonate.subject` names the user |
| The login that `gcloud` writes | Found through `HOME`, or `APPDATA` on Windows. A file that cannot be read is an error. | Also found without `HOME`. A file that cannot be read is skipped, so the metadata server can supply another identity. |
| Refused credentials | An ADC file is read again, but never exchanged for another source | ADC is read once for each connection |
| A clock that is wrong | Service account keys work if it is off by at most five minutes. A token is renewed in time even if the clock is set back. | Service account keys allow for ten seconds, and tokens expire by the clock only |
| JSON credential types | Four, detected from the document. Workforce user files work only through ADC. | The same four, but any other than `service_account` needs `bigquery.auth.credentials_type`. The fork detects them. |
| External accounts | X.509 certificates do not work. Errors leave out what an executable printed. | X.509 certificates work. Errors quote the executable. |
| Credential files | At most 1 MiB, and errors leave out the path. An option can name a pipe, and connecting waits until it is written. | At most 1 MiB, and must be regular files. The fork checks neither. Errors about the contents quote the path. |
| Internationalized host names | Must be written in Punycode | Converted |
| `temporary`, `readonly` and `incremental` set to `false` | Accepted | Refused |
| Reading project or dataset from a statement | Points to the statement's default options | Returns the connection's values |
| Reading a duration below a second | A fraction, such as `0.5s` | The largest unit, such as `500ms`, or with the sign for micro |

## C interface

This library exports only `AdbcDriverBigqueryInit` and `AdbcDriverInit`, for use with a driver
manager. The Go library can also be linked directly, through the ADBC functions and
`AdbcDriverBigQueryInit`.

| Topic | This driver | Go driver |
| --- | --- | --- |
| Invalid Arrow input | Structures and callbacks are checked, and refused input is released | Can ignore the validity of top-level rows, and crashes on a cleared `get_next` |
| Null handle | `INVALID_ARGUMENT` | `INVALID_STATE` |
| Null option key or value | Refused | Treated as empty |
| Releasing a statement while its result is open | The result stays readable | The result fails |
| Releasing an object during a call on another thread | The call finishes or returns `INVALID_STATE` | Can panic, after which every call returns `INTERNAL` |
| Internal panic | Disables the affected handles | Disables the driver |
| Unknown key before `AdbcConnectionInit` | `NOT_IMPLEMENTED` at once | Accepted, then `Init` fails |
| Order of options applied by `Init` | Catalog before schema, the others as set | Random, so a schema can be checked in the wrong project |
| `Init` after a failed `Init` | Can be retried | `INVALID_STATE` |
| `GetOption` before `Init` | `NOT_FOUND` | `INVALID_STATE` |
| `AdbcConnectionCancel` with nothing running | `INVALID_STATE`, as ADBC specifies | `OK` |
| `AdbcConnectionCancel` with an open `GetObjects`, `GetInfo` or similar stream | The stream ends with `ECANCELED`, as ADBC specifies | The stream stays readable |
| `AdbcErrorFromArrayStream` without an error | An empty error with status `OK` | NULL |

## dbt operations

The Go driver has none of these, so this compares with dbt's fork.

| Topic | This driver | dbt's fork |
| --- | --- | --- |
| Python model timeout | One deadline covers submission and waiting. Zero means no limit. | Zero fails at once. For notebooks, the time starts again after creation. |
| Cancelling a Python model | Asks the service to stop the work, which Vertex AI cannot do once the notebook runs | Leaves the work running, and a notebook wait does not react |
| Dataproc batch document | Only the [form of YAML that dbt writes](DBT.md#python-models) | Any YAML |
| Notebook operations | Must belong to their execution job | Polls whatever precedes `/operations/` |
| Identity of a notebook | [A known service account](DBT.md#python-models), or else the template's. An impersonation target comes before the credentials. | The account or user that Google names for the token. With JSON credentials it is their `client_email`, even when impersonating. |
| Copying several tables into one | Refused with `INVALID_ARGUMENT` | One job, with the sources separated by commas |
| Location of seeds and table copies | The destination dataset's | Left to BigQuery |
| Authorized views | A numeric project is resolved first, and a conflicting change is merged | Compares the project as written, so a grant may be duplicated |
| `bigquery.query.job_creation_timeout`, `bigquery.query.job_id` and `bigquery.connection.get_objects.concurrency` | `NOT_IMPLEMENTED` | Supported |
| Clearing `csv_schema` with empty bytes | Clears it | Fails with `UNKNOWN` and keeps the old schema |
