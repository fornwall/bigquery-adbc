# Differences from the Go driver

The [Go driver](https://github.com/adbc-drivers/bigquery/tree/main/go) from ADBC Driver Foundry is
the other ADBC driver for BigQuery. Both run GoogleSQL, return Arrow data and accept mostly the same
options. This page is for choosing between them, or for moving a program from the Go driver to this
one.

dbt uses [its own fork](https://github.com/dbt-labs/bigquery-adbc) of the Go driver, with extra
operations that this driver [also implements](DBT.md). The fork is mentioned below where it differs.
Unless stated otherwise, the Go driver is described in its default mode, in which every query
creates a job.

## Choosing

Reasons to choose the Go driver:

- It is the reference implementation. This driver is [experimental](../README.md).
- It can load data with Parquet load jobs. This driver only uses Storage Write.
- It supports Legacy SQL and has a release for Windows on ARM.
- It can return small results as Arrow without creating a job, and read large ones without
  permission to create read sessions.

Reasons to choose this driver:

- A short query takes a single request and needs no job.
- It supports partitioned results, dry runs of an ingest, parameter type discovery and progress.
- It has options for job labels, reservations, access tokens and workload identity federation.
- It binds and ingests more Arrow types, such as intervals, small integers and all decimal widths.
- Errors have structured details, and transient failures are retried with protection against running
  a statement twice.

## What to change when migrating

| If you | Then |
| --- | --- |
| Ingest inside a transaction | Turn autocommit on first, or the ingest returns `INVALID_STATE`. The Go driver writes outside the transaction, so a rollback leaves the rows in place. |
| Choose an ingest method or compression | Remove `bigquery.bulk_ingest.compression` and the method `load`. Both are refused. |
| Ingest `UInt64` | Cast to `Int64` or a decimal first. |
| Use Legacy SQL, or `max_billing_tier` | Port the query to GoogleSQL and use `max_bytes_billed`. |
| Set `result_buffer_size`, a job creation mode, a result format or Arrow compression | Remove them. This driver limits its buffer by bytes and chooses the rest itself. |
| Set credentials or a user agent on a connection | Set them on the database. |
| Write booleans as `1`, `0`, `t` or `f` | Write `true` or `false`. |
| Read credentials back from options | Keep them elsewhere. They are write-only here, and an option that is not set returns `NOT_FOUND` instead of an empty string. |
| Use a Storage, OAuth or other endpoint outside Google | Set `bigquery.allow_untrusted_endpoint=true`. See [where credentials may be sent](AUTHENTICATION.md#where-credentials-may-be-sent). |
| Use an emulator over HTTP | Write `http://` in the endpoint. A bare host means HTTPS here. The Go driver uses plaintext for a bare Storage host. |
| Branch on error statuses | Check the [table below](#errors). Quota and rate limit errors are `IO` here and `INTERNAL` there. |
| Rely on case-insensitive metadata filters | Match the case. Filters are case-sensitive here. |
| Expect constraints when listing tables | Set `bigquery.get_objects.skip_table_metadata=false`. They are null by default. |
| Run statements again with the same parameters | Bind them again. An execution uses up its binding. |

Option names that start with `adbc.bigquery.sql.`
[keep working](OPTIONS.md#names-from-other-drivers).

## Queries and results

| Topic | This driver | Go driver |
| --- | --- | --- |
| Submission | `jobs.query`, which needs no job for a short query. A result that fits the first REST page stays on REST. | `jobs.insert`, then Storage Read for every result. |
| Optional-job mode | Not an option. Results without a job use REST, and long ones Storage Read on the result table. Both have the same schema, with collation. | Offers inline Arrow and streams that need no session permission. An inline schema can be inferred from the batches, has other job metadata and fails on columns with a collation. |
| Order of rows | One ordered stream unless you ask for [parallel reading](QUERIES.md#order-and-parallelism). | Searches the SQL for `ORDER BY` to decide, which can miss valid clauses. |
| Storage Read not permitted or not applicable | Falls back to REST. | Returns the error. |
| Storage Read connections | One for each result, shared by its streams. | One client shared by all results of a connection, including paused ones. |
| Scripts | Returns the script's own result. | Follows child jobs. Some scripts that end in DML, DDL or `ASSERT` can hang. The fork returns an empty result for them. |
| Partitioned execution | Supported, and partitions can be read repeatedly. | `NOT_IMPLEMENTED` |
| Lost or failed requests | Reuses the request's ID, looks for a lost job in every location and reruns some jobs that failed for a temporary reason. | Returns duplicate or lost submissions as errors. |
| Waiting for a job | Gives up after ten minutes in which every poll failed. | Polls until cancelled. |
| Slow downloads | Continue for as long as data keeps arriving. A stalled stream is reopened. | Left to Google's Go library. |
| Cancelling during submission | Lets the submission finish in the background, then cancels the job. The job may finish first, or keep running if the program exits. | Aborts the request and polls for the job ID it chose. |
| Row counts | `-1` for DDL, dry runs and destination tables. | `0` for DDL. A dry run or destination table can report bytes processed or the size of the table. The fork can report the table's size after DML. |
| Job statistics | Left out if BigQuery did not report them. | Zero if missing. |
| `SELECT` into a destination table | Returns the schema without rows. | Returns the table's rows. |
| Progress | Reports bytes processed. | `NOT_FOUND` |
| Arrow decoding | Its own decoder for BigQuery's streams. Types it cannot read can fall back to REST. | Arrow Go. Some errors while opening a reader leak memory, which the fork fixes. |

## Parameters

| Topic | This driver | Go driver |
| --- | --- | --- |
| `JSON`, `GEOGRAPHY`, `RANGE` and typed NULL | Bound as annotated with [`BIGQUERY:type`](TYPES.md#choosing-a-bigquery-type). | Bound as `STRING`, `STRUCT` and `STRING` NULL. |
| Intervals and durations | Supported | Refused |
| Decimals | All four widths and negative scales. Precision and scale decide between `NUMERIC` and `BIGNUMERIC`. | The width in bits decides, and a value may be rounded. |
| Arrays and structs | Empty ones work. NULL elements and arrays of arrays are refused before sending. | Empty ones fail. The others are left to BigQuery. |
| `UInt64` above the `INT64` range | Refused before sending | Left to BigQuery |
| `Float16`, `Float32` | Converted to the exact value | Converted through the shortest decimal text |
| Several parameter rows | Results stream in order. DML, DDL and destination queries finish every row first. | Results are buffered first. They can arrive out of order, or block when the buffer is full. |
| Parameter types | Can be [discovered](PARAMETERS.md#binding-again). `adbc.statement.bind_by_name` is supported. | `NOT_IMPLEMENTED` for both |
| Executing again without binding | `INVALID_STATE` | Uses the last row again after a bound `ExecuteUpdate` |
| Dry run with parameters | Keeps the binding | Uses it up |
| `ExecuteSchema` with `?` and no binding | Works, by asking BigQuery for the types | BigQuery refuses it |
| Executing `?` without a binding | BigQuery's error, with a hint to bind | BigQuery's error alone |

## Bulk ingest

| Topic | This driver | Go driver |
| --- | --- | --- |
| Method | Storage Write, uncompressed | Parquet load jobs by default. Its Storage Write mode always compresses with ZSTD, whatever the option says. |
| Batches | Split to fit BigQuery's request limit | One request for each batch |
| Failures | Retries temporary failures without duplicating rows, and checks whether the commit succeeded | Retries some not-found errors and ignores the commit's response |
| Schema mismatch on append | `ALREADY_EXISTS`, before anything is sent. Also checks decimal precision and text length. | Depends on the error the service returns |
| Order of work | Checks the first rows before touching the table | Prepares the table first, so a failed ingest may have changed it |
| `replace` | One DDL statement, or a truncation after the upload if the schema matches. Needs permission to run jobs. | Deletes the table, then creates it. A failure in between leaves no table. |
| `create_append` or `replace` while another writer creates the table | Uses that table | Fails with the conflict |
| Views, external tables and snapshots | Refused | `replace` can delete them |
| Intervals and `Date64` | Converted. `Date64` values must be whole days. | Cannot create such columns. Storage Write sends the values unconverted, and a load can truncate `Date64`. |
| Small integers and floats | Widened | Cannot create columns from them |
| Arrays of decimals | Correct | Storage Write can silently change the values |
| Arrays of timestamps | Refused before writing | Storage Write fails after creating the table |
| Rejected rows | Reports their positions | Reports the status only |
| Dry run | Checks target and schema, and writes nothing | Writes the data |
| Credentials | Uses the configured ones, with quota project, impersonation and endpoint | Storage Write uses ambient credentials and the public endpoint |
| Ingest target options | Can be read back, and invalid names are refused when set. Setting a SQL query clears them all. | Cannot be read. Invalid names fail when writing. A query clears only the table. |
| `ExecutePartitions` on an ingest | Runs the ingest and returns no partitions | `NOT_IMPLEMENTED` |

## Transactions

| Topic | This driver | Go driver |
| --- | --- | --- |
| Start | With the first statement that needs it | Immediately after the previous commit or rollback |
| Session | Created with the first `BEGIN`, in the default dataset's location if known | Created separately |
| `COMMIT` or `ROLLBACK` in SQL | Recognized. If the outcome is unclear, SQL is blocked [until you commit or roll back](TRANSACTIONS.md#when-something-fails). | Undefined when mixed with ADBC's calls |
| Isolation level | Accepts default and snapshot | Refuses the option |
| Closing a connection | Rolls back and ends the session. Remaining statements fail. | Leaves the session to expire |
| `create_session` with autocommit off | `INVALID_STATE` before any request | HTTP 400 from BigQuery |
| Setting autocommit to its current value | Does nothing | `INVALID_STATE` |

## Errors

This driver adds [structured details](ERRORS.md#details), and SQLSTATE `42000` for invalid queries
and denied access. The Go driver has a status and a message. Both link to a failed job in the
console.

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

[Logging](ERRORS.md#logging) is off by default here, is configured once per process and writes text
to standard error. The Go driver logs errors by default, reads the level for each database, and can
also write JSON, log to a temporary file or use a custom logger.

## Metadata

| Topic | This driver | Go driver |
| --- | --- | --- |
| Project | Optional when connecting. A catalog filter can name another project. | Required. Lists that project only. |
| Filters | Case-sensitive. An empty list of table types matches nothing. An exact name is looked up directly. | Case-insensitive. An empty list means any type. Lists all datasets. |
| `disable_wildcards` | Supported, as in the fork | Not supported |
| Constraints at table depth | Null by default, which saves a request for each table | Always fetched |
| Parallel table requests | 16 | 8 |
| Objects deleted or denied during a listing | Skipped. Other refusals fail the call. | A table refused with an unexplained 403 fails, and a lost dataset can fail the whole call |
| View without a usable schema | `GetTableSchema` returns an error | Returns an empty schema |
| Column types | GoogleSQL names, with `ARRAY`. Repeated columns are not nullable. XDBC fields that do not apply are null. | REST names. Repeated columns are nullable. XDBC fields have placeholders. |
| Unknown table types | Reported as `TABLE` | Passed through, which dbt cannot handle |
| Table metadata | The table's definition, under dbt's keys. Fields have sizes, policy tags and element types, and absent values are left out. | Also storage sizes, with other names, defaults and policy tag spelling |
| Row counts | From table metadata, usually exact, hidden datasets included | Approximate, from partition statistics, without hidden datasets. Adds total billable bytes. |
| `skip_hidden_datasets`, `skip_query_result_tables` | Apply to `GetObjects` and `GetStatistics` | Apply to `GetObjects` only |
| Retries | Limited. A table creation is retried only if it was certainly refused. | Some failures are retried until cancelled |
| `GetInfo` | Answers XDBC codes and leaves unknown codes out. An empty list of codes returns no rows. The terms for schema and catalog are `dataset` and `project`. The vendor's Arrow version is null. | Answers fewer codes, with null rows for unknown ones. An empty list returns every code. The terms are `Dataset` and `Project`. The Arrow version is a placeholder. |

## Configuration and authentication

| Topic | This driver | Go driver |
| --- | --- | --- |
| Changing catalog or schema | Checks that it exists first. Existing statements follow, unless they set their own. Clearing the catalog restores the configured project. | The catalog is not checked, the schema is changed before its check ends, and statements keep the values they started with |
| URI | Resets earlier configuration. Refuses repeated, conflicting and unused parameters. Restricts credential sources that a URI names. | Keeps some earlier settings, tolerates unused parameters and extra path segments, and decodes credentials twice |
| Option keys and values | Ignore ASCII case | Must match exactly |
| Domain-scoped projects and four-part names | Both work | `example.com:p.d.t` is read as project `example`. The fork handles the domain but refuses four-part names. |
| The fork's endpoint names | Accepted | Refused |
| OAuth scopes | Can be set for the credentials themselves | Fixed |
| Scopes without a target principal | Do not turn impersonation on. They apply to the credentials, except user credentials from ADC or JSON. | Count as impersonation and need a target. The fork applies them to the credentials, and Go's library drops them when it refreshes those user credentials. |
| Impersonated tokens | Always refreshed | Not refreshed if a lifetime is set |
| Impersonation source and quota project | As configured. Unused credentials and anonymous impersonation are refused. | Can silently use ambient credentials and drop the quota project. The fork uses the configured source. |
| Permanently refused credentials | Rebuilt, rereading ADC if it is still the same kind | ADC is read once for each connection |
| JSON credential types | Four. Workforce user files work only through ADC. | Also `external_account_authorized_user` |
| Credential files | At most 1 MiB, and errors leave out the path | Read whole, and errors quote the path |
| Internationalized host names | Must be written in Punycode | Converted |
| User agent | Added to REST and Storage Read requests | Also added to Storage Write requests |
| `temporary`, `readonly` and `incremental` set to `false` | Accepted | Refused |
| Reading project or dataset from a statement | Points to the statement's default options | Returns the connection's values |
| Reading a duration | Whole units, in ASCII | Can contain fractions and the sign for micro |

## C interface

Both drivers work with a driver manager. The Go library can also be linked directly, through the
ADBC functions and `AdbcDriverBigQueryInit`. This one exports only `AdbcDriverBigqueryInit` and
`AdbcDriverInit`.

| Topic | This driver | Go driver |
| --- | --- | --- |
| Invalid Arrow input | Structures and callbacks are checked, and refused input is released | Can ignore the validity of top-level rows, and crashes if a stream's `get_next` was cleared |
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
| `AdbcErrorFromArrayStream` without an error | An empty error with status `OK` | NULL |

## dbt operations

The Go driver has none of these. The comparison is with dbt's fork.

| Topic | This driver | dbt's fork |
| --- | --- | --- |
| Python model timeout | One deadline covers submission and waiting. Zero means no limit. | Zero fails at once. For notebooks, the time starts again after creation. |
| Cancelling a Python model | Asks Dataproc or Vertex AI to cancel the work | Leaves the work running, and a notebook wait does not react |
| Notebook operations | Must belong to their execution job | Polls whatever precedes `/operations/` |
| Location of seeds and table copies | The destination dataset's | Left to BigQuery |
| Authorized views | A numeric project is resolved first, and a conflicting change is merged | Compares the project as written, so a grant may be duplicated |
| Clearing `csv_schema` with empty bytes | Clears it | Fails with `UNKNOWN` and keeps the old schema |
