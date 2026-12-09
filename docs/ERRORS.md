# Errors and troubleshooting

Every error has an ADBC status, a message and, where there is more to say, structured details.

```python
from bigquery_adbc import dbapi

try:
    cursor.execute("SELECT * FROM my_dataset.no_such_table")
except dbapi.Error as error:
    print(error)  # NOT_FOUND: BigQuery rejected the query: notFound: Not found: Table ...
    print(error.status_code)  # AdbcStatusCode.NOT_FOUND
    print(dict(error.details).get(b"bigquery.error.reason"))  # b'notFound'
```

If the error belongs to a job the driver knows, the message names the job and ends with a link to it
in the BigQuery console. Messages about your own data or options name the field, option or row at
fault and leave out the value, so that they are safe to log. Text that BigQuery wrote is passed on
as it is, and can quote your SQL or data.

## Statuses

| Status | Python exception | Typical cause |
| --- | --- | --- |
| `INVALID_ARGUMENT` | `ProgrammingError` | Invalid SQL, a bad option value, or a limit such as `max_bytes_billed` |
| `NOT_FOUND` | `ProgrammingError` | A missing table or dataset, or reading an option that is not set |
| `ALREADY_EXISTS` | `ProgrammingError` | Creating a table that exists, or an append whose schema does not match |
| `UNAUTHENTICATED` | `ProgrammingError` | Missing, invalid or expired credentials |
| `UNAUTHORIZED` | `ProgrammingError` | The identity lacks a permission, or billing is not enabled |
| `INVALID_STATE` | `ProgrammingError` | A call that does not fit the current state, or an API that is not enabled in the project |
| `NOT_IMPLEMENTED` | `NotSupportedError` | An unknown option, or something the driver does not support |
| `INVALID_DATA` | `DataError` | A value outside its type's range, rejected rows, or a malformed response |
| `IO` | `OperationalError` | A temporary service, quota, rate limit or network failure. Retrying later can help. |
| `TIMEOUT` | `OperationalError` | A job stopped by `job_timeout`, or a service that did not answer. Waiting for an access token is limited to about two minutes. |
| `CANCELLED` | `OperationalError` | You, or someone else, cancelled the job |
| `INTERNAL` | `InternalError` | A defect in the driver or the service |
| `UNKNOWN` | `OperationalError` | A reason the driver does not recognize, or a job whose outcome it could not determine |

SQLSTATE is `42000` for invalid queries and denied access, and unset otherwise.

## Details

C programs read these with `AdbcErrorGetDetail`, and Python programs from `error.details`.

| Detail | Value |
| --- | --- |
| `bigquery.error.reason` | BigQuery's [reason](https://cloud.google.com/bigquery/docs/error-messages), such as `quotaExceeded` |
| `bigquery.error.location` | The part of the request that BigQuery blames |
| `bigquery.error.http_status`, `bigquery.error.rpc_code` | The HTTP or gRPC status number |
| `bigquery.job_id` | The job, as `project:location.job_id` |
| `bigquery.job.verdict` | `failed` or `not_created`, when the driver [knows what became of the job](#when-the-outcome-is-unknown) |
| `adbc.bigquery.job.error_reason` | The final reason of a job that certainly failed. dbt uses it to decide on retries. |
| A type name such as `google.rpc.ErrorInfo` | A structured detail from a Google API, as JSON |

## When the outcome is unknown

If a connection breaks while a query runs, the driver retries and looks the job up. Sometimes it
still cannot tell whether the job ran, and the message then says that BigQuery may have run the
statement or may still run it. A program can rely on `bigquery.job.verdict`:

| Verdict | Meaning | Safe to run again? |
| --- | --- | --- |
| `not_created` | BigQuery refused the job or never received it. | Yes |
| `failed` | BigQuery reported that the job failed. | Yes for a single statement, whose changes are undone. A script may have completed some of its statements. |
| absent | Not proven. The job may have succeeded or may still be running. | Only if repeating it is harmless. Otherwise look at the job or the data first. |

Most queries that fail quickly, such as those with a syntax error, also have no verdict, because
BigQuery answers them without naming a job. Their status and reason say what is wrong.

A `SELECT` can always be repeated. The question matters for DML, scripts and
[bulk ingest](INGEST.md#when-an-ingest-fails).

Setting `bigquery.location` helps the driver find a job whose response was lost. Without it, the
driver looks in the `US` and `EU` multi-regions, and then through your own recent jobs in the
project. This needs no more permissions than running the job does. If the job cannot be found, the
error reports how BigQuery answered the submission, and says that the job may still run.

## Logging

Set `ADBC_DRIVER_BIGQUERY_LOG_LEVEL` before the process first uses the driver. The driver then
writes timestamped lines to standard error, which Jupyter shows in the kernel's console.

| Level | Adds |
| --- | --- |
| `warn` | Fallbacks from Storage Read to REST, and failed metadata reads, cancellations and cleanup |
| `debug` | How results are read, and every retry |

`error` and `info` are accepted too, but no message uses those levels at present. Case does not
matter. Logging is off by default.

In Google Cloud's audit logs, requests appear with the user agent `bigquery-adbc/<version>`. Text in
`bigquery.user_agent`, such as `my-app/1.0`, is added to it, except on Storage Write requests, which
carry the Google library's own user agent.

## Common problems

**`UNAUTHENTICATED` on the first query.** Run `gcloud auth application-default login`, or choose
[other credentials](AUTHENTICATION.md#choosing-credentials). Logging in with `gcloud auth login`
alone does not create Application Default Credentials.

**`UNAUTHORIZED` that mentions `bigquery.jobs.create`.** The identity may not run jobs in the
project of the URI. Use a project where it has the BigQuery Job User role. The tables can be in
another project.

**A table is not found in location US.** BigQuery guessed the wrong location. Set
[`bigquery.location`](AUTHENTICATION.md#project-dataset-and-location) to the dataset's location.

**Large results are slow.** Set the log level to `warn`. If it reports a fallback to REST, grant the
identity the BigQuery Read Session User role. If the order of rows does not matter, try
[`bigquery.query.unordered_read`](QUERIES.md#order-and-parallelism).

**A Python `CREATE TABLE` or ingest fails in a transaction.** Connect with `autocommit=True`. See
[transactions](TRANSACTIONS.md#what-bigquery-allows).

**"The transaction state is unknown".** An earlier statement failed. Call `connection.rollback()` or
`connection.commit()` [before running more SQL](TRANSACTIONS.md#when-something-fails).

**The process hangs or fails after `fork`.** Open a new database in the child process. See
[using the driver after fork](NATIVE.md#fork).
