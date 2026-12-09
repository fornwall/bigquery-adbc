# Queries and results

Execute GoogleSQL and read the result as Arrow or as rows.

```python
from bigquery_adbc import dbapi

with dbapi.connect("bigquery:///my-project", autocommit=True) as connection:
    with connection.cursor() as cursor:
        cursor.execute("SELECT word, n FROM UNNEST([STRUCT('a' AS word, 1 AS n), ('b', 2)])")
        table = cursor.fetch_arrow_table()
```

| Cursor method | Returns |
| --- | --- |
| `fetch_arrow_table()` | The whole result as a `pyarrow.Table`. |
| `fetch_record_batch()` | A reader that yields Arrow batches as they arrive, for results larger than memory. |
| `fetch_df()` | A pandas `DataFrame`. Needs pandas. |
| `fetchone()`, `fetchmany()`, `fetchall()` | Rows as Python tuples. |

The driver supports GoogleSQL only. Legacy SQL and Substrait plans return `NOT_IMPLEMENTED`. See
[types](TYPES.md) for how BigQuery types map to Arrow and [parameters](PARAMETERS.md) for passing
values into a query.

## Limiting cost and time

Statement options apply to every later execution on the same statement, which in Python means the
same cursor.

```python
from bigquery_adbc import StatementOptions

cursor.adbc_statement.set_options(
    **{
        StatementOptions.QUERY_MAXIMUM_BYTES_BILLED: 10_000_000_000,
        StatementOptions.QUERY_JOB_TIMEOUT: 60_000,  # milliseconds
        StatementOptions.QUERY_LABELS: '{"team": "data"}',
    }
)
```

- `bigquery.query.max_bytes_billed` makes BigQuery refuse a query that would bill more, before it
  runs.
- `bigquery.query.job_timeout` stops a job that runs longer, which returns `TIMEOUT`. The driver
  sets no limit by default.
- `bigquery.query.labels` attaches labels that appear in billing exports and job listings.
- `bigquery.query.priority=BATCH` queues the query until BigQuery has idle capacity.
- `bigquery.query.reservation` selects the reservation that runs the query, or `none` for on-demand
  billing, where your organization permits the override.
- `bigquery.query.disable_query_cache=true` runs the query even if BigQuery has its result cached.

## Checking a query without running it

A dry run validates the SQL and reports the result's schema and how many bytes the query would
process. It costs nothing.

```python
cursor.adbc_statement.set_options(**{StatementOptions.QUERY_DRY_RUN: "true"})
cursor.execute("SELECT name FROM `bigquery-public-data.usa_names.usa_1910_2013`")
schema = cursor.fetch_record_batch().schema
print(schema.metadata[b"BIGQUERY:statistics:query:total_bytes_processed"])  # b'43726110'
```

`cursor.adbc_execute_schema(sql)` returns the schema alone. Both keep any bound parameters, so a
real execution can follow. A dry run of [bulk ingest](INGEST.md#dry-run) checks the target and the
schema.

## Row counts

`cursor.rowcount`, which is `rows_affected` in the ADBC API, is `-1` when the count is unknown.

| Operation | Count |
| --- | --- |
| Query or script that returns a result | Rows in the result |
| `INSERT`, `UPDATE`, `DELETE`, `MERGE` | Rows affected, including zero |
| DDL, script without a result, dry run, query with a destination table | `-1` |
| Several [parameter rows](PARAMETERS.md#running-a-query-once-per-row) | Their sum. `-1` if any is unknown or the rows run as you read the result. Zero for no rows |
| [Partitioned execution](#partitioned-results) | The sum over its jobs |
| [Bulk ingest](INGEST.md) | Rows written, or zero for a dry run |

In the C and Rust APIs, executing without asking for a result (a null stream, or `execute_update`)
reports a count only for DML.

## Scripts

A multi-statement script returns the result of its last query, unless DML, DDL or `ASSERT` follows
that query. Then it returns no rows.

## Writing a result to a table

Set `bigquery.query.destination_table` to store the result in a table instead of returning it.

```python
cursor.adbc_statement.set_options(
    **{
        StatementOptions.QUERY_DESTINATION_TABLE: "my_dataset.daily_totals",
        StatementOptions.QUERY_WRITE_DISPOSITION: "WRITE_TRUNCATE",
    }
)
cursor.execute("SELECT day, SUM(amount) AS total FROM my_dataset.sales GROUP BY day")
```

- The name can be `table`, `dataset.table`, `project.dataset.table` or, for a BigLake Iceberg table,
  `project.catalog.namespace.table`. Missing parts come from the current project and dataset. A
  partition decorator, as in `sales$20260131`, writes a single partition.
- `write_disposition` says what to do with existing rows: `WRITE_EMPTY` (the default) fails unless
  the table is empty, `WRITE_APPEND` adds to them and `WRITE_TRUNCATE` replaces them.
  `create_disposition=CREATE_NEVER` requires the table to exist.
- The execution returns the schema and no rows. Query the table to read it.
- With [partitioned execution](#partitioned-results), a partition reads the destination table as it
  was when the job finished. After `WRITE_APPEND` that includes the rows that were already there.

## Cancelling

Cancel from another thread with `cursor.adbc_cancel()`, or with Ctrl-C while a Python call is
waiting. The interrupted call returns `CANCELLED`, and the driver asks BigQuery to cancel the job in
the background.

The driver can only cancel a job whose submission BigQuery has answered, which takes up to ten
seconds for an ordinary query. If you cancel before that, the submission finishes in the background,
and the driver then cancels the job. A short query may be complete by then, and if your program
exits right after cancelling, the job can keep running. If a stream is not being read when you
cancel, it releases its work on the next read.

Closing a reader early stops its downloads and cancels a job that is still running.
[Parameter rows](PARAMETERS.md#running-a-query-once-per-row) that it has not reached never run.

Ctrl-C during `adbc_read_partition` does not stop the read, because the Python driver manager sends
the request to the wrong object. Call `connection.adbc_cancel()` from another thread.

## Retries and timeouts

The driver hides short failures and reports lasting ones.

- A failed request is retried with the same request or job ID, so that BigQuery runs the query once.
  BigQuery may ignore the ID for queries that only read and for transaction control in SQL.
- If a job fails for a reason BigQuery documents as temporary, such as `backendError`,
  `rateLimitExceeded` or `tableUnavailable`, the driver runs the statement again up to three times,
  after waits of 1, 2 and 4 seconds. It never reruns scripts or `CALL`, because their earlier
  statements may have taken effect, nor a job that failed with `quotaExceeded`.
- While waiting for a job, the driver gives up after ten minutes in which every poll failed. Any
  successful poll restarts the ten minutes, so a long query is not limited by this.
- If it gives up, the job may still be running. The error names the job. See
  [when the outcome is unknown](ERRORS.md#when-the-outcome-is-unknown) before running it again.

Individual requests have fixed limits: 30 seconds to connect, 60 seconds for an ordinary request,
and for a result download 60 seconds for the headers and 60 seconds between pieces of the body. A
REST response can be at most 128 MiB. BigQuery accepts up to 10 MB of SQL and parameter values in
one request, and a larger one returns `INVALID_ARGUMENT`.

## How results are read

BigQuery offers two ways to fetch rows. Its REST API returns JSON pages and suits small results. The
Storage Read API streams Arrow data over gRPC and suits large ones. The driver picks between them,
and both give the same schema and values.

1. A query starts as a REST request (`jobs.query`), which waits up to ten seconds and returns the
   first page of rows. BigQuery can answer a short query without creating a job. Dry runs and the
   options for destination tables and batch priority exist only on jobs, so they are submitted with
   `jobs.insert` instead.
2. If the first page holds the whole result, reading ends there.
3. Otherwise the driver switches to Storage Read, before it returns any row.

Once a reader has returned rows it stays on the same path.

### When Storage Read is not available

The driver continues over REST when Storage Read cannot serve a result:

- The identity lacks `bigquery.readsessions.create`, or the service does not implement the call. The
  driver remembers this for the billing project for as long as the database is open. After fixing
  the permission, set `bigquery.query.use_storage_api_disabled_client=false` on the connection to
  try again.
- BigQuery refuses the session as invalid or for lack of resources. This applies to that result
  only.
- The result table cannot be found or is a single partition, the session has no streams, or its
  schema is not one the driver can read.

Other failures are returned as errors. Set the log level to `warn` to
[see each fallback](ERRORS.md#logging).

REST has one limit that Storage Read does not: a single row can be at most 20 MiB. If a later REST
page contains a larger row, the read fails. Set
`bigquery.query.use_storage_api_disabled_client=true` to use REST for every result.

### Order and parallelism

Rows arrive in the order the query produced them, through a single stream. If order does not matter,
`bigquery.query.unordered_read=true` reads several streams in parallel, up to the number of CPUs and
at most 32. Batches then arrive in any order, even for a query with `ORDER BY`.

`bigquery.query.prefetch_concurrency` limits how many batches of REST rows one reader converts at
the same time. The default is 10, and the number of CPUs also limits it. Storage Read ignores it.

### Memory

A reader works ahead of you, up to 200 finished batches or 64 MiB, whichever comes first, plus 64
MiB of REST data waiting for conversion. A batch larger than the limit is allowed through on its
own. The page being downloaded, batches being converted and batches you hold come on top.

### Stalled streams

Opening a Storage Read session is retried for up to a minute if the connection fails, and gives up
after two minutes without an answer. A stream that should be delivering data but is silent for two
minutes is reopened where it stopped. Each further failure in a row doubles that limit. After five,
the read returns `TIMEOUT`, which takes about 10 minutes on a dead connection and up to 62 minutes
on one that stays open without sending data.

## Partitioned results

Partitioned execution runs the query and returns descriptors instead of rows. Another connection,
process or machine can then read each part.

```python
partitions, schema = cursor.adbc_execute_partitions("SELECT * FROM my_dataset.events")
for partition in partitions:
    cursor.adbc_read_partition(partition)
    print(cursor.fetch_arrow_table().num_rows)
```

- Pass descriptors on unchanged. They carry the read options of the statement that made them.
- All jobs finish before the call returns, and a descriptor can be read more than once.
- Each partition's stream has its own job's [metadata](#result-metadata). The common schema leaves
  it out.
- A dry run cannot be partitioned and returns `INVALID_STATE`.
- Reading an ordinary result is free. Reading a permanent destination table can incur BigQuery's
  charges for extracting data. After the table's time-travel window has passed, the driver reads it
  over REST.

## Result metadata

The schema of a result carries metadata about the query. Values are strings, and a statistic that
BigQuery did not report has no key.

| Key | Value |
| --- | --- |
| `BIGQUERY:query_id` | The job ID. For a query that ran without a job, its query ID, which the Jobs API cannot look up. |
| `BIGQUERY:statistics:query:statement_type` | Such as `SELECT`, `INSERT` or `SCRIPT` |
| `BIGQUERY:statistics:query:total_bytes_processed` | Bytes processed, also as `BIGQUERY:statistics:total_bytes_processed` |
| `BIGQUERY:statistics:query:total_bytes_billed` | Bytes billed |
| `BIGQUERY:statistics:query:slot_millis` | Slot time used, in milliseconds |
| `BIGQUERY:statistics:query:num_dml_affected_rows` | Rows affected, for DML only |

dbt reads the same statistics under PascalCase names such as
`BIGQUERY:Statistics:Query:StatementType`.

`adbc.statement.exec.progress` and `adbc.statement.exec.max_progress` report bytes processed while a
statement runs, as floating-point options that can be read from another thread. They use the
responses the driver receives anyway. The maximum is zero until the final count is known. When
parameter rows run as you read the result, they cover the first row only.

## Sessions

`bigquery.query.create_session=true` makes BigQuery start a session with the query. The driver has
no option to run a later query in that session, so to share temporary tables or variables between
statements, send them as one script. With autocommit off, the driver manages a session of its own
for [transactions](TRANSACTIONS.md), and this option returns `INVALID_STATE`.
