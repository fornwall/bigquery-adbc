# Bulk ingest

Bulk ingest writes Arrow data to a table through BigQuery's Storage Write API. All rows of one
ingest become visible together.

```python
import pyarrow as pa
from bigquery_adbc import dbapi

data = pa.table({"id": [1, 2, 3], "name": ["a", "b", "c"]})

with dbapi.connect(project="my-project", dataset="my_dataset", autocommit=True) as connection:
    with connection.cursor() as cursor:
        rows = cursor.adbc_ingest("people", data, mode="create_append")
        print(rows)  # 3
```

The data can be a PyArrow table, record batch or reader, or anything else that implements the Arrow
PyCapsule interface, such as a Polars data frame. A reader is consumed as it is sent, so the data
can be larger than memory.

Ingest needs autocommit, because Storage Write does not take part in BigQuery transactions. In a
manual transaction it returns `INVALID_STATE` and leaves the data unread. The dataset must exist.

## Modes

| Mode | If the table exists | If it does not |
| --- | --- | --- |
| `create` (default) | Fails | Creates it |
| `append` | Adds the rows | Fails |
| `create_append` | Adds the rows | Creates it |
| `replace` | Replaces its contents | Creates it |

`replace` works in one of two ways. If the existing columns match the data exactly, the driver
uploads the rows first, then truncates the table and commits, which keeps partitioning, clustering,
labels and the description. Otherwise it recreates the table with `CREATE OR REPLACE TABLE` before
uploading, and those properties are lost. `replace` runs SQL, so the identity must be allowed to run
jobs.

Views, external tables and snapshots cannot be ingested into, in any mode.

## Choosing the target

Python's `catalog_name` and `db_schema_name` arguments select the project and dataset, instead of
the current ones. A cursor remembers them. Pass an empty string to return to the defaults, or use a
new cursor.

In the ADBC API, [options](OPTIONS.md#bulk-ingest) name the target and the mode. Setting a SQL query
on the statement clears the target.

## When an ingest fails

The rows are committed together or not at all, but creating, truncating or recreating the table is a
separate step:

| Mode | What a failure can leave behind |
| --- | --- |
| `create` | An empty new table. To retry, use `append` or drop the table. |
| `append` | Nothing. |
| `create_append` | An empty new table, which the next attempt appends to. |
| `replace` | An empty table, if the failure came after truncating or recreating it. |

The driver checks its configuration and the first batch that has rows before it touches the table,
so most mistakes fail without side effects.

If the connection breaks during the commit itself, the error can say that the outcome is unknown.
Check the table before retrying, or you may write every row twice.

Temporary failures are retried without duplicating rows. An interrupted upload continues where it
stopped, if BigQuery accepts rows again within about a minute, or within four attempts if those take
longer. Every append that is accepted starts the limit again, so a long ingest survives many
interruptions.

An upload also counts as interrupted if BigQuery does not answer for five minutes. If it accepts no
more rows, the ingest fails after at most about 11 minutes of silence, or 20 minutes if the
connection keeps breaking. The calls that open, finish and commit the upload give up after a minute.

The driver waits up to about three minutes for a new table to become visible to Storage Write. Each
time BigQuery answers that it does not find the table, the limits above start again.

A cancel stops the upload and commits nothing. It comes too late once the commit is sent. The driver
then waits for the answer, but does not send the commit again if there is none, and the error says
that the outcome is unknown. Once a `replace` starts to empty the table, a cancel has no effect,
because stopping there would leave the table empty.

## Appending to an existing table

- Columns are matched by name, ignoring case and order.
- A column missing from the data takes its default value, or else NULL, or an empty array if it is
  repeated. A `REQUIRED` column must be in the data, even if it has a default.
- A column that the table lacks, or one of another type, returns `ALREADY_EXISTS`, the status ADBC
  specifies for a schema mismatch. The message names each column at fault.
- Decimals must fit the column's precision and scale, and strings and bytes its maximum length.
  Storage Write would round or accept them, so the driver checks each value and reports the first
  row that does not fit.
- A column of Arrow type `Null`, which PyArrow infers when every value is `None`, takes the type of
  the table's column.
- Strings can fill `JSON` and `GEOGRAPHY` columns, as JSON text and well-known text (WKT).
- If someone changes the table's schema during an ingest, the ingest can fail.

## Creating a table

The Arrow schema decides the columns. Fields marked as not nullable become `REQUIRED`.
[`BIGQUERY:type` metadata](TYPES.md#choosing-a-bigquery-type) selects types that Arrow lacks, such
as `JSON`:

```python
field = pa.field("doc", pa.string(), metadata={"BIGQUERY:type": "JSON"})
data = pa.table({"doc": ['{"a": 1}']}, schema=pa.schema([field]))
cursor.adbc_ingest("documents", data, mode="create")
```

`BIGQUERY:max_length`, `BIGQUERY:precision` and `BIGQUERY:scale` declare the size of a string, bytes
or decimal column. For partitioning or clustering, create the table with SQL and use `append`.

Arrow types map as they do for [query parameters](PARAMETERS.md#type-mapping), with two exceptions:

- `UInt64` returns `NOT_IMPLEMENTED`, because `INT64` cannot hold all its values. Cast it to `Int64`
  or `Decimal128(20, 0)`.
- `Null` needs an existing table to take its type from. Cast the column to create one.

Arrow maps have no BigQuery type. Ingest them as a list of key and value structs.

## Limits of Storage Write

- **Column names** must start with an ASCII letter or underscore, contain only ASCII letters, digits
  and underscores, and be at most 300 characters long. Storage Write cannot append to a table that
  has a more flexible name at any level, so such a table returns `NOT_IMPLEMENTED`.
- **A row** must fit in one request, together with the schema. Requests are limited to 10 MB.
- **Arrays** cannot contain NULL, and a NULL array is stored as an empty one.
- **`RANGE` values** need a start before their end at microsecond precision. A NULL bound is
  unbounded. For `RANGE<DATETIME>`, bounds after `3600-12-31 23:59:59.999999` are rejected.
- **A NULL struct** can have nullable scalar fields. If it has required or repeated fields at any
  level, Storage Write may reject it.
- **`ARRAY<TIMESTAMP>`** cannot be written and returns `NOT_IMPLEMENTED`. An append can leave such a
  column out. To fill it, ingest the timestamps as `ARRAY<STRUCT<ts TIMESTAMP>>` into a staging
  table and convert them:

  ```sql
  INSERT INTO target (id, ts)
  SELECT id, ARRAY(SELECT item.ts FROM UNNEST(ts) AS item WITH OFFSET AS pos ORDER BY pos)
  FROM staging
  ```

Temporary tables (`adbc.ingest.temporary=true`) and load jobs (`bigquery.bulk_ingest.method=load`)
return `NOT_IMPLEMENTED`.

## Dry run

With `bigquery.query.dry_run=true`, an ingest checks the configuration, the target, the mode and the
schema, returns zero and keeps the data bound. It does not look at the values.
