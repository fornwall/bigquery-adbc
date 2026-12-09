# Bulk ingest

Bulk ingest writes Arrow data to a table without SQL. It uses BigQuery's Storage Write API, and all
rows of one ingest become visible together.

```python
import pyarrow as pa
from bigquery_adbc import dbapi

data = pa.table({"id": [1, 2, 3], "name": ["a", "b", "c"]})

with dbapi.connect("bigquery:///my-project?DatasetId=my_dataset", autocommit=True) as connection:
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

Python's `catalog_name` and `db_schema_name` arguments select the project and dataset. Without them,
the current project and dataset apply. In the ADBC API these are the options
`adbc.ingest.target_table`, `adbc.ingest.target_catalog`, `adbc.ingest.target_db_schema` and
`adbc.ingest.mode`. Setting a SQL query on a statement clears the targets.

A cursor remembers the last `catalog_name` and `db_schema_name` you passed. Pass an empty string to
return to the defaults, or use a new cursor.

## When an ingest fails

The rows of one ingest are committed together or not at all. Creating, truncating or recreating the
table is a separate step, so a failed ingest can still leave its mark:

| Mode | What a failure can leave behind |
| --- | --- |
| `create` | An empty new table. To retry, use `append` or drop the table. |
| `append` | Nothing. |
| `create_append` | An empty new table, which the next attempt appends to. |
| `replace` | An empty table, if the failure came after truncating or recreating it. |

The driver checks the first batch that has rows before it touches the table, so most mistakes in the
data fail without side effects.

If the connection breaks during the commit itself, the driver cannot tell whether the rows were
written. The error then says that the outcome is unknown. Check the table before retrying, or you
may write every row twice.

Temporary failures are retried without duplicating rows. Every request carries its position in the
stream, and one that is not answered within five minutes is sent again at the same position. Other
Storage Write calls give up after a minute. A table that was just created can take a while to become
visible to Storage Write, and the driver waits for up to about three minutes.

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
  and underscores, and be at most 300 characters long. BigQuery tables can have more flexible names,
  but Storage Write refuses to append to a table that has one at any level, so the driver returns
  `NOT_IMPLEMENTED` for such a table.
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

With `bigquery.query.dry_run=true`, an ingest checks the target, the mode and the schema, returns
zero and keeps the data bound. It does not look at the values.
