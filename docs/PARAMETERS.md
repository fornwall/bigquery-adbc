# Query parameters

Write `?` for each value and pass a tuple, or write `@name` and pass a dictionary.

```python
cursor.execute("SELECT * FROM my_dataset.users WHERE age > ? AND country = ?", (30, "SE"))

cursor.execute("SELECT * FROM my_dataset.users WHERE age > @age", {"age": 30})

# A list binds an ARRAY.
cursor.execute("SELECT * FROM my_dataset.users WHERE id IN UNNEST(?)", ([1, 2, 3],))
```

BigQuery does not accept parameters in place of table or column names.

## Running a query once per row

Binding Arrow data runs the statement once for each row, with one column per parameter.

```python
import pyarrow as pa

rows = pa.table({"id": [1, 2], "name": ["a", "b"]})
cursor.execute("SELECT ? AS id, ? AS name", rows)
print(cursor.fetchall())  # [(1, 'a'), (2, 'b')]
```

- A query that returns rows runs the first parameter row before `execute` returns, and the rest, in
  order, as you read the result. This includes `CALL`. All executions must produce the same schema.
- For such a query, `execute` also reads the data until it knows whether a second row follows. It
  waits for a stream that delivers that row later. If the stream fails there, so does `execute`,
  although the first row was executed.
- DML, DDL and queries with a destination table run every parameter row before `execute` returns.
- If a row fails, the error says which one and how many earlier rows were executed. Those are not
  undone, unless you run them in a [transaction](TRANSACTIONS.md) and roll back.
- Data without rows runs nothing. It returns an empty result and a count of zero.

Each row is a separate query. To load data, use [bulk ingest](INGEST.md).

## Choosing between `?` and `@name`

A statement uses one style at a time. `bigquery.query.parameter_mode` selects `positional`, the
default, or `named`. The portable option `adbc.statement.bind_by_name` is the same setting as a
boolean.

Python's DB-API switches to named mode when you pass a dictionary and back when you pass a tuple. It
does not switch for Arrow data, which uses whatever mode the cursor is in. Use a new cursor, or set
the option yourself to bind Arrow columns by name:

```python
from bigquery_adbc import StatementOptions

cursor.adbc_statement.set_options(**{StatementOptions.QUERY_PARAMETER_MODE: "named"})
cursor.execute("SELECT @id AS id, @name AS name", rows)
```

Names ignore ASCII case, must be unique, and can be at most 127 characters long. BigQuery ignores a
bound parameter that the query does not use.

## Binding again

An execution uses up its binding, except a dry run or schema discovery, which keep it for the next
execution of the same query. Python's `cursor.execute(sql, values)` binds each time. In the low-level
API, executing again without binding returns `INVALID_STATE`.

`AdbcStatementGetParameterSchema`, which is `cursor.adbc_prepare(sql)` in Python, asks BigQuery what
types it infers for the placeholders.

## NULL

Python's `None` binds as a `STRING` NULL, which BigQuery rejects where it needs another type. Say
which type you mean in SQL or on the Arrow field:

```python
cursor.execute("SELECT CAST(? AS INT64) AS n", (None,))

field = pa.field("n", pa.null(), metadata={"BIGQUERY:type": "INT64"})
cursor.execute("SELECT ? AS n", pa.table({"n": pa.nulls(1)}, schema=pa.schema([field])))
```

`BIGQUERY:type` can name any scalar type here. For a NULL array or struct, bind a null of the Arrow
list or struct type.

## Empty lists

An empty Python list binds as an empty `ARRAY<STRING>`, which BigQuery does not cast to an array of
another type. Where it needs one, bind a typed Arrow list:

```python
ids = pa.array([[]], pa.list_(pa.int64()))
cursor.execute("SELECT 1 IN UNNEST(?)", pa.table({"ids": ids}))
```

## Type mapping

The Arrow type of a column decides the parameter's BigQuery type. `BIGQUERY:type` field metadata
[refines it](TYPES.md#choosing-a-bigquery-type).

| Arrow type | BigQuery type |
| --- | --- |
| `Int8` to `Int64`, `UInt8` to `UInt64` | `INT64`. A `UInt64` value above the `INT64` range is rejected. |
| `Float16`, `Float32`, `Float64` | `FLOAT64`, converted exactly |
| `Decimal32` to `Decimal256` | [`NUMERIC` or `BIGNUMERIC`](TYPES.md#decimals) |
| `Boolean` | `BOOL` |
| `Utf8`, `LargeUtf8`, `Utf8View` | `STRING`, or `JSON` or `GEOGRAPHY` by annotation |
| `Binary`, `LargeBinary`, `BinaryView`, `FixedSizeBinary` | `BYTES` |
| `Date32`, `Date64` | `DATE`. A `Date64` value must be a whole day. |
| `Time32`, `Time64` | `TIME` |
| `Timestamp` with a time zone | `TIMESTAMP` |
| `Timestamp` without a time zone | `DATETIME` |
| `Interval`, `Duration` | `INTERVAL`. A duration becomes the time part. |
| `List` and the other list types | `ARRAY`. NULL elements and lists of lists are rejected. |
| `Struct` | `STRUCT`, or `RANGE` by annotation |
| `Dictionary` with integer keys | The type of its values |
| `Null` | A [NULL](#null) |

A value outside the range of its BigQuery type returns `INVALID_DATA`. Types can be nested up to 32
levels deep.
