# BigQuery ADBC driver for Python

`bigquery-adbc` connects Python to Google BigQuery through DB-API 2.0 or the low-level Arrow
Database Connectivity (ADBC) API. Wheels include the native Rust driver. The project is
experimental and AI-generated, with no reported production use.

## Install

Use Python 3.11 or newer. Install the `dbapi` extra for PyArrow, or the `pandas` extra to use
`cursor.fetch_df()`. For local authentication, configure Application Default Credentials.

```sh
python -m pip install "bigquery-adbc[dbapi]"
gcloud auth application-default login
```

Wheels cover x86-64 and ARM Linux (glibc 2.28+), Apple Silicon macOS 12+ and x86-64 Windows.
Elsewhere pip builds from source, which needs Rust. To build a checkout, run
`python -m pip install "./python[dbapi]"` from the [repository root](https://github.com/fornwall/bigquery-adbc).

## Query BigQuery

Use a project where your credentials can run jobs. Set the dataset and location in the URI if
queries need a default dataset.

```python
from bigquery_adbc import dbapi

uri = "bigquery:///my-project?DatasetId=my_dataset&Location=US"
with dbapi.connect(uri, autocommit=True) as conn:
    with conn.cursor() as cursor:
        cursor.execute("SELECT ? AS n", (7,))
        print(cursor.fetchone())  # (7,)
```

Use `fetch_arrow_table()` for an Arrow table. Each bound parameter row runs the query once.
For independent queries use `autocommit=True`. With the default `False`, call `conn.commit()`
to keep changes before leaving the connection context. BigQuery rejects permanent-table DDL
inside a transaction.

## Bulk ingestion

`adbc_ingest` writes Arrow data using the Storage Write API. Enable autocommit and select an
existing dataset. Mode `create` requires a new table.

```python
import pyarrow as pa
from bigquery_adbc import dbapi

data = pa.table({"id": [1, 2, 3]})
with dbapi.connect("bigquery:///my-project", autocommit=True) as conn:
    with conn.cursor() as cursor:
        cursor.adbc_ingest("example", data, mode="create", db_schema_name="my_dataset")
```

On a reused cursor, omitted catalog and schema arguments retain their previous values. Pass an
empty string to restore the connection default.

## Options and low-level access

`dbapi.connect()` accepts database options in `db_kwargs`, connection options in `conn_kwargs`
and a separate `autocommit` keyword. Explicit database options override URI settings. For named
parameters, pass a dictionary, as in `cursor.execute("SELECT @n", {"n": 7})`. Set other statement
options with `cursor.adbc_statement.set_options(**options)`.

The low-level `bigquery_adbc.connect()` returns an ADBC database handle. PyArrow can import
its result streams directly.

```python
import adbc_driver_manager as adbc
import bigquery_adbc
import pyarrow as pa

with (
    bigquery_adbc.connect("bigquery:///my-project") as db,
    adbc.AdbcConnection(db) as conn,
    adbc.AdbcStatement(conn) as stmt,
):
    stmt.set_sql_query("SELECT 1 AS n")
    stream, _ = stmt.execute_query()
    print(pa.RecordBatchReader.from_stream(stream).read_all())
```

The [driver reference](https://github.com/fornwall/bigquery-adbc/blob/main/docs/REFERENCE.md)
lists option names, defaults, type mappings, error statuses and diagnostics.
For wheel builds and tests, see [Contributing](https://github.com/fornwall/bigquery-adbc/blob/main/CONTRIBUTING.md#python-package).
