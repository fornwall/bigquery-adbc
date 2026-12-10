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

Wheels cover x86-64 and ARM Linux (glibc 2.28+), Apple Silicon macOS 12+ and x86-64 and ARM
Windows. PyArrow has no wheels for Windows on ARM, so there the extras do not install, and only the
[low-level API](#options-and-low-level-access) works. Elsewhere pip builds from source, which needs
Rust. To build a checkout, run
`python -m pip install ".[dbapi]"` from the [repository root](https://github.com/fornwall/bigquery-adbc).

## Query BigQuery

Name a project where your credentials can run jobs. `dataset` is optional, and resolves table names
that name no dataset.

```python
from bigquery_adbc import dbapi

with dbapi.connect(project="my-project", dataset="my_dataset", autocommit=True) as conn:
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
with dbapi.connect(project="my-project", autocommit=True) as conn:
    with conn.cursor() as cursor:
        cursor.adbc_ingest("example", data, mode="create", db_schema_name="my_dataset")
```

On a reused cursor, omitted catalog and schema arguments retain their previous values. Pass an
empty string to restore the connection default.

## Options and low-level access

`dbapi.connect()` also takes `location`, and `credentials_file` for a service account key or other
JSON credentials. Pass other database options in `db_kwargs` and connection options in `conn_kwargs`.
The package has enums of the option names and values:

```python
from bigquery_adbc import AuthenticationType, DatabaseOptions, dbapi

conn = dbapi.connect(
    project="my-project",
    db_kwargs={
        DatabaseOptions.AUTHENTICATION_TYPE: AuthenticationType.TEMPORARY_ACCESS_TOKEN,
        DatabaseOptions.AUTHENTICATION_ACCESS_TOKEN: token,
    },
)
```

Instead of the keywords you can pass a connection URI, as in
`dbapi.connect("bigquery:///my-project?DatasetId=my_dataset")`. Combining a URI with the keywords
raises `ValueError`, and so does an option set both by a keyword and in `db_kwargs`. Options in
`db_kwargs` override those in a URI.

Set the options of a statement on its cursor, before running a query:

```python
from bigquery_adbc import QueryPriority, StatementOptions

cursor.adbc_statement.set_options(**{StatementOptions.QUERY_PRIORITY: QueryPriority.BATCH})
```

For named parameters, pass a dictionary, as in `cursor.execute("SELECT @n", {"n": 7})`.

The low-level `bigquery_adbc.connect()` returns an ADBC database handle. PyArrow can import
its result streams directly.

```python
import adbc_driver_manager as adbc
import bigquery_adbc
import pyarrow as pa

with (
    bigquery_adbc.connect(project="my-project") as db,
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
