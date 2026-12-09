# bigquery-adbc

A driver for Google BigQuery that returns query results as [Apache Arrow](https://arrow.apache.org/)
data and loads Arrow data into tables. It implements [ADBC](https://arrow.apache.org/adbc/) (Arrow
Database Connectivity), so it works from Python, Rust, C and any other language with an ADBC driver
manager.

```sh
gcloud auth application-default login
python -m pip install "bigquery-adbc[dbapi]"
```

```python
import pyarrow as pa
from bigquery_adbc import dbapi

uri = "bigquery:///my-project?DatasetId=my_dataset"
with dbapi.connect(uri, autocommit=True) as connection, connection.cursor() as cursor:
    cursor.adbc_ingest("people", pa.table({"id": [1, 2], "name": ["Ada", "Alan"]}), mode="create")

    cursor.execute("SELECT name FROM people WHERE id = ?", (1,))
    print(cursor.fetch_arrow_table())
```

Replace `my-project` with a Google Cloud project where you may run BigQuery jobs, and `my_dataset`
with a dataset in it.

**The driver is experimental and AI-generated, with no reported production use.** Its interfaces can
change between minor versions. The [Go
driver](https://github.com/adbc-drivers/bigquery/tree/main/go) is an established alternative, and
[this comparison](docs/GO-DRIVER-COMPARISON.md) describes the differences.
[Limitations](docs/LIMITATIONS.md) lists what is missing or has not been tested.

## Python

The package needs Python 3.11 or newer. There are wheels for Linux (glibc 2.28 or newer, x86-64 and
ARM), macOS 12 or newer on Apple Silicon, and Windows on x86-64.

`autocommit=True` makes each statement take effect by itself. Without it, the connection starts a
[transaction](docs/TRANSACTIONS.md) that you have to commit. The [Python guide](python/README.md)
has more.

## Rust

```toml
[dependencies]
bigquery-adbc = { version = "0.8", default-features = false }
```

The library is named `adbc_driver_bigquery`. Its default features add the C ABI, which Rust
programs don't need.

```rust
use adbc_driver_bigquery::BigQueryDatabase;

let connection = BigQueryDatabase::open("bigquery:///my-project")?.connect()?;
for batch in connection.query("SELECT 1 AS n")? {
    println!("{:?}", batch?.columns());
}
```

The [crate documentation](https://docs.rs/bigquery-adbc) covers authentication, parameters,
ingestion, transactions and use from async code.

## C and other languages

[Releases](https://github.com/fornwall/bigquery-adbc/releases) include the shared library and a
driver manifest for each platform. [Using the C library](docs/NATIVE.md) explains how to load it.

## dbt and DuckDB

[`dbt-bigquery-adbc`](docs/DBT.md) is a build of dbt that uses this driver. It runs existing dbt
projects and can be installed beside the standard dbt.

[DuckDB](docs/DUCKDB.md) can query BigQuery tables and write to them through the driver.

## Documentation

- [Connecting and authenticating](docs/AUTHENTICATION.md)
- [Queries and results](docs/QUERIES.md) and [query parameters](docs/PARAMETERS.md)
- [Bulk ingest](docs/INGEST.md)
- [Errors and troubleshooting](docs/ERRORS.md)
- [Everything else](docs/REFERENCE.md), including types, metadata, transactions and all options
- [Example programs](examples) in C, Python and Rust
- [Changelog](CHANGELOG.md)

To work on the driver, start with [contributing](CONTRIBUTING.md). Report vulnerabilities through
the [security policy](SECURITY.md).

## License

[Apache License 2.0](LICENSE). [NOTICE](NOTICE) has attributions, and release packages include the
[licenses of their dependencies](docs/MAINTAINING.md#packaging).
