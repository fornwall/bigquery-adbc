# bigquery-adbc

An [ADBC](https://arrow.apache.org/adbc/) (Arrow Database Connectivity) driver for Google BigQuery.
Python, dbt, DuckDB and other ADBC clients use it to run queries, which return
[Apache Arrow](https://arrow.apache.org/) data, and to load Arrow data into tables. C and any other
language with an ADBC driver manager can load it too.

```sh
gcloud auth application-default login
python -m pip install "bigquery-adbc[dbapi]"
```

```python
import pyarrow as pa
from bigquery_adbc import dbapi

data = pa.table({"id": [1, 2], "name": ["Ada", "Alan"]})

with dbapi.connect(project="my-project", dataset="my_dataset", autocommit=True) as connection:
    with connection.cursor() as cursor:
        cursor.adbc_ingest("people", data, mode="create")

        cursor.execute("SELECT name FROM people WHERE id = ?", (1,))
        print(cursor.fetch_arrow_table())
```

Replace `my-project` with a Google Cloud project where you may run BigQuery jobs, and `my_dataset`
with a dataset in it.

**The driver is experimental and AI-generated, with no reported production use.** Its interfaces can
change between minor versions. The
[Go driver](https://github.com/adbc-drivers/bigquery/tree/main/go) is an established alternative, and
[this comparison](docs/GO-DRIVER-COMPARISON.md) describes the differences.
[Limitations](docs/LIMITATIONS.md) lists what is missing or has not been tested.

## Python

The package needs Python 3.11 or newer. There are wheels for Linux (glibc 2.28 or newer, x86-64 and
ARM), macOS 12 or newer on Apple Silicon, and Windows on x86-64 and ARM.

`autocommit=True` makes each statement take effect by itself. Without it, the connection starts a
[transaction](docs/TRANSACTIONS.md) that you have to commit. The [Python guide](python/README.md)
has more.

## dbt and DuckDB

[`dbt-bigquery-adbc`](docs/DBT.md) is a build of dbt that uses this driver. It runs existing dbt
projects and can be installed beside the standard dbt.

[DuckDB](docs/DUCKDB.md) can query BigQuery tables and write to them through the driver.

## C and other languages

[Releases](https://github.com/fornwall/bigquery-adbc/releases) include the shared library and a
driver manifest for each platform. [Using the C library](docs/NATIVE.md) explains how to load it.

## Rust

This project is strictly an ADBC driver. It is also published as a
[crate](https://docs.rs/bigquery-adbc), for programs that are written against the traits of
[adbc_core](https://docs.rs/adbc_core). To query BigQuery from a Rust program, use Google's own
[client library](https://docs.rs/google-cloud-bigquery) instead.

```toml
bigquery-adbc = { version = "0.10", default-features = false }
```

Without its default features, the crate leaves out the C interface, which would turn off the `log`
and `tracing` crates in release builds of the whole program. Either way, it pins `idna_adapter` to a
version that supports only ASCII host names.

## Documentation

- [Connecting and authenticating](docs/AUTHENTICATION.md)
- [Queries and results](docs/QUERIES.md) and [query parameters](docs/PARAMETERS.md)
- [Bulk ingest](docs/INGEST.md)
- [Errors and troubleshooting](docs/ERRORS.md)
- [Everything else](docs/REFERENCE.md), including types, metadata, transactions and all options
- [Example programs](examples)
- [Changelog](CHANGELOG.md)

To work on the driver, start with [contributing](CONTRIBUTING.md). Report vulnerabilities through
the [security policy](SECURITY.md).

## License

[Apache License 2.0](LICENSE). [NOTICE](NOTICE) has attributions, and release packages include the
[licenses of their dependencies](docs/MAINTAINING.md#packaging).
