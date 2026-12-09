# bigquery-adbc

An [Arrow Database Connectivity (ADBC)](https://arrow.apache.org/adbc/) driver for Google
BigQuery, written in Rust. It runs GoogleSQL queries, returns results as Apache Arrow and ingests
Arrow data through the Storage Write API. It implements ADBC 1.0 and 1.1, and ships as a Rust
crate, a C library and Python wheels for Linux (glibc 2.28+), Apple Silicon macOS 12+ and Windows.

The driver is experimental and AI-generated, with no reported production use. The
[Go BigQuery ADBC driver](https://github.com/adbc-drivers/bigquery/tree/main/go) is an
established alternative.

Credentials come from Application Default Credentials unless options select another method. For
local use, run `gcloud auth application-default login` and pick a project where you can run
BigQuery jobs.

## Python

```sh
python -m pip install "bigquery-adbc[dbapi]"
```

```python
from bigquery_adbc import dbapi

with dbapi.connect("bigquery:///my-project", autocommit=True) as connection:
    with connection.cursor() as cursor:
        cursor.execute("SELECT 1 AS n")
        print(cursor.fetchone())  # (1,)
```

Python 3.11 or newer is required. `fetch_arrow_table()` returns the result as Arrow. Without
`autocommit=True`, the DB-API opens a transaction when needed.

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

[Releases](https://github.com/fornwall/bigquery-adbc/releases) include the shared library and an
ADBC driver manifest for each platform. [Native library](docs/NATIVE.md) covers
building it and loading it through an ADBC driver manager.

## Documentation

- [Python guide](python/README.md): connection options, parameters, ingestion and the low-level API.
- [Driver reference](docs/REFERENCE.md): options, Arrow types, metadata, transactions and errors.
- [dbt](docs/DBT.md): running an existing project with the patched `dbt-bigquery-adbc` binary.
- [Limitations](docs/LIMITATIONS.md) and [differences from the Go driver](docs/GO-DRIVER-COMPARISON.md).
- [Examples](examples) in C, Python and Rust.

## Development

[Contributing](CONTRIBUTING.md) covers builds and tests, and [Architecture](docs/ARCHITECTURE.md)
the code layout. Release notes are in the [changelog](CHANGELOG.md). Measurements cover
[performance](docs/PERFORMANCE.md) and [binary size](docs/BINARY-SIZE.md). Report vulnerabilities
through the [security policy](SECURITY.md).

## License

[Apache License 2.0](LICENSE). See [NOTICE](NOTICE) for attribution and
[distribution packaging](CONTRIBUTING.md#distribution-packaging) for third-party licenses.
