# bigquery-adbc

bigquery-adbc is a Rust driver for Google BigQuery. It runs GoogleSQL queries, returns Apache Arrow
results, and writes Arrow batches to BigQuery through the Storage Write API. It implements the
Arrow Database Connectivity (ADBC) 1.0 and 1.1 C interfaces and ships Python wheels for Linux
(glibc 2.28+), macOS 12+ and Windows.

The driver is experimental and AI-generated, with no reported production use. The
[Go BigQuery ADBC driver](https://github.com/adbc-drivers/bigquery/tree/main/go) is an established alternative.

## Run a query from Python

Install the package with PyArrow in a Python 3.11+ environment. For local development, sign in
with Application Default Credentials.

```sh
python -m pip install "bigquery-adbc[dbapi]"
gcloud auth application-default login
```

Use a project where your account can run BigQuery jobs.

```python
from bigquery_adbc import dbapi

with dbapi.connect("bigquery:///my-project", autocommit=True) as connection:
    with connection.cursor() as cursor:
        cursor.execute("SELECT 1 AS n")
        print(cursor.fetchone())  # (1,)
```

Use `fetch_arrow_table()` to read the result as Arrow. The DB-API default opens a transaction
when needed. Set `autocommit=True` for independent queries and bulk ingestion.

## Using the driver

- [Python](python/README.md) covers connection options, parameters, ingestion and the low-level API.
- [Native library](CONTRIBUTING.md#native-library) covers installation and loading from C or C++.
  There are runnable [C, Python and Rust examples](examples).
- [dbt](docs/DBT.md) explains how to run an existing project with the patched `dbt-bigquery-adbc` binary.
- [Driver reference](docs/REFERENCE.md) lists options, Arrow types, metadata, transactions and errors.
  See also the [known limitations](docs/LIMITATIONS.md) and [Go driver differences](docs/GO-DRIVER-COMPARISON.md).

## Development

See [Contributing](CONTRIBUTING.md) for builds and tests, [Architecture](docs/ARCHITECTURE.md)
for the code layout and the [changelog](CHANGELOG.md) for release notes.
Benchmarks cover [runtime performance](docs/PERFORMANCE.md) and [library size](docs/BINARY-SIZE.md).
Report vulnerabilities through the [security policy](SECURITY.md).

## License

[Apache License 2.0](LICENSE). See [NOTICE](NOTICE) for attribution and
[distribution packaging](CONTRIBUTING.md#distribution-packaging) for third-party licenses.
