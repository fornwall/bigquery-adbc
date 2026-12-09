# DuckDB integration tests

These tests use DuckDB's [community ADBC extension](https://duckdb.org/community_extensions/extensions/adbc)
to query BigQuery, inspect attached tables and write data through the driver's C interface.

## Run the suite

From the repository root, use Rust, uv and Application Default Credentials with permission to
manage datasets and run jobs. The [runner](../../tests/clients/duckdb.rs) builds the library,
downloads the extension for the pinned DuckDB version, creates two labelled datasets and removes
them after pytest. Use `PYTEST_ADDOPTS` to select tests.

```sh
export BIGQUERY_ADBC_INTEGRATION_TEST_GCP_PROJECT=my-test-project
cargo test --locked --test clients duckdb -- --ignored
PYTEST_ADDOPTS=tests/test_write.py cargo test --locked --test clients duckdb -- --ignored
```

Profile and SQL helper tests run offline.

```sh
uv run --project integration/duckdb --locked python -m pytest \
    integration/duckdb/tests/test_sql.py integration/duckdb/tests/test_profiles.py
```

To use the driver from DuckDB yourself, see the [DuckDB guide](../../docs/DUCKDB.md).
