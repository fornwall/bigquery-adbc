# DuckDB integration tests

These tests use DuckDB's [community ADBC extension](https://duckdb.org/community_extensions/extensions/adbc)
to query BigQuery, inspect attached tables and write data through the driver's C interface.

## Run the suite

Use Rust, uv and Application Default Credentials with permission to manage datasets and run jobs.
The run downloads the extension for the pinned DuckDB version, creates two datasets and drops them
when it ends, also after Ctrl-C. From the repository root:

```sh
export BIGQUERY_ADBC_INTEGRATION_TEST_GCP_PROJECT=my-test-project
scripts/run-client-tests.sh duckdb
scripts/run-client-tests.sh duckdb tests/test_write.py
```

To use the driver from DuckDB yourself, see the [DuckDB guide](../../docs/DUCKDB.md).
