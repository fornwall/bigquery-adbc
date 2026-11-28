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

## Connect through DuckDB

The extension reads `profile://bq` from `bq.toml` on `ADBC_PROFILE_PATH`. The profile sets
database options before the connection opens. Point `driver` at the shared library.

```toml
profile_version = 1
driver = "/absolute/path/to/libadbc_driver_bigquery.so"

[Options]
uri = "bigquery:///my-project"
"bigquery.dataset_id" = "my_dataset"
```

```sql
SELECT * FROM read_adbc('profile://bq', 'SELECT 1 AS n');
ATTACH 'profile://bq' AS bq (TYPE adbc, DELIMITER '``');
```

Use the backtick delimiter so BigQuery recognizes quoted table names. A failed lookup can surface
as a missing table even when permissions or types caused the failure. Whole-catalog listings and
spelling suggestions can issue a remote query per table. `SET catalog_error_max_schemas = 0`
disables that search for suggestions.

Attached-table scans send `SELECT *`. Put filters and projections in `read_adbc` to run them in
BigQuery. Refresh cached schemas with `CALL adbc_clear_cache()`. Writes use autocommit and the
profile's project. A DuckDB rollback cannot undo writes that have reached BigQuery.
