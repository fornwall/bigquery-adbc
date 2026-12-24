# Driver Foundry validation

The [Driver Foundry suite](https://github.com/adbc-drivers/validation) tests queries, types,
metadata, parameter binding and ingestion through the ADBC driver manager.

## Run the suite

Use Rust, uv and Application Default Credentials with permission to manage datasets and run jobs.
The run creates two datasets and drops them when it ends, also after Ctrl-C. From the repository root:

```sh
export BIGQUERY_ADBC_INTEGRATION_TEST_GCP_PROJECT=my-test-project
scripts/run-client-tests.sh foundry
scripts/run-client-tests.sh foundry -k ingest
```

The query fixtures can be checked and printed without credentials:

```sh
uv run --directory integration/foundry-validation --locked pytest -k test_lint_query
uv run --directory integration/foundry-validation --locked pytest --show-queries -s
```

## BigQuery expectations

[bigquery.py](tests/bigquery.py) declares what the driver supports and leaves out upstream's cases for
types that BigQuery lacks. The files in [queries](queries/bigquery) replace the parts of upstream's
cases that need GoogleSQL or other results, and add cases for BigQuery's own types.

A skipped test [fails](tests/conftest.py), except those for CHECK and UNIQUE constraints, which
BigQuery lacks, and for ingesting into temporary tables, which the driver does not support. A
[Rust live test](../../tests/bigquery/connection.rs) covers switching projects.
