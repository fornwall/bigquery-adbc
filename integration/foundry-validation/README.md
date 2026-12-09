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

[bigquery.py](tests/bigquery.py) declares what the driver supports, and [queries](queries/bigquery)
replaces upstream's queries with GoogleSQL or gives the reason to skip one. A test that skips for
another reason [fails](tests/conftest.py). BigQuery lacks some output types, CHECK and UNIQUE
constraints, and temporary ingest tables. The [Python suite](../../python/tests/test_bigquery.py)
covers switching projects.
