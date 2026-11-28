# Driver Foundry validation

The [Driver Foundry suite](https://github.com/adbc-drivers/validation) tests queries, types,
metadata, parameter binding and ingestion against the native library in an installed Python wheel.

## Run the suite

From the repository root, set the project for both offline and live commands. Collection and
query inspection use the locked Python environment and need no credentials.

```sh
export BIGQUERY_ADBC_INTEGRATION_TEST_GCP_PROJECT=my-test-project
cargo test --locked --test clients foundry::collection_matches_baseline -- --ignored
cargo test --locked --test clients foundry::show_queries -- --ignored
```

Live runs need Rust, uv and Application Default Credentials with dataset and job access.

```sh
cargo test --locked --test clients foundry::suite_passes -- --ignored
PYTEST_ADDOPTS='-k ingest' cargo test --locked --test clients foundry::suite_passes -- --ignored
```

The [runner](../../tests/clients/foundry.rs) rebuilds and installs the wheel, creates two datasets
in one project and removes them after pytest. Run one invocation per checkout because the wheel and
environment are shared.

## Coverage and baselines

[Collection](collection_baseline.txt) and [skip](skip_baseline.txt) baselines track the full suite.
Expected skips include unsupported output types, CHECK and UNIQUE constraints, and temporary
ingest tables. Approximate row counts may lag writes. The [Python suite](../../python/tests/test_bigquery.py)
covers switching projects.

Filtered runs skip the baseline checks. After reviewing an intended change, regenerate both
baselines with a successful, unfiltered live run.

```sh
ADBC_FOUNDRY_REGENERATE_COLLECTION_BASELINE=1 \
ADBC_FOUNDRY_REGENERATE_SKIP_BASELINE=1 \
    cargo test --locked --test clients foundry::suite_passes -- --ignored
```

For a collection-only change, set just `ADBC_FOUNDRY_REGENERATE_COLLECTION_BASELINE=1` and run
`foundry::collection_matches_baseline`. To validate the fixture metadata offline:

```sh
uv run --project integration/foundry-validation --locked python -m pytest \
    integration/foundry-validation/tests/test_query.py::TestQuery::test_lint_query
```
