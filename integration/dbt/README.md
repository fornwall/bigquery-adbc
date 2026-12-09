# dbt BigQuery integration tests

This dbt project exercises the BigQuery driver with real models, seeds, snapshots, tests and
adapter operations. The runner can execute the same project with dbt's canonical driver and
compare warehouse data and metadata.

## Run the suite

From the repository root, install Rust, uv and `protoc`. Configure Application Default
Credentials with dataset and job access and read, write and delete access to the scratch bucket.

```sh
export BIGQUERY_ADBC_INTEGRATION_TEST_GCP_PROJECT=my-test-project
cargo test --locked --test clients dbt -- --ignored
uv run --directory integration/dbt --locked run.py --compare
```

The runner builds [patched dbt](../../tools/dbt-build/README.md) and checks which driver it loads.
Use `--upstream-adbc` to run only the canonical driver, or dbt's Foundry driver if
`DBT_ADBC_BIGQUERY_USE_FOUNDRY=1` is set. Use `--dbt-archive PATH` to test an existing build.
Release archives exercise the first-use driver download.

| Setting | Default |
| --- | --- |
| `DBT_BIGQUERY_LOCATION` | `US` |
| `DBT_BIGQUERY_SCHEMA` | Starts with `bigquery_adbc_integration_`, suffixed by run mode. Overrides must keep the prefix. |
| `DBT_BIGQUERY_GCS_BUCKET` | `<project>-adbc-scratch` |
| `DBT_BIGQUERY_COMPUTE_REGION` | `us-central1` |
| `DBT_BIGQUERY_DATAPROC_CLUSTER` | `bigquery-adbc-integration-absent-cluster`. Use a nonexistent cluster to exercise submission failure. |

Successful runs delete their datasets unless given `--keep-datasets`. Failed or interrupted
runs keep them for inspection. The next run can drop them. Logs are in `integration/dbt/logs/`
and phase artifacts in `integration/dbt/target/<mode>/phases/`.

## Coverage

[coverage.json](coverage.json) lists the expected nodes. The suite checks compiled artifacts,
warehouse contents, types, partitioning, labels and adapter responses. It exercises forced REST
pagination, Storage Read, authorized views, partition copies, a Cloud Storage upload and a
rejected Dataproc submission. Successful Python models have mock coverage only.

The comparison allows the canonical driver to lose precision and scale on the parameterized
decimal seed column. Two fixtures also account for canonical-driver behavior:

- The canonical driver can show a RANGE value but cannot build a model with a RANGE column.
  The [shared model](models/known_issues/known_issues_current_range.sql) casts it to STRING.
- Forced REST conversion of a non-null STRING exits the canonical dbt process. The
  [adapter macro](macros/exotic/adapter_surface.sql) skips that pagination check in canonical mode.

For offline runner tests, use:

```sh
uv run --directory integration/dbt --locked \
  python -m unittest discover -s ../../tests/harness -p test_dbt_runner.py -q -b
```

## Benchmarks

[benchmark.py](benchmark.py) times builds with alternating drivers on generated datasets, all on
the patched dbt build this suite uses.
[benchmark_metadata.py](benchmark_metadata.py) compares BigQuery metadata views. Commands,
workload settings and recorded results are in the [performance guide](../../docs/PERFORMANCE.md#live-dbt-workload).
