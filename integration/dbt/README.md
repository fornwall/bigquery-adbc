# dbt integration tests

This dbt project tests the driver with models, seeds, snapshots, tests and adapter operations that
run against BigQuery. `run.py` builds [dbt with this driver](../../tools/dbt-build/README.md), runs
the project and checks the resulting tables.

It can also run the project with dbt's own driver and compare the results. dbt has two: one from
ADBC Driver Foundry, which it uses by default, and one that it calls canonical. The comparison uses
the canonical driver unless `DBT_ADBC_BIGQUERY_USE_FOUNDRY=1` is set.

## Running

You need Rust, uv and `protoc`, and [Application Default Credentials](../../docs/AUTHENTICATION.md)
that may create datasets, run jobs, and read, write and delete objects in a Cloud Storage bucket.
The first run builds dbt, which takes a while. From the repository root:

```sh
export BIGQUERY_ADBC_INTEGRATION_TEST_GCP_PROJECT=my-test-project
uv run --directory integration/dbt --locked run.py
```

| Option | Meaning |
| --- | --- |
| `--compare` | Run the project with this driver and with dbt's, and compare tables and metadata |
| `--upstream-adbc` | Run the project with dbt's driver only |
| `--dbt-archive PATH` | Use this build of dbt instead of making one. A release build also tests the download of the driver. |
| `--keep-datasets` | Keep the datasets for inspection. Delete them yourself afterwards. |

| Environment variable | Meaning | Default |
| --- | --- | --- |
| `DBT_BIGQUERY_LOCATION` | Location of the datasets | `US` |
| `DBT_BIGQUERY_GCS_BUCKET` | Bucket for the Python model's source | `<project>-adbc-scratch` |
| `DBT_BIGQUERY_COMPUTE_REGION` | Dataproc region | `us-central1` |
| `DBT_BIGQUERY_DATAPROC_CLUSTER` | A cluster that does not exist, to test a refused submission | `bigquery-adbc-integration-absent-cluster` |

Each run creates its own datasets, named `bigquery_adbc_integration_<run>_<mode>`, and deletes them
when it ends, also after a failure or Ctrl-C. Logs are in `integration/dbt/logs/`, and dbt's
artifacts for each phase in `integration/dbt/target/<mode>/phases/`.

The tests of the runner itself need no credentials:

```sh
uv run --directory integration/dbt --locked python -m unittest -q -b test_run
```

## Coverage

[coverage.json](coverage.json) lists the nodes that are expected to run. The suite checks compiled
SQL, table contents, types, partitioning, labels and adapter responses, and reads results both as
REST pages and with Storage Read. It covers authorized views, partition copies, an upload to Cloud
Storage and a refused Dataproc submission. It does not run a Python model to completion. Only mock
tests cover that.

The comparison accepts three differences of the canonical driver:

- It loses the precision and scale of the seed column with a parameterized decimal type.
- It can show a RANGE value but cannot build a model with a RANGE column, so the
  [shared model](models/known_issues/known_issues_current_range.sql) casts the value to STRING.
- dbt exits when that driver converts a non-null STRING from a REST page, so the
  [adapter macro](macros/exotic/adapter_surface.sql) skips the pagination check for it.

## Benchmarks

[benchmark.py](benchmark.py) compares the build times of the drivers, and
[benchmark_metadata.py](benchmark_metadata.py) the speed of BigQuery's metadata views. Commands and
results are in the [performance guide](../../docs/PERFORMANCE.md#dbt-builds).
