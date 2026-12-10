# dbt integration tests

This dbt project tests the driver with models, seeds, snapshots, tests and adapter operations that
run against BigQuery. `run.py` builds [dbt with this driver](../../tools/dbt-build/README.md), runs
the project and checks the resulting tables.

It can also run the project with a driver of dbt's own and compare the results. dbt has two: one
from ADBC Driver Foundry, which it uses by default, and one that it calls canonical.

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
| `--compare` | Run the project with this driver and with dbt's canonical one, and compare tables, metadata and what `dbt show` prints. `--compare foundry` compares with the Foundry driver. |
| `--driver NAME` | Run the project only with dbt's `canonical` or `foundry` driver |
| `--dbt-archive PATH` | Use this build of dbt instead of making one. A release build also tests the download of the driver. |
| `--keep-datasets` | Keep the datasets for inspection. Delete them yourself afterwards. |

| Environment variable | Meaning | Default |
| --- | --- | --- |
| `DBT_BIGQUERY_LOCATION` | Location of the datasets | `US` |
| `DBT_BIGQUERY_GCS_BUCKET` | Bucket for the Python model's source | `<project>-adbc-scratch` |
| `DBT_BIGQUERY_COMPUTE_REGION` | Dataproc region | `us-central1` |
| `DBT_BIGQUERY_DATAPROC_CLUSTER` | A cluster that does not exist, to test a refused submission | `bigquery-adbc-integration-absent-cluster` |

Each run creates its own datasets, named `bigquery_adbc_integration_<run>_<driver>`, and deletes
them when it ends, also after a failure or Ctrl-C. Each phase is one dbt command, which leaves its
log and artifacts in `integration/dbt/target/<driver>/<phase>/`.

The tests of the runner itself need no credentials:

```sh
uv run --directory integration/dbt --locked python -m unittest -q -b test_run
```

## Coverage

The project holds what reaches the driver: seeds, incremental models, snapshots, contracts,
descriptions, materialized views, authorized views and partition copies. It leaves SQL that the
driver only passes on to dbt's own tests.

[run.py](run.py) lists the phases and how many nodes each must run. [checks.py](checks.py) reads the
results back without the tested driver: column types, row counts, descriptions, grants, and the
labels, timeouts and statistics of the jobs. The suite reads results both as REST pages and with
Storage Read, uploads a Python model to Cloud Storage and has Dataproc refuse to run it. Only mock
tests cover a Python model that runs.

[compare.py](compare.py) accepts one difference: dbt's drivers lose the precision and scale of a
seed's decimal column. The [adapter macro](macros/adapter_surface.sql) skips its REST pagination
check with dbt's drivers, because dbt exits when the canonical one converts a non-null STRING from a
REST page.

## Benchmarks

[benchmark.py](benchmark.py) compares the build times of the drivers, and
[benchmark_metadata.py](benchmark_metadata.py) the speed of BigQuery's metadata views. Commands and
results are in the [performance guide](../../docs/PERFORMANCE.md#dbt-builds).
