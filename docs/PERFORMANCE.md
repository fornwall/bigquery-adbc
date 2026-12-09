# Driver benchmarks

The Rust benchmarks measure CPU work and allocations in the driver. The live benchmarks measure
elapsed time against BigQuery, including network and service time. [Release library size](BINARY-SIZE.md)
records the runtime cost of the size-optimized build.

## Local benchmarks

Run from the repository root using the pinned toolchain.

| Harness | Command | Measures |
| --- | --- | --- |
| REST rows | `cargo bench --locked --features benchmark --bench rest_rows` | Decode a page of JSON, then convert its rows to Arrow. |
| Query results | `cargo bench --locked --features benchmark --bench query_result` | Plan a query, serialize its request, decode its response and drain its reader. Also measures dbt option getters. |
| Ingest normalization | `cargo bench --locked --features benchmark --bench normalize` | Validate and convert Arrow inputs, size request windows and encode appends. |
| Arrow IPC | `cargo bench --locked --features benchmark --bench ipc` | Decode Storage Read batches and encode Storage Write messages. |

Each case reports median time over seven samples, allocation calls and requested bytes. Inputs
are prepared outside the timed region. Allocation totals include intermediates freed during the
run. To compare revisions, alternate builds on the same machine and pin CPU-only cases to the
same core. Give the query benchmark several CPUs for its reader and runtime threads.

For instruction counts on Linux, use the executable path printed by Cargo. This mode repeats one
case 1,000 times and includes fixture setup.

```sh
cargo bench --locked --features benchmark --bench rest_rows --no-run
BENCH_COUNT=wide/convert/1024 perf stat -e instructions:u /path/to/rest_rows
```

The [C ABI benchmark](../benches/ffi_calls.c) times individual vtable calls without network
access. Its source includes the build command and invocation.

### dbt option read-back

Reading the authorized-view option with 256 views and two source datasets per view used 821
allocations and 177,488 requested bytes at `b704987`. The same benchmark on `f687a45` with its
fixtures added used 3,637 allocations and 546,976 bytes. Run the `dbt/authorization-get` cases in
`query_result` (Linux x86-64, Rust 1.100.0, Ryzen 9 7950X3D).

## Live dbt workload

[benchmark.py](../integration/dbt/benchmark.py) builds one partitioned base table, twelve
aggregate tables and two tests per model. Defaults are 50,000 base rows, eight threads and three
rounds with alternating driver order. Each sample starts a new dbt process and checks query jobs,
cache hits and aggregate results. Setup and dataset creation occur outside the timed build.

Configure [live test credentials](../CONTRIBUTING.md#live-tests) and a project that can create
datasets. Every driver runs on the [patched dbt build](../tools/dbt-build/build.sh) at its pinned
dbt commit, so only the driver differs. The default comparison uses dbt's Foundry driver and the
release library the build carries.

```sh
export BIGQUERY_ADBC_INTEGRATION_TEST_GCP_PROJECT=my-test-project
uv run --directory integration/dbt --locked benchmark.py
uv run --directory integration/dbt --locked benchmark.py --existing
uv run --directory integration/dbt --locked benchmark_metadata.py --include-materialized-view
```

`--existing` prepares the tables before timing. Select drivers with `--mode`, where `upstream` is
dbt's canonical driver. `--dbt-archive` reuses a build and `--local-library` swaps a saved library
into it. Adjust the workload with `--rounds`, `--models`, `--rows` and `--threads`.
`DBT_BIGQUERY_LOCATION` selects the region. Samples, driver hashes and dbt artifacts are under
`integration/dbt/logs/performance/`. The metadata benchmark compares paired `tables.get` requests
with `BASIC` and `FULL` views on the same relations.

For the build at dbt `27e9c3d174` in `US`, each build ran 13 CTAS and 26 SELECT jobs without cache
hits. Wall times below are medians and ranges of three runs per driver. Warehouse execution
overlaps across jobs.

| Dataset | Foundry `0.21.0.dev+dbt0.1.16` | bigquery-adbc |
| --- | ---: | ---: |
| Fresh | 22.94 s (22.53–27.00) | 9.46 s (9.37–9.72) |
| Existing tables | 21.44 s (21.29–21.86) | 8.82 s (8.29–9.13) |

## Reading and writing batches

In two alternating live runs with caching disabled, the [read path](REFERENCE.md#reading-large-results-through-the-storage-read-api)
made the following difference for ordered rows from
`SELECT n FROM UNNEST(GENERATE_ARRAY(1, N)) AS n ORDER BY n`:

| Rows | Storage Read | Forced REST |
| ---: | ---: | ---: |
| 120,000 | 4.35–4.97 s | 3.25–3.29 s |
| 200,000 | 4.08–4.12 s | 4.72–4.80 s |

The initial REST response took 3.1–3.2 s for 100,000 narrow rows and 8.4–8.5 s for 350,000.
Storage Read adds session setup and can read later rows that exceed the REST page limit. Reproduce
the read-path comparison with `bigquery.query.disable_query_cache=true`, toggling
`bigquery.query.use_storage_api_disabled_client` and consuming the entire stream. For a live
ingest measurement, the small-batch test times 200 batches of 1,024 rows and verifies their contents.

```sh
scripts/run-one-live-test.sh bulk_ingests_many_small_batches --nocapture
```

## Sequential databases

A closed database can pass its REST connection pool to the next database on the same driver.
With one pool per database, 50 sequential databases executed 816 million user-mode instructions
against a local keep-alive server. Reuse took 23.8 million. On live BigQuery with user ADC,
the median difference between a later database's first and second `SELECT 1` was 160 ms with a
fresh pool and 125 ms with reuse (four runs of eleven databases each, Linux x86-64).

To reproduce the baseline, make `pooled_rest_client` in [the REST client](../src/rest/client.rs)
build a new pool instead of taking an idle one. Run the local and live measurements on each build:

```sh
cargo test --locked --release --lib --no-run
perf stat -e instructions:u /path/to/test-executable --ignored --exact \
  driver::tests::lifecycle::sequential_databases_measurement
scripts/run-one-live-test.sh sequential_databases_measurement --nocapture
```
