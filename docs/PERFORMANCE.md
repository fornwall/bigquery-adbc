# Performance

This page records measurements of the driver and how to repeat them. The times depend on the
machine, the network and BigQuery, so use them to compare drivers or revisions, not as a promise.
[Binary size](BINARY-SIZE.md) covers the size of the library and what optimizing for size costs at
run time.

## dbt builds

The workload is one partitioned table, twelve tables that aggregate it and two tests for each model.
Every build ran 13 `CREATE TABLE AS SELECT` and 26 `SELECT` jobs, without cache hits. Both drivers
ran in the same [patched dbt](../tools/dbt-build/build.sh), at dbt commit `27e9c3d174`, in the `US`
location. The times are the median and range of three runs.

| Dataset | Foundry `0.21.0.dev+dbt0.1.16` | bigquery-adbc |
| --- | ---: | ---: |
| Fresh | 22.94 s (22.53–27.00) | 9.46 s (9.37–9.72) |
| Existing tables | 21.44 s (21.29–21.86) | 8.82 s (8.29–9.13) |

To repeat it, set up [credentials](../CONTRIBUTING.md#live-tests) and a project in which you can
create datasets.

```sh
export BIGQUERY_ADBC_INTEGRATION_TEST_GCP_PROJECT=my-test-project
uv run --directory integration/dbt --locked benchmark.py
uv run --directory integration/dbt --locked benchmark.py --existing
```

[benchmark.py](../integration/dbt/benchmark.py) uses 50,000 rows, eight threads and three rounds,
and alternates the order of the drivers. Each sample is a new dbt process. The time does not include
creating the datasets, and the script checks the jobs, cache hits and results.

| Option | Meaning |
| --- | --- |
| `--existing` | Create the tables before timing |
| `--mode` | Drivers to compare. `upstream` is dbt's canonical driver. |
| `--rounds`, `--models`, `--rows`, `--threads` | Size of the workload |
| `--dbt-archive` | Use a dbt that is already built |
| `--local-library` | Use another build of this driver |

`DBT_BIGQUERY_LOCATION` selects the location. Samples, the hashes of the drivers and dbt's artifacts
are written to `integration/dbt/logs/performance/`.

A second script compares `tables.get` requests for `BASIC` and `FULL` metadata on the same tables:

```sh
uv run --directory integration/dbt --locked benchmark_metadata.py --include-materialized-view
```

## REST and Storage Read

The driver reads a small result over REST and a large one
[through Storage Read](QUERIES.md#how-results-are-read), which needs some time to set up. These are
the ranges of two live runs that alternated between the two, for
`SELECT n FROM UNNEST(GENERATE_ARRAY(1, N)) AS n ORDER BY n` without the query cache:

| Rows | Storage Read | REST only |
| ---: | ---: | ---: |
| 120,000 | 4.35–4.97 s | 3.25–3.29 s |
| 200,000 | 4.08–4.12 s | 4.72–4.80 s |

The first REST response alone took 3.1–3.2 s for 100,000 of these narrow rows, and 8.4–8.5 s for
350,000.

To repeat it, set `bigquery.query.disable_query_cache=true`, switch
`bigquery.query.use_storage_api_disabled_client` between runs and read the whole result.

## Bulk ingest

This live test writes 200 batches of 1,024 rows, prints the time and checks the contents:

```sh
scripts/run-one-live-test.sh bulk_ingests_many_small_batches --nocapture
```

## Sequential databases

A closed database passes its HTTP connections on to the next one that the same driver opens.

| Measurement | New connections | Reused connections |
| --- | ---: | ---: |
| User-mode instructions for 50 databases, against a local server | 816 million | 23.8 million |
| Extra time of a later database's first `SELECT 1` over its second, on BigQuery with user ADC | 160 ms | 125 ms |

The second row is the median of four runs with eleven databases each. Both were measured on Linux
x86-64.

To repeat the measurement without reuse, change `pooled_rest_client` in
[rest/client.rs](../src/rest/client.rs) so that it always creates a new pool. For each build, run:

```sh
cargo test --locked --release --lib --no-run
perf stat -e instructions:u /path/to/test-executable --ignored --exact \
  driver::tests::lifecycle::sequential_databases_measurement
scripts/run-one-live-test.sh sequential_databases_measurement --nocapture
```

## Local benchmarks

These measure the driver's own work, without a network. Each case reports the median time of seven
samples, the number of allocations and the bytes requested, including memory that was freed again.
Preparing the input is not measured.

| Command | Measures |
| --- | --- |
| `cargo bench --locked --features benchmark --bench rest_rows` | Decoding a page of JSON and converting its rows to Arrow |
| `cargo bench --locked --features benchmark --bench query_result` | Planning a query, writing its request, decoding the response and reading the result, and reading dbt options back |
| `cargo bench --locked --features benchmark --bench normalize` | Checking and converting Arrow data for an ingest, and encoding the requests |
| `cargo bench --locked --features benchmark --bench ipc` | Decoding Storage Read batches and encoding Storage Write messages |

To compare two revisions, alternate between their builds on the same machine. Pin the benchmarks to
one core, except `query_result`, which needs several for its threads.

On Linux, `perf` gives instruction counts, which vary less than times. This repeats one case 1,000
times and includes preparing its input. Cargo prints the path of the executable.

```sh
cargo bench --locked --features benchmark --bench rest_rows --no-run
BENCH_COUNT=wide/convert/1024 perf stat -e instructions:u /path/to/rest_rows
```

[benches/ffi_calls.c](../benches/ffi_calls.c) times single calls through the C interface. The file
explains how to build and run it.
