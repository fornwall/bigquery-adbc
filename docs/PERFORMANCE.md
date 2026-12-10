# Performance

These times depend on the machine, the network and BigQuery. Use them to compare drivers or
revisions. [Binary size](BINARY-SIZE.md) covers what optimizing for size costs at run time.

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
| `--mode` | Drivers to time: `both` (Foundry's and this one), `local`, `foundry` or `canonical` |
| `--rounds`, `--models`, `--rows`, `--threads` | Size of the workload |
| `--dbt-archive` | Use a dbt that is already built |
| `--local-library` | Use another build of this driver |

`DBT_BIGQUERY_LOCATION` selects the location. Samples, the hashes of the drivers and dbt's artifacts
are written to `integration/dbt/logs/performance/`.

A second script compares `tables.get` requests for `BASIC` and `FULL` metadata on the same tables:

```sh
uv run --directory integration/dbt --locked benchmark_metadata.py --include-materialized-view
```

## First page

A result that does not fit in its first page [is read again](QUERIES.md#how-results-are-read) by
Storage Read. BigQuery writes JSON slowly: 100,000 rows with 128 characters of text took it 32 s. A
large first page delays every larger result by that time, and a small one makes more results wait
for Storage Read to be set up.

The driver asks for 10,000 rows from `jobs.query` and for 1,000 from a job that already exists. This
compares those sizes with first pages of 100,000 rows. The times are in seconds until the last row,
and bold marks what the smaller page makes slower.

| Rows | Columns | Existing job, 100,000 | Existing job, 1,000 | `jobs.query`, 100,000 | `jobs.query`, 10,000 |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1,000 | mixed | 0.62 | 0.56 | 0.46 | 0.45 |
| 2,000 | mixed | 0.68 | **1.40** | 0.54 | 0.55 |
| 10,001 | integer | 0.64 | **1.25** | 0.49 | **1.82** |
| 10,001 | mixed | 2.12 | 1.84 | 2.51 | **3.97** |
| 10,001 | text | 4.78 | 2.42 | | |
| 50,000 | integer | 1.24 | **1.65** | 1.13 | **2.02** |
| 50,000 | mixed | 9.68 | 2.22 | 9.76 | 4.30 |
| 50,000 | text | 21.99 | 2.73 | 22.44 | 7.61 |
| 100,001 | integer | 3.69 | 1.89 | | |
| 100,001 | mixed | 9.17 | 2.26 | | |
| 100,001 | text | 34.48 | 2.83 | | |
| 1,000,000 | text | 37.66 | 6.20 | 43.63 | 16.59 |

A page of 1,000 rows from `jobs.query` would also be faster for large results, but 2,000 mixed rows
would take 1.88 s instead of 0.55 s: BigQuery has to create a job for a result that does not fit in
the answer.

With Storage Read turned off, the smaller first page costs one more request:

| Rows | Columns | Existing job, 100,000 | Existing job, 1,000 | `jobs.query`, 100,000 | `jobs.query`, 10,000 |
| ---: | --- | ---: | ---: | ---: | ---: |
| 10,001 | integer | 0.66 | **1.08** | 0.47 | **1.06** |
| 10,001 | mixed | 2.04 | **2.54** | 2.55 | **3.00** |
| 50,000 | integer | 1.21 | **1.56** | 1.13 | **1.66** |
| 50,000 | mixed | 9.05 | **9.71** | 9.89 | 9.78 |

Each time is the median of eight runs that alternated between the sizes, in the `US` location. The
machine has 32 threads and was busy with other work: the load average was about 60 for the existing
jobs in the first table, and between 5 and 25 for the rest.

To repeat it, build the driver with other page sizes in [query/request.rs](../src/query/request.rs)
and alternate between the builds. For `jobs.query`, execute the statement with
`bigquery.query.disable_query_cache=true`. For an existing job, time only reading its partition. The
queries select from `UNNEST(GENERATE_ARRAY(1, N))`, which scans no data:

- **integer:** the row number
- **text:** the row number and `TO_HEX(SHA512(...))` of it
- **mixed:** the row number, two short strings, and a `FLOAT64`, `BOOL`, `DATE`, `TIMESTAMP` and
  `NUMERIC`

## Bulk ingest

This live test writes 200 batches of 1,024 rows, prints the time and checks the contents:

```sh
scripts/run-one-live-test.sh ingests_many_small_batches --nocapture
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

These measure the driver without a network. Each case reports the median time of seven samples, the
number of allocations and all bytes requested, without preparing the input.

| Command | Measures |
| --- | --- |
| `cargo bench --locked --features internals --bench rest_rows` | Decoding a page of JSON and converting its rows to Arrow |
| `cargo bench --locked --features internals --bench query_result` | Planning a query, writing its request, decoding the response and reading the result, and reading dbt options back |
| `cargo bench --locked --features internals --bench normalize` | Checking and converting Arrow data for an ingest, and encoding the requests |
| `cargo bench --locked --features internals --bench ipc` | Decoding Storage Read batches and encoding Storage Write messages |

To compare two revisions, alternate between their builds on the same machine. Pin the benchmarks to
one core, except `query_result`, which needs several for its threads.

On Linux, `perf` gives instruction counts, which vary less than times. This repeats one case 1,000
times and includes preparing its input. Cargo prints the path of the executable.

```sh
cargo bench --locked --features internals --bench rest_rows --no-run
BENCH_COUNT=wide/convert/1024 perf stat -e instructions:u /path/to/rest_rows
```

[benches/ffi_calls.c](../benches/ffi_calls.c) times single calls through the C interface. The file
explains how to build and run it.
