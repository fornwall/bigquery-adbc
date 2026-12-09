# Contributing

Thank you for helping. For anything larger than a small fix, please open an issue first. Remove
credentials and private data from
[bug reports](https://github.com/fornwall/bigquery-adbc/issues/new/choose), and report
vulnerabilities through the [security policy](SECURITY.md).

## Getting started

Install [Rust](https://rustup.rs/), and [uv](https://docs.astral.sh/uv/) for work on the Python
package or the client test suites. The checkout selects its own Rust version.

```sh
git clone https://github.com/fornwall/bigquery-adbc
cd bigquery-adbc
cargo test --locked --all-features
```

These tests need no Google account. All commands on this page run from the root of the repository.

| Directory | Contents |
| --- | --- |
| [src](src) | The driver. [Architecture](docs/ARCHITECTURE.md) explains how it fits together. |
| [tests/bigquery](tests/bigquery) | Rust tests that run against BigQuery |
| [python](python) | The Python package and its tests |
| [integration](integration) | Test suites that use the driver through other clients |
| [examples](examples) | Small programs that use the driver |
| [fuzz](fuzz), [benches](benches) | Fuzz targets and [benchmarks](docs/PERFORMANCE.md) |
| [tools](tools), [scripts](scripts) | Packaging, the patched dbt build and test runners |

To try a change from another program, build the
[shared library](docs/NATIVE.md#getting-the-library). `cargo build` alone builds only the Rust
library.

## Making a change

- Add a test that fails without your fix. Most behavior can be tested against the mock server, next
  to the code.
- Update the [documentation](docs/REFERENCE.md), and the [changelog](CHANGELOG.md) if users will
  notice. If the behavior differs from the Go driver's, add it to the
  [comparison](docs/GO-DRIVER-COMPARISON.md).
- Support claims about speed or size with measurements that others can repeat.
- In the pull request, say which checks you ran offline and which against BigQuery.

## Local checks

For a change to Rust code:

```sh
cargo fmt --all --check
cargo clippy --locked --all-targets -- -D warnings
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo test --locked
cargo test --locked --all-features
```

For other changes:

| Change | Checks |
| --- | --- |
| Python code | `scripts/run-python-lint.sh` and `scripts/run-offline-python-tests.sh` |
| GitHub Actions | `go run github.com/rhysd/actionlint/cmd/actionlint@v1.7.12` |
| Documentation | `scripts/check-doc-links.py` and `git diff --check` |

The Python option enums are generated from the Rust definitions. After changing an option, run this
command. A Rust test checks the result.

```sh
cargo run --locked --features python-option-codegen --bin generate-python-options
```

### Unsafe Rust

Unsafe code belongs in `src/ffi` only. An unsafe function or trait needs a `# Safety` section that
says what its caller must guarantee. An unsafe block or implementation needs a `// SAFETY:` comment
before it that explains why the guarantees hold, such as valid allocations, lifetimes and aliasing.

## Fuzzing and Miri

Fuzz the decoders after changing them, and run Miri after changing the C interface. Both need the
nightly toolchain that [CI](.github/workflows/ci.yml) uses, and fuzzing needs
[cargo-fuzz](https://rust-fuzz.github.io/book/cargo-fuzz/setup.html).

| Code | Fuzz targets |
| --- | --- |
| `src/arrow_ipc_bigquery`, `src/storage_read` | `ipc_batch`, `ipc_schema`, `ipc_session`, `ipc_lz4` |
| `src/rows` | `rest_rows` |

```sh
nightly=nightly-2026-12-09
(cd fuzz && cargo +"$nightly" fuzz run ipc_batch -- -max_total_time=60)
```

```sh
MIRIFLAGS="-Zmiri-disable-isolation -Zmiri-ignore-leaks" cargo +"$nightly" miri test --locked --lib ffi:: -- \
  --skip ffi::roundtrip --skip a_connection_validating_its_catalog
```

The Miri command skips tests that call foreign code or open sockets. It ignores leaks because the
shared runtime outlives the tests, so a test of ownership must assert that its inputs were released.

CI fuzzes each target for a minute. After each push to `main`, a
[longer run](.github/workflows/fuzz.yml) gives each target 15 minutes on every core, starting from
the inputs that earlier runs found. Inputs that crash are attached to the workflow run.

## Live tests

Live tests use BigQuery. They create tables and run queries that can cost money. Log in and name a
project to use:

```sh
gcloud auth application-default login
export BIGQUERY_ADBC_INTEGRATION_TEST_GCP_PROJECT=my-test-project
scripts/run-one-live-test.sh executes_scalar_query_and_dry_run_schema
```

The tests expect a dataset named `sq_scratch`, and a bucket named `<project>-adbc-scratch` for the
few that use Cloud Storage. [tests/bigquery/support.rs](tests/bigquery/support.rs) has settings to
change this. The regional recovery test creates a dataset in `asia-northeast1`.

To run all of them, except those that need more setup:

```sh
cargo test --locked --all-features --test bigquery -- --ignored \
  --skip queries_with_discrete_user_oauth_credentials \
  --skip queries_with_service_account_key_file_and_json_string \
  --skip storage_read_permission_denied_falls_back_to_rest \
  --skip numeric_project_identifiers_work_for_queries_metadata_and_copies \
  --skip bulk_ingests_after_rapid_table_recreation
cargo test --locked --all-features --lib ffi::roundtrip:: -- --ignored
```

| Test | How to run it |
| --- | --- |
| User OAuth | `scripts/run-oauth-live-test.sh`, with user credentials as ADC |
| Service account | `scripts/run-service-account-live-test.sh`, with `BIGQUERY_ADBC_SERVICE_ACCOUNT_KEY_FILE` set |
| Fallback when Storage Read is denied | `scripts/run-storage-read-permission-fallback-live-test.sh`, with `BIGQUERY_ADBC_STORAGE_READ_DENIED_SERVICE_ACCOUNT` set to an account that you may impersonate and that may run queries but lacks `bigquery.readsessions.create` |
| Numeric project IDs | `scripts/run-one-live-test.sh numeric_project_identifiers_work_for_queries_metadata_and_copies`, with `BIGQUERY_ADBC_PROJECT_NUMBER` set |
| Recreating a table quickly | `scripts/run-one-live-test.sh bulk_ingests_after_rapid_table_recreation`. It can fail because BigQuery [remembers the old table](https://issuetracker.google.com/issues/553199047). |

`scripts/run-client-tests.sh` builds the driver and runs the tests of one client. It passes other
arguments on to the test program:

```sh
scripts/run-client-tests.sh duckdb tests/test_write.py
```

| Suite | Name | What it covers |
| --- | --- | --- |
| [Python](#python-package) | `python` | The Python package |
| [ADBC C++ validation](integration/adbc-validation/README.md) | `adbc` | Conformance to the ADBC C interface |
| [Driver Foundry](integration/foundry-validation/README.md) | `foundry` | The suite that other ADBC drivers are tested with |
| [DuckDB](integration/duckdb/README.md) | `duckdb` | DuckDB's ADBC extension |
| [dbt](integration/dbt/README.md) | Has its own runner | A dbt project |

## BigQuery emulator

The Rust and Python tests can also run against a local emulator. You need an executable that follows
the startup protocol in [scripts/run-emulator-tests.py](scripts/run-emulator-tests.py). The script
starts it, creates the test datasets, runs a command and stops the emulator afterwards.

```sh
export BIGQUERY_ADBC_INTEGRATION_TEST_GCP_PROJECT=my-emulator-project
export ADBC_BIGQUERY_EMULATOR_BIN=/path/to/emulator
scripts/run-emulator-tests.py scripts/run-one-live-test.sh executes_scalar_query_and_dry_run_schema
scripts/run-emulator-tests.py scripts/run-client-tests.sh python -q
```

To use an emulator that is already running, set `ADBC_BIGQUERY_EMULATOR_REST_ENDPOINT` and
`ADBC_BIGQUERY_EMULATOR_STORAGE_ENDPOINT` to its HTTP addresses. The tests then connect without
credentials. [Emulator coverage](docs/LIMITATIONS.md#emulator-coverage) lists what does not work.

## Python package

`uv run` installs the package from your checkout in a virtual environment. This runs one module of
the offline tests:

```sh
uv run --locked pytest -q python/tests/test_api.py
```

An installation from the checkout contains no driver library. To run queries with it, build the
library and name it in `BIGQUERY_ADBC_LIBRARY`:

```sh
cargo rustc --release --locked --lib --crate-type cdylib
export BIGQUERY_ADBC_LIBRARY="$PWD/target/release/libadbc_driver_bigquery.so"
uv run --locked --extra dbapi python
```

The live tests build the library themselves. They need the [project and credentials](#live-tests)
from above, and pass other arguments on to pytest:

```sh
scripts/run-client-tests.sh python -k parameter_binding
```

Building wheels is part of [packaging](docs/MAINTAINING.md#packaging).
