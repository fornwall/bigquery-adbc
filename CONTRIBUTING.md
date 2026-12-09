# Contributing to bigquery-adbc

The Rust crate implements the driver, the Python package distributes it, and the integration
suites exercise it through other ADBC clients. Run the commands below from the repository root.

## Getting started

Install [Rust](https://rustup.rs/) and, for Python or integration work, [uv](https://docs.astral.sh/uv/).
The checkout selects the Rust version in [rust-toolchain.toml](rust-toolchain.toml).

```sh
git clone https://github.com/fornwall/bigquery-adbc
cd bigquery-adbc
cargo test --locked --all-features
```

The default test run needs no Google account. See the [code layout](docs/ARCHITECTURE.md) and
[runnable examples](examples).

## Native library

Build the shared library explicitly. A normal Cargo build produces an `rlib`.

```sh
cargo rustc --release --locked --lib --crate-type cdylib
```

The output in `target/release/` is `libadbc_driver_bigquery.so` on Linux,
`libadbc_driver_bigquery.dylib` on macOS and `adbc_driver_bigquery.dll` on Windows.
[Release archives](https://github.com/fornwall/bigquery-adbc/releases) include a library,
a driver manifest and checksums.

From C or C++, link with `-ladbc_driver_manager`, include `<arrow-adbc/adbc.h>` and set the
database's `driver` option to the library's absolute path before `AdbcDatabaseInit`. Keep it
loaded for the life of the process. The [C example](examples/query.c) includes error handling.
For native Rust, see the [Rust API](docs/REFERENCE.md#rust-api).

### Loading by name

Install `bigquery-adbc.toml` in the driver's manifest directory. Set its `Driver.shared` to the
absolute library path if installing outside the default location.

| System | Manifest directory | Default library directory |
| --- | --- | --- |
| Linux | `~/.config/adbc/drivers` | `/usr/local/lib` |
| macOS | `~/Library/Application Support/ADBC/Drivers` | `/usr/local/lib` |
| Windows | `%LOCALAPPDATA%\ADBC\Drivers` | `C:\Program Files\ADBC\Drivers` |

Pass the manifest path as `driver`, or enable manifest lookup in the C driver manager to use its name.

```c
AdbcDriverManagerDatabaseSetLoadFlags(&database, ADBC_LOAD_FLAG_DEFAULT, &error);
AdbcDatabaseSetOption(&database, "driver", "bigquery-adbc", &error);
```

## Local checks

Run the checks for the languages and harnesses you changed. Rust checks use the pinned toolchain
and locked dependencies.

```sh
cargo fmt --all --check
cargo clippy --locked --all-targets -- -D warnings
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo test --locked
cargo test --locked --all-features
```

| Change | Checks |
| --- | --- |
| Python or Python harness | `scripts/run-python-lint.sh` and `scripts/run-offline-python-tests.sh` |
| GitHub Actions | `go run github.com/rhysd/actionlint/cmd/actionlint@v1.7.12` |
| Documentation only | `scripts/check-doc-links.py` and `git diff --check` |

After changing an option or its Python exposure, regenerate the Python enums from the Rust
definitions. The Rust tests check the generated file.

```sh
cargo run --locked --features python-option-codegen --bin generate-python-options
```

### Unsafe Rust

Keep unsafe Rust in `src/ffi/`. Document caller obligations in a `# Safety` section on each
unsafe function or trait. Explain allocation validity, lifetimes, aliasing and other applicable
invariants in a preceding `// SAFETY:` comment on each unsafe block or implementation.

## Fuzzing and Miri

Run the affected fuzz targets after IPC or REST decoder changes. Run Miri for FFI changes.
Use the nightly toolchain pinned in [CI](.github/workflows/ci.yml) and install `cargo-fuzz` for
fuzzing.

```sh
nightly=nightly-2026-12-09
(cd fuzz && cargo +"$nightly" fuzz run ipc_batch -- -max_total_time=60)
(cd fuzz && cargo +"$nightly" fuzz run ipc_schema -- -max_total_time=60)
(cd fuzz && cargo +"$nightly" fuzz run ipc_session -- -max_total_time=60)
(cd fuzz && cargo +"$nightly" fuzz run ipc_lz4 -- -max_total_time=60)
(cd fuzz && cargo +"$nightly" fuzz run rest_rows -- -max_total_time=60)
MIRIFLAGS="-Zmiri-disable-isolation -Zmiri-ignore-leaks" cargo +"$nightly" miri test --locked --lib ffi:: -- \
  --skip ffi::roundtrip --skip a_connection_validating_its_catalog
```

The Miri filter skips foreign code and socket tests. The shared runtime outlives the tests, so
this invocation ignores leaks. Test ownership changes with assertions that the inputs are released.

CI fuzzes each target for a minute. Each push to main also runs the
[deep fuzz](.github/workflows/fuzz.yml): 15 minutes per target on every core, continuing from the
corpus the previous run grew. Crashing inputs are uploaded as workflow artifacts.

## Live tests

Live tests create resources and run billable queries. Configure Application Default Credentials
(ADC) and set the test project explicitly.

```sh
gcloud auth application-default login
export BIGQUERY_ADBC_INTEGRATION_TEST_GCP_PROJECT=my-test-project
scripts/run-one-live-test.sh executes_scalar_query_and_dry_run_schema
```

The Rust tests use the existing `sq_scratch` dataset and, for Cloud Storage cases, the
`<project>-adbc-scratch` bucket. The regional recovery test creates a dataset in
`asia-northeast1`. See the [scratch resource settings](tests/bigquery/support.rs).
Run the ADC suite and C round trips with:

```sh
cargo test --locked --all-features --test bigquery -- --ignored \
  --skip queries_with_discrete_user_oauth_credentials \
  --skip queries_with_service_account_key_file_and_json_string \
  --skip storage_read_permission_denied_falls_back_to_rest \
  --skip numeric_project_identifiers_work_for_queries_metadata_and_copies \
  --skip bulk_ingests_after_rapid_table_recreation
cargo test --locked --all-features --lib ffi::roundtrip:: -- --ignored
```

| Separate case | How to run it |
| --- | --- |
| User OAuth | Run `scripts/run-oauth-live-test.sh` with authorized-user ADC. |
| Service account | Set `BIGQUERY_ADBC_SERVICE_ACCOUNT_KEY_FILE` and run `scripts/run-service-account-live-test.sh`. |
| Storage Read permission fallback | Run `scripts/run-storage-read-permission-fallback-live-test.sh` with permission to impersonate `BIGQUERY_ADBC_STORAGE_READ_DENIED_SERVICE_ACCOUNT`. The account needs query access and must lack `bigquery.readsessions.create`. |
| Numeric project IDs | Set `BIGQUERY_ADBC_PROJECT_NUMBER` and run `scripts/run-one-live-test.sh numeric_project_identifiers_work_for_queries_metadata_and_copies`. |
| Rapid table recreation | Run `scripts/run-one-live-test.sh bulk_ingests_after_rapid_table_recreation`. The service can [retain a stale table lookup](https://issuetracker.google.com/issues/553199047). |

Client suites have their own setup and filters. See [Python](#python-package),
[C++ validation](integration/adbc-validation/README.md), [Driver Foundry](integration/foundry-validation/README.md),
[dbt](integration/dbt/README.md) and [DuckDB](integration/duckdb/README.md).

## BigQuery emulator

The Rust and Python DB-API suites can run against a local BigQuery emulator. The runner uses
Python 3.11+, starts both endpoints on loopback, seeds the test datasets and stops the emulator
on exit. Supply an executable that implements the [runner's startup protocol](scripts/lib/emulator-tests.py).

```sh
export BIGQUERY_ADBC_INTEGRATION_TEST_GCP_PROJECT=my-emulator-project
export ADBC_BIGQUERY_EMULATOR_BIN=/path/to/emulator
scripts/run-emulator-tests.sh
scripts/run-emulator-tests.sh -- scripts/run-python-tests.sh -m bigquery -q
```

For an existing instance, set both `ADBC_BIGQUERY_EMULATOR_REST_ENDPOINT` and
`ADBC_BIGQUERY_EMULATOR_STORAGE_ENDPOINT` to its HTTP(S) origins. The test helpers use anonymous
authentication. See [emulator coverage](docs/LIMITATIONS.md#emulator-coverage) for known gaps.

## Python package

Build and inspect a wheel and source distribution in `dist/`:

```sh
scripts/build-python-package.sh
uvx twine check dist/*
uvx check-wheel-contents dist/*.whl
```

The wheel build checks the library's architecture and exports and derives its platform tag.
To package a prebuilt library from the same locked checkout, set `BIGQUERY_ADBC_BUILD_LIBRARY`
to its absolute path. For an editable install, build the [native library](#native-library) and
set `BIGQUERY_ADBC_LIBRARY` at **runtime** to load it. Local Linux builds use a `linux_<arch>`
tag. The [release workflow](.github/workflows/release.yml) builds portable wheels with cibuildwheel.

Run a single offline module with `uv run --project python --locked pytest -q python/tests/test_api.py`.
For live wheel tests, configure the [test project and ADC](#live-tests) and run
`scripts/run-python-tests.sh`, optionally with a pytest filter such as `-k parameter_binding`.
The runner installs a fresh wheel, creates a labelled dataset and deletes it after the run.

## Changes and review

Open an issue before starting a large change. Include a regression test for a behavior fix and
update the [relevant documentation](AGENTS.md#references-and-documentation). Include reproducible
measurements for performance or size claims. Report which checks ran offline and which used
BigQuery. Remove credentials and private data from [bug reports](https://github.com/fornwall/bigquery-adbc/issues/new/choose).
Report vulnerabilities through the [security policy](SECURITY.md).

## Distribution packaging

Native archives and wheels ship the library, license and attribution files. Native archives also
include the driver manifest. Wheel and sdist builds generate the dependency notices in the ignored
`python/licenses/` from the locked dependencies and pinned toolchain, and regenerate them when
either changes. Editable installs need no notices. An sdist carries its notices.

```sh
python3 tools/generate_licenses.py
uv run --project python --locked python tools/package_native.py
```

The first command writes the notices for inspection. The archive is written to `dist/`. Use
`--library` or `--wheel` to package an artifact built from the same checkout. An archive made from
a wheel takes the notices that wheel ships. For dependencies missing license text, record the
reviewed text and its upstream source in [tools/license-sources](tools/license-sources).

## Releasing

Move the unreleased [changelog](CHANGELOG.md) entries under a `## [X.Y.Z]` heading, using
absolute URLs in release notes. The tag must match `version` in `Cargo.toml`.

```sh
git tag vX.Y.Z
git push origin vX.Y.Z
```

After CI and platform checks pass, the release workflow publishes wheels and the source
distribution to PyPI and the crate to crates.io, and attaches native archives, checksums and the
dbt installer to the GitHub release. [Patched dbt builds](tools/dbt-build/README.md) embed the
published library hashes and attach their archives afterward. Rerun an interrupted upload to finish
it. Replacing a published PyPI or crates.io artifact requires a new version.

Both registries trust `.github/workflows/release.yml` through Trusted Publishing, from the `pypi`
and `crates-io` environments, which accept only `v*` tags. Renaming the workflow or an environment
stops publishing until the registry's trusted publisher matches again.
