#!/usr/bin/env bash
# Usage: run-client-tests.sh python|duckdb|foundry|adbc [arguments for pytest or GoogleTest]
#
# Builds the driver and runs one client's tests on it, in BigQuery datasets that the run creates and
# drops. Needs Application Default Credentials and BIGQUERY_ADBC_INTEGRATION_TEST_GCP_PROJECT.
set -euo pipefail
cd "$(dirname "$0")/.."

suite=${1:-}
case $suite in
    python | duckdb | foundry | adbc) shift ;;
    *) sed -n '2,5s/^# \{0,1\}//p' "$0" >&2 && exit 2 ;;
esac

# shellcheck source-path=SCRIPTDIR source=lib/cargo-driver-library.sh
. scripts/lib/cargo-driver-library.sh
BIGQUERY_ADBC_LIBRARY=$(cargo_build_driver_library Cargo.toml --release)
export BIGQUERY_ADBC_LIBRARY

case $suite in
    python) exec uv run --locked --extra pandas --with 'polars>=2' pytest -m bigquery "$@" ;;
    duckdb) exec uv run --directory integration/duckdb --locked pytest "$@" ;;
    foundry) exec uv run --directory integration/foundry-validation --locked pytest "$@" ;;
    adbc)
        cmake -S integration/adbc-validation -B target/adbc-validation -DCMAKE_BUILD_TYPE=Debug
        cmake --build target/adbc-validation --parallel --target bigquery_validation query_example
        exec target/adbc-validation/bigquery_validation "$@"
        ;;
esac
