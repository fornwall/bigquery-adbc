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

# Cargo's configuration can move the library, so read its path from Cargo.
BIGQUERY_ADBC_LIBRARY=$(
    cargo rustc --release --locked --lib --crate-type cdylib --message-format=json-render-diagnostics | python3 -c '
import json, sys
paths = []
for message in map(json.loads, sys.stdin):
    if message.get("target", {}).get("name") == "adbc_driver_bigquery":
        paths += message.get("filenames", [])
[library] = [path for path in paths if path.endswith((".so", ".dylib", ".dll"))]
print(library)'
)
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
