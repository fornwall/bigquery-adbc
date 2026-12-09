#!/usr/bin/env bash
# Build the driver and run the Python package's live tests on it, against BigQuery or the emulator
# the ADBC_BIGQUERY_EMULATOR_* endpoints name. Arguments, such as -k, go to pytest.
set -euo pipefail
cd "$(dirname "$0")/.."
# shellcheck source-path=SCRIPTDIR source=lib/cargo-driver-library.sh
. scripts/lib/cargo-driver-library.sh

BIGQUERY_ADBC_LIBRARY=$(cargo_build_driver_library Cargo.toml --release)
export BIGQUERY_ADBC_LIBRARY
exec uv run --locked --extra pandas --with 'polars>=2' pytest -m bigquery "$@"
