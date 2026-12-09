#!/usr/bin/env bash
# Run the Python tests that need no credentials, network access or built driver library.
set -euo pipefail
cd "$(dirname "$0")/.."

echo ">> python/tests"
uv run --locked pytest -q

echo ">> integration/foundry-validation: query-fixture lint"
uv run --project integration/foundry-validation --locked \
  pytest -q integration/foundry-validation/tests/test_query.py::TestQuery::test_lint_query

echo ">> integration/duckdb: quoting and profile tests"
uv run --project integration/duckdb --locked \
  pytest -q integration/duckdb/tests/test_sql.py integration/duckdb/tests/test_profiles.py

echo ">> integration/dbt: runner tests"
uv run --directory integration/dbt --locked python -m unittest -q -b test_run
