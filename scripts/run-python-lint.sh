#!/usr/bin/env bash
# Lint, format-check and type-check the repository's Python, with the tools uv.lock pins.
set -euo pipefail
cd "$(dirname "$0")/.."

uv run --locked ruff check
uv run --locked ruff format --check
uv run --locked pyrefly check
