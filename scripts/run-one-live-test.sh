#!/usr/bin/env bash
# Usage: run-one-live-test.sh <test name> [test binary arguments...]
#
# Runs one ignored test of tests/bigquery/ by its bare or module-qualified name. Cargo succeeds even
# when nothing matches a name, so this first requires exactly one match. Arguments after the name,
# such as --nocapture, go to the test binary.
set -euo pipefail
cd "$(dirname "$0")/.."

name=${1:?usage: run-one-live-test.sh <test name> [test binary arguments...]}
shift
tests=$(cargo test --locked --test bigquery -- --list --ignored)
matches=$(grep -E "^(.+::)?$name: test$" <<<"$tests" || true)
if [[ -z $matches || $matches == *$'\n'* ]]; then
    echo "$name does not name exactly one live test" >&2
    echo "$matches" >&2
    exit 1
fi
exec cargo test --locked --test bigquery "${matches%: test}" -- --ignored --exact "$@"
