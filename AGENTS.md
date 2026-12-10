# Agent guide

bigquery-adbc implements a Rust ADBC driver for Google BigQuery, with a C ABI and Python package.

## Implementation

- Prioritize correctness and ADBC conformance. Backward compatibility is optional.
- This is strictly an ADBC driver, used through driver managers and clients such as Python, dbt and
  DuckDB. It does not target direct Rust users: the Rust interface is the `adbc_core` traits and the
  names of options and metadata. Do not add convenience APIs beside them.
- Keep APIs simple and minimize allocations, overhead and copying.
- Support GoogleSQL only. Reject Legacy SQL and its exclusive options. Bulk ingest uses Storage
  Write only. Return `NOT_IMPLEMENTED` for `bigquery.bulk_ingest.method=load`.
- Document contracts, constraints and non-obvious decisions. Preserve FFI safety explanations.

## Workflow and validation

- Commit completed work in small, focused checkpoints.
- Cover behavior fixes with unit or mock tests alongside `src/`, live Rust tests in
  `tests/bigquery/`, or client suites in `integration/` run by `scripts/run-client-tests.sh`, as
  appropriate.
- Run focused tests and the [required local checks](CONTRIBUTING.md#local-checks) for each changed
  language and harness. Use the pinned toolchain and locked dependencies. Check Rust with default
  and all features. Leave live tests ignored in offline runs.
- Change option definitions and `src/python_options.rs`, then run
  `cargo run --locked --features python-option-codegen --bin generate-python-options`.
  Treat `python/src/bigquery_adbc/_options.py` as generated.
- For IPC, REST row decoder and FFI changes, follow the [fuzz and Miri instructions](CONTRIBUTING.md#fuzzing-and-miri).
- Build the shared library with `cargo rustc --release --locked --lib --crate-type cdylib`.
- [Live tests](CONTRIBUTING.md#live-tests) require ADC and `BIGQUERY_ADBC_INTEGRATION_TEST_GCP_PROJECT`.
  Run individual Rust cases with `scripts/run-one-live-test.sh <name>` so zero matches fail.
  Scratch-resource defaults are in `tests/bigquery/support.rs`.
- For documentation-only changes run `scripts/check-doc-links.py` and `git diff --check`.
  Distinguish mock coverage from live validation when reporting checks.

## References and documentation

Use the [active Go BigQuery driver](https://github.com/adbc-drivers/bigquery/tree/main/go) for
comparisons. Exclude the retired Apache BigQuery driver and the C# driver.

| File | Update when |
| --- | --- |
| [Changelog](CHANGELOG.md) | A user-visible change belongs under Unreleased. |
| [Reference](docs/REFERENCE.md) | An option, type mapping or public behavior changes. |
| [Architecture](docs/ARCHITECTURE.md) | Module responsibilities or data flow change. |
| [Go comparison](docs/GO-DRIVER-COMPARISON.md) | Record every Go difference, including bugs, missing features, deliberate choices and differences inherited by dbt's fork. |
| [dbt](docs/DBT.md) | Behavior specific to `dbt-labs/bigquery-adbc` changes. |
| [Upstream issues](docs/UPSTREAM.md) | A dependency issue affects the driver. Submit upstream fixes when practical. |
| [Limitations](docs/LIMITATIONS.md) | A limitation or validation gap opens or closes. Remove resolved items. |

Support [performance](docs/PERFORMANCE.md) and [binary size](docs/BINARY-SIZE.md) claims with
measurements and reproducible commands.
