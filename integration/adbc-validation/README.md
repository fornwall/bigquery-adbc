# ADBC C++ validation

The Apache Arrow ADBC C++ suite loads the BigQuery driver through its C ABI and tests queries,
ingestion, metadata and ownership of Arrow streams and errors.

## Run the suite

Use Linux or macOS with Rust, Git, CMake 3.20+ and a C++20 compiler. Set the test project even
for offline collection. From the repository root:

```sh
export BIGQUERY_ADBC_INTEGRATION_TEST_GCP_PROJECT=my-test-project
cargo test --locked --test clients suite_matches_coverage_baseline -- --ignored
```

For a live run, configure Application Default Credentials with permission to manage datasets and
tables, read metadata, run jobs and transactions, and use Storage Write.

```sh
cargo test --locked --test clients adbc_validation::suite_passes_against_bigquery -- --ignored
```

The [runner](../../tests/clients/adbc_validation.rs) builds the library and adapter, creates
labelled datasets per test and drops them afterward, including on failure or interruption.
Set `ADBC_VALIDATION_SANITIZE=address,undefined` to instrument the C++ adapter, suite and driver
manager. The Rust library uses its regular build.

## BigQuery expectations

[coverage_baseline.txt](coverage_baseline.txt) lists skips and relaxed assertions. Offline
collection checks it against the tests at the Apache ADBC revision pinned in [Cargo.toml](../../Cargo.toml).
The [adapter patch](patches/validation-quirks.patch) selects representable temporal inputs,
accepts null arrays stored as empty, and isolates table names and metadata filters. A separate
[Rust live test](../../CONTRIBUTING.md#live-tests) covers rapid table recreation under the same name.
