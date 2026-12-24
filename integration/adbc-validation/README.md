# ADBC C++ validation

The Apache Arrow ADBC C++ suite loads the BigQuery driver through its C ABI and tests queries,
ingestion, metadata and ownership of Arrow streams and errors.

## Run the suite

Use Linux or macOS with Rust, CMake 3.24+ and a C++20 compiler. Application Default Credentials need
permission to manage datasets and tables, read metadata, run jobs and use Storage Write. From the
repository root:

```sh
export BIGQUERY_ADBC_INTEGRATION_TEST_GCP_PROJECT=my-test-project
scripts/run-client-tests.sh adbc
scripts/run-client-tests.sh adbc --gtest_filter='*Ingest*'
scripts/run-client-tests.sh adbc --gtest_list_tests   # needs no credentials
```

Each test creates its own dataset and drops it afterward. Ctrl-C ends the run after the current test.

## BigQuery expectations

The suite comes from the Apache ADBC release locked in [Cargo.lock](../../Cargo.lock).
[bigquery_validation.cc](bigquery_validation.cc) adapts it to BigQuery and lists the tests that must
skip. Any other skip fails the run, and so does a release with a different number of tests.
The [patch](validation-quirks.patch) accepts null arrays stored as empty, gives each temporal case a
table of its own, and narrows the metadata filters to the test's dataset. A separate
[Rust live test](../../CONTRIBUTING.md#live-tests) covers rapid table recreation under the same name.
