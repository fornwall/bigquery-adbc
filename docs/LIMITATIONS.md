# Known limitations and validation gaps

Open driver issues and validation gaps that need follow-up. API contracts, supported types and
configuration requirements are documented in the [driver reference](REFERENCE.md); `G<n>` IDs
refer to [GO-DRIVER-COMPARISON.md](GO-DRIVER-COMPARISON.md).

## Limitations

### Query execution

- A query cancelled during its initial `jobs.query` cannot be stopped remotely if it finishes within
  the ten-second completion wait, or if submission retries never return a job reference
  ([submission and cancellation](REFERENCE.md#query-submission-and-cancellation)).
- `adbc.statement.exec.incremental` is unsupported: `ExecutePartitions` waits for the job to
  complete before returning its schema and partitions.

### Reading results

- With Storage Read disabled or unavailable, a row over 20 MiB on a later REST page fails the read,
  since readers never switch after delivering rows
  ([Storage Read](REFERENCE.md#reading-large-results-through-the-storage-read-api)).

## Validation gaps

- No live test uses a workload or workforce identity provider. Their token exchanges, refresh and
  failure handling have mock coverage only.
- Successful Dataproc and Vertex AI execution and polling in `src/dbt` have mock coverage only. The
  live dbt suite checks a real Cloud Storage upload followed by a rejected Dataproc submission, not a
  successful Python model or Dataproc `requestId` deduplication.
- CI builds and checks that [patched dbt](../tools/dbt-build/README.md) loads the driver, but never
  runs the [dbt integration suite](../integration/dbt/README.md) against BigQuery. Live runs are
  manual, on Linux with ADC; other dbt profile authentication methods are unverified end to end.
  The patched dbt's `install.sh` and `system update` tests also run only on Linux.
- Recovery of a replayed `jobs.query` through BigQuery's undocumented 409 wording (G47) has mock
  coverage only, as does recovery after BigQuery refuses a `jobs.insert` replay, which assumes a
  refusal rather than a 409 can follow a lost attempt that created the job. These service-response
  assumptions remain unverified by the
  [live regional recovery test](../tests/bigquery/regional_recovery.rs).
- No test writes a `project.catalog.namespace.table` destination, because the integration project
  has no BigLake catalog; the live test only shows that BigQuery resolves one to the dataset its SQL
  names. Writing to Iceberg tables and reading their results are unverified.

## Emulator coverage

The emulator's [opt-in runner](../CONTRIBUTING.md#bigquery-emulator) supports the Rust and Python
DB-API suites; the other client suites and the ignored FFI live tests have not been adapted.

- SmallQuery rejects a US-table query in EU with `404/notFound`; BigQuery returns
  `403/accessDenied`. `queries_through_rich_uri_endpoint_configuration` therefore fails against
  SmallQuery even though it enforces the location. The shared assertion needs matching emulator
  error semantics.
- SmallQuery rejects Storage Read's `table_modifiers.snapshot_time` with `UNIMPLEMENTED`. The
  driver requests the job-end snapshot to keep results stable, so it falls back to REST and the
  `unordered_storage_read_returns_the_same_rows` smoke test fails its Storage Read assertion.
- Tests that need real IAM, credentials, Cloud Storage, error responses, dataset metadata or
  regional job placement call `require_real_bigquery` (`tests/bigquery/backend.rs`) and refuse
  emulator mode.
