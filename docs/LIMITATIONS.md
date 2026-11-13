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
- All Storage Read traffic on a database shares one HTTP/2 connection, so three paused readers can
  starve its other reads and new read sessions into `TIMEOUT` while BigQuery is healthy
  ([flow control](REFERENCE.md#reading-large-results-through-the-storage-read-api)).
- A REST request, response body included, must finish within 60 seconds, so a result page needs
  its size in 60 seconds of bandwidth: about 1.4 Mbit/s for an ordinary 10 MB page, but 16 Mbit/s
  for a row of control characters, `<` or `>` near the 20 MiB limit, which BigQuery sends as 120 MB
  of JSON. A completion read that BigQuery answered late leaves less time.

### Authentication and access

- [Authorized-view grants](DBT.md#authorized-views) compare view projects literally, but BigQuery
  stores a numeric view project as its canonical ID, so repeating a grant with a numeric view
  project can append duplicate ACL entries, as in the dbt-labs fork. Numeric source-dataset projects
  do not cause this. Use the canonical project ID in view names.

## Validation gaps

- No live test uses a workload or workforce identity provider or driver-managed impersonation.
  Their token exchanges, refresh and failure handling have mock coverage only. The
  [Storage Read permission test](../scripts/run-storage-read-permission-fallback-live-test.sh)
  obtains an impersonated token through `gcloud`, so it does not exercise the driver's exchange.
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

- The runner seeds a synthetic one-row `bigquery-public-data.samples.shakespeare` table with the
  public schema for catalog-switching tests. `queries_through_rich_uri_endpoint_configuration`,
  `uses_current_catalog_and_schema_as_query_defaults` and `gets_public_table_statistics` still need
  its 164,656 rows, and `creates_the_transaction_session_where_the_default_dataset_is` needs
  `bigquery-public-data.covid19_ecdc_eu.covid_19_geographic_distribution_worldwide` in `EU`, so
  these four need real BigQuery or full fixtures.
- Tests that need real IAM, credentials, Cloud Storage, error responses, dataset metadata or
  regional job placement call `require_real_bigquery` (`tests/bigquery/backend.rs`) and refuse
  emulator mode.
