# Known limitations

Remote cancellation requires a BigQuery job ID, and REST paging limits the size of a result row.
The [driver reference](REFERENCE.md) lists supported operations and input types.

- A query may finish before its initial `jobs.query` response arrives. Remote cancellation
  needs a job reference, which is also unavailable if submission retries end without one.
  See [query cancellation](REFERENCE.md#query-submission-and-cancellation).
- A row over 20 MiB on a later REST page fails the read when Storage Read is disabled or
  unavailable. The reader chooses a transport before returning rows. See [result reading](REFERENCE.md#reading-large-results-through-the-storage-read-api).
- TLS uses rustls's *ring* provider, which has no post-quantum key exchange, so connections
  negotiate a classical group rather than `X25519MLKEM768`. Rust programs that link the crate
  keep a rustls provider they install first, such as aws-lc-rs.

## Validation gaps

| Area | What has been tested |
| --- | --- |
| External identity providers | Workload and workforce token exchange, refresh and failure handling have mock coverage only. |
| dbt Python models | Mocks cover successful Dataproc and Vertex AI jobs. Live tests cover a Cloud Storage upload and rejected Dataproc submission. Successful execution and Dataproc request-ID deduplication lack live coverage. |
| Patched dbt | CI checks driver loading. The live suite runs manually on Linux with ADC. Other profile authentication methods lack end-to-end coverage. Installer and self-update tests run only on Linux. |
| Lost submissions | Mocks cover the wording used to recover a replayed `jobs.query` and a refused `jobs.insert` replay after a lost response. The [regional recovery test](../tests/bigquery/regional_recovery.rs) does not establish that BigQuery returns those responses. |
| BigLake Iceberg | Live tests cover dataset resolution for four-part names. Writing and reading an Iceberg destination require a project with a BigLake catalog. |

## Emulator coverage

The [emulator runner](../CONTRIBUTING.md#bigquery-emulator) supports Rust and Python DB-API
tests. Other client suites and the ignored FFI live tests require BigQuery.

The emulator rejects Storage Read's job-end snapshot. The driver falls back to REST, so the smoke
test that asserts a Storage Read path fails. Tests of real credentials, IAM, Cloud Storage,
regional placement and service-specific responses explicitly require BigQuery.
