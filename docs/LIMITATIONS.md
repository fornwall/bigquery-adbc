# Limitations

## Not supported

| Feature | What to do instead |
| --- | --- |
| Legacy SQL and Substrait plans | Use GoogleSQL. |
| Load jobs for bulk ingest | Use [Storage Write](INGEST.md), which is the default. |
| Ingest into temporary tables | Ingest into an ordinary table, with an expiration time if you like. |
| Ingest inside a transaction | Turn [autocommit](TRANSACTIONS.md#what-bigquery-allows) on. |
| Ingest of `ARRAY<TIMESTAMP>`, `UInt64` and Arrow maps, or into tables with flexible column names | See the [limits of Storage Write](INGEST.md#limits-of-storage-write) and [creating a table](INGEST.md#creating-a-table). |
| Times with more than six fractional digits | [Cast](TYPES.md#reading) them to six digits. |
| Running later queries in a session made with `create_session` | Use [one script](QUERIES.md#sessions). |
| Listing all projects | [Name the project](METADATA.md#listing-objects) in the catalog filter. |

## Known problems

- **Cancelling a short query can come too late.** The driver can cancel a job only after BigQuery
  has answered its submission, and only while the program is running. See
  [cancelling](QUERIES.md#cancelling).
- **A row over 20 MiB needs Storage Read.** If that is turned off or not permitted, the read fails.
  See [how results are read](QUERIES.md#how-results-are-read).
- **[Table statistics](METADATA.md#statistics) trail writes**, as BigQuery's metadata does.
- **Bulk ingest and dbt seeds need an upload speed of about 35 KB/s.** On a slower connection the
  upload times out, and the operation fails.

See also [upstream issues](UPSTREAM.md).

## Validation gaps

| Area | What has been tested |
| --- | --- |
| Application Default Credentials | The order of the sources is tested with temporary files and a mock metadata server. A real metadata server, and a real `gcloud` login on macOS or Windows, have not been tried. |
| External identity providers | Token exchange, refresh and failures of workload and workforce identities have been tested with mocks only. |
| Other Storage endpoints | Private Google API hosts, such as `private.googleapis.com`, and credentials of [another universe](AUTHENTICATION.md#emulators-and-other-endpoints) have been tested with mocks only. |
| dbt Python models | Successful Dataproc and Vertex AI jobs have been tested with mocks only, and so has Dataproc's handling of repeated request IDs. Live tests cover an upload to Cloud Storage and a submission that Dataproc rejects. |
| dbt policy tags | Setting the policy tags of columns through `persist_docs` has been tested with mocks only. |
| Patched dbt | CI checks that the driver loads, and the live suite is run by hand, on Linux with ADC. Other authentication methods in a dbt profile have not been tested end to end, and the installer and self-update are tested on Linux only. |
| Lost submissions | Recovering a job after a lost response depends on how BigQuery words its answer to a repeated request, which is tested with mocks only. The [regional recovery test](../tests/bigquery/regional_recovery.rs) does not show that BigQuery answers this way. |
| BigLake Iceberg | Live tests cover how four-part names are resolved. Writing and reading an Iceberg table needs a project with a BigLake catalog and has not been tested. |

## Emulator coverage

The Rust and Python DB-API tests can run against
[a BigQuery emulator](../CONTRIBUTING.md#bigquery-emulator). The other client suites and the live
tests of the C interface need BigQuery, and so do tests of real credentials, permissions, Cloud
Storage, locations and responses that only the service gives.

The emulator refuses to read a table as of the time a job ended. The driver then falls back to REST,
so tests that expect Storage Read fail there.
