# dbt with bigquery-adbc

`dbt-bigquery-adbc` is a build of dbt 2 that uses the Rust ADBC driver for BigQuery. It runs
beside stock dbt and uses your existing dbt project and BigQuery profile.

## Installing

On Linux or an Apple Silicon Mac, install the latest release in `~/.local/bin`:

```sh
curl -fsSL https://raw.githubusercontent.com/fornwall/bigquery-adbc/main/tools/dbt-build/install.sh | sh -s -- --update
```

The installer verifies the archive checksum and configures your shell's `PATH`. Use
`--prefix PATH` for a different destination or `--version X.Y.Z` for a particular driver release.
Update with `dbt-bigquery-adbc system update`. On Windows, extract the x86-64 ZIP from
[GitHub releases](https://github.com/fornwall/bigquery-adbc/releases).

Run these commands from the directory containing your dbt project. The first BigQuery connection
downloads and verifies the matching native driver.

```sh
dbt-bigquery-adbc --version
dbt-bigquery-adbc debug
dbt-bigquery-adbc build
```

For a comparison run, use `BIGQUERY_ADBC_USE_DBT_DRIVER=1 dbt-bigquery-adbc build`. This selects
dbt's Foundry BigQuery driver, or dbt's canonical driver if `DBT_ADBC_BIGQUERY_USE_FOUNDRY=0` is
also set. The resolution appears in `dbt.log`. See the [build tools](../tools/dbt-build/README.md)
and [integration tests](../integration/dbt/README.md).

## Project compatibility

SQL models, snapshots, tests, seeds, partition copies, authorized views and nested column
documentation are supported. When migrating a project, check these behaviors:

- Seeds preserve declared precision, scale and length. A `numeric(5,2)` seed rounds `123.456` to
  `123.46` and rejects `1234.56`. dbt drops an existing seed table before loading it, so a
  failed seed can leave the table absent. Relative CSV paths resolve from the working directory.
- A jobless query can populate the adapter's `job_id` with a query ID that `jobs.get` cannot
  fetch. A macro that sets a destination table must query the table separately to read its rows.
- Without a profile location, seeds and copies need `bigquery.datasets.get` for the destination.
  Copies honor the timeout and reservation dbt sends. dbt does not forward them for seeds.
- dbt drops seed and copy job IDs from its artifacts and does not clear a policy tag removed from
  `persist_docs`. See [upstream issues](UPSTREAM.md#dbt).
- Live tests use ADC. Successful Dataproc and Vertex AI jobs and other profile authentication
  methods have [validation gaps](LIMITATIONS.md#validation-gaps).

## Database options

The adapter uses option aliases from the [dbt Go fork](https://github.com/dbt-labs/bigquery-adbc).
Profile methods `oauth`, `service-account`, `service-account-json`, `oauth-secrets` and
`external-oauth-wif` select ADC, JSON key file, inline JSON, OAuth tokens and external-account
credentials respectively. Discrete WIF treats the identity provider's access token as a JWT by
default. The impersonated identity uses the configured quota project and may need permission to
consume services there. Without `scopes` in the profile, dbt sends BigQuery and Drive scopes that
`gcloud auth application-default login` does not grant by default; the driver leaves them out for
user credentials. See [authentication scopes](AUTHENTICATION.md#authentication-scopes) and
[endpoint overrides](AUTHENTICATION.md#where-credentials-may-be-sent).

## Statement operations

Ordinary queries accept labels, timeout, priority, reservation and maximum bytes billed.
`link_failed_job` has no effect. Confirmed failed jobs expose `adbc.bigquery.job.error_reason`
with BigQuery's final `status.errorResult.reason`, including for failed seeds and copies.

dbt reruns a statement, seed or copy whose reason is transient, such as `backendError` or
`rateLimitExceeded`, up to `job_retries` times (default 1) within `job_retry_deadline_seconds`.
The driver has already reissued an eligible single statement up to three times. dbt also reruns
scripts and procedures, which the driver never reissues because earlier statements may have
committed. dbt's own scripts are safe to rerun: `insert_overwrite` and `microbatch` incrementals,
`_dbt_max_partition` declarations, `sql_header` and materialized view refreshes. A
multi-statement hook or `run-operation` reruns from its first statement, so set `job_retries: 0`
if one is not idempotent.

dbt also sends operations as statement options. Mutations require autocommit, ignore dbt's
placeholder SQL and reject schema-only execution. Dry runs return `NOT_IMPLEMENTED` for
mutations except seeds, which only check the file and schema.

| Operation | Options |
| --- | --- |
| Column descriptions and policy tags | `adbc.bigquery.table.update_columns_description` and `.update_columns_policy_tags` take JSON maps keyed by column path. |
| Table description | `adbc.bigquery.table.update_description` can accompany a column update. |
| Partition copy | `adbc.bigquery.copy_table.*` sets source, destination and write disposition. Partition decorators are supported. |
| Python-model upload | `adbc.bigquery.write_gcs.*` requires a bucket and object name. |
| Python-model execution | `adbc.bigquery.create_batch.*`, `adbc.bigquery.dataproc.submit_job.*` and `adbc.bigquery.notebook_execute_job.*` select Dataproc Serverless, cluster jobs and Vertex AI. |

Python models use dbt's `pooling_timeout`, `gsc_path` and `gsc_bucket` spellings. The timeout
covers submission, polling and retries, in seconds. Zero disables the deadline. Cancellation after
a lost submission response can leave remote work running. A bigframes notebook requires a batch
ID and either a configured template ID or an existing `ONE_CLICK` runtime template. It uses the
explicit notebook service account, the identity named by the credentials or impersonation target,
or the template's execution identity, in that order.

### CSV seeds

Seeds use `adbc.bigquery.ingest.csv_filepath`, `.csv_delimiter`, `.csv_schema` (Arrow IPC bytes;
empty bytes clear it) and `adbc.bigquery.sql.query.destination_table`. The driver uploads a CSV
load job with one header row and quoted newlines enabled. The defaults are `CREATE_IF_NEEDED` and
`WRITE_EMPTY`. `BIGQUERY:type` preserves declared type parameters. This is a separate API from ADBC
bulk ingest.

A retryable rejection or a request that sent no data can restart the upload with the same job ID.
After an ambiguous submission, the driver looks up the job. A conflict on a nonempty target
under `WRITE_EMPTY` returns `ALREADY_EXISTS`.

### Authorized views

`adbc.bigquery.dataset.authorize_view_to_datasets` maps views to source datasets, for example
`{"project.marts.my_view": [{"project": "project", "dataset": "raw"}]}`. The driver updates each
access list under an ETag and retries conflicts. A numeric view project needs `bigquery.tables.list`
on the view dataset to resolve its canonical ID and avoid duplicate grants.

### Dataset location

`bigquery.dataset.get_location` takes `{"project":"project","dataset":"marts"}` and returns one
string column, `location`. A missing dataset gives zero rows. It supports manual commit and
schema-only execution. Partitioned execution is unsupported.

### Result metadata

dbt reads `BIGQUERY:query_id` as both query and job ID, and uses the PascalCase
[statistics keys](QUERIES.md#result-metadata) for processed and billed bytes, slot
milliseconds, DML rows and statement type. Python-model results name the remote job.

### Metadata

`GetObjects` supports `skip_table_metadata` and `disable_wildcards`. The latter makes underscores
in dataset names literal. `GetTableSchema` includes the fork's unprefixed table properties for
partitioning, labels, encryption, views and external data. dbt reads `BIGQUERY:type`, `Type`,
`Repeated` and `Description` on fields. Missing-table errors include `404 Not Found:` or
`notFound:` as expected by the adapter.
