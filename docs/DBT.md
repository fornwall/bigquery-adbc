# dbt

`dbt-bigquery-adbc` is a build of dbt 2 that uses this driver. It runs your project with your
BigQuery profile, and can be installed beside the standard dbt.

## Installing

On Linux or a Mac with Apple Silicon:

```sh
curl -fsSL https://raw.githubusercontent.com/fornwall/bigquery-adbc/main/tools/dbt-build/install.sh | sh -s -- --update
```

This installs the latest release in `~/.local/bin`, after checking the archive's checksum, and adds
the directory to your shell's `PATH`. `--prefix DIR` installs in `DIR/bin` instead, and
`--version X.Y.Z` selects another release. To update later, run `dbt-bigquery-adbc system update`.

On Windows, extract the x86-64 ZIP from the
[releases page](https://github.com/fornwall/bigquery-adbc/releases).

Then use it as you would use dbt. The first connection to BigQuery downloads the driver and checks
it.

```sh
dbt-bigquery-adbc debug
dbt-bigquery-adbc build
```

### Comparing with dbt's own driver

```sh
BIGQUERY_ADBC_USE_DBT_DRIVER=1 dbt-bigquery-adbc build
```

This uses the driver that standard dbt would choose, which is the one from ADBC Driver Foundry. Set
`DBT_ADBC_BIGQUERY_USE_FOUNDRY=0` as well for dbt's canonical driver. `dbt.log` says which driver
was loaded, after `BigQuery driver resolved:`.

## What to know about your project

SQL models, snapshots, tests, seeds, partition copies, authorized views and descriptions of nested
columns work. These points can matter:

- **Seeds** keep the precision, scale and length you declare. A `numeric(5,2)` column rounds
  `123.456` to `123.46` and rejects `1234.56`. dbt drops the old table before it loads a seed, so if
  the load fails, there is no table. Relative paths start at the working directory.
- **Retries** can repeat a script. See [below](#retries).
- **Job IDs.** After a short query, the adapter's `job_id` can be a
  [query ID](QUERIES.md#result-metadata).
- **Destination tables.** If a macro sets one, query the table afterwards to read its rows.
- **Location.** Without a location in the profile, seeds and copies need permission to read the
  destination dataset (`bigquery.datasets.get`).
- **Timeouts and reservations** apply to table copies. dbt does not pass them on for seeds.
- **`job_creation_timeout_seconds`** has no effect. The driver sends a submission that gets no answer
  within 60 seconds [again](QUERIES.md#retries-and-timeouts), with the same ID.
- **dbt itself** leaves the job IDs of seeds and copies out of its artifacts, and does not remove a
  policy tag that you delete from `persist_docs`. See [upstream issues](UPSTREAM.md#dbt).

Python models, policy tags and authentication methods other than ADC have
[gaps in their testing](LIMITATIONS.md#validation-gaps).

## Profiles

| `method` in the profile | Credentials |
| --- | --- |
| `oauth` | [Application Default Credentials](AUTHENTICATION.md#application-default-credentials) |
| `service-account` | [JSON key file](AUTHENTICATION.md#json-credentials) |
| `service-account-json` | JSON key in the profile |
| `oauth-secrets` | [OAuth tokens](AUTHENTICATION.md#user-oauth) |
| `external-oauth-wif` | [Workload identity federation](AUTHENTICATION.md#workload-identity-federation). The identity provider's token is treated as a JWT. |

If the profile has no `scopes`, dbt asks for access to BigQuery and Google Drive. A login with
`gcloud auth application-default login` does not include Drive, and Google would refuse the request,
so the driver leaves these [scopes](AUTHENTICATION.md#authentication-scopes) out for user
credentials.

When you impersonate a service account and set a quota project, the service account may need
permission to use services in that project.

## Retries

Two layers repeat a job that failed for a temporary reason, such as `backendError` or
`rateLimitExceeded`:

1. The driver runs a single statement again, [up to three times](QUERIES.md#retries-and-timeouts).
   It never repeats a script or procedure, because some of its statements may have taken effect.
2. dbt then runs the statement, seed or copy again, up to `job_retries` times (1 by default) within
   `job_retry_deadline_seconds`. This includes scripts.

The scripts that dbt writes itself can safely run twice: `insert_overwrite` and `microbatch` models,
`_dbt_max_partition`, `sql_header` and the refresh of materialized views. A hook or `run-operation`
with several statements starts again from the first one. Set `job_retries: 0` if yours must not run
twice.

## Statement operations

The rest of this page is for people who work on dbt or the driver.

dbt sends some operations as statement options instead of SQL. Executing the statement then carries
out the operation. The options are those of
[dbt's fork of the Go driver](https://github.com/dbt-labs/bigquery-adbc).

| Operation | Options |
| --- | --- |
| Describe columns, or set policy tags | `adbc.bigquery.table.update_columns_description` and `.update_columns_policy_tags`, as JSON objects keyed by column path |
| Describe a table | `adbc.bigquery.table.update_description`, alone or together with a column update |
| Copy tables or partitions into one | `adbc.bigquery.copy_table.source`, with commas between several, `.destination` and `.write_disposition` |
| Load a seed | [`adbc.bigquery.ingest.csv_*`](#csv-seeds) |
| Authorize a view | [`adbc.bigquery.dataset.authorize_view_to_datasets`](#authorized-views) |
| Find a dataset's location | [`bigquery.dataset.get_location`](#dataset-location) |
| Upload a Python model | `adbc.bigquery.write_gcs.bucket`, `.object_name` and `.content` |
| Run a Python model | `adbc.bigquery.create_batch.*` for Dataproc Serverless, `adbc.bigquery.dataproc.submit_job.*` for a Dataproc cluster and `adbc.bigquery.notebook_execute_job.*` for [Vertex AI](#python-models) |

dbt also sets a placeholder as the statement's SQL, which the driver ignores: nothing, a comment,
`none` for the two dataset operations, or `select 1` for an upload or a Python model. If you set any
other SQL after the options, it replaces the operation. Descriptions and policy tags are an
exception, and return `INVALID_STATE` together with SQL.

All operations except the location lookup change something. They need autocommit and cannot be used
to discover a schema. A dry run returns `NOT_IMPLEMENTED`, except for a seed, where it checks the
file and the schema.

A job that certainly failed, including a seed or a copy, has BigQuery's reason in the error detail
`adbc.bigquery.job.error_reason`. dbt decides on retries from it. An error for a missing table
contains `404 Not Found:` or `notFound:`, which the adapter looks for.

### CSV seeds

| Option | Value |
| --- | --- |
| `adbc.bigquery.ingest.csv_filepath` | Path of the file |
| `adbc.bigquery.ingest.csv_delimiter` | Column separator |
| `adbc.bigquery.ingest.csv_schema` | Arrow schema as IPC bytes. Empty bytes clear it. `BIGQUERY:type` metadata declares sizes. |
| `adbc.bigquery.sql.query.destination_table` | Table to load |

The driver uploads the file as a load job with one header row, and values may contain line breaks if
they are quoted. By default, the table is created if needed and must be empty, or the operation
returns `ALREADY_EXISTS`.

After a temporary failure the driver sends the file again with the same job ID, so that the rows
cannot be loaded twice. If the file has changed since the start, the operation fails instead.

### Python models

`adbc.bigquery.dataproc.pooling_timeout` limits submission, waiting and retries together, in
seconds, for Dataproc and Vertex AI. Zero means no limit. When the time is up, or you cancel, the
driver asks the service to stop the work. A notebook that already runs cannot be stopped, nor can
work whose submission got no answer. The error says if the work may still be running.

`adbc.bigquery.create_batch.batch_yml` takes a Dataproc batch as a mapping in the form of YAML that
dbt writes: indented blocks without comments, tags, anchors or folded text, and no flow collections
except `{}` and `[]`.

A BigQuery DataFrames notebook needs a batch ID, and either a template ID or an existing `ONE_CLICK`
runtime template. It runs as the first of these that is known: the impersonation target, the service
account that a credential file or document names, or the template's own identity. A user's login and
the metadata server name no service account.

The spellings `gsc_path`, `gsc_bucket` and `pooling_timeout` are dbt's.

### Authorized views

The option maps each view to the datasets that it may read:

```json
{"project.marts.my_view": [{"project": "project", "dataset": "raw"}]}
```

If someone else changes a dataset's access list at the same time, the driver tries again. If the
view's project is given as a number, the driver needs `bigquery.tables.list` on the view's dataset
to find the project's ID, so that it does not add the same view twice.

### Dataset location

The option takes `{"project": "project", "dataset": "marts"}`. The result has one string column,
`location`, and one row, or none if the dataset does not exist. The lookup also works inside a
transaction and for discovering the schema. It cannot be partitioned.

### Metadata that dbt reads

- `BIGQUERY:query_id` as both query ID and job ID, and the [statistics](QUERIES.md#result-metadata)
  under their PascalCase names. The result of a Python model names the remote job.
- `BIGQUERY:type`, `Type`, `Repeated` and `Description` on [fields](TYPES.md#field-metadata).
- Table properties such as partitioning, labels and encryption, from
  [`GetTableSchema`](METADATA.md#describing-a-table).
- [`GetObjects`](METADATA.md#listing-objects), with `skip_table_metadata` and `disable_wildcards`.
