# Option reference

In Python, database options go in `db_kwargs`, connection options in `conn_kwargs`, and statement
options are set on a cursor. The most common database options also have
[keywords](AUTHENTICATION.md), such as `project`.

```python
from bigquery_adbc import ConnectionOptions, DatabaseOptions, StatementOptions, dbapi

connection = dbapi.connect(
    project="my-project",
    db_kwargs={DatabaseOptions.USER_AGENT: "my-app/1.0"},
    conn_kwargs={ConnectionOptions.QUERY_UNORDERED_READ: "true"},
    autocommit=True,
)
cursor = connection.cursor()
cursor.adbc_statement.set_options(**{StatementOptions.QUERY_JOB_TIMEOUT: 60_000})
```

## Rules for every option

- Keys that start with `bigquery.` ignore ASCII case, and so do values from a fixed list. Standard
  `adbc.` keys must match exactly.
- Booleans are the strings `true` and `false`, in any case.
- Integers can be set as an integer or a decimal string. C programs read them with the
  `GetOptionInt` functions.
- An empty string clears an optional text value. `{}` also clears a JSON object.
- Setting an unknown key, or a key of another kind of object, returns `NOT_IMPLEMENTED`. The error
  suggests a similar name if there is one.
- Reading such a key returns `NOT_FOUND`. So does reading a secret, or an option that is not set and
  has no default.

## Database options

### Project and location

| Option | Meaning | Default |
| --- | --- | --- |
| `uri` | [Connection URI](AUTHENTICATION.md#connection-uris) | |
| `bigquery.project_id` | [Project](AUTHENTICATION.md#project-dataset-and-location) that runs and pays for jobs | |
| `bigquery.dataset_id` | Dataset for table names without one | |
| `bigquery.location` | Location where jobs run | Chosen by BigQuery |
| `bigquery.user_agent` | Printable ASCII text added to the driver's [user agent](ERRORS.md#logging) | |

On a connection, `bigquery.project_id` and `bigquery.dataset_id` can be read but not set. They
return the current catalog and schema.

### Authentication

See [choosing credentials](AUTHENTICATION.md#choosing-credentials).

| Option | Meaning | Default |
| --- | --- | --- |
| `bigquery.auth_type` | `auth_bigquery`, `app_default_credentials`, `json_credential_file`, `json_credential_string`, `user_authentication`, `external_account`, `temporary_access_token` or `anonymous` | `auth_bigquery` |
| `bigquery.auth.credentials` | JSON credential document or file path. Secret. | |
| `bigquery.auth.credentials_type` | Required document type: `service_account`, `authorized_user`, `impersonated_service_account` or `external_account` | Any of them |
| `bigquery.auth.client_id` | OAuth client ID | |
| `bigquery.auth.client_secret` | OAuth client secret. Secret. | |
| `bigquery.auth.refresh_token` | OAuth refresh token. Secret. | |
| `bigquery.auth.access_token_endpoint` | Service that redeems the refresh token | `https://oauth2.googleapis.com/token` |
| `bigquery.auth.access_token` | Access token to send as it is. Secret. | |
| `bigquery.auth.quota_project` | [Project charged for API quota](AUTHENTICATION.md#quota-project) | From the environment or the credentials |
| `bigquery.auth.scopes` | [OAuth scopes](AUTHENTICATION.md#authentication-scopes), separated by commas | `cloud-platform` |

[Workload identity federation](AUTHENTICATION.md#workload-identity-federation) has its own group:

| Option | Meaning | Default |
| --- | --- | --- |
| `bigquery.auth.external_account.audience` | Workload identity pool provider | |
| `bigquery.auth.external_account.request_url` | Identity provider's token URL. Secret. | |
| `bigquery.auth.external_account.request_data` | Form-encoded request body. Secret. | |
| `bigquery.auth.external_account.impersonation_url` | Service account to act as | |
| `bigquery.auth.external_account.subject_token_type` | `urn:ietf:params:oauth:token-type:jwt` or `urn:ietf:params:oauth:token-type:access_token` | The first |
| `bigquery.auth.external_account.token_url` | Security Token Service endpoint | `https://sts.googleapis.com/v1/token` |

### Impersonation

See [impersonating a service account](AUTHENTICATION.md#impersonating-a-service-account).

| Option | Meaning | Default |
| --- | --- | --- |
| `bigquery.impersonate.target_principal` | Email of the service account to act as | |
| `bigquery.impersonate.delegates` | Intermediate service accounts, separated by commas | |
| `bigquery.impersonate.scopes` | Scopes of the impersonated token, separated by commas | `cloud-platform` |
| `bigquery.impersonate.lifetime` | Token lifetime, such as `30m` or `1h30m`, up to `12h` | `1h` |

Service account emails can contain ASCII letters, digits and the characters `@`, `.`, `-` and `_`.

### Endpoints

See [where credentials may be sent](AUTHENTICATION.md#where-credentials-may-be-sent).

| Option | Meaning | Default |
| --- | --- | --- |
| `bigquery.endpoint` | BigQuery REST API. Receives your credentials, whatever the host. | `https://bigquery.googleapis.com` |
| `bigquery.storage_endpoint` | Storage Read and Write APIs | `https://bigquerystorage.googleapis.com` |
| `bigquery.gcs_endpoint` | Cloud Storage, for dbt Python models | `https://storage.googleapis.com` |
| `bigquery.dataproc_endpoint` | Dataproc, for dbt Python models | `https://{region}-dataproc.googleapis.com` |
| `bigquery.vertex_endpoint` | Vertex AI, for dbt Python models | `https://{region}-aiplatform.googleapis.com` |
| `bigquery.allow_untrusted_endpoint` | Allow hosts outside Google, and HTTP | `false` |

Overriding the Dataproc or Vertex AI endpoint replaces the whole host, including the region. An
endpoint reads back with its scheme, in lowercase and without a default port.

## Connection options

| Option | Meaning | Default |
| --- | --- | --- |
| `adbc.connection.autocommit` | Commit each statement by itself. See [transactions](TRANSACTIONS.md). | `true`, but `false` in Python's DB-API |
| `adbc.connection.catalog` | Current project for unqualified names. Empty restores `bigquery.project_id`. | `bigquery.project_id` |
| `adbc.connection.db_schema` | Current dataset for unqualified names. Empty clears it. | `bigquery.dataset_id` |
| `adbc.connection.transaction.isolation_level` | `adbc.connection.transaction.isolation.default` or `.snapshot`, which mean the same | Snapshot |
| `adbc.connection.readonly` | Only `false` is accepted. Restrict the identity's permissions instead. | `false` |

A change of catalog or schema also reaches statements that already exist, unless they set their own.

These control the [metadata calls](METADATA.md). The last two can also be set on the database, as the
default for its connections.

| Option | Meaning | Default |
| --- | --- | --- |
| `bigquery.get_objects.skip_table_metadata` | Leave constraints out at table depth, which saves a request per table | `true` |
| `bigquery.get_objects.disable_wildcards` | Take `GetObjects` filters as exact names | `false` |
| `bigquery.skip_hidden_datasets` | Leave out [datasets that start with an underscore](METADATA.md#hidden-datasets) | `false` |
| `bigquery.skip_query_result_tables` | Leave out [cached query results](METADATA.md#hidden-datasets) | `false` |

These can be set on a connection, as the default for new statements, or on a statement:

| Option | Meaning | Default |
| --- | --- | --- |
| `bigquery.query.unordered_read` | [Read large results in parallel](QUERIES.md#order-and-parallelism), in any order | `false` |
| `bigquery.query.prefetch_concurrency` | REST batches that one reader converts at the same time, at least 1 | `10` |
| `bigquery.query.use_storage_api_disabled_client` | Read every result [over REST](QUERIES.md#when-storage-read-is-not-available) | `false` |
| `bigquery.bulk_ingest.method` | Only `storage_write` is supported | `storage_write` |

## Statement options

### Queries

See [queries and results](QUERIES.md).

| Option | Meaning | Default |
| --- | --- | --- |
| `bigquery.query.max_bytes_billed` | Refuse a query that would bill more bytes. `0` clears it. | No limit set |
| `bigquery.query.job_timeout` | Stop a job after this many milliseconds. `0` clears it. | No limit set |
| `bigquery.query.labels` | Job labels, as a JSON object of strings such as `{"team":"data"}` | |
| `bigquery.query.priority` | `INTERACTIVE` or `BATCH` | `INTERACTIVE` |
| `bigquery.query.reservation` | `projects/{project}/locations/{location}/reservations/{reservation}`, or `none` for on-demand billing | Chosen by BigQuery |
| `bigquery.query.disable_query_cache` | Do not use cached results | `false` |
| `bigquery.query.dry_run` | [Check the query](QUERIES.md#checking-a-query-without-running-it) without running it | `false` |
| `bigquery.query.default_project_id` | Project for unqualified names in this statement. Empty restores the connection's. | The connection's |
| `bigquery.query.default_dataset_id` | Dataset for unqualified names in this statement. Empty restores the connection's. | The connection's |
| `bigquery.query.create_session` | [Start a session](QUERIES.md#sessions) with the query | `false` |
| `bigquery.query.parameter_mode` | `positional` for `?` or `named` for `@name`. See [parameters](PARAMETERS.md). | `positional` |
| `adbc.statement.bind_by_name` | The same setting as a boolean. `true` is `named`. | `false` |

A statement's default dataset needs a project, from the statement or the connection.

### Destination tables

See [writing a result to a table](QUERIES.md#writing-a-result-to-a-table).

| Option | Meaning | Default |
| --- | --- | --- |
| `bigquery.query.destination_table` | Table that receives the result | |
| `bigquery.query.write_disposition` | `WRITE_EMPTY`, `WRITE_APPEND` or `WRITE_TRUNCATE` | `WRITE_EMPTY` |
| `bigquery.query.create_disposition` | `CREATE_IF_NEEDED` or `CREATE_NEVER` | `CREATE_IF_NEEDED` |

### Bulk ingest

See [bulk ingest](INGEST.md). Python's `adbc_ingest` sets these from its arguments.

| Option | Meaning | Default |
| --- | --- | --- |
| `adbc.ingest.target_table` | Table to ingest into. Setting it turns the statement into an ingest. | |
| `adbc.ingest.target_catalog` | Project of the table | The statement's, then the connection's |
| `adbc.ingest.target_db_schema` | Dataset of the table | The statement's, then the connection's |
| `adbc.ingest.mode` | `adbc.ingest.mode.` followed by `create`, `append`, `replace` or `create_append` | `create` |
| `adbc.ingest.temporary` | Only `false` is accepted | `false` |

Clearing the target table returns the statement to the SQL query it had, if any.

### Progress

| Option | Meaning |
| --- | --- |
| `adbc.statement.exec.progress` | [Bytes processed so far](QUERIES.md#result-metadata). Read-only, a floating-point number. |
| `adbc.statement.exec.max_progress` | Total bytes processed, or `0` until it is known. Read-only, a floating-point number. |
| `adbc.statement.exec.incremental` | Only `false` is accepted. |

## Names from other drivers

The driver also accepts most names that the [Go driver](GO-DRIVER-COMPARISON.md) and dbt use, which
start with `adbc.bigquery.sql.` where this driver's start with `bigquery.`. When setting up a
database, use only one name for each option. Three names differ in more than the prefix:

| Accepted name | Option |
| --- | --- |
| `adbc.bigquery.sql.api_endpoint` | `bigquery.endpoint` |
| `adbc.bigquery.sql.storage_read_api_endpoint` | `bigquery.storage_endpoint` |
| `adbc.bigquery.sql.auth_credentials` | `bigquery.auth.credentials` |

Values of `bigquery.auth_type` can have the prefix `adbc.bigquery.sql.auth_type.`, and
`temporary_access_token` can be written `access_token`. Parameter modes can be written
`adbc.bigquery.sql.query.parameter_mode_named` and `_positional`.

`bigquery.query.link_failed_job` has no effect, because errors always link to a failed job. Neither
does `bigquery.query.job_creation_timeout`, in milliseconds, because the driver has its own
[time limits and retries](QUERIES.md#retries-and-timeouts) for submitting a job.
`bigquery.dataset.get_location` and the remaining `adbc.bigquery.` options run
[operations for dbt](DBT.md#statement-operations).

## Options that are refused

These return `NOT_IMPLEMENTED`:

- `bigquery.query.use_legacy_sql`, `.allow_large_results` and `.disable_flattened_results`
- `bigquery.query.max_billing_tier`. Use `bigquery.query.max_bytes_billed`.
- `bigquery.query.result_buffer_size`, `.job_creation_mode`, `.results_format` and
  `.arrow_serialization_options.buffer_compression`
- `bigquery.bulk_ingest.compression`, and the value `load` for `bigquery.bulk_ingest.method`
