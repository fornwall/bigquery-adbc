# BigQuery ADBC driver reference

bigquery-adbc runs GoogleSQL and exchanges Arrow data through ADBC. This reference covers
connection settings, type mappings and execution behavior. See the [quickstart](../README.md),
[Python package](../python/README.md) or [dbt adapter guide](DBT.md) for client setup.

## Connection URIs

```text
bigquery:///my-project?DatasetId=my_dataset&Location=US
```

The path selects the project. An optional host and port select the HTTPS REST endpoint, which
defaults to `bigquery.googleapis.com:443`. The `OAuthType` parameter selects authentication
and defaults to `0` (Application Default Credentials, or ADC).

| `OAuthType` | Authentication | Required parameters |
| --- | --- | --- |
| `0` | Application Default Credentials | none |
| `1` | JSON credential file | `AuthCredentials` |
| `2` | JSON credential string | `AuthCredentials` |
| `3` | Discrete user OAuth | `AuthClientId`, `AuthClientSecret`, `AuthRefreshToken` |

Other parameters are `DatasetId`, `Location`, `QuotaProject`, `ImpersonateTargetPrincipal`,
`ImpersonateDelegates`, `ImpersonateScopes` and `ImpersonateLifetime`. Names are case-sensitive.
Percent-encode literal plus signs as `%2B`. Duplicate, unknown or conflicting parameters,
embedded NULs, user information, fragments and extra path segments return `INVALID_ARGUMENT`.

Setting `uri` resets the database configuration. During initialization the URI is applied first,
then explicit options override it. The URI getter redacts credentials. Read individual options
for the effective settings. See [endpoint overrides](#endpoint-overrides).

## Options

Use `bigquery.*` keys for driver options and standard `adbc.*` keys for portable ADBC settings.
Most Go/dbt `adbc.bigquery.sql.<suffix>` aliases map to `bigquery.<suffix>`. The aliases
`api_endpoint`, `storage_read_api_endpoint` and `auth_credentials` map to `bigquery.endpoint`,
`bigquery.storage_endpoint` and `bigquery.auth.credentials`. Auth types accept the Go
`adbc.bigquery.sql.auth_type.` prefix. Parameter modes accept
`adbc.bigquery.sql.query.parameter_mode_positional` and `adbc.bigquery.sql.query.parameter_mode_named`.
See [dbt](DBT.md#statement-operations) for its additional `adbc.bigquery.*` operations.

- Driver keys and enum values ignore ASCII case. Standard ADBC keys require an exact match.
  Booleans accept `true` and `false` in any case. Integer options accept base-10 strings or
  integers and use `GetOptionInt`.
- Empty strings clear optional strings. JSON object options also accept `{}`. Unset options
  without defaults and write-only credentials return `NOT_FOUND` on read. Unknown keys and
  setters on the wrong object return `NOT_IMPLEMENTED`. Use one spelling per key at initialization.
- Project IDs may be project numbers or domain-scoped IDs. Each must be a single resource
  segment. Slashes, backslashes, control characters, `.` and `..` are invalid.
- The following settings return `NOT_IMPLEMENTED`: `bigquery.query.use_legacy_sql`,
  `bigquery.query.allow_large_results`, `bigquery.query.disable_flattened_results`,
  `bigquery.query.result_buffer_size`, `bigquery.query.job_creation_mode`,
  `bigquery.query.results_format`, `bigquery.query.arrow_serialization_options.buffer_compression`
  and `bigquery.bulk_ingest.compression`.

### Database options

| Option | Meaning |
| --- | --- |
| `bigquery.project_id` | Project that runs and pays for jobs. |
| `bigquery.dataset_id` | Initial dataset for unqualified table names. |
| `bigquery.location` | Location for queries, transaction sessions, dbt seeds and table copies. When unset, BigQuery infers query location. Sessions use the default dataset location when available. Seeds and copies use the destination dataset. |
| `bigquery.auth_type` | `auth_bigquery` (default), `app_default_credentials`, `json_credential_file`, `json_credential_string`, `user_authentication`, `external_account`, `temporary_access_token`, or `anonymous`. The first two both use ADC. |
| `bigquery.auth.credentials` | JSON document or file path for the selected auth type. Write-only. File paths allow up to 4,096 bytes and files up to 1 MiB. A URI-supplied path must name a regular file. See [endpoint overrides](#endpoint-overrides). |
| `bigquery.auth.credentials_type` | Optional expected document type. Accepts `service_account`, `authorized_user`, `impersonated_service_account` or `external_account`. |
| `bigquery.auth.client_id` | OAuth client ID. Required by `user_authentication`. |
| `bigquery.auth.client_secret` | OAuth client secret. Required by `user_authentication`. Write-only. |
| `bigquery.auth.refresh_token` | OAuth refresh token. Required by `user_authentication`. Write-only. |
| `bigquery.auth.access_token` | Access token. Required by `temporary_access_token`. Write-only. Never refreshed, so requests fail after it expires. |
| `bigquery.auth.access_token_endpoint` | Where `user_authentication` redeems the refresh token. Default `https://oauth2.googleapis.com/token`. Follows the [endpoint rules](#endpoint-overrides). |
| `bigquery.auth.external_account.audience` | Required workload identity pool provider resource name, starting `//iam.googleapis.com/`. For a workforce pool, supply a complete JSON credential document. |
| `bigquery.auth.external_account.request_url` | Required identity-provider URL, normally HTTPS. Rejects redirects. Write-only. |
| `bigquery.auth.external_account.request_data` | Required form-encoded POST body for the identity provider, sent unchanged. The response's `access_token` is exchanged. Write-only. |
| `bigquery.auth.external_account.impersonation_url` | Optional IAM Credentials `https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/<principal>:generateAccessToken` URL. |
| `bigquery.auth.external_account.subject_token_type` | `urn:ietf:params:oauth:token-type:jwt` (default), or `urn:ietf:params:oauth:token-type:access_token` for a provider that returns an opaque token. |
| `bigquery.auth.external_account.token_url` | Security Token Service (STS) endpoint. Default `https://sts.googleapis.com/v1/token` with the credential's universe domain substituted. Follows the [endpoint rules](#endpoint-overrides). |
| `bigquery.auth.quota_project` | Project sent as `x-goog-user-project`. Overrides the ADC quota project, including `GOOGLE_CLOUD_QUOTA_PROJECT`. |
| `bigquery.auth.scopes` | Comma-separated base OAuth scopes ([authentication scopes](#authentication-scopes)). Rejected with `temporary_access_token` and `anonymous`, which mint no token. |
| `bigquery.impersonate.target_principal` | Target service account email. Required when delegates or a lifetime is set. Only ASCII letters, digits and `@ . - _` are allowed. |
| `bigquery.impersonate.delegates` | Comma-separated delegation chain. Each entry follows the `target_principal` rule. |
| `bigquery.impersonate.scopes` | Comma-separated OAuth scopes for the impersonated token ([authentication scopes](#authentication-scopes)). Scopes alone do not enable impersonation. A temporary access token remains unchanged. |
| `bigquery.impersonate.lifetime` | Token lifetime as a positive Go duration. Default 1h, maximum 12h. Values above 1h require the IAM service account credential lifetime extension policy. |
| `bigquery.endpoint` | BigQuery REST endpoint. A bare host uses HTTPS. This option explicitly trusts the destination with credentials. See [endpoint overrides](#endpoint-overrides). |
| `bigquery.storage_endpoint` | BigQuery Storage endpoint override, for both Read and Write. |
| `bigquery.gcs_endpoint` | Cloud Storage JSON API override for dbt python-model uploads. Default `https://storage.googleapis.com`. |
| `bigquery.dataproc_endpoint` | Dataproc override for dbt python-model Spark submissions. Default `https://{region}-dataproc.googleapis.com`. An override replaces the whole host, including the region. |
| `bigquery.vertex_endpoint` | Vertex AI override for dbt python-model notebook execution. Default `https://{region}-aiplatform.googleapis.com`. An override replaces the whole host, including the region. |
| `bigquery.allow_untrusted_endpoint` | Default `false`. Set as a database option to permit other endpoint hosts and HTTP where supported. Unavailable through a URI. |
| `bigquery.user_agent` | Printable ASCII text, such as `my-app/1.0`, appended to the driver's [user agent](#diagnostics). |

A credential option unused by the selected auth type returns `INVALID_ARGUMENT` when the
connection opens. On connections, `bigquery.project_id` and `bigquery.dataset_id` are read-only
aliases for the current catalog and schema.

#### Authentication scopes

The default scope is `https://www.googleapis.com/auth/cloud-platform`. User credentials keep
their consent grant and can request a subset. Drive-backed external tables also need
`https://www.googleapis.com/auth/drive`.

Without impersonation, base credentials use `bigquery.auth.scopes`, then
`bigquery.impersonate.scopes`, then their defaults. User credentials from ADC or a JSON document
skip `bigquery.impersonate.scopes`, which dbt always sends: Google refuses a token refresh that
names a scope outside the consent grant. With an impersonation target, auth scopes
apply to the source and impersonation scopes to the final token. The source keeps its default
when auth scopes are unset, except discrete external-account credentials also fall back to
impersonation scopes.

### Query and statement options

A new statement copies shared options from its connection. Statement dataset and project
defaults follow subsequent connection changes unless explicitly set on the statement.

| Option | Scope | Behavior |
| --- | --- | --- |
| `bigquery.get_objects.skip_table_metadata` | Connection | Default `true`. At table depth, skip per-table requests and return null columns and constraints. Set `false` to fetch constraints. |
| `bigquery.get_objects.disable_wildcards` | Connection | Default `false`. Treat `%` and `_` literally in `GetObjects` filters, enabling direct dataset and table lookups. `GetStatistics` still uses patterns. |
| `bigquery.skip_hidden_datasets` | Database, connection | Default `false`. Leave hidden datasets, whose names start with an underscore, out of `GetObjects` and `GetStatistics`. A database value is each new connection's default. |
| `bigquery.skip_query_result_tables` | Database, connection | Default `false`. Leave cached query results out of `GetObjects` and `GetStatistics` without requesting their metadata: tables whose names start with `anon` in hidden datasets named `_` and 40 hex digits. Other hidden datasets keep theirs. A database value is each new connection's default. |
| `bigquery.bulk_ingest.method` | Connection, statement | `storage_write` (default and only supported value). `load` returns `NOT_IMPLEMENTED`. |
| `bigquery.query.prefetch_concurrency` | Connection, statement | Positive integer, default 10. Maximum REST batches converted concurrently per reader, subject to byte and CPU limits. |
| `bigquery.query.unordered_read` | Connection, statement | Default `false`. Allow parallel Storage Read streams and return batches in arrival order, including for queries with `ORDER BY`. |
| `bigquery.query.use_storage_api_disabled_client` | Connection, statement | Default `false`. Set `true` to force REST result reads. |
| `bigquery.query.default_project_id` | Statement | Project for the default dataset. Empty restores the connection catalog. A statement default dataset still needs a project. |
| `bigquery.query.default_dataset_id` | Statement | Dataset for unqualified names. Empty restores the connection schema. A nonempty value requires a project. |
| `bigquery.query.destination_table` | Statement | Target for query results. Accepts `table`, `dataset.table`, `project.dataset.table` and `project.catalog.namespace.table`. Fills omitted parts from current defaults. Returns the schema with no rows. A partition reads the table as of job completion, including earlier rows for `WRITE_APPEND`. |
| `bigquery.query.create_disposition` | Statement | `CREATE_IF_NEEDED` (default) or `CREATE_NEVER`. |
| `bigquery.query.write_disposition` | Statement | `WRITE_EMPTY` (default), `WRITE_APPEND`, or `WRITE_TRUNCATE`. |
| `bigquery.query.max_bytes_billed` | Statement | Integer maximum bytes billed. Zero clears the override. Negative values are rejected. |
| `bigquery.query.job_timeout` | Statement | Job timeout in milliseconds. Zero clears it. Negative values are invalid. A job stopped at the timeout returns `TIMEOUT`. |
| `bigquery.query.reservation` | Statement | `projects/{project}/locations/{location}/reservations/{reservation}` or `none` for on-demand billing where permitted. Empty clears it. Applies to query, seed and copy jobs when supplied. |
| `bigquery.query.labels` | Statement | Job labels as a JSON object of strings, such as `{"team":"data"}`. Read back in sorted key order. |
| `bigquery.query.link_failed_job` | Statement | Compatibility boolean. Failed job errors always include their console link. |
| `bigquery.query.priority` | Statement | `INTERACTIVE` (default) or `BATCH`. |
| `bigquery.query.disable_query_cache` | Statement | Boolean. `true` disables the BigQuery query cache. |
| `bigquery.query.dry_run` | Statement | Validate SQL and return an empty stream with its inferred schema. Keeps parameter bindings. Partitioned execution returns `INVALID_STATE`. See [ingest](#bulk-ingest) and [dbt mutations](DBT.md#statement-operations). |
| `bigquery.dataset.get_location` | Statement | JSON `{"project": ..., "dataset": ...}`. Execution returns that dataset's location instead of running SQL ([dataset location](DBT.md#dataset-location)). |
| `bigquery.query.create_session` | Statement | Request a BigQuery session. Execution in manual-commit mode returns `INVALID_STATE` because that mode manages its own session. |
| `bigquery.query.parameter_mode` | Statement | `positional` (default) or `named`. `adbc.statement.bind_by_name` sets the same mode as a boolean. Reading either key reports the current mode. |
| `bigquery.query.max_billing_tier` | Statement | Returns `NOT_IMPLEMENTED`, because Google deprecated the field. Use `bigquery.query.max_bytes_billed`. |

### Standard ADBC options

| Option | Scope | Behavior |
| --- | --- | --- |
| `adbc.connection.autocommit` | Connection | Default `true` at the driver level. Set `false` for [manual transactions](#transactions). |
| `adbc.connection.readonly` | Connection | Only `false` is accepted, as a no-op. `true` returns `NOT_IMPLEMENTED`. Reads as `false`. |
| `adbc.connection.transaction.isolation_level` | Connection | Accepts `adbc.connection.transaction.isolation.default` and `adbc.connection.transaction.isolation.snapshot`, and reads back snapshot. Other levels return `NOT_IMPLEMENTED`. |
| `adbc.connection.catalog` | Connection | Project for unqualified names. Empty restores `bigquery.project_id`. Changes reach existing statements unless overridden. |
| `adbc.connection.db_schema` | Connection | Dataset for unqualified names. Empty clears it. Changes reach existing statements unless overridden. |
| `adbc.statement.bind_by_name` | Statement | Boolean, default `false`. Alias of `bigquery.query.parameter_mode`: `true` is `named`, `false` is `positional`. |
| `adbc.ingest.mode` | Statement | `adbc.ingest.mode.` followed by `create` (default), `append`, `replace` or `create_append`. The DB-API accepts short names such as `mode="create"`. See [bulk ingest](#bulk-ingest). |
| `adbc.ingest.target_table` | Statement | Table to ingest into. Setting it puts the statement in ingest mode. Empty clears the target without discarding a SQL query already set. |
| `adbc.ingest.target_catalog` | Statement | Project for the ingest target. Empty clears it. Unset falls back to `bigquery.query.default_project_id`, then the connection's current catalog, then `bigquery.project_id`. |
| `adbc.ingest.target_db_schema` | Statement | Dataset for the ingest target. Empty clears it. Unset falls back to `bigquery.query.default_dataset_id`, then the connection's current schema. |
| `adbc.ingest.temporary` | Statement | Only `false` is accepted, as a no-op. `true` returns `NOT_IMPLEMENTED`. |
| `adbc.statement.exec.incremental` | Statement | Only `false` is accepted, as a no-op. `true` returns `NOT_IMPLEMENTED`. |
| `adbc.statement.exec.progress` | Statement | Read-only double. Bytes processed in execution responses, without extra polling. For lazy parameter reads, counts the first execution. Parameter-schema discovery preserves the previous value. |
| `adbc.statement.exec.max_progress` | Statement | Read-only double. Final processed-byte count when known, otherwise `0`. |

## Supported types

Result and table-schema fields carry a GoogleSQL type literal in `BIGQUERY:type`. A list carries
`ARRAY<T>` on its field and `T` on its item. RANGE accepts DATE, DATETIME or TIMESTAMP elements.
Use GoogleSQL spelling for input annotations.

| BigQuery type | Arrow type |
| --- | --- |
| `INT64` | `Int64` |
| `FLOAT64` | `Float64` |
| `NUMERIC` | `Decimal128(38, 9)` |
| `BIGNUMERIC` | `Decimal256(76, 38)` |
| `BOOL` | `Boolean` |
| `STRING` | `Utf8` |
| `BYTES` | `Binary` |
| `DATE` | `Date32` |
| `DATETIME` | `Timestamp(Microsecond, None)` |
| `TIME` | `Time64(Microsecond)` |
| `TIMESTAMP` | `Timestamp(Microsecond, "UTC")` |
| `INTERVAL` | `Interval(MonthDayNano)` |
| `GEOGRAPHY` | `Utf8`, extension type `geoarrow.wkt` |
| `JSON` | `Utf8`, extension type `arrow.json` |
| `RANGE<T>` | `Struct<start: T, end: T>`, both bounds nullable |
| `ARRAY<T>` (a `REPEATED` field) | `List<T>` |
| `STRUCT<...>` | `Struct<...>` |

GEOGRAPHY also carries spherical EPSG:4326 GeoArrow metadata. Parameterized table columns use
`BIGQUERY:max_length`, `BIGQUERY:precision` and `BIGQUERY:scale`. Decimal Arrow types retain
their full family width. Repeated columns carry the parameters on the list field. Query results
do not declare decimal precision or scale parameters.

| Key | Present on | Value |
| --- | --- | --- |
| `Type` | Every field | The REST type spelling exactly as BigQuery reported it |
| `Repeated` | `REPEATED` fields | `true` |
| `Description` | Fields with a non-empty description | The description |
| `MaxLength` | Fields with a declared length | Same as `BIGQUERY:max_length` |
| `Collation` | Fields with a non-empty collation | The collation |
| `PolicyTags` | Columns with policy tags | The tag names as JSON, `{"names":[…]}` |

- Decimal inputs may use any Arrow decimal width. NUMERIC fits 29 integer and 9 fractional digits,
  BIGNUMERIC 38 of each. The driver chooses the smallest family that fits, unless compatible
  metadata selects one. Values must fit the declared Arrow precision. Negative scales are exact
  at scale zero.
- BigQuery uses microsecond precision. Nanosecond timestamps and datetimes round down, including
  before the epoch. TIME and INTERVAL truncate towards zero. A result column declaring more
  than six fractional digits for a time or timestamp requires a cast.
- An interval whose time part exceeds Arrow's `2,562,047:47:16.854775` limit fails with
  `INVALID_DATA`. Cast to STRING or select individual components.
- BigQuery stores null arrays as empty. Null elements are rejected.

## Query submission and cancellation

Ordinary GoogleSQL uses `jobs.query` with optional job creation and a ten-second completion wait.
Short queries may have no job. Partitioned execution requires a job. Dry runs, explicit
destinations and job-only settings use `jobs.insert`. Set `bigquery.query.job_timeout` for a
job execution deadline.

- Result downloads allow 60 seconds for headers and 60 seconds between nonempty body chunks, up
  to 128 MiB per response. Other ordinary REST requests have a 60-second whole-request timeout.
  Connection setup is limited to 30 seconds.
- The driver checks for ten minutes of consecutive retryable polling failures between requests.
  A response reporting progress or an unfinished job restarts the window. If the wait fails, the job's
  outcome may be unknown. Inspect the job before resubmitting work.
- Submission retries reuse their request or job ID. BigQuery may ignore request IDs for reads
  and SQL transaction control. The driver's own transaction commands use named jobs. After a
  lost `jobs.insert` response the driver looks up the job, even if a retry was refused. Without
  `bigquery.location` it may need a regional job search. Errors identify jobs that may still run.
- Cancellation stops local work and asks BigQuery to cancel an unfinished job asynchronously.
  During submission it needs the returned or recovered job reference. A query that finishes
  before the reference arrives cannot be stopped. An unpolled stream releases cancelled work
  on its next read.

## Transactions

With `adbc.connection.autocommit=false`, the first query needing a transaction runs
`BEGIN TRANSACTION` in a BigQuery session. Subsequent transactions start lazily. Set
`bigquery.location` when the data is outside the default dataset's region (or US when no dataset
is configured).

- An SQL commit or rollback, including one in a script, ends the transaction. The next query
  begins another. A confirmed atomic statement failure or refused submission keeps earlier work open.
- If a failed script or unverified query may have ended the transaction, further SQL returns
  `INVALID_STATE`. Call ADBC commit, rollback or enable autocommit to resolve the state. If the
  transaction already ended, the boundary returns `INVALID_STATE` and ends the session. Work
  already committed cannot be rolled back.
- Cancellation during a new session's BEGIN stops the wait immediately. An unanswered BEGIN
  times out after a minute. If the job later identifies its session, the driver ends it.
  Commit, rollback and BEGIN in an existing session can take a minute, plus up to ten seconds
  for cleanup. A definitively refused commit keeps the transaction open. An uncertain commit
  returns `IO` or `TIMEOUT` and ends or attempts to end the session.
- Closing the connection rolls back open work and ends the session. Inside a Tokio runtime,
  cleanup runs in the background. Statements outliving a manual-mode connection return
  `INVALID_STATE`. Bulk ingest and mutating dbt operations require autocommit.

## Errors

A failed job's message names the project, location and ID and ends with a console link. Use
`AdbcErrorGetDetail` to distinguish a confirmed failure from an unknown outcome.

| Detail | Meaning |
| --- | --- |
| `bigquery.error.reason`, `bigquery.error.location` | BigQuery's machine-readable reason and error location, when available. |
| `bigquery.job_id` | Job ID. |
| `bigquery.job.verdict` | `failed` for a confirmed failed job. `not_created` for a submission definitely refused or never sent. If absent, the outcome is unproven. |
| `adbc.bigquery.job.error_reason` | Final `status.errorResult.reason` from a confirmed failed job, including a dbt seed or copy. |
| `bigquery.error.http_status`, `bigquery.error.rpc_code` | REST or gRPC status. |
| Protobuf type name, e.g. `google.rpc.ErrorInfo` | Typed status detail in UTF-8 ProtoJSON, including `@type`. |

`invalidQuery` and `accessDenied` set SQLSTATE `42000`. A disabled service returns
`INVALID_STATE`, invalid credentials `UNAUTHENTICATED`, transient token failures `IO`, requests
over BigQuery's 10 MB limit `INVALID_ARGUMENT`, and malformed responses `INVALID_DATA`.
Token waits time out after about two minutes. Validation errors name the field or option and,
when available, the row. They omit rejected cell values and credential paths.

## Row counts

The Python DB-API exposes `rows_affected` as `cursor.rowcount`. A value of `-1` means unknown.

| Operation | Count |
| --- | --- |
| Query or script with a result | Result row count. |
| DML | Number of affected rows, including zero. |
| DDL, script without a result, dry run or explicit destination | `-1`. |
| Multiple parameter rows | Sum for eager execution, or `-1` if any count is unknown or rows execute lazily. Empty input returns zero. |
| Bulk ingest | Rows written, or zero for an ingest dry run. |
| Dataset location | One row, or zero for a missing dataset. |

A script returns its last query result unless DML, DDL or ASSERT follows it. Partitioned execution
completes all jobs before returning their summed count. SQL executed with a null output stream
(`execute_update` in Rust) reports a DML count and otherwise returns `-1`.

## Bound parameters

Use `?` for positional parameters. In named mode, each Arrow field binds the matching `@name`,
ignoring ASCII case. Each parameter row executes once. Row-returning queries, including CALL,
run the first parameter row before returning, then stream the rest in order. DML, DDL and
destination queries run all rows before returning. Result schemas must agree across rows.

An execute consumes its binding. Rebind before executing again. Dry runs and schema discovery
keep the binding and can infer placeholder types without one. An unbound placeholder returns
`INVALID_ARGUMENT`. BigQuery ignores extra parameters. Binding rejects nesting deeper than 32
levels below the record batch. Values outside the target type return `INVALID_DATA`.

| Arrow input | Parameter type |
| --- | --- |
| `Int8` to `Int64`, `UInt8` to `UInt64` | `INT64`. A `UInt64` above the `INT64` range is rejected |
| `Float16`, `Float32`, `Float64` | `FLOAT64`, widened exactly |
| `Boolean` | `BOOL` |
| `Utf8`, `LargeUtf8`, `Utf8View` | `STRING`, or `JSON` or `GEOGRAPHY` by extension type or `BIGQUERY:type` |
| `Binary`, `LargeBinary`, `BinaryView`, `FixedSizeBinary` | `BYTES` |
| `Date32`, `Date64` holding whole UTC days | `DATE` |
| `Time32`, `Time64` | `TIME` |
| `Timestamp` with a time zone, or without | `TIMESTAMP`, or `DATETIME` |
| `Decimal32` to `Decimal256` | `NUMERIC` or `BIGNUMERIC`, as in the conversion rules above |
| `Interval`, `Duration` (a duration's whole span is the time part) | `INTERVAL` |
| `Null`, as pyarrow infers for an all-`None` column | A NULL of the scalar type named by `BIGQUERY:type`, defaulting to STRING. To select another type, annotate the field or cast the placeholder in SQL. |
| `List`, `LargeList`, `FixedSizeList`, `ListView`, `LargeListView` | `ARRAY`. A directly nested array or a NULL element is rejected |
| `Struct` | `STRUCT`, or `RANGE<T>` with that metadata and `start` and `end` fields |
| `Dictionary` with integer keys | Its value type |

## Reading large results through the Storage Read API

A complete first page stays on REST. A continuation token, or an oversized row on the first page,
selects Storage Read when available. Both paths return the same schema. After delivering rows,
the reader keeps the selected transport. An oversized row on a later REST page fails the stream.

The driver falls back to REST if the job's result table cannot be resolved, the destination is a
single partition decorator, the session is empty, or its schema is unsupported or cannot be
reconciled. Malformed schemas return `INVALID_DATA`. Session creation can also fall back on
`PERMISSION_DENIED`, `UNIMPLEMENTED`, `RESOURCE_EXHAUSTED` or `INVALID_ARGUMENT`.
Other failures propagate. Unavailable or failed connections retry for up to a minute. A session
creation that never answers times out after two minutes.

Permission and unimplemented-service refusals are cached per billing project within a database.
To retry after a permission change, set `bigquery.query.use_storage_api_disabled_client=false`
on the connection. Setting it on a statement affects only that statement's configuration.

Reads use one stream by default to preserve order. A result has its own Storage Read connection,
including for parallel streams and resumptions. An unanswered stream open times out after two
minutes. A stream with room for more data resumes after two minutes without a complete response.
Each consecutive failure doubles that silence limit. Five failures give `TIMEOUT` after about
10 minutes on a dead connection or up to 62 minutes on an open, silent stream.

Readers budget 200 completed batches and 64 MiB in backing allocations, plus 64 MiB of decoded
inputs awaiting REST conversion. An oversized batch can use a whole budget. Active response
pages, conversions and batches already returned to the caller use additional memory.

Pass partition descriptors unchanged to `AdbcConnectionReadPartition`. They carry the creating
statement's read options and read as of the job's end. Storage Read of an anonymous result table
is free. Reading a permanent destination table can incur data-extraction charges. Beyond the
table's time-travel window the driver falls back to REST.

## Result-schema metadata

`BIGQUERY:query_id` is the job ID or a jobless query's ID. Statistics appear only when BigQuery
reports them. Counts are decimal strings. Each key also has a PascalCase alias, such as
`BIGQUERY:Statistics:Query:StatementType`.

- `BIGQUERY:statistics:query:total_bytes_processed` and `BIGQUERY:statistics:total_bytes_processed`
- `BIGQUERY:statistics:query:total_bytes_billed`
- `BIGQUERY:statistics:query:slot_millis`
- `BIGQUERY:statistics:query:num_dml_affected_rows` (DML only)
- `BIGQUERY:statistics:query:statement_type`

A SELECT requires a schema even for zero rows. Missing optional job metadata leaves the
corresponding keys absent. The common partition schema omits per-job keys. Each partition's
own stream carries them.

## Bulk ingest

Bulk ingest writes Arrow batches to a pending Storage Write stream and commits the rows together.
Enable autocommit and select the target table, catalog and schema. Table preparation is separate
from committing the rows.

| Mode | Behavior |
| --- | --- |
| `create` | Requires a new table. A later failure can leave that table in place. |
| `append` | Requires an existing, compatible table. |
| `create_append` | Creates a missing table or appends to an existing one. |
| `replace` | With a matching schema, uploads before truncating. With a different schema, recreates the table first. Failure after either DDL step can leave the table empty. |

Check the target before retrying an uncertain commit, which may have written every row.
An unanswered append is replayed at its original offset after five minutes. Unanswered stream
control calls time out after one minute. A dry run checks target, mode, schema and request room,
retains the binding and returns zero. It does not inspect row values.

- Append matches columns by name, ignoring order and case. Omitted nullable and repeated
  columns take their default, NULL or an empty array. Required columns must be supplied even
  when they have defaults. Concurrent incompatible schema changes can fail the ingest.
- Values must fit the destination's decimal precision, scale and declared string/bytes length.
  Refused values report their input row. An all-null Arrow field can take a nullable destination's
  type. Plain strings can supply JSON or WKT geography.
- Storage Write column names must match `[A-Za-z_][A-Za-z0-9_]*`. Appending to a table with a
  flexible column name at any level returns `NOT_IMPLEMENTED`.
- A NULL struct may have nullable scalar children. Required or repeated descendants can cause
  Storage Write to reject it. RANGE bounds must be increasing at microsecond precision. A NULL
  bound is unbounded. Storage Write rejects DATETIME bounds beyond `3600-12-31 23:59:59.999999`.
- Bound `ARRAY<TIMESTAMP>` fields return `NOT_IMPLEMENTED` in every mode. An append may omit
  such a destination column. To populate it, stage an `ARRAY<STRUCT<ts TIMESTAMP>>` and convert
  it with SQL:

  ```sql
  INSERT INTO target (id, ts)
  SELECT id, ARRAY(SELECT item.ts FROM UNNEST(ts) AS item WITH OFFSET AS pos ORDER BY pos)
  FROM staging
  ```

## Endpoint overrides

Endpoint settings determine where credentials are sent. By default the following rules apply.

| Endpoint | Accepted destination |
| --- | --- |
| Explicit `bigquery.endpoint` option and aliases | Any supported host and scheme, including HTTP. Anyone who can set this option can receive the credentials. |
| URI host, Storage Read/Write, Cloud Storage, Dataproc or Vertex AI | HTTPS on `googleapis.com` or its subdomains. Anonymous authentication permits other hosts. |
| OAuth access-token endpoint and document `token_uri` | Google APIs hosts over HTTPS, or `accounts.google.com` over HTTPS. |
| STS endpoint, document `token_url` or `service_account_impersonation_url` | Google APIs hosts over HTTPS. Applies to nested source credentials. |

`bigquery.allow_untrusted_endpoint=true` lifts host restrictions. Set it explicitly on the
database. A URI cannot grant this trust. Explicit HTTP sends tokens in cleartext. Driver-validated
URL hosts must be ASCII, including with opt-in. Use Punycode for internationalized names.

A credential document's `credential_source` names the identity provider and may use a separate
host. For URI-supplied credentials, executable sources are forbidden and file sources must be
regular files of at most 1 MiB, including in nested documents. An endpoint opt-in does not
relax those file rules. Machine-configured ADC is trusted. With option-configured impersonation,
the credential document's `universe_domain` must be `googleapis.com` under the default rules.

The driver rejects redirects for its REST and external identity-provider requests. The auth SDK
can follow redirects during OAuth and STS exchanges, so validation covers the initial URL only.
See [UP-100](UPSTREAM.md#up-100-sdk-token-exchanges-follow-redirects). A reused REST pool keeps
the proxy settings it read when created, and idle connections can outlive a database by 90 seconds.

## Table statistics

`GetStatistics` returns `adbc.statistic.row_count` as an exact Int64 for a regular table. A
streaming buffer or materialized view gives an approximate Float64. Views and external tables
have no statistics. Other reported statistics are Int64. Missing values are omitted.

| Name | Value | Reported as |
| --- | --- | --- |
| `bigquery.statistic.total_logical_bytes` | Total logical bytes. | approximate |
| `bigquery.statistic.total_physical_bytes` | Total physical (stored) bytes. | approximate |
| `bigquery.statistic.active_logical_bytes` | Logical bytes under active (short-term) storage pricing. | approximate |
| `bigquery.statistic.long_term_logical_bytes` | Logical bytes under long-term storage pricing. | approximate |
| `bigquery.statistic.time_travel_physical_bytes` | Physical bytes held by the time-travel window. | approximate |
| `bigquery.statistic.partition_count` | Number of partitions, which BigQuery updates with a delay. | approximate |
| `bigquery.statistic.last_modified_time` | Last modification, epoch milliseconds. | exact |

## Metadata catalogs

`GetObjects` and `GetStatistics` enumerate the project named by a literal catalog filter,
including projects other than the current one. A missing project gives an empty result. A null
or wildcard filter searches only the current catalog. Both calls include accessible hidden
datasets unless `bigquery.skip_hidden_datasets` is set. Entries dropped during listing or refused
with access-denied or reasonless HTTP 403 are skipped. Other service restrictions fail the call.

Schema and table filters match case-sensitively. Direct lookup of a literal name follows
BigQuery's rules in a case-insensitive dataset. A replaced table is reported by its described
type. Required and repeated columns are non-nullable in both XDBC nullability fields.

## Diagnostics

Set `ADBC_DRIVER_BIGQUERY_LOG_LEVEL` before the process first initializes the driver. Valid
values are `error`, `warn` (or `warning`), `info` and `debug`, ignoring case. Unset or empty
disables logging. Lines go to stderr with a UTC timestamp. In Jupyter they appear in the kernel
console.

Use `warn` for Storage Read fallbacks and failed metadata reads, cancellations or session cleanup.
Use `debug` to see read paths and retries. REST and Storage Read send
`User-Agent: bigquery-adbc/<version>` plus optional `bigquery.user_agent` text. Storage Write
uses the SDK user agent.

## Native API

The C ABI serializes ordinary calls on a handle. Option getters can wait behind execution,
except the progress getters. Keep the shared library loaded for the life of the process.
After `fork`, open a new database in the child. Inherited C handles return `INVALID_STATE`
and releasing them in the child leaks their inherited storage. A blocking Rust call on an
inherited object panics.

Arrow C Data and Stream producers must provide valid memory for every pointer and length.
The driver can validate descriptors but cannot infer an allocation's actual capacity. A bound
stream that its producer releases, or whose `get_next` it clears, while the driver reads it fails
the next read.

## Rust API

Releases from 0.8.0 publish the Rust crate to [crates.io](https://crates.io/crates/bigquery-adbc).
Its API is unstable, and a minor release may break it. Use the `adbc_core` version from
[Cargo.toml](../Cargo.toml) so the trait types match, and lock the dependencies.

```toml
bigquery-adbc = { version = "0.8", default-features = false }
adbc_core = "0.25.0"
```

Disabling default features omits the C ABI. Cargo feature unification also applies the driver's
`release_max_level_off` logging settings and ASCII-only `idna_adapter` pin to the host application.

The API is synchronous. From async code use `spawn_blocking` or a multithreaded Tokio runtime.
A blocking call in a current-thread runtime panics. When called within Tokio, remote cancellation
runs in the background and failures appear in diagnostics. The [Rust example](../examples/query.rs)
opens a database and reads Arrow batches. The option key enums are `BigQueryDatabaseOption`,
`BigQueryConnectionOption` and `BigQueryStatementOption`.
