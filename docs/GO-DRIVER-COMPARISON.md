# BigQuery ADBC driver differences

bigquery-adbc is the Rust implementation. The [Go driver](https://github.com/adbc-drivers/bigquery/tree/main/go)
is the reference implementation. The comparisons below use Go's default required-job mode unless
specified. dbt uses a [Go fork](https://github.com/dbt-labs/bigquery-adbc) with additional
[dbt operations](DBT.md). IDs identify differences cited in the source.

## Bulk ingestion

| ID | Rust | Go |
| --- | --- | --- |
| G1 | Requires autocommit. A manual transaction returns `INVALID_STATE` before consuming input. | Ingests outside the transaction, so rollback leaves the rows in place. |
| G2, G29 | Storage Write only, uncompressed. Rejects the load method and compression option. | Defaults to Parquet load jobs. Storage Write uses ZSTD regardless of the compression option. |
| G7 | Checks append schemas before opening the stream. Incompatibility returns `ALREADY_EXISTS`. Checks decimal precision and length limits. | Detects mismatches from service errors. Status depends on the method and error reason. |
| G11, G24 | Converts all Arrow interval layouts and accepts whole-day Date64 values. | Cannot create either type of column. Storage Write sends the values unconverted. The load path can truncate a Date64 on append. |
| G22, G78 | Splits batches into bounded requests. Retries transient stream operations, replays appends at their offsets and checks commit errors. | Sends each batch in one request, retries limited not-found cases and discards the commit response. |
| G23, G79 | Validates the first nonempty batch before creating or replacing a table. Refuses views, external tables and snapshots as ingest targets. | Prepares the target first. A failed ingest may have changed it, and replace can delete a non-table object. |
| G30 | A dry run checks target and schema, returns zero and keeps the binding. | Writes the data. |
| G38 | Reports rejected row positions in the input stream and append. | Reports the RPC status only. |
| G53 | Widens small integer and floating-point types on ingest. Rejects UInt64 ingestion. | Cannot create columns from these small Arrow types. |
| G63 | Storage Write uses configured credentials, quota project, impersonation and endpoint. | Uses ambient credentials and the public Storage endpoint. |
| G71 | Replaces a changed schema with one DDL statement. With a matching schema, truncates after upload and before commit. Requires permission to run jobs. | Deletes the table and recreates it. Failure between requests leaves no table. |
| G92, G93 | Rescales array decimals and rejects bound repeated TIMESTAMP fields before writing. | Storage Write can silently change an array decimal's value or fail the timestamp append after table creation. |

## Query parameters

| ID | Rust | Go |
| --- | --- | --- |
| G9, G10 | Binds annotated JSON, GEOGRAPHY, RANGE and typed scalar NULLs. Supports Arrow intervals and durations. | Binds strings as STRING, structs as STRUCT and NULLs as STRING. Refuses intervals and durations. |
| G17, G21 | Validates declared precision and chooses NUMERIC or BIGNUMERIC from the value domain. Supports all four decimal widths and negative scales. | Selects the parameter type by Arrow width and uses NUMERIC for ingestion. A parameter value may be rounded. |
| G18 | Supports empty arrays and structs. Refuses null array elements and directly nested arrays locally. | Empty composites fail. Nested arrays and null elements reach the service. |
| G53 | Rejects UInt64 parameters above INT64 range locally. Widens Float16/32 to their exact value. | Sends UInt64 to the service and uses shortest-decimal float formatting. |
| G50 | Streams row-returning queries in parameter order. DML, DDL and destination queries finish every parameter row before returning. | Buffers results before returning the reader. Results can arrive out of order or fill the channel and block execution. |
| G61, G70 | Infers parameter schemas by dry run and accepts `adbc.statement.bind_by_name`. | Returns `NOT_IMPLEMENTED` for both. |

## Query execution and results

| ID | Rust | Go |
| --- | --- | --- |
| G8 | Executes partitioned queries as jobs and supports repeatable partition reads. | Returns `NOT_IMPLEMENTED`. |
| G25, G46 | Ordinary queries use `jobs.query` with optional job creation. A complete REST page stays on REST. Conversion is cancellable and bounded by available CPUs and an input byte budget. Downloads can exceed 60 seconds while data arrives. | Defaults to `jobs.insert` and Storage Read for every result. |
| G26, G27 | Uses one ordered read stream by default. Parallelism is opt-in. Checks batch counts, resumes stalled streams, and reuses the query schema after fetching the job. | Chooses parallelism by scanning SQL for ORDER BY, which can miss valid clauses. Fetches job and table metadata. |
| G31, G32 | Reports available job statistics. Returns unknown row counts for DDL, dry runs and destination queries. Destination queries return schema only. | Emits zero for missing statistics. Returns zero for DDL and may return bytes processed or table size for dry runs or destination queries. The fork can report target size after DML. |
| G45 | Reads the script's own result. A denied or inapplicable Storage Read session can fall back to REST. | Follows child query tables. Some scripts ending in DML, DDL or ASSERT can hang. The fork returns an empty result for these. Go propagates Storage Read failures. |
| G47, G48 | Reuses submission IDs, recovers ambiguous named jobs across locations and can rerun an eligible confirmed transient job failure. Gives up after ten minutes of consecutive polling failures. A dbt seed or copy resolves its destination location. | The SDK surfaces duplicate or lost submissions and polls until context cancellation. The fork lets BigQuery infer seed and copy locations. |
| G49 | Stops local work on cancellation. Pending submissions finish in the background so the driver can cancel the job once identified. A jobless or unidentified execution may finish first. | Aborts the pending submission and polls for its chosen job ID. |
| G52 | Exposes processed bytes and maximum progress from existing responses. | Returns `NOT_FOUND` for progress getters. |
| G58, G91 | Uses a BigQuery-specific Arrow IPC codec. Unsupported read schemas can fall back to REST. A reader-construction error releases resources. | Uses Arrow Go. Some construction errors leak an IPC reader. The fork fixes the leak. |
| G87, G88 | Jobless results use REST. Paginated jobs use table-backed Storage Read. Both use the REST table schema and return collation metadata. Refuses Go's job mode, result format and Arrow compression options. | Optional-job mode supports inline Arrow and job-default streams without session-create permission. Inline schemas can be inferred from batches, have different job metadata and fail on collated columns. |
| G137 | Each result owns a Storage Read connection, shared by its own streams. | The connection shares a client across results, including paused readers. |

## Errors and diagnostics

**G51.** Rust supplies structured error details, SQLSTATE `42000` for invalid queries and access
denials, and dbt's `adbc.bigquery.job.error_reason` for confirmed failed jobs, including copies
and seeds. Go supplies status and message. Both link to a failed job in the BigQuery console.
See the [error contract](REFERENCE.md#errors).

| Condition | Rust | Go |
| --- | --- | --- |
| Backend, rate limit or quota | `IO` | `INTERNAL` |
| `tableUnavailable` / `resourceInUse` | `IO` / `INVALID_STATE` | `NOT_FOUND` / `INTERNAL` |
| Job stopped at its timeout | `TIMEOUT` | `CANCELLED` |
| HTTP 401 / unclassified HTTP 403 | `UNAUTHENTICATED` / `UNAUTHORIZED` | `UNAUTHORIZED` / call-site default |
| Transient transport or token exchange failure | `IO` | Call-site default, except discrete OAuth transport failures |
| gRPC `OUT_OF_RANGE` | `INVALID_STATE`, or `INVALID_DATA` for an unreadable value | `INVALID_ARGUMENT` |

**G86.** Rust reads the log level once per process and writes timestamped text to stderr when
enabled. Go reads it at each database initialization and supports JSON logs, a temporary file sink
and a custom logger. Its default includes errors.

## Transactions and sessions

- **G16.** Rust begins the next transaction lazily, creates a new session with the BEGIN job and
  uses the default dataset's location when available. An uncertain SQL transaction ending blocks
  further SQL until an ADBC transaction boundary. Go begins immediately after commit or rollback,
  creates sessions separately and leaves mixed SQL and ADBC transaction control undefined.
- **G40.** Rust accepts default or snapshot isolation and reports snapshot. Go refuses the option.
- **G64.** Closing a Rust connection rolls back its open transaction and ends the session.
  Statements that outlive it fail. Go leaves the session to expire.

## Metadata

| ID | Rust | Go |
| --- | --- | --- |
| G33, G77 | Uses null for inapplicable XDBC fields, reports repeated columns as non-nullable and emits GoogleSQL type names including ARRAY. | Supplies placeholder sizes, Arrow type IDs or self-referencing scopes. Uses REST names and reports repeated columns as nullable. |
| G34, G75 | Can open without a project. A literal catalog filter enumerates the named project. An unfiltered listing uses the current catalog. | Requires a project at open and enumerates the original project. |
| G35, G60 | Uses table metadata for row counts, including hidden datasets. Ordinary counts are exact unless a streaming buffer is present. Materialized-view counts are approximate. | Uses approximate partition statistics. Adds total billable bytes and omits hidden dataset statistics. |
| G36 | Answers XDBC info codes, omits unrecognized codes and reports an unknown vendor Arrow version as null. | Supports fewer codes, returns null rows for unknown codes and a placeholder Arrow version. |
| G39, G55 | A view with no usable schema fails `GetTableSchema`. Table-depth listings skip per-table describes by default and return null constraints. Describes run 16 at a time. | Reports an empty schema for that view and describes every listed table, 8 at a time. |
| G56, G69, G74 | Matches patterns case-sensitively. An empty type list matches nothing. Direct lookup requires a literal name. The fork's `disable_wildcards` makes underscores literal. | Matches patterns case-insensitively, treats an empty type list as any type and enumerates datasets. |
| G62, G72 | Skips entries lost to deletion, access denial or a reasonless 403 during a walk. Propagates other service restrictions. | Fails a table's reasonless 403 and can fail the entire walk for a lost dataset. |
| G65, G66 | Uses BASIC table-definition metadata and dbt keys. Fields carry explicit decimal/length parameters, policy tags and element types. Omits absent values. | Includes storage accounting and different aliases, defaults and policy-tag spelling. See [field metadata](REFERENCE.md#supported-types). |
| G141 | `bigquery.skip_hidden_datasets` and `bigquery.skip_query_result_tables` also apply to `GetStatistics`. | Applies them to `GetObjects` only. Its `GetStatistics` always omits hidden datasets. |
| G73 | Reports unrecognized table types as TABLE. | Passes the value through, which fails dbt's relation listing or panics a dbt release. |
| G82 | Bounds transient retries, retries table creation only after definite rejection and rereads the ACL after an ETag conflict. | The SDK retries selected failures until the context ends. |
| G136 | Resolves a numeric view project before granting access. | Upstream Go has no authorized-view operation. The fork compares project spellings literally and may duplicate a grant. |

## dbt operations

| ID | Rust | Go |
| --- | --- | --- |
| G138 | One `pooling_timeout` deadline covers a Python model's submission and polling, and zero disables it. Statement cancellation or an expired deadline asks Dataproc or Vertex AI to cancel the abandoned work. A notebook operation must be nested under its execution job. | Upstream Go has no Python-model operations. In the fork a zero timeout fails at once, the notebook job wait restarts the budget after creation and sleeps through cancellation, and nothing cancels remote work. It polls whatever precedes `/operations/` as the job. |
| G139 | Empty bytes clear `adbc.bigquery.ingest.csv_schema`, as an empty value clears the other dbt options. | The fork fails to decode empty bytes with `UNKNOWN` and keeps the previous schema. |

## Configuration and authentication

| ID | Rust | Go |
| --- | --- | --- |
| G5, G6, G83 | Validates catalog and schema before changing them. Existing statements inherit changes unless overridden. Clearing the catalog restores the configured project. | Assigns the catalog unchecked, assigns the schema before validation finishes and copies defaults at statement creation. |
| G12, G28 | Supports GoogleSQL only. Rejects legacy SQL options and the deprecated billing tier. | Accepts them. |
| G13, G44 | Accepts the fork's endpoint aliases. A bare host uses HTTPS. Authenticated non-REST endpoints generally require trusted Google HTTPS hosts or explicit opt-in. Explicit REST overrides are trusted. | Accepts arbitrary endpoints, rejects the fork's aliases and uses plaintext for a bare Storage host. See [endpoint overrides](REFERENCE.md#endpoint-overrides). |
| G15 | Uses a retained-byte budget and refuses `bigquery.query.result_buffer_size`. | Exposes a batch-count buffer size, default 200. |
| G19, G68 | Setting a URI resets database configuration. Rejects duplicate, conflicting and unused parameters, preserves bracketed IPv6, decodes credentials once and restricts URI-supplied credential sources. | Preserves some previous settings, tolerates extra path segments and unused parameters, double-decodes credentials and delegates file and executable sources to its auth library. |
| G20 | Validates resource-name segments and parses domain-scoped projects and four-part Iceberg targets. | Splits qualified names at every dot and accepts four-part destination tables, so `example.com:p.d.t` reads as project `example`. The fork supports domain-scoped projects but rejects four-part targets. |
| G41, G42 | Auth and impersonation settings are database-scoped. Driver keys and enum values ignore ASCII case. Boolean strings are `true` and `false`. | Allows connection-level credentials, matches keys and enums exactly and accepts single-letter and numeric booleans. |
| G43, G57 | Accepts false for temporary ingestion, read-only and incremental execution. Statement getters for project and dataset direct callers to the statement defaults. | Refuses those boolean options and delegates the getters to the connection. |
| G54 | Formats durations with ASCII units and whole subsecond components. | Can emit fractional microseconds and the micro sign. |
| G76, G89 | Supports scopes on base credentials. Impersonated tokens refresh even with an explicit lifetime. | Uses fixed base scopes and a static token when an impersonation lifetime is set. |
| G80, G81 | Rejects a null C option key or value. Credentials are write-only, the URI is redacted, unset getters return `NOT_FOUND` and impersonation settings are readable. | Treats null as empty, returns credential values and empty strings, and hides some impersonation settings. |
| G90 | Uses the configured impersonation source and quota project. Rejects unused credentials and anonymous impersonation. | Can silently use ambient credentials and drop the quota project. The fork uses the configured source. |
| G94 | Adds the custom user agent to REST and Storage Read requests. | Also accepts it per connection and sends it to Storage Write. |
| G96, G97 | Bounds credential file reads, redacts paths in errors and requires ASCII or Punycode URL hosts. | Reads whole files, quotes paths and converts internationalized hosts to Punycode. |
| G98 | Accepts four explicit JSON credential types. Workforce authorized-user files require ADC. | Also accepts `external_account_authorized_user` explicitly. |
| G135 | Rebuilds a permanently refused credential layer, rereading ADC when it can preserve the same source kind. | Retries token exchanges but reads ADC configuration once per connection. |
| G142 | TLS uses rustls's *ring* provider, which has no post-quantum key exchange. | Go's TLS prefers `X25519MLKEM768`. |
| G143 | Scopes in `bigquery.impersonate.scopes` do not enable impersonation. Without a target they become the base scopes, except for user credentials from ADC or a JSON document, which keep their consent grant. | Scopes alone count as impersonation and require a target principal. The fork makes them base scopes, which Go's auth library omits when it refreshes the same user credentials. |

## C interface and object lifecycle

- **G14.** Rust exports `AdbcDriverBigqueryInit` and `AdbcDriverInit` for driver managers.
  Go also exports the direct C API and `AdbcDriverBigQueryInit`.
- **G140.** Both release Linux x86-64 and ARM, Apple Silicon macOS and Windows x86-64 builds. Go
  also releases Windows ARM.
- **G59.** Rust validates Arrow descriptors and callbacks before import, checks a bound stream's
  callbacks before each read and releases rejected inputs. Null handles return `INVALID_ARGUMENT`.
  A panic poisons the affected handles. Go returns `INVALID_STATE` for null handles, can discard
  the top-level validity bitmap and calls into a stream its producer released, crashing on a
  cleared `get_next`. Both require valid producer-owned memory.
- **G95.** For a stream with no pending error, Rust returns an empty error with status `OK` from
  `AdbcErrorFromArrayStream`. Go returns NULL.

### G84. Connection option, cancel and `GetInfo`

| Case | This driver | Go driver |
| --- | --- | --- |
| Unknown key set before `AdbcConnectionInit` | `NOT_IMPLEMENTED` from `SetOption` | Accepts the option, then fails at `Init` |
| Order buffered options apply at `Init` | Catalog before schema, otherwise as set. The last value wins across aliases | Random, so `db_schema` can be validated against the wrong project |
| A buffered option fails at `Init` | `Init` fails and can be retried | A retry returns `INVALID_STATE` |
| `GetOption` before `Init` | `NOT_FOUND` | `INVALID_STATE` |
| Setting autocommit to its current value | No-op | `INVALID_STATE` |
| Unfiltered `GetObjects` or `GetStatistics` | The current catalog, else `bigquery.project_id` | The project the client was built with |
| `AdbcConnectionCancel` with nothing running | `INVALID_STATE`, as adbc.h specifies | `OK` |
| `GetInfo` with a non-NULL, zero-length `info_codes` | No rows | Every code |
| `GetInfo` schema and catalog terms (529, 531) | `dataset`, `project` | `Dataset`, `Project` |

### G85. Statement lifecycle and ingest options

| Case | This driver | Go driver |
| --- | --- | --- |
| `AdbcStatementRelease` with a result stream open | Stream stays readable | Stream fails |
| `Release` racing another call on another thread | The other call completes, or reports `INVALID_STATE` | Can panic, after which every call returns `INTERNAL` |
| Executing again after the binding was consumed | `INVALID_STATE` until rebound | Reuses the last row's parameters after a bound `ExecuteUpdate` |
| A dry run with bound parameters | Types them from the bound schema and keeps the binding | Consumes the binding |
| `ExecuteSchema` without a binding | Dry run that types `?` placeholders | BigQuery refuses `?` |
| Executing `?` without a binding | BigQuery's "Positional parameters are not supported", plus a hint to bind | BigQuery's message alone |
| `SetSqlQuery` | Clears the `adbc.ingest.target_*` options | Clears only `target_table` |
| Reading `adbc.ingest.target_*` and `mode` | The value set (`NOT_FOUND` while unset). `mode` defaults to `create` | `NOT_FOUND` |
| Invalid `adbc.ingest.target_*` value | `INVALID_ARGUMENT` from `SetOption` | Fails when writing |
| `ExecutePartitions` on an ingest statement | Runs the ingest and returns no partitions | `NOT_IMPLEMENTED` (G8) |
| `bigquery.query.create_session=true` with autocommit disabled | `INVALID_STATE` before any request | HTTP 400 from BigQuery |
| `create_append` or `replace` when another writer creates the target first | Appends to, truncates or recreates it | Fails with the `tables.insert` conflict |
