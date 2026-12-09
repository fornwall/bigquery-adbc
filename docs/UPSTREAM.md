# Upstream issues affecting bigquery-adbc

These BigQuery service, SDK and client behaviors affect the driver or its tests. The IDs identify
workarounds in the source. Dependency findings apply to the versions pinned in [Cargo.lock](../Cargo.lock)
and the integration suites. See the [Go comparison](GO-DRIVER-COMPARISON.md) for driver differences.

## BigQuery Storage Write service

| ID | Behavior | Effect on this driver |
| --- | --- | --- |
| UP-19, UP-20 | Arrow day-time intervals can be corrupted on append. Arrow Duration arrays are unsupported. | Convert both to month-day-nanosecond intervals. [Day-time interval report](https://issuetracker.google.com/issues/553218234) |
| UP-26 | A recreated table can still return `NOT_FOUND` during stream creation or the first append. | Retry for a bounded period. The race can outlast it. Run `scripts/run-one-live-test.sh bulk_ingests_after_rapid_table_recreation`. [Service report](https://issuetracker.google.com/issues/553199047) |
| UP-30 | `RANGE<DATETIME>` bounds need packed civil-time encoding. The service rejects packed bounds beyond year 3600. | Encode the bounds before append. [Service report](https://issuetracker.google.com/issues/553218235) |
| UP-89 | Repeated decimal elements are read at scale 9 (NUMERIC) or 38 (BIGNUMERIC). | Rescale before sending, including parameterized columns. |
| UP-90 | Appending a repeated TIMESTAMP field fails even for empty arrays. | Refuse the field before writing. See the [staging workaround](REFERENCE.md#bulk-ingest). |
| UP-96 | Arrow appends fail for tables with flexible column names, even if the append omits the column. | Restrict ingest targets to supported ASCII column names at every nesting level. |

## Google Cloud Rust SDK and transport

| ID | Behavior | Effect on this driver |
| --- | --- | --- |
| UP-41 | Storage Write drops structured `StorageError` details. | Check schema compatibility before append. A concurrent schema change can still lose the specific status. [SDK issue](https://github.com/googleapis/google-cloud-rust/issues/6127) |
| UP-43 | Overridden endpoints can receive credentials outside the expected host. | Validate destinations and impersonation domains before constructing clients. See [endpoint overrides](REFERENCE.md#endpoint-overrides). |
| UP-56, UP-68 | Generated clients include unused Storage RPCs and the BigQuery query surface has no separate feature gate. | The release library links code for unused operations. |
| UP-61, UP-66 | Pending-stream appends have no deadline or reconnect on their own. | Bound the wait, reopen the stream and replay at the original offset. [Timeout issue](https://github.com/googleapis/google-cloud-rust/issues/6781), [reconnection issue](https://github.com/googleapis/google-cloud-rust/issues/6851) |
| UP-69 | AWS SigV4 date formatting brings in the `jiff` dependency. | Included in the native build through `google-cloud-auth`. |
| UP-81, UP-82 | External-account credentials ignore `token_lifetime_seconds` and do not check AWS `environment_id`. | JSON credentials can silently use the default 3,600-second lifetime or be treated as `aws1`. |
| UP-83 | Storage Write's retry policy does not reach the control-plane RPCs. | The driver retries transient stream creation, lookup, finalize and commit failures. |
| UP-88, UP-140 | The token cache can serve a transient failure for ten seconds or a permanent one for the credential's lifetime. | A transient failure can outlast the request's retry budget. On a permanent refusal the driver rebuilds the refused layer. |
| UP-93 | The writer exposes no user-agent setting. | Storage Write keeps the SDK user agent. |
| UP-153 | Generated gRPC clients copy resource names into `x-goog-request-params` without percent-encoding. `http` 1.6 rejects the non-ASCII bytes a table name can contain. | `http` stays below 1.6 until a release carries the [encoding fix](https://github.com/googleapis/google-cloud-rust/issues/7470). |
| UP-101, UP-102 | SDK token exchanges and gRPC streams can stall indefinitely. | Bound token and stream waits locally. A background token refresh can remain blocked. See [Storage Read timeouts](REFERENCE.md#reading-large-results-through-the-storage-read-api). |
| UP-103 | The pinned IDNA stub can panic on mixed-case non-ASCII hosts in debug builds. | Require ASCII hosts for URLs the driver validates. SDK-parsed ADC files are outside that check. |
| UP-104 | External-account file and URL subject-token sources have unbounded reads. | Limit URI-supplied files to regular files of at most 1 MiB. Explicit credentials, ADC and URL responses still rely on the SDK. |
| UP-141 | OAuth, STS and IAM token exchanges each construct an HTTP client. | Each exchange opens a connection and reloads system roots. [SDK discussion](https://github.com/googleapis/google-cloud-rust/pull/7459) |

### UP-100: SDK token exchanges follow redirects

The auth SDK follows redirects during user OAuth refresh and STS exchanges. A 307 or 308 can
forward the credential-bearing POST body beyond the initially validated host. The driver's own
REST and external identity-provider clients refuse redirects. See the [endpoint rules](REFERENCE.md#endpoint-overrides).

## Apache Arrow ADBC and Driver Foundry

| ID | Behavior | Workaround |
| --- | --- | --- |
| UP-27, UP-28 | C++ temporal ingest fixtures use nanoseconds that cannot round-trip through BigQuery and reuse a physical table across cases. | Select exact microsecond values and give each subcase a separate table. |
| UP-29, UP-31 | C++ validation assumes isolated namespaces and preservation of null arrays. | Create per-test datasets, scope metadata filters and allow null arrays to read back empty. See the [validation patch](../integration/adbc-validation/patches/validation-quirks.patch). |
| UP-38 | Foundry expects approximate row counts to reflect writes immediately. | The BigQuery override accepts a nonnegative estimate. |
| UP-46 | Rust `adbc_core` includes rejected option values in conversion errors. | Format option errors locally to avoid exposing credentials. |
| UP-84 | The Python manager sends Ctrl-C on a partition read to the statement. | Cancel the connection to stop the read. [Manager fix](https://github.com/apache/arrow-adbc/pull/4814) |
| UP-87 | Python `adbc_clone` loses autocommit and the backend setting. | Open a second connection with `dbapi.connect()`. |
| UP-92 | The Python manager's DB-API type objects can report both equality and inequality with the same Arrow type. | The package wraps the type objects with consistent comparisons. |
| UP-95 | Python `Cursor.adbc_ingest` retains the last explicit catalog and schema. | Pass `catalog_name=""` and `db_schema_name=""` to restore defaults, or use a fresh cursor. |
| UP-150 | Closing a Python manager `AdbcStatement` twice miscounts open statements. Alone it raises `RuntimeError`; beside another open statement it lets the connection close under that statement. | DB-API cursors close their statement once. [Manager fix](https://github.com/apache/arrow-adbc/pull/5023), not in 1.13.0 |
| UP-151 | The Python manager sets a boolean connection option a second time as bytes, which the driver rejects with `INVALID_ARGUMENT`. | Pass `"true"` or `"false"`, as the `bigquery_adbc` option types do. [Manager fix](https://github.com/apache/arrow-adbc/pull/5022), not in 1.13.0 |

## dbt

| ID | Behavior | Effect |
| --- | --- | --- |
| UP-78 | dbt attributes every listed relation to the requested schema. | A wildcard match can misattribute tables. Literal `GetObjects` filters require support from both client and driver. |
| UP-79 | An unknown table type fails dbt's relation listing. Releases through 2.0.13 panic instead. | The driver reports unrecognized types as TABLE. |
| UP-86 | dbt discards seed and copy job IDs. | The driver returns the ID but it is missing from `run_results.json`. |
| UP-91 | Removing a policy tag from `persist_docs` sends no update for that column. | The tag stays in BigQuery. The driver cannot infer the requested removal. |
| UP-152 | dbt pins Rust 1.96, whose `-C strip` misaligns the string table of macOS dylibs. macOS 27 refuses to load them, so every proc macro fails with "can't find crate". | The patched dbt build uses Rust 1.100.1, as the driver does. Rust 1.98 fixes it. [Rust issue](https://github.com/rust-lang/rust/issues/157750) |
