# Upstream issues

This page is for maintainers. It lists problems in BigQuery and in the projects this driver builds
on that the driver or its tests work around, or that its users can run into. They apply to the
versions in [Cargo.lock](../Cargo.lock) and to those the integration suites pin.

When you update a dependency, go through its section and remove what has been fixed, here and in the
code. Entries without a link have no known report. Behavior of the Go driver belongs in the
[comparison](GO-DRIVER-COMPARISON.md).

## BigQuery Storage Write

These can go when the service changes, which only a live test can show.

| Issue | What we do |
| --- | --- |
| Appending Arrow day-time intervals can corrupt them ([report](https://issuetracker.google.com/issues/553218234)), and `Duration` arrays are refused. | Convert both to month-day-nanosecond intervals. |
| A table that was just recreated can be reported as `NOT_FOUND` when a stream is created or first written to ([report](https://issuetracker.google.com/issues/553199047)). | Retry for about three minutes, which is not always enough. `scripts/run-one-live-test.sh bulk_ingests_after_rapid_table_recreation` exercises it. |
| `RANGE<DATETIME>` bounds must be sent in a packed format, and bounds after the year 3600 are refused ([report](https://issuetracker.google.com/issues/553218235)). | Pack the bounds before appending. |
| Decimals in arrays are read with scale 9 (`NUMERIC`) or 38 (`BIGNUMERIC`), whatever scale was sent. | Rescale them first, also for columns with a declared scale. |
| Appending an array of timestamps fails, even if every array is empty. | Refuse the column, and document a [staging table](INGEST.md#limits-of-storage-write). |
| Appending Arrow data to a table with a flexible column name fails, even if the data leaves that column out. | Refuse tables with such names at any level. |

## Google Cloud libraries for Rust

### Storage Write client

| Issue | What we do | Until |
| --- | --- | --- |
| Structured `StorageError` details are dropped ([issue](https://github.com/googleapis/google-cloud-rust/issues/6127)). | Check the schema before appending. If it changes during an ingest, the error can still lack its specific status. | The issue is resolved |
| An append has no deadline ([issue](https://github.com/googleapis/google-cloud-rust/issues/6781)) and a pending stream does not reconnect ([issue](https://github.com/googleapis/google-cloud-rust/issues/6851)). | Limit the wait, reopen the stream and send again at the same offset. | Both issues are resolved |
| The retry policy does not cover creating, finding, finalizing and committing a stream. | Retry those calls in the driver. | The client retries them |
| The user agent cannot be set. | Storage Write requests carry the library's user agent. | The client has a setting |

### Generated clients

| Issue | What we do | Until |
| --- | --- | --- |
| Table names are copied into the `x-goog-request-params` header without percent-encoding ([issue](https://github.com/googleapis/google-cloud-rust/issues/7470), closed as completed). From version 1.6, `http` refuses non-ASCII bytes there. | Keep `http` below 1.6. | We use a release that has the fix |
| A gRPC stream can wait forever. | Limit the wait in the driver. See [stalled streams](QUERIES.md#stalled-streams). | The clients have deadlines |
| Unused Storage calls and the query API cannot be left out with a Cargo feature. | Accept a larger library. | There are separate features |

### Authentication library

| Issue | What we do | Until |
| --- | --- | --- |
| A token exchange can wait forever. | Limit the caller's wait. A refresh in the background can remain stuck. | The library has a deadline |
| A failed token is cached, for ten seconds if the failure is temporary and for the life of the credentials if it is permanent. | Build the refused credentials again after a permanent failure. A temporary one can outlast a request's retries. | Failures are no longer cached |
| Each exchange creates an HTTP client, which opens a connection and loads the system's root certificates again ([proposed fix](https://github.com/googleapis/google-cloud-rust/pull/7459), closed without merging). | Nothing. | The client is reused |
| Credentials can be sent to whatever host an endpoint or credential document names. | Check [every destination](AUTHENTICATION.md#where-credentials-may-be-sent) and the impersonation domain before creating a client. | The library checks them |
| External account files and token URLs are read without a size limit. | Accept only regular files up to 1 MiB if a URI names the credentials. Other sources have no limit. | The library has a limit |
| External account documents ignore `token_lifetime_seconds` and do not check the AWS `environment_id`. | Nothing. Tokens can silently last the default 3,600 seconds, and any environment is treated as `aws1`. | The library honors both |
| Signing AWS requests brings in the `jiff` crate for date formatting. | Accept a larger library. | The dependency is gone |

### Token exchanges follow redirects

The authentication library follows redirects when it refreshes a user's token and when it exchanges
a token at the Security Token Service. A 307 or 308 response can forward the request body, which
holds the credentials, to a host that the driver did not check. The driver's own REST and identity
provider requests refuse redirects. This entry can go when the library refuses them too, or lets us
supply the HTTP client.

## Other Rust crates

| Issue | What we do | Until |
| --- | --- | --- |
| The `idna_adapter` stub that the driver pins can panic on a host with mixed case and non-ASCII letters, in debug builds. | Require ASCII hosts in URLs the driver checks. Credential files that only the authentication library reads are not covered. | The stub is fixed or no longer used |
| `adbc_core` repeats a rejected option value in its error message. | Write those errors in the driver, so that credentials are not exposed. | The messages leave out the value |

## Python driver manager

| Issue | What to do | Until |
| --- | --- | --- |
| Ctrl-C during a partition read cancels the statement instead of the connection ([open fix](https://github.com/apache/arrow-adbc/pull/4814)). | Call `connection.adbc_cancel()` from another thread. | The fix is released |
| A boolean connection option is set a second time as bytes, which the driver refuses ([merged fix](https://github.com/apache/arrow-adbc/pull/5022), not in 1.13.0). | Pass `"true"` or `"false"`, as the package's option types do. | A release has the fix |
| Closing an `AdbcStatement` twice miscounts the open ones. Alone, the second close raises `RuntimeError`. Beside another open statement, it lets the connection close under that one ([merged fix](https://github.com/apache/arrow-adbc/pull/5023), not in 1.13.0). | Use DB-API cursors, which close their statement once. | A release has the fix |
| `adbc_clone` loses the autocommit and backend settings. | Open another connection with `dbapi.connect()`. | `adbc_clone` keeps them |
| A DB-API type object can be both equal and unequal to the same Arrow type. | The package wraps the type objects. | Comparisons are consistent |
| `Cursor.adbc_ingest` remembers the last catalog and schema. | Pass `catalog_name=""` and `db_schema_name=""`, or use a new cursor. | Each call starts from the defaults |

## Validation suites

| Suite | Issue | What we do |
| --- | --- | --- |
| ADBC C++ | Time values have nanoseconds that BigQuery cannot store, and several cases share a table. | Use whole microseconds, and a table for each case. |
| ADBC C++ | Tests assume a database of their own, and that a NULL array stays NULL. | Create a dataset for each test, narrow the metadata filters and accept empty arrays, with a [patch](../integration/adbc-validation/patches/validation-quirks.patch). |
| Driver Foundry | Approximate row counts are expected to include new rows at once. | Accept any count that is not negative. |

## dbt

| Issue | Effect |
| --- | --- |
| Every relation in a listing is attributed to the schema that was asked for. | If an underscore in the name matches another dataset, its tables are misattributed. Exact filters need support in dbt as well as in the driver. |
| A table type that dbt does not know fails the listing. Releases up to 2.0.13 panic. | The driver reports unknown types as `TABLE`. |
| The job IDs of seeds and table copies are discarded. | They are missing from `run_results.json`, although the driver returns them. |
| Removing a policy tag from a column in `persist_docs` sends no update for it. | The tag stays in BigQuery. The driver cannot know that it should go. |
| dbt pins Rust 1.96, which strips macOS libraries in a way that macOS 27 refuses to load ([Rust issue](https://github.com/rust-lang/rust/issues/157750), fixed in 1.98). Building fails with "can't find crate". | The patched dbt is built with the driver's Rust version, until dbt pins 1.98 or later. |
