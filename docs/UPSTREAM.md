# Upstream issues

This page is for maintainers. It lists problems in BigQuery and in other projects that the driver or
its tests work around, or that users can run into. They apply to the versions in
[Cargo.lock](../Cargo.lock) and to those the integration suites pin.

A workaround can go once we use a version with the fix. When you update a dependency, go through its
section and remove what has been fixed, here and in the code. Entries without a link have no known
report.

## BigQuery Storage Write

Only a live test can show that one of these has been fixed.

| Issue | What we do |
| --- | --- |
| Appending Arrow day-time intervals can corrupt them ([report](https://issuetracker.google.com/issues/553218234)), and `Duration` arrays are refused. | Convert both to month-day-nanosecond intervals. |
| A table that was just recreated can be reported as `NOT_FOUND` when a stream is created or first written to ([report](https://issuetracker.google.com/issues/553199047)). | Retry for about three minutes, which is not always enough. `scripts/run-one-live-test.sh rapid_table_recreation` exercises it. |
| `RANGE<DATETIME>` bounds must be sent in a packed format, and bounds after the year 3600 are refused ([report](https://issuetracker.google.com/issues/553218235)). | Pack the bounds before appending. |
| Decimals in arrays are read with scale 9 (`NUMERIC`) or 38 (`BIGNUMERIC`), whatever scale was sent. | Rescale them first, also for columns with a declared scale. |
| Appending an array of timestamps fails, even if every array is empty. | Refuse the column, and document a [staging table](INGEST.md#limits-of-storage-write). |
| Appending Arrow data to a table with a flexible column name fails, even if the data leaves that column out. | Refuse tables with such names at any level. |

## Google Cloud libraries for Rust

### Storage Write client

| Issue | What we do |
| --- | --- |
| Structured `StorageError` details are dropped ([issue](https://github.com/googleapis/google-cloud-rust/issues/6127)). | Check the schema first. If it changes during an ingest, the error can lack its specific status. |
| An append has no deadline ([issue](https://github.com/googleapis/google-cloud-rust/issues/6781)) and a pending stream does not reconnect ([issue](https://github.com/googleapis/google-cloud-rust/issues/6851)). | Limit the wait, reopen the stream and send again at the same offset. |
| The retry policy does not cover creating, finding, finalizing and committing a stream. | Retry those calls in the driver. |
| The user agent cannot be set. | Storage Write requests carry the library's user agent. |

### Generated clients

| Issue | What we do |
| --- | --- |
| Table names are copied into the `x-goog-request-params` header without percent-encoding ([issue](https://github.com/googleapis/google-cloud-rust/issues/7470), closed as completed). From version 1.6, `http` refuses non-ASCII bytes there. | Keep `http` below 1.6. |
| A gRPC stream can wait forever. | [Limit the wait](QUERIES.md#stalled-streams). |
| Unused Storage calls and the query API cannot be left out with a Cargo feature. | Accept a larger library. |

### Authentication library

| Issue | What we do |
| --- | --- |
| A token exchange can wait forever. | Limit the caller's wait. A refresh in the background can remain stuck. |
| A failed token is cached, for ten seconds if the failure is temporary and for the life of the credentials if it is permanent. | Build refused credentials again. A temporary failure can outlast a request's retries. |
| Each exchange creates an HTTP client, which opens a connection and loads the system's root certificates again ([proposed fix](https://github.com/googleapis/google-cloud-rust/pull/7459), closed without merging). | Nothing. |
| The search for Application Default Credentials puts `GOOGLE_CLOUD_QUOTA_PROJECT` before a configured quota project, and does not report the source or type it found. | Find and read them in the driver. |
| Error messages quote the token service's responses, which can hold credentials. | Write those errors in the driver. |
| Credentials can be sent to whatever host an endpoint or credential document names. | Check [every destination](AUTHENTICATION.md#where-credentials-may-be-sent) first. |
| External account files and token URLs are read without a size limit. | Accept only regular files up to 1 MiB if a URI names the credentials. Other sources have no limit. |
| External account documents ignore `token_lifetime_seconds` and do not check the AWS `environment_id`. | Nothing. Tokens last the default 3,600 seconds, and any environment is treated as `aws1`. |
| Signing AWS requests brings in the `jiff` crate for date formatting. | Accept about 130 KB in the library. |

### Token exchanges follow redirects

The authentication library follows redirects when it refreshes a user's token and when it exchanges
a token at the Security Token Service. A 307 or 308 response can forward the request body, which
holds the credentials, to a host that the driver did not check. The driver's own requests refuse
redirects. The library would have to refuse them too, or let us supply the HTTP client.

## Other Rust crates

| Issue | What we do |
| --- | --- |
| The `idna_adapter` stub that the driver pins can panic on a host with mixed case and non-ASCII letters, in debug builds. | Require ASCII hosts in URLs the driver checks. Application Default Credentials are not checked. |
| `arrow-schema` takes a negative number of children in a C schema for a huge one, and reads past the end of the array of children. | Check the number at every level before importing a bound schema. |
| `adbc_core` repeats a rejected option value in its error message. | Write those errors in the driver, so that credentials are not exposed. |
| The precompiled standard library always contains the code that names the functions of a backtrace. | Accept about 195 KB, until a stable Cargo can build the standard library. |

## Python driver manager

| Issue | What to do |
| --- | --- |
| Ctrl-C during a partition read cancels the statement instead of the connection ([open fix](https://github.com/apache/arrow-adbc/pull/4814)). | Call `connection.adbc_cancel()` from another thread. |
| A boolean connection option is set a second time as bytes, which the driver refuses ([merged fix](https://github.com/apache/arrow-adbc/pull/5022), not in 1.13.0). | Pass `"true"` or `"false"`, as the package's option types do. |
| Closing an `AdbcStatement` twice raises `RuntimeError` or, beside another open statement, lets the connection close under that one ([merged fix](https://github.com/apache/arrow-adbc/pull/5023), not in 1.13.0). | Use DB-API cursors, which close their statement once. |
| `adbc_clone` loses the autocommit and backend settings. | Open another connection with `dbapi.connect()`. |
| A DB-API type object can be both equal and unequal to the same Arrow type. | The package wraps the type objects. |
| `Cursor.adbc_ingest` remembers the last catalog and schema. | Pass `catalog_name=""` and `db_schema_name=""`, or use a new cursor. |

## Validation suites

| Suite | Issue | What we do |
| --- | --- | --- |
| ADBC C++ | Time values have nanoseconds that BigQuery cannot store, and several cases share a table. | Use whole microseconds, and a table for each case. |
| ADBC C++ | Tests assume a database of their own, and that a NULL array stays NULL. | Create a dataset for each test, narrow the metadata filters and accept empty arrays, with a [patch](../integration/adbc-validation/validation-quirks.patch). |
| Driver Foundry | Row counts are expected to include the rows of a bulk ingest at once. | Write the rows with a query. |

## dbt

| Issue | Effect |
| --- | --- |
| Every relation in a listing is attributed to the schema that was asked for. | If an underscore in the name matches another dataset, its tables are misattributed. dbt would have to ask for exact filters. |
| A table type that dbt does not know fails the listing. Releases up to 2.0.13 panic. | The driver reports unknown types as `TABLE`. |
| The job IDs of seeds and table copies are discarded. | They are missing from `run_results.json`, although the driver returns them. |
| Removing a policy tag from a column in `persist_docs` sends no update for it. | The tag stays in BigQuery. |
| dbt pins Rust 1.96, which strips macOS libraries in a way that macOS 27 refuses to load ([Rust issue](https://github.com/rust-lang/rust/issues/157750), fixed in 1.98). Building fails with "can't find crate". | The patched dbt is built with the driver's Rust version, until dbt pins 1.98 or later. |
