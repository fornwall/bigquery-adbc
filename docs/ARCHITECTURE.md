# Architecture

This page follows a query and an ingest through the code, and then lists where to find the rest. The
[topic pages](REFERENCE.md) describe the behavior that users rely on.

The driver is one Rust crate. Its objects implement the `Driver`, `Database`, `Connection` and
`Statement` traits of `adbc_core`, and Python, dbt, DuckDB and other clients reach them through the
ADBC C interface.

```mermaid
flowchart LR
    clients["ADBC clients"] --> ffi["C interface"]
    ffi --> objects["ADBC objects"]
    objects --> query["Queries"]
    objects --> ingest["Bulk ingest"]
    objects --> dbt["dbt operations"]
    query --> rest["BigQuery REST"]
    query --> read["Storage Read"]
    ingest --> rest
    ingest --> write["Storage Write"]
    dbt --> rest
```

ADBC calls block, while the network code is asynchronous. A [runtime](../src/runtime.rs) that all
objects of a driver share runs the asynchronous part, and each call waits for it.

## The life of a query

1. **C call.** [src/ffi](../src/ffi) checks the arguments, finds the Rust object behind the handle
   and locks it. A panic further down is caught here and disables the handles it affected.
2. **Statement.** [statement.rs](../src/statement.rs) holds the SQL, the options and the bound data.
   It decides what `execute` means: a query, a query for each parameter row, an ingest or a dbt
   operation. [parameters](../src/parameters.rs) turns a row of Arrow values into query parameters.
3. **Transaction.** With autocommit off, [transaction.rs](../src/transaction.rs) begins a
   transaction if none is open, and supplies the session that the query must run in.
4. **Request.** [query/request.rs](../src/query/request.rs) plans the query from the connection's
   settings and the statement's options, chooses between `jobs.query` and `jobs.insert`, and assigns
   the ID that makes retries safe.
5. **Execution.** [query/execute.rs](../src/query/execute.rs) runs the plan, and is the only place
   that runs a query a second time. [rest/jobs/submission.rs](../src/rest/jobs/submission.rs) submits
   the job and looks for it if the answer was lost. [query/wait.rs](../src/query/wait.rs) waits for
   it to finish.
6. **Choosing a reader.** [query/reader.rs](../src/query/reader.rs) uses the first page if it holds
   the whole result. Otherwise it tries Storage Read, and falls back to REST pages, which
   [query/rest_reader.rs](../src/query/rest_reader.rs) fetches.
7. **Decoding.** For REST, [rows/rest.rs](../src/rows/rest.rs) scans the JSON rows and
   [rows/values.rs](../src/rows/values.rs) converts them to Arrow, one column at a time.
   [storage_read.rs](../src/storage_read.rs) receives Arrow messages, which
   [arrow_ipc_bigquery](../src/arrow_ipc_bigquery.rs) decodes. Both produce the schema that
   [types/schema.rs](../src/types/schema.rs) derives from BigQuery's table schema.
8. **Delivery.** [pipeline.rs](../src/pipeline.rs) passes batches from the asynchronous side to the
   caller, within limits on their number and size. A small result skips it and is converted when it
   is first read. Releasing the reader stops the work behind it.

[cancellation.rs](../src/cancellation.rs) accompanies all of this. Each call registers an operation,
which learns of the job once BigQuery is known to have it. A cancellation stops local work through
the operation and asks BigQuery to cancel the job. A submission that is already on its way finishes
in the background first, and a transaction ends only after that.

Every REST request, also those of ingests and dbt operations, goes through `RestClient::call` in
[rest/retry.rs](../src/rest/retry.rs). It sends the request, repeats it if that is safe, and
classifies the failure.

## The life of an ingest

1. [ingest.rs](../src/ingest.rs) finds the target table and converts the Arrow schema to a BigQuery
   schema, with [ingest/schema.rs](../src/ingest/schema.rs). For an append,
   [ingest/align.rs](../src/ingest/align.rs) takes over types and limits from the existing table.
2. The Storage client is created, and unless the ingest appends to an existing table, the first
   batch with rows is checked completely. Only then is a table created or replaced, so that an
   unusable configuration or invalid data does not cost the old rows.
3. [ingest/normalize](../src/ingest/normalize.rs) converts the data to the types that Storage Write
   accepts and checks the values, with one kernel for each Arrow layout. It works on one piece at a
   time, to save memory.
4. [ingest/write](../src/ingest/write.rs) encodes each piece as an Arrow message that fits a request
   and appends it to a *pending* stream, whose rows are invisible. Appends are repeated at their
   offset after a failure.
5. The stream is finalized. A `replace` whose schema matches now empties the table. Then the stream
   is committed, and all rows become visible together.

## Where to find things

| To change | Look in |
| --- | --- |
| An option's name, aliases, type or documentation | [options/keys.rs](../src/options/keys.rs), and [options/values.rs](../src/options/values.rs) for its values. The Python enums are [generated](../src/python_options.rs) from them. |
| What setting an option does | `options.rs` under [driver](../src/driver), [connection](../src/connection) and [statement](../src/statement) |
| URI parsing | [driver/uri.rs](../src/driver/uri.rs) |
| Credentials and impersonation | [config/credentials.rs](../src/config/credentials.rs), with ADC and JSON documents in [config/document.rs](../src/config/document.rs) |
| Requests for access tokens | [config/token/grant.rs](../src/config/token/grant.rs), and [config/token/external_account.rs](../src/config/token/external_account.rs) for identities from outside Google. Their errors are in [error/credentials.rs](../src/error/credentials.rs). |
| When a token is renewed | [config/token/cache.rs](../src/config/token/cache.rs) |
| Which hosts may receive credentials | [config/endpoints.rs](../src/config/endpoints.rs) |
| REST connections, proxies, time limits and response sizes | [rest/client.rs](../src/rest/client.rs), and [clients.rs](../src/clients.rs) for sharing clients |
| What a REST request sends, and whether it may be repeated | [rest/request.rs](../src/rest/request.rs) |
| Retries of REST requests and their delays | [rest/retry.rs](../src/rest/retry.rs) |
| The gRPC client for Storage Read and Storage Write | [storage_api](../src/storage_api.rs) |
| The status and text of an error | [error](../src/error.rs), with the mapping in [error/status.rs](../src/error/status.rs) |
| Type mappings and casts | [types](../src/types.rs) |
| `GetObjects` and `GetStatistics` | [connection/table_metadata.rs](../src/connection/table_metadata.rs) walks the datasets and tables. [objects.rs](../src/connection/objects.rs) and [statistics.rs](../src/connection/statistics.rs) turn what it found into Arrow. |
| `GetTableSchema` and `GetInfo` | [connection/table_schema.rs](../src/connection/table_schema.rs) and [connection/info.rs](../src/connection/info.rs) |
| Commit, rollback and autocommit | [transaction.rs](../src/transaction.rs) |
| Partition descriptors | [query/partition.rs](../src/query/partition.rs) |
| Result metadata and statistics | [query/response.rs](../src/query/response.rs) |
| Seeds, table copies, Python models and other dbt operations | [dbt](../src/dbt.rs). [statement/operations.rs](../src/statement/operations.rs) decides which one a statement runs. |
| C handles, locking and `fork` | [ffi/handle.rs](../src/ffi/handle.rs) |
| Checks on Arrow data from C | [ffi/import.rs](../src/ffi/import.rs) |
| `SIGPIPE`, which must not end the host | [ffi/signals.rs](../src/ffi/signals.rs) |
| Logging | [diag.rs](../src/diag.rs) |

## Rules the code keeps

- Unsafe code exists only in `src/ffi`. The compiler refuses it elsewhere.
- Error messages name the option, column or row at fault and leave out credentials and values.
- A statement runs again only if that cannot repeat a change. Requests are repeated with the same
  ID.
- A reader chooses between REST and Storage Read before it returns a row, and never switches later.
- Nothing is buffered without a limit.
- The C library stays loaded until the process exits, because its runtime has threads.

## Tests

Unit tests and tests against a mock server are next to the code they cover, in `tests.rs` files and
`tests` directories. [Contributing](../CONTRIBUTING.md) lists the other suites and how to run them.
