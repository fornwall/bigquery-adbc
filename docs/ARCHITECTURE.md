# Driver architecture

bigquery-adbc implements the Rust `adbc_core` driver, database, connection and statement traits.
The C ABI exposes those objects to Python, dbt, DuckDB and native driver managers.

```mermaid
flowchart LR
    clients["ADBC clients"] --> ffi["C ABI"]
    ffi --> objects["Rust ADBC objects"]
    rust["Rust callers"] --> objects
    objects --> query["Query execution"]
    objects --> ingest["Bulk ingestion"]
    objects --> dbt["dbt operations"]
    query --> rest["BigQuery REST"]
    query --> read["Storage Read"]
    ingest --> rest
    ingest --> write["Storage Write"]
    dbt --> rest
```

## Running a query

1. [Statements](../src/statement.rs) hold SQL, options and bound parameters. The
   [parameter converter](../src/parameters) maps Arrow fields and values to GoogleSQL types.
2. The [query planner](../src/query/plan.rs) selects `jobs.query` for ordinary SQL or
   `jobs.insert` for dry runs and job-only options. [Submission](../src/rest/jobs/submission.rs)
   retries under one ID and finds the job after a lost response. The
   [job client](../src/rest/jobs.rs) waits for it.
3. The [result reader](../src/query/reader.rs) uses REST for a complete first page. For
   paginated results it tries Storage Read before returning rows. Both paths use the schema
   derived from BigQuery's table schema. Each Storage Read result owns its connection.
4. The [pipeline](../src/pipeline.rs) delivers Arrow batches to the synchronous caller under
   batch and byte budgets. Small complete results convert on first read. Dropping a reader
   cancels outstanding work.

## Bulk ingest

[Ingestion](../src/ingest.rs) resolves the target and checks its schema. For appends,
[alignment](../src/ingest/align.rs) applies destination types and column limits.
[Normalization](../src/ingest/normalize) converts input in request-sized windows.
The [writer](../src/ingest/write) encodes the rows as Arrow IPC and commits a pending stream.
Rows become visible together. Table creation, truncation or replacement is a separate request.

## Module boundaries

| Path | Responsibility |
| --- | --- |
| [ffi](../src/ffi), [runtime](../src/runtime.rs) | C handles, ownership and panic containment. A shared Tokio runtime bridges blocking ADBC calls to asynchronous clients. The C library stays loaded for the process lifetime. |
| [config](../src/config), [options](../src/options) | Credentials, endpoint trust, option keys and values. [Python enum generation](../src/python_options.rs) uses the Rust definitions. |
| [clients](../src/clients.rs), [rest](../src/rest) | Service clients, REST requests and wire models. Closed databases can pass idle REST pools to the next database on the same driver. |
| [rows](../src/rows), [storage_read](../src/storage_read), [Arrow IPC codec](../src/arrow_ipc_bigquery) | Decode REST JSON and Storage API Arrow messages. The codec implements the IPC subset BigQuery uses. |
| [connection](../src/connection), [types](../src/types) | Metadata discovery, table schemas, statistics and Arrow type mappings. |
| [transaction](../src/transaction.rs), [cancellation](../src/cancellation.rs) | Session state shared by a connection and its statements, local cancellation and remote job cancellation. |
| [dbt](../src/dbt) | dbt's option-only operations, including seeds, copies and Python-model submissions. |
| [error](../src/error), [diagnostics](../src/diag.rs) | ADBC status and details, and opt-in stderr logging. Validation messages omit credentials and row values. |

Unsafe code is confined to the C boundary. Unit and mock tests live alongside their modules.
See [Contributing](../CONTRIBUTING.md) for live client suites, fuzz targets and Miri. The
[driver reference](REFERENCE.md) describes the contracts callers can rely on.
