# Datasets, tables and statistics

ADBC calls a BigQuery project a *catalog* and a dataset a *schema*. The metadata calls use
BigQuery's REST API, run no query and cost nothing.

```python
from bigquery_adbc import dbapi

with dbapi.connect("bigquery:///my-project", autocommit=True) as connection:
    objects = connection.adbc_get_objects(depth="tables", db_schema_filter="my_dataset").read_all()
    for catalog in objects.to_pylist():
        for schema in catalog["catalog_db_schemas"]:
            for table in schema["db_schema_tables"]:
                print(schema["db_schema_name"], table["table_name"], table["table_type"])

    print(connection.adbc_get_table_schema("my_table", db_schema_filter="my_dataset"))
```

## Listing objects

`GetObjects` (`adbc_get_objects` in Python) lists projects, datasets, tables and columns down to the
depth you ask for.

- **Projects.** The call lists the current project, or another one if the catalog filter names it
  exactly. It does not discover projects, so a pattern is only compared with the current project. A
  project that does not exist gives an empty result.
- **Filters** are patterns in which `%` matches any characters and `_` matches one. They are
  case-sensitive and have no escape character. BigQuery names often contain underscores, so
  `my_dataset` also matches `myXdataset`, and the driver has to list every dataset to find out. Set
  `bigquery.get_objects.disable_wildcards=true` to take filters as exact names, which is faster too.
- **Table types** are `TABLE`, `VIEW`, `EXTERNAL`, `MATERIALIZED_VIEW` and `SNAPSHOT`. A type that
  BigQuery adds later is reported as `TABLE`. An empty list of types matches nothing.
- **Constraints.** BigQuery's table list does not contain them, so at table depth they are null. Set
  `bigquery.get_objects.skip_table_metadata=false` to fetch them, at the cost of one request per
  table. Column depth always makes those requests, 16 at a time, and includes constraints.
- **Columns** report their GoogleSQL type in `xdbc_type_name`. Required and repeated columns are not
  nullable. A view whose SQL no longer compiles is listed without columns.

Objects that disappear during the listing, or that you may not read, are left out. Other refusals,
such as an exceeded quota, fail the call. In a dataset created as case-insensitive, an exact name
finds the object whatever its case, and the result has BigQuery's spelling.

### Hidden datasets

BigQuery stores cached query results in hidden datasets, whose names start with an underscore. They
are part of listings and can make them slow in a busy project. Two options leave them out, on the
database or on a connection:

- `bigquery.skip_hidden_datasets=true` skips every dataset whose name starts with an underscore.
- `bigquery.skip_query_result_tables=true` skips only cached results: tables whose names start with
  `anon` in datasets named `_` followed by 40 hexadecimal digits.

Both also apply to statistics.

## Describing a table

`GetTableSchema` (`adbc_get_table_schema`) returns a table's Arrow schema, with the
[same types and field metadata](TYPES.md) as a query on it, plus declared lengths, precisions and
scales. The arguments are exact names, although Python calls them filters. A table that does not
exist returns `NOT_FOUND`. A view without a usable schema returns an error.

The schema's metadata describes the table. Keys appear only when they apply.

| Keys | Contents |
| --- | --- |
| `Type`, `Description`, `ExpirationTime` | Table type, description and expiration (RFC 3339) |
| `Labels`, `ResourceTags` | JSON objects |
| `Clustering.Fields` | JSON array of column names |
| `TimePartitioning.Type`, `.Field`, `.Expiration` | Time partitioning |
| `RangePartitioning.Field`, `.Range.Start`, `.Range.End`, `.Range.Interval` | Integer range partitioning |
| `RequirePartitionFilter` | `true` or `false` |
| `ViewQuery`, `UseLegacySQL` | A view's definition |
| `MaterializedView.*` | Query, refresh settings and maximum staleness |
| `ExternalDataConfig.*` | Source format, URIs and parsing options |
| `EncryptionConfig.KMSKeyName` | Customer-managed encryption key |

## Statistics

`GetStatistics` (`adbc_get_statistics`) reports sizes and row counts without scanning tables. Its
filters are always patterns. `adbc_get_statistic_names` returns the number that identifies each
statistic in the result.

| Statistic | Key | Value | Reported as |
| --- | --- | --- | --- |
| `adbc.statistic.row_count` | 6 | Rows | see below |
| `bigquery.statistic.total_logical_bytes` | 1024 | Logical bytes | approximate |
| `bigquery.statistic.total_physical_bytes` | 1026 | Physical bytes stored | approximate |
| `bigquery.statistic.active_logical_bytes` | 1027 | Logical bytes billed at the active rate | approximate |
| `bigquery.statistic.long_term_logical_bytes` | 1028 | Logical bytes billed at the long-term rate | approximate |
| `bigquery.statistic.time_travel_physical_bytes` | 1029 | Physical bytes kept for time travel | approximate |
| `bigquery.statistic.partition_count` | 1030 | Partitions | approximate |
| `bigquery.statistic.last_modified_time` | 1031 | Last modification, in milliseconds since 1970 | exact |

The row count of an ordinary table is reported as an exact integer. While recently written rows are
still in BigQuery's streaming buffer, and for a materialized view, it is an approximate
floating-point number. Views and external tables have no statistics, and values that BigQuery did
not report are left out.

BigQuery's metadata trails writes. For a few seconds after a [bulk ingest](INGEST.md) the row count
can leave out the new rows and still be reported as exact. Use `SELECT COUNT(*)` if you need the
current number.

## Driver information

`GetInfo` (`adbc_get_info`) reports the driver's name and version, the ADBC and Arrow versions, and
facts about BigQuery's SQL such as its identifier quote character. `GetTableTypes` returns the five
table types above. Neither sends a request.
