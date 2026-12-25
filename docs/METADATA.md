# Datasets, tables and statistics

ADBC calls a BigQuery project a *catalog* and a dataset a *schema*. The metadata calls run no query
and cost nothing.

```python
from bigquery_adbc import dbapi

with dbapi.connect(project="my-project", autocommit=True) as connection:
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
  exactly. A pattern is only compared with the current project. A project that does not exist gives
  an empty result.
- **Filters** are patterns in which `%` matches any characters and `_` matches one. They are
  case-sensitive and have no escape character. BigQuery names often contain underscores, so
  `my_dataset` also matches `myXdataset`, and the driver has to list every dataset to find out. Set
  `bigquery.get_objects.disable_wildcards=true` to take filters as exact names, which is faster too.
- **Table types** are `TABLE`, `VIEW`, `EXTERNAL`, `MATERIALIZED VIEW` and `SNAPSHOT`, as in
  `INFORMATION_SCHEMA.TABLES`, except that clones are `TABLE`. A type that BigQuery adds later is
  reported as `TABLE`. A filter also accepts `BASE TABLE` and `MATERIALIZED_VIEW`. An empty list of
  types matches nothing.
- **Constraints.** BigQuery's table list does not contain them, so at table depth they are null. Set
  `bigquery.get_objects.skip_table_metadata=false` to fetch them, at the cost of one request per
  table. Column depth always makes those requests, 16 at a time, and includes constraints.
- **Columns** report their GoogleSQL type in `xdbc_type_name`. Required and repeated columns are not
  nullable. A view whose SQL no longer compiles is listed without columns.

Objects that disappear during the listing, or that you may not read, are left out. Other refusals,
such as an exceeded quota, fail the call. If BigQuery cannot reach a location, the datasets there are
missing, and the [log](ERRORS.md#logging) names the location. An exact dataset name is looked up
directly, not in the list. In a dataset created as case-insensitive, an exact name finds the object
whatever its case, and the result has BigQuery's spelling.

### Hidden datasets

BigQuery stores cached query results in hidden datasets, whose names start with an underscore. They
are part of listings and can make them slow in a busy project. Two options leave them out, also of
statistics:

- `bigquery.skip_hidden_datasets=true` skips every dataset whose name starts with an underscore.
- `bigquery.skip_query_result_tables=true` skips only cached results: tables whose names start with
  `anon` in datasets named `_` followed by 40 hexadecimal digits.

## Describing a table

`GetTableSchema` (`adbc_get_table_schema`) returns a table's Arrow schema, with the
[same types and field metadata](TYPES.md) as a query on it, plus declared lengths, precisions and
scales. The arguments are exact names, although Python calls them filters. A table that does not
exist returns `NOT_FOUND`. A view without a usable schema returns an error.

The schema's metadata describes the table. Keys appear only when they apply.

| Keys | Contents |
| --- | --- |
| `Type`, `Description`, `ExpirationTime` | Table type in the REST API's spelling (`MATERIALIZED_VIEW`), description and expiration (RFC 3339) |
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

| Statistic | Key | Value |
| --- | --- | --- |
| `adbc.statistic.row_count` | 6 | Rows |
| `bigquery.statistic.total_logical_bytes` | 1024 | Logical bytes |
| `bigquery.statistic.total_physical_bytes` | 1026 | Physical bytes stored |
| `bigquery.statistic.active_logical_bytes` | 1027 | Logical bytes billed at the active rate |
| `bigquery.statistic.long_term_logical_bytes` | 1028 | Logical bytes billed at the long-term rate |
| `bigquery.statistic.time_travel_physical_bytes` | 1029 | Physical bytes kept for time travel |
| `bigquery.statistic.partition_count` | 1030 | Partitions |
| `bigquery.statistic.last_modified_time` | 1031 | Last modification, in milliseconds since 1970 |

All values are marked as approximate, because BigQuery's metadata trails writes by seconds, and
sometimes by more than a minute. Use `SELECT COUNT(*)` if you need the current number of rows. The
row count is a floating-point number, as ADBC requires for an approximate one, and the others are
integers.

Views and external tables have no statistics, and values that BigQuery did not report are left out.

## Driver information

`GetInfo` (`adbc_get_info`) reports the driver's name and version, the ADBC and Arrow versions, and
facts about BigQuery's SQL such as its identifier quote character. `GetTableTypes` returns the five
table types above. Neither sends a request.
