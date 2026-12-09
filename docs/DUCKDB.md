# DuckDB

DuckDB can query BigQuery and write to it through this driver, with the
[community ADBC extension](https://duckdb.org/community_extensions/extensions/adbc).

## Setting up

1. Get the driver's [shared library](NATIVE.md#getting-the-library), and log in with
   `gcloud auth application-default login`.
2. Describe the connection in a file named `bq.toml`. It can set any
   [database option](OPTIONS.md#database-options).

   ```toml
   profile_version = 1
   driver = "/absolute/path/to/libadbc_driver_bigquery.so"

   [Options]
   uri = "bigquery:///my-project"
   "bigquery.dataset_id" = "my_dataset"
   ```

3. Set `ADBC_PROFILE_PATH` to the directory that contains the file, and start DuckDB.

   ```sh
   export ADBC_PROFILE_PATH=/path/to/profiles
   duckdb
   ```

4. Install and load the extension.

   ```sql
   INSTALL adbc FROM community;
   LOAD adbc;
   ```

## Querying

`read_adbc` sends GoogleSQL to BigQuery and returns the result to DuckDB:

```sql
SELECT * FROM read_adbc('profile://bq', 'SELECT name, age FROM people WHERE age > 30');
```

Attaching the project lets you use its tables in DuckDB's own SQL, and join them with local data:

```sql
ATTACH 'profile://bq' AS bq (TYPE adbc, DELIMITER '``');
SELECT name FROM bq.my_dataset.people;
```

The delimiter is required, because BigQuery quotes names with backticks.

An attached table is always read completely, with `SELECT *`, and DuckDB filters the rows
afterwards. BigQuery bills for all its columns. Use `read_adbc` to let BigQuery select columns and
rows.

## Writing

`INSERT`, `CREATE TABLE` and `COPY` into an attached table use [bulk ingest](INGEST.md).

```sql
CREATE TABLE bq.my_dataset.scores (id BIGINT, medal VARCHAR);
INSERT INTO bq.my_dataset.scores VALUES (1, 'gold'), (2, 'silver');
```

`adbc_execute` runs other GoogleSQL statements in BigQuery:

```sql
CALL adbc_execute('profile://bq', 'DROP TABLE my_dataset.scores');
```

Each write takes effect in BigQuery at once. `ROLLBACK` in DuckDB does not undo it. Writes go to the
project of the profile.

## Troubleshooting

- **A table is reported as missing although it exists.** The extension reports every failed lookup
  this way, also one that failed because of permissions or an unsupported type. Try the table with
  `read_adbc` to see the real error.
- **A table's new columns do not appear.** The extension remembers schemas. Run
  `CALL adbc_clear_cache();`.
- **A misspelled name takes long to fail.** DuckDB looks for similar names, which can query every
  table. `SET catalog_error_max_schemas = 0;` turns this off. Listing all tables of the attached
  project is slow for the same reason.
