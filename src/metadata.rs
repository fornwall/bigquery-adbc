//! Keys of the Arrow metadata the driver attaches to schemas and fields.
//!
//! **Field metadata** describes a column beyond its Arrow type: [`TYPE`], and for a table column
//! with a declared size [`MAX_LENGTH`], [`PRECISION`] and [`SCALE`]. The same keys on a field the
//! caller binds or ingests choose its BigQuery type.
//!
//! **Schema metadata** on a query result describes the job that produced it: [`QUERY_ID`] and the
//! statistics BigQuery reported. Values are strings, counts in decimal, and a statistic BigQuery
//! did not report has no key.
//!
//! ```no_run
//! use adbc_driver_bigquery::adbc_core::{Connection, Statement};
//! use adbc_driver_bigquery::{BigQueryConnection, metadata};
//!
//! # fn run(connection: &mut BigQueryConnection) -> adbc_driver_bigquery::adbc_core::error::Result<()> {
//! let mut statement = connection.new_statement()?;
//! statement.set_sql_query("SELECT * FROM my_dataset.my_table")?;
//! let reader = statement.execute()?;
//! let schema = reader.schema();
//! println!("job {:?}", schema.metadata().get(metadata::QUERY_ID));
//! println!("{:?} bytes billed", schema.metadata().get(metadata::TOTAL_BYTES_BILLED));
//! # Ok(())
//! # }
//! ```

/// Field metadata: the column's GoogleSQL type, such as `INT64`, `JSON` or `ARRAY<STRING>`.
///
/// Every field the driver returns has it. Set it on a field to bind or ingest to choose a BigQuery
/// type the Arrow type does not imply, such as `JSON` or `GEOGRAPHY` for a string, or the type of
/// an all-null column.
pub const TYPE: &str = "BIGQUERY:type";

/// Field metadata: the maximum length `L` of a `STRING(L)` or `BYTES(L)` table column.
///
/// A repeated column carries it on the Arrow list field, not on the list's item. A column declared
/// without a length has no key.
pub const MAX_LENGTH: &str = "BIGQUERY:max_length";

/// Field metadata: the precision `P` of a `NUMERIC(P, S)` or `BIGNUMERIC(P, S)` table column.
///
/// The column's Arrow type keeps the full width of `NUMERIC` or `BIGNUMERIC`. A repeated column
/// carries the key on the Arrow list field. A column declared without a precision has no key, and
/// neither does any query result, for which BigQuery does not report one.
pub const PRECISION: &str = "BIGQUERY:precision";

/// Field metadata: the scale `S` of a `NUMERIC(P, S)` or `BIGNUMERIC(P, S)` table column; see
/// [`PRECISION`].
pub const SCALE: &str = "BIGQUERY:scale";

/// Schema metadata: the ID of the BigQuery job that ran the query.
///
/// BigQuery can answer a short query without creating a job; the value is then its query ID, which
/// the Jobs API cannot look up.
pub const QUERY_ID: &str = "BIGQUERY:query_id";

/// Schema metadata: the kind of statement BigQuery ran, such as `SELECT`, `INSERT`, `MERGE`,
/// `CREATE_TABLE_AS_SELECT` or `SCRIPT`.
///
/// The value is BigQuery's own classification, which can differ between runs of a multi-statement
/// query: `SELECT` when it ran without a job and `SCRIPT` when it ran as one.
pub const STATEMENT_TYPE: &str = "BIGQUERY:statistics:query:statement_type";

/// Schema metadata: the bytes billed for the query under on-demand pricing.
pub const TOTAL_BYTES_BILLED: &str = "BIGQUERY:statistics:query:total_bytes_billed";

/// Schema metadata: the bytes the query processed.
pub const TOTAL_BYTES_PROCESSED: &str = "BIGQUERY:statistics:query:total_bytes_processed";

/// Schema metadata: the slot time the query used, in milliseconds.
pub const SLOT_MILLIS: &str = "BIGQUERY:statistics:query:slot_millis";

/// Schema metadata: the rows an `INSERT`, `UPDATE`, `DELETE` or `MERGE` affected. Other statements
/// have no key.
pub const NUM_DML_AFFECTED_ROWS: &str = "BIGQUERY:statistics:query:num_dml_affected_rows";

/// The job-level copy of [`TOTAL_BYTES_PROCESSED`], with the same value.
pub(crate) const JOB_TOTAL_BYTES_PROCESSED: &str = "BIGQUERY:statistics:total_bytes_processed";

/// The PascalCase spellings of the statistics, which dbt 2.0 reads.
pub(crate) mod legacy {
    pub(crate) const STATEMENT_TYPE: &str = "BIGQUERY:Statistics:Query:StatementType";
    pub(crate) const TOTAL_BYTES_BILLED: &str = "BIGQUERY:Statistics:Query:TotalBytesBilled";
    pub(crate) const TOTAL_BYTES_PROCESSED: &str = "BIGQUERY:Statistics:Query:TotalBytesProcessed";
    pub(crate) const JOB_TOTAL_BYTES_PROCESSED: &str = "BIGQUERY:Statistics:TotalBytesProcessed";
    pub(crate) const SLOT_MILLIS: &str = "BIGQUERY:Statistics:Query:SlotMillis";
    pub(crate) const NUM_DML_AFFECTED_ROWS: &str = "BIGQUERY:Statistics:Query:NumDMLAffectedRows";
}

/// Every schema metadata key that describes the job rather than the result, including the
/// alternative spellings the driver also writes for compatibility.
///
/// Each run of a query has its own ID and statistics, so ignore these keys to compare the schemas
/// of two results.
pub const JOB_KEYS: &[&str] = &[
    QUERY_ID,
    STATEMENT_TYPE,
    TOTAL_BYTES_BILLED,
    TOTAL_BYTES_PROCESSED,
    SLOT_MILLIS,
    NUM_DML_AFFECTED_ROWS,
    JOB_TOTAL_BYTES_PROCESSED,
    legacy::STATEMENT_TYPE,
    legacy::TOTAL_BYTES_BILLED,
    legacy::TOTAL_BYTES_PROCESSED,
    legacy::JOB_TOTAL_BYTES_PROCESSED,
    legacy::SLOT_MILLIS,
    legacy::NUM_DML_AFFECTED_ROWS,
];
