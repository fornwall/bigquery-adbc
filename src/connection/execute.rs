//! Running SQL and ingesting data without going through the ADBC traits. Each call configures a
//! statement and executes it.

use adbc_core::error::Result;
use adbc_core::options::{IngestMode, OptionConnection, OptionStatement};
use adbc_core::{Connection, Optionable, Statement};
use arrow_array::{RecordBatch, RecordBatchReader};

use super::BigQueryConnection;
use crate::options::{BigQueryStatementOption, ParameterMode};
use crate::query::QualifiedTableName;
use crate::statement::BigQueryStatement;

impl BigQueryConnection {
    /// Runs a query and returns its result.
    ///
    /// The query has finished when this returns. Its rows are downloaded while the reader is read,
    /// and the reader is independent of the connection: it can be read while other queries run, sent
    /// to another thread, or outlive the connection. Dropping it abandons the remaining rows.
    pub fn query(&self, sql: &str) -> Result<Box<dyn RecordBatchReader + Send>> {
        self.statement(sql, None)?.execute()
    }

    /// Runs a query with parameters and returns its result.
    ///
    /// Each `@name` in the SQL takes its value from the column of `parameters` with that name. The
    /// query runs once for each row, and the reader returns the results one after another. It runs
    /// the query for the second row and on as it reaches them, so in a transaction, read to the end
    /// before committing.
    pub fn query_with(&self, sql: &str, parameters: RecordBatch) -> Result<Box<dyn RecordBatchReader + Send>> {
        self.statement(sql, Some(parameters))?.execute()
    }

    /// Runs a statement and returns the number of rows an `INSERT`, `UPDATE`, `DELETE` or `MERGE`
    /// affected, or `None` for another kind of statement.
    ///
    /// ```no_run
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// # let connection = adbc_driver_bigquery::BigQueryDatabase::open("bigquery:///my-project")?.connect()?;
    /// connection.execute("CREATE TABLE my_dataset.people (name STRING, city STRING, age INT64)")?;
    /// let deleted = connection.execute("DELETE my_dataset.people WHERE age < 18")?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn execute(&self, sql: &str) -> Result<Option<i64>> {
        self.statement(sql, None)?.execute_update()
    }

    /// Runs a statement once for each row of `parameters`, which are bound as by
    /// [`query_with`](Self::query_with), and returns the total [`execute`](Self::execute) would.
    ///
    /// To insert many rows, use [`ingest`](Self::ingest), which does not run a job for each.
    pub fn execute_with(&self, sql: &str, parameters: RecordBatch) -> Result<Option<i64>> {
        self.statement(sql, Some(parameters))?.execute_update()
    }

    /// Writes batches to a table with the Storage Write API and returns the number of rows written.
    ///
    /// `table` is `table`, `dataset.table` or `project.dataset.table`. `mode` says whether the table
    /// must exist: [`Create`](IngestMode::Create) requires a new table,
    /// [`Append`](IngestMode::Append) an existing one, [`CreateAppend`](IngestMode::CreateAppend)
    /// accepts either and [`Replace`](IngestMode::Replace) discards existing rows. Columns match an
    /// existing table's by name. The rows become visible together, once all are written.
    ///
    /// Ingest cannot be part of a transaction, so it fails while autocommit is disabled.
    pub fn ingest(
        &self,
        table: &str,
        batches: impl RecordBatchReader + Send + 'static,
        mode: IngestMode,
    ) -> Result<i64> {
        let table = QualifiedTableName::parse_option(
            OptionStatement::TargetTable.as_ref(),
            table,
            self.name_catalog(),
            self.context.current_schema.as_deref(),
        )?;
        let target = table.id();
        let mut statement = self.empty_statement();
        statement.set_option(OptionStatement::TargetCatalog, target.project_id.into())?;
        statement.set_option(OptionStatement::TargetDbSchema, target.dataset_id.into())?;
        statement.set_option(OptionStatement::TargetTable, target.table_id.into())?;
        statement.set_option(OptionStatement::IngestMode, mode.into())?;
        statement.bind_stream(Box::new(batches))?;
        // Ingest always knows its count, which `execute_update` would wrap in an `Option`.
        statement.execute_with_rows_affected().map(|(_, rows)| rows)
    }

    /// Chooses whether each statement commits on its own, as it does at first, or joins a
    /// transaction that lasts until [`commit`](Self::commit) or [`rollback`](Self::rollback).
    ///
    /// Enabling autocommit commits an open transaction. Dropping the connection rolls it back.
    pub fn set_autocommit(&mut self, autocommit: bool) -> Result<()> {
        self.set_option(OptionConnection::AutoCommit, autocommit.into())
    }

    /// Commits the open transaction. The next statement begins another.
    pub fn commit(&mut self) -> Result<()> {
        Connection::commit(self)
    }

    /// Rolls back the open transaction. The next statement begins another.
    pub fn rollback(&mut self) -> Result<()> {
        Connection::rollback(self)
    }

    fn statement(&self, sql: &str, parameters: Option<RecordBatch>) -> Result<BigQueryStatement> {
        let mut statement = self.empty_statement();
        statement.set_sql_query(sql)?;
        if let Some(parameters) = parameters {
            statement.set_option(
                BigQueryStatementOption::ParameterMode.into(),
                ParameterMode::Named.into(),
            )?;
            statement.bind(parameters)?;
        }
        Ok(statement)
    }

    pub(super) fn empty_statement(&self) -> BigQueryStatement {
        BigQueryStatement::new(self.context.clone(), self.namespace.clone(), self.transaction.clone())
    }
}
