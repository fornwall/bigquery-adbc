use std::sync::Arc;

use adbc_core::constants::{ADBC_OPTION_VALUE_DISABLED, ADBC_OPTION_VALUE_ENABLED};
use adbc_core::error::{Error, Status};
use adbc_core::options::{OptionConnection, OptionStatement, OptionValue};
use adbc_core::{Connection, Optionable, Statement};
use arrow_array::{ArrayRef, Int64Array, RecordBatch, RecordBatchIterator};
use arrow_schema::{ArrowError, DataType, Field, Schema};
use serde_json::json;

use crate::options::{
    BigQueryConnectionOption, BigQueryStatementOption as BqOption, CreateDisposition, ParameterMode, QueryPriority,
    WriteDisposition,
};
use crate::test_support::arrow::{bigquery_typed, ipc_schema, typed};
use crate::test_support::http::{
    CapturedRequest, CapturedServer, capture_requests, capture_requests_responding, completed_job, done_job,
    google_rejection, job_reference, ok,
};
use crate::transaction::QueryTransaction;

use super::BigQueryStatement;
use super::sql_text::{normalize_sql, skip_comments};
use crate::test_support::driver::{
    test_connection, test_connection_at, test_query_at, test_statement, test_statement_at,
};
use crate::test_support::errors::{assert_failure, assert_message, assert_message_omits};
use crate::test_support::options::{assert_string_option, option_int, option_string, set_option, set_option_error};

fn int64_column(name: &str, values: Vec<i64>) -> RecordBatch {
    RecordBatch::try_from_iter([(name, Arc::new(Int64Array::from(values)) as ArrayRef)]).unwrap()
}

/// A bound stream of `schema` that holds no batch.
fn no_rows(schema: Arc<Schema>) -> super::BoundStream {
    Box::new(RecordBatchIterator::new(std::iter::empty(), schema))
}

fn bind_no_rows(statement: &mut BigQueryStatement) {
    let schema = Schema::new(vec![Field::new("value", DataType::Int64, false)]);
    statement.bind_stream(no_rows(Arc::new(schema))).unwrap();
}

fn integer_schema(name: &str) -> serde_json::Value {
    json!({"fields": [{"name": name, "type": "INTEGER"}]})
}

fn select_answer(values: &[&str]) -> (u16, serde_json::Value) {
    let rows: Vec<_> = values.iter().map(|value| json!({"f": [{"v": value}]})).collect();
    completed_job(
        "select-job",
        json!({
            "statementType": "SELECT",
            "schema": integer_schema("answer"),
            "rows": rows,
            "totalRows": values.len().to_string(),
        }),
    )
}

/// A staged finished statement of `statement_type`, reporting `count` as its affected rows.
/// BigQuery reports DML with its target table's schema, though it returns no rows.
fn dml_answer(statement_type: &str, count: Option<&str>) -> (u16, serde_json::Value) {
    let mut fields = json!({"statementType": statement_type, "schema": integer_schema("a")});
    if let Some(count) = count {
        fields["numDmlAffectedRows"] = json!(count);
    }
    completed_job("dml-job", fields)
}

fn dry_run_answer(query: serde_json::Value) -> (u16, serde_json::Value) {
    let mut answer = json!({"status": {"state": "DONE"}});
    answer["statistics"]["query"] = query;
    ok(answer)
}

/// A `jobs.query` answer for job `job_id`, still running when the call returned.
fn running_job(job_id: &str) -> (u16, serde_json::Value) {
    ok(json!({"jobComplete": false, "jobReference": job_reference("fixture-project", job_id)}))
}

/// The `connectionProperties` of a query that runs in BigQuery session `session`.
fn in_session(session: &str) -> serde_json::Value {
    json!([{"key": "session_id", "value": session}])
}

fn row_count(reader: impl Iterator<Item = Result<RecordBatch, ArrowError>>) -> usize {
    reader.map(|batch| batch.unwrap().num_rows()).sum()
}

/// Both `adbc.statement.exec.progress` and `adbc.statement.exec.max_progress` read `expected`.
#[track_caller]
fn assert_progress(statement: &BigQueryStatement, expected: f64) {
    for key in [OptionStatement::Progress, OptionStatement::MaxProgress] {
        assert_eq!(statement.get_option_double(key).unwrap(), expected);
    }
}

fn start_transaction(statement: &BigQueryStatement, session: &str) {
    let QueryTransaction::Start(None, start) = statement.transaction.begin_query().unwrap() else {
        panic!("expected a starting transaction")
    };
    start.active(Arc::from(session)).unwrap();
}

const EXECUTE_ENTRIES: [fn(&mut BigQueryStatement) -> adbc_core::error::Result<()>; 3] = [
    |statement| statement.execute().map(drop),
    |statement| statement.execute_update().map(drop),
    |statement| statement.execute_partitions().map(drop),
];

mod describe;
mod execution;
mod ingest;
mod job_metadata;
mod modes;
mod options;
mod parameters;
mod result_pages;
mod row_counts;
mod transactions;
