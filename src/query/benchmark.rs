//! Network-free measurements of the production query response and reader paths.

use arrow_array::RecordBatch;
use bytes::Bytes;
use std::sync::Arc;

use super::ExecutionProgress;
use super::execute::Execution;
use super::request::{QueryPlan, ResultMode};
use super::response::{JobResponse, QueryResponse, decode_response};
use super::{ExecutionContext, StatementQueryOptions, result_reader};
use crate::cancellation::{Cancellation, Operation, operation_reader};
use crate::clients::ClientState;
use crate::config::DatabaseConfig;
use crate::connection::Namespace;
use crate::identifiers::ProjectIdentifier;
use crate::rest::json::decode_message;
use crate::rest::retry::Timing;

/// A query submission with dbt-style labels and a configurable SQL length.
#[derive(Debug)]
pub struct QueryRequestFixture {
    context: ExecutionContext,
    sql: String,
    options: StatementQueryOptions,
}

impl QueryRequestFixture {
    /// Prepares a SELECT on a connection with a default dataset and a location, as dbt has.
    pub fn new(sql_bytes: usize) -> Self {
        let mut sql = "SELECT 0 AS failures, false AS should_warn, false AS should_error".to_owned();
        if sql_bytes > sql.len() + 6 {
            sql.push_str(" /* ");
            sql.extend(std::iter::repeat_n('x', sql_bytes - sql.len() - 2));
            sql.push_str("*/");
        }
        let labels = [("dbt_invocation_id".to_owned(), "benchmark-invocation".to_owned())];
        let project = ProjectIdentifier::try_new("benchmark-project").expect("a valid project");
        Self {
            context: ExecutionContext {
                billing_project_id: Some(project.clone()),
                namespace: Namespace {
                    catalog: Some(project),
                    schema: Some("dbt_benchmark".into()),
                },
                location: Some("US".into()),
                ..anonymous_context()
            },
            sql,
            options: StatementQueryOptions {
                labels: Some(Arc::new(labels.into_iter().collect())),
                ..Default::default()
            },
        }
    }

    /// Plans the query and serializes the production jobs.query request, without HTTP or server
    /// work.
    pub fn encode(&self) -> Vec<u8> {
        let mut plan = QueryPlan::new(&self.context, &self.sql, &self.options, ResultMode::Rows)
            .expect("the benchmark query plans");
        plan.default_dataset = self.context.namespace.dataset();
        plan.query_request("benchmark-request")
            .expect("the benchmark query serializes")
    }
}

/// The settings of a connection whose anonymous client is ready, without network requests.
fn anonymous_context() -> ExecutionContext {
    let runtime = crate::runtime::new_runtime().expect("the benchmark runtime starts");
    let config = DatabaseConfig {
        authentication_type: crate::options::AuthenticationType::Anonymous,
        ..Default::default()
    };
    let state = ClientState::new(&config, None, Timing::default());
    state.rest_client(&runtime).expect("the anonymous client initializes");
    ExecutionContext {
        runtime,
        state,
        billing_project_id: None,
        namespace: Namespace::default(),
        location: None,
        result_options: Default::default(),
    }
}

/// A resident query result, with the integer and two booleans a dbt data test returns.
#[derive(Debug)]
pub struct QueryResultFixture {
    body: Bytes,
    execution: ExecutionContext,
    cancellation: Arc<Cancellation>,
}

/// One decoded response, prepared outside reader-only timing.
pub struct QueryResultInput(QueryResponse, Operation);

impl std::fmt::Debug for QueryResultInput {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_tuple("QueryResultInput")
            .field(&self.0)
            .finish_non_exhaustive()
    }
}

impl QueryResultFixture {
    /// Prepares one response and a warmed anonymous client without making network requests.
    pub fn new(row_count: usize) -> Self {
        let rows = (0..row_count)
            .map(|_| serde_json::json!({"f":[{"v":"0"},{"v":"false"},{"v":"false"}]}))
            .collect::<Vec<_>>();
        let body = serde_json::to_vec(&serde_json::json!({
            "jobComplete": true,
            "queryId": "benchmark-query",
            "location": "US",
            "statementType": "SELECT",
            "totalRows": row_count.to_string(),
            "totalBytesProcessed": "400000",
            "totalBytesBilled": "10485760",
            "totalSlotMs": "25",
            "schema": {"fields": [
                {"name":"failures","type":"INTEGER"},
                {"name":"should_warn","type":"BOOLEAN"},
                {"name":"should_error","type":"BOOLEAN"}
            ]},
            "rows": rows
        }))
        .expect("the benchmark response serializes");
        let execution = anonymous_context();
        Self {
            body: Bytes::from(body),
            cancellation: Cancellation::new(execution.runtime.clone(), execution.state.clone(), "benchmark"),
            execution,
        }
    }

    /// Decodes the response through the production scheduling and conversion permit.
    pub fn decode(&self) -> QueryResultInput {
        let operation = self.cancellation.begin();
        let runtime = &self.execution.runtime;
        let decode = decode_response(
            &runtime.result_conversion_permits,
            ResultMode::Rows,
            self.body.clone(),
            "benchmark response",
            &operation,
        );
        let response = runtime.block_on(decode).expect("the benchmark response decodes");
        QueryResultInput(response, operation)
    }

    /// Acquires the warmed REST job client used to submit each query, without network work.
    pub fn job_client(&self) -> impl Clone {
        self.execution
            .state
            .rest_client(&self.execution.runtime)
            .expect("the benchmark job client initializes")
    }

    /// Reads the decoded response to EOF through the production reader selection and pipeline.
    pub fn read(&self, input: QueryResultInput) -> Vec<RecordBatch> {
        let QueryResultInput(complete, operation) = input;
        let progress = ExecutionProgress::default();
        let reader = Execution::new(&self.execution, &operation, &progress, "benchmark")
            .and_then(|execution| result_reader(execution, complete))
            .expect("the benchmark reader opens");
        operation_reader(reader, operation)
            .collect::<Result<_, _>>()
            .expect("the benchmark rows convert")
    }
}

/// Decodes `body` as the answer to a query and as its job. Returns whether it is the job.
pub(crate) fn decode_job(body: &[u8]) -> bool {
    let _ =
        QueryResponse::decode(&Bytes::copy_from_slice(body), "the answer").and_then(|answer| answer.described_schema());
    decode_message::<JobResponse>(body, "the job").is_ok()
}
