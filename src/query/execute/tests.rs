use std::collections::HashSet;
use std::net::TcpListener;
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::Duration;

use adbc_core::CancelHandle as _;
use adbc_core::error::Status;
use google_cloud_auth::credentials::{CacheableResource, Credentials, CredentialsProvider, EntityTag};
use http::HeaderMap;
use serde_json::json;

use super::*;
use crate::cancellation::{Cancellation, OperationCancelHandle, UNCANCELLABLE};
use crate::error::DETAIL_JOB_ERROR_REASON;
use crate::options::QueryPriority;
use crate::query::StatementQueryOptions;
use crate::runtime::single_conversion_runtime;
use crate::test_support::errors::{assert_failure, unique_detail};
use crate::test_support::http::{
    CapturedRequest, capture_requests, capture_requests_gated, error_body, job_reference, ok,
};

mod attempt;
mod cancellation;
mod error_details;
mod progress;
mod reference;
mod reissue;
mod session;
mod unnamed;

/// A plan for `SELECT 1` in `project` that takes its rows.
pub(in crate::query) fn plan_at<'a>(options: &'a StatementQueryOptions, location: Option<&'a str>) -> QueryPlan<'a> {
    QueryPlan {
        project_id: "project",
        sql: "SELECT 1",
        default_dataset: None,
        location,
        session_id: None,
        parameters: QueryParameters::default(),
        options,
        results: ResultMode::Rows,
        identity: QueryIdentity::new(options, ResultMode::Rows),
    }
}

pub(in crate::query) fn plan(options: &StatementQueryOptions) -> QueryPlan<'_> {
    plan_at(options, Some("EU"))
}

/// Options that send a query through `jobs.insert`.
fn batch() -> StatementQueryOptions {
    StatementQueryOptions {
        priority: QueryPriority::Batch,
        ..StatementQueryOptions::default()
    }
}

/// Connection settings whose results are decoded one at a time.
fn execution_with_one_result_worker(endpoint: &str) -> ExecutionContext {
    ExecutionContext {
        runtime: single_conversion_runtime(),
        ..ExecutionContext::for_test(endpoint)
    }
}

/// An answer about job `job_id` in `EU`: `fields` plus its reference.
pub(in crate::query) fn about(job_id: &str, mut fields: serde_json::Value) -> (u16, serde_json::Value) {
    fields["jobReference"] = job_reference("project", job_id);
    ok(fields)
}

/// The ID of the job `plan` inserts.
fn job_id(plan: &QueryPlan<'_>) -> String {
    match &plan.identity {
        QueryIdentity::Job(job_id) => job_id.clone(),
        QueryIdentity::Request(_) => panic!("the plan uses jobs.query"),
    }
}

fn complete(context: &ExecutionContext, plan: QueryPlan<'_>) -> Result<QueryResponse> {
    complete_reporting(context, plan, &UNCANCELLABLE, &ExecutionProgress::default())
}

fn complete_reporting(
    context: &ExecutionContext,
    mut plan: QueryPlan<'_>,
    operation: &Operation,
    progress: &ExecutionProgress,
) -> Result<QueryResponse> {
    let execution = Execution::new(context, operation, progress, "test")?;
    context
        .runtime
        .block_on(execution.run(&mut plan))
        .map_err(|failure| failure.into_error("test"))
}

pub(in crate::query) fn run(endpoint: &str, plan: QueryPlan<'_>) -> Result<QueryResponse> {
    complete(&ExecutionContext::for_test(endpoint), plan)
}

/// `plan`, with no rows asked for.
fn metadata_only(plan: QueryPlan<'_>) -> QueryPlan<'_> {
    QueryPlan {
        results: ResultMode::Metadata,
        ..plan
    }
}

/// A dry run without a location.
fn dry_run_plan(options: &StatementQueryOptions) -> QueryPlan<'_> {
    QueryPlan {
        results: ResultMode::DryRun,
        identity: QueryIdentity::new(options, ResultMode::DryRun),
        ..plan_at(options, None)
    }
}

/// The job ID a `jobs.get` or `jobs.getQueryResults` request names.
fn requested_job_id(request: &CapturedRequest) -> String {
    let path = request.path();
    let after = path
        .split("/queries/")
        .nth(1)
        .or_else(|| path.split("/jobs/").nth(1))
        .unwrap();
    after.split('?').next().unwrap().to_owned()
}

/// The completed results of the job `request` polls, in `location`.
fn completed_poll(request: &CapturedRequest, location: &str) -> (u16, serde_json::Value) {
    ok(json!({
        "jobComplete": true,
        "jobReference": {
            "projectId": "project",
            "jobId": requested_job_id(request),
            "location": location
        }
    }))
}
