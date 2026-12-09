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
use crate::cancellation::{Cancellation, OperationCancelHandle};
use crate::clients::ClientState;
use crate::config::ServiceEndpointKind;
use crate::identifiers::ProjectIdentifier;
use crate::options::QueryPriority;
use crate::query::{QueryDefaults, StatementQueryOptions};
use crate::rest::client::rest_client;
use crate::runtime::{SharedRuntime, new_runtime, new_runtime_with_result_conversion_concurrency};
use crate::test_support::cancellation::job_client;
use crate::test_support::errors::assert_failure;
use crate::test_support::http::{CapturedRequest, capture_requests, capture_requests_gated, error_body, ok};

mod attempt;
mod cancellation;
mod error_details;
mod progress;
mod reference;
mod reissue;
mod session;
mod unnamed;

#[allow(
    clippy::needless_pass_by_value,
    reason = "test call sites construct distinct option fixtures inline"
)]
pub(in crate::query) fn plan_at(options: StatementQueryOptions, location: Option<&str>) -> QueryPlan {
    QueryPlan::new(
        QueryScope {
            billing_project_id: Some(&ProjectIdentifier::try_new_from("test", "project").unwrap()),
            location,
            ..QueryScope::default()
        },
        "SELECT 1".into(),
        None,
        &options,
        ResultMode::Rows,
    )
    .unwrap()
}

pub(in crate::query) fn plan(options: StatementQueryOptions) -> QueryPlan {
    plan_at(options, Some("EU"))
}

fn client_with_one_result_worker(endpoint: &str) -> (SharedRuntime, JobClient) {
    (
        new_runtime_with_result_conversion_concurrency(1).unwrap(),
        JobClient::for_test(endpoint),
    )
}

/// The ID of the job `plan` inserts.
fn job_id(plan: &QueryPlan) -> &str {
    match &plan.identity {
        QueryIdentity::Job(job_id) => job_id,
        QueryIdentity::Request(_) => panic!("the plan uses jobs.query"),
    }
}

fn complete(runtime: &SharedRuntime, client: &JobClient, plan: QueryPlan) -> Result<CompletedQuery> {
    complete_reporting(runtime, client, plan, None, &ExecutionProgress::default())
}

fn complete_reporting(
    runtime: &SharedRuntime,
    client: &JobClient,
    mut plan: QueryPlan,
    operation: Option<&Operation>,
    progress: &ExecutionProgress,
) -> Result<CompletedQuery> {
    let execution = Execution {
        runtime,
        client,
        operation,
        progress,
        what: "test",
    };
    runtime
        .block_on(execution.run(&mut plan))
        .map_err(|failure| failure.into_error("test"))
}

pub(in crate::query) fn run(endpoint: &str, plan: QueryPlan) -> Result<CompletedQuery> {
    let (runtime, client) = job_client(endpoint);
    complete(&runtime, &client, plan)
}

/// `plan`, with no rows asked for.
fn metadata_only(plan: QueryPlan) -> QueryPlan {
    QueryPlan {
        results: ResultMode::Metadata,
        ..plan
    }
}

/// A dry run without a location.
fn dry_run_plan() -> QueryPlan {
    metadata_only(plan_at(
        StatementQueryOptions {
            dry_run: true,
            ..StatementQueryOptions::default()
        },
        None,
    ))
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
