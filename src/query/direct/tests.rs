use std::collections::HashSet;
use std::net::TcpListener;
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::Duration;

use adbc_core::CancelHandle as _;
use adbc_core::error::Status;
use bytes::Bytes;
use google_cloud_auth::credentials::{
    CacheableResource, Credentials, CredentialsProvider, EntityTag,
};
use http::HeaderMap;
use serde_json::json;

use super::attempt::{canonicalize_query_response_reference, submit_jobs_query};
use super::*;
use crate::BigQueryQueryPriority;
use crate::cancellation::{Cancellation, OperationCancelHandle};
use crate::clients::ClientState;
use crate::config::ServiceEndpointKind;
use crate::identifiers::ProjectIdentifier;
use crate::query::response::QueryResponse;
use crate::query::{QueryDefaults, StatementQueryOptions};
use crate::rest::client::rest_client;
use crate::runtime::{SharedRuntime, new_runtime, new_runtime_with_result_conversion_concurrency};
use crate::test_support::cancellation::job_client;
use crate::test_support::errors::assert_failure;
use crate::test_support::http::{
    CapturedRequest, capture_requests, capture_requests_gated, error_body, ok,
};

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
pub(super) fn plan_at(options: StatementQueryOptions, location: Option<&str>) -> QueryPlan {
    QueryPlan::new(
        Some(&ProjectIdentifier::try_new_from("test", "project").unwrap()),
        QueryDefaults::default(),
        location,
        None,
        "SELECT 1".into(),
        None,
        &options,
        QueryJobCreation::Optional,
    )
    .unwrap()
}

pub(super) fn plan(options: StatementQueryOptions) -> QueryPlan {
    plan_at(options, Some("EU"))
}

fn client_with_one_result_worker(endpoint: &str) -> (SharedRuntime, JobClient) {
    (
        new_runtime_with_result_conversion_concurrency(1).unwrap(),
        JobClient::for_test(endpoint),
    )
}

fn complete(
    runtime: &SharedRuntime,
    client: &JobClient,
    mut plan: QueryPlan,
    result_mode: QueryResultMode,
    context: &str,
) -> Result<CompletedQuery> {
    runtime
        .block_on(complete_query_with_progress(
            runtime,
            client,
            &mut plan,
            result_mode,
            None,
            None,
            context,
        ))
        .map_err(|failure| failure.into_error(context))
}

pub(super) fn run(endpoint: &str, plan: QueryPlan) -> Result<CompletedQuery> {
    run_in(endpoint, plan, QueryResultMode::Rows)
}

fn run_in(endpoint: &str, plan: QueryPlan, mode: QueryResultMode) -> Result<CompletedQuery> {
    let (runtime, client) = job_client(endpoint);
    complete(&runtime, &client, plan, mode, "test")
}

/// A dry run without a location.
fn dry_run_plan() -> QueryPlan {
    plan_at(
        StatementQueryOptions {
            dry_run: true,
            ..StatementQueryOptions::default()
        },
        None,
    )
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
