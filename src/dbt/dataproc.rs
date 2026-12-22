//! The Dataproc python-model submissions, which share region, project and timeout options:
//!
//! * `serverless` creates a Dataproc batch, selected by `adbc.bigquery.create_batch.parent`
//!   or `.batch_yml`.
//! * `cluster` submits a job to an existing cluster, selected by
//!   `adbc.bigquery.dataproc.submit_job.cluster_name` or `.gcs_path`.
//!
//! `adbc.bigquery.create_batch.batch_id` and `adbc.bigquery.dataproc.pooling_timeout` are also
//! read by the Vertex AI notebook job in `src/dbt/vertex.rs`, so they select nothing on their own.
//!
//! Both are long-running operations polled until `done`, which only means Dataproc stopped
//! working; the batch's or job's own terminal state decides success.

use std::time::Duration;

use adbc_core::error::{Result, Status};
use serde_json::Value as JsonValue;

use super::lro::{Delivery, LroPoller, PollBackoff, operation_failure, resource_name, resource_url};
use super::resource::{region_segment, resource_path, resource_segment};
use super::statement::Run;
use crate::error::{error, invalid_argument, invalid_data};
use crate::options::BigQueryStatementOption as Key;
use crate::rest::jobs::next_identity;
use crate::rest::json::encode_json;
use crate::rest::request::Request;
use crate::rest::{escape_resource_path, escape_url_component};
use crate::statement::OptionOnlyOutcome;

/// A `requestId` allows letters, digits, `_` and `-`, at most 40 characters, which this prefix and
/// [`next_identity`]'s 32 hex digits keep to.
const REQUEST_ID_PREFIX: &str = "adbc_";

/// Poll from 1 s to 10 s; Spark jobs often run for minutes or hours.
const INITIAL_POLL_DELAY: Duration = Duration::from_secs(1);
const MAX_POLL_DELAY: Duration = Duration::from_secs(10);

/// Where a completed operation says how its work ended, and the one state that is a success.
struct Verdict {
    state: &'static str,
    detail: &'static str,
    success: &'static str,
}

const BATCH: Verdict = Verdict {
    state: "/response/state",
    detail: "/response/stateMessage",
    success: "SUCCEEDED",
};

const CLUSTER_JOB: Verdict = Verdict {
    state: "/response/status/state",
    detail: "/response/status/details",
    success: "DONE",
};

/// Creates a Dataproc batch from the configured `batch_yml` and waits for it, answering the batch's
/// resource name. `batch_id` is optional: Dataproc names the batch when it is unset.
pub(super) fn run_batch(run: &Run<'_>) -> Result<OptionOnlyOutcome> {
    let parent = resource_path(run.required(Key::CreateBatchParent)?, Key::CreateBatchParent)?;
    let batch = batch_resource(run.required(Key::CreateBatchBatchYml)?)?;
    let (target, batch_id) = match run.options.text(Key::CreateBatchBatchId) {
        Some(batch_id) => (
            format!("{batch_id} in {parent}"),
            format!("batchId={}&", escape_url_component(batch_id)),
        ),
        None => (format!("in {parent}"), String::new()),
    };
    let path = format!(
        "{}/batches?{batch_id}requestId={}",
        escape_resource_path(parent),
        next_identity(REQUEST_ID_PREFIX)
    );
    submit(run, &target, &path, &batch, &BATCH)
}

/// Submits a PySpark job to an existing Dataproc cluster and waits for it, answering the job ID. No
/// option sets jars, arguments, properties or labels.
pub(super) fn run_cluster_job(run: &Run<'_>) -> Result<OptionOnlyOutcome> {
    let cluster_name = run.required(Key::DataprocSubmitJobClusterName)?;
    let gcs_path = run.required(Key::DataprocSubmitJobGcsPath)?;
    let region = run.required(Key::DataprocComputeRegion)?;
    let project = resource_segment(run.required(Key::DataprocProject)?, Key::DataprocProject)?;
    let path = format!(
        "projects/{}/regions/{}/jobs:submitAsOperation",
        escape_url_component(project),
        escape_url_component(region)
    );
    // `SubmitJobRequest` binds `projectId` and `region` to the path with `body: "*"`, so the body
    // is the request minus those fields: the `Job` under a `job` key, unlike `batches.create`
    // (`body: "batch"`). Repeating the bound fields in the body may be refused as a duplicate
    // binding.
    let body = serde_json::json!({
        "job": {
            "placement": {"clusterName": cluster_name},
            "pysparkJob": {"mainPythonFileUri": gcs_path},
        },
        "requestId": next_identity(REQUEST_ID_PREFIX),
    });
    let target = format!("to cluster {cluster_name} in projects/{project}/regions/{region}");
    submit(run, &target, &path, &body, &CLUSTER_JOB)
}

/// Posts `body` to `path`, which follows `/v1/` escaped, and waits for the operation it starts.
///
/// Both submission methods deduplicate `requestId`, so retries after transient or lost responses
/// recover the original operation without starting another job.
fn submit(run: &Run<'_>, target: &str, path: &str, body: &JsonValue, verdict: &Verdict) -> Result<OptionOnlyOutcome> {
    let what = run.what;
    let key = Key::DataprocComputeRegion;
    // Region is part of the host: reject values that could redirect credentials.
    let region = region_segment(run.required(key)?, key)?;
    let body = bytes::Bytes::from(encode_json(body, "the BigQuery Dataproc request")?);
    let configuration = run.context.state.configuration(&run.context.runtime)?;
    let endpoint = configuration.endpoints.dataproc(region, key)?;
    let url = format!("{endpoint}/v1/{path}");
    // The timeout starts here and covers submission and polling.
    let backoff = PollBackoff::new(INITIAL_POLL_DELAY, MAX_POLL_DELAY, run.options.pooling_timeout());
    let mut poller = LroPoller::new(run, endpoint, backoff)?;

    run.context.runtime.block_on(Box::pin(async move {
        let context = format!("submit the BigQuery {what} {target}");
        let submitted = Box::pin(poller.request(Delivery::Deduplicated, &|| {
            Request::post_json(&url, body.clone(), &context)
        }))
        .await?;

        let name = resource_name(&submitted, what)?;
        poller.name = Some(name.clone());
        let poll_url = poller.resource_url(&name, "");
        let poll_context = format!("poll the BigQuery {what} {name}");
        // Only a cluster job has an ID of its own.
        let job_id = text(&submitted, "/metadata/jobId").map(str::to_owned);
        let cancel_url = cancel_url(&poller.endpoint, &name, job_id.as_deref());
        // The first poll checks whether submission exhausted the timeout.
        let wait = poller.wait_until_done(&poll_url, &poll_context, submitted, &cancel_url);
        let completed = Box::pin(wait).await?;
        finished(what, verdict, &completed, &name)?;
        // The model's own writes are not reported, so the row count is unknown. A batch is named
        // by its resource, whose ID Dataproc chooses when `batch_id` is unset.
        let batch = || text(&completed, "/response/name").map(str::to_owned);
        Ok(OptionOnlyOutcome::job(None, job_id.or_else(batch).unwrap_or(name)))
    }))
}

/// The nonempty string at `pointer`.
fn text<'a>(document: &'a JsonValue, pointer: &str) -> Option<&'a str> {
    let text = document.pointer(pointer).and_then(JsonValue::as_str);
    text.filter(|text| !text.is_empty())
}

/// `jobs.cancel` for a cluster job, or `operations.cancel` for a batch, which has no cancel method
/// of its own (`gcloud dataproc batches cancel` uses it).
fn cancel_url(endpoint: &str, name: &str, job_id: Option<&str>) -> String {
    // `jobs.cancel` needs the project and region the operation name carries, in the shape
    // `projects/{project}/regions/{region}/operations/{id}`; anything else falls back to cancelling
    // the operation itself.
    let segments: Vec<&str> = name.split('/').collect();
    if let Some(job_id) = job_id
        && let ["projects", project, "regions", region, ..] = segments.as_slice()
    {
        // Each is one URL segment, so `/` is escaped too: a job ID with `?`, `#`, or a dot segment
        // must not redirect the cancel.
        return format!(
            "{endpoint}/v1/projects/{}/regions/{}/jobs/{}:cancel",
            escape_url_component(project),
            escape_url_component(region),
            escape_url_component(job_id),
        );
    }
    resource_url(endpoint, name, ":cancel")
}

/// The `Batch` resource the configured YAML document describes, as JSON.
///
/// The profile's `dataproc_batch` block reaches `batch_yml` verbatim, so it needs a real YAML
/// parser. Only the top-level mapping is checked; Dataproc validates its own fields. Quoting
/// survives, so `spark.executor.instances: "2"` stays the string `runtime_config.properties`
/// requires.
///
/// The parser's message is omitted because it may quote profile content; the error names only
/// the option and position.
fn batch_resource(batch_yml: &str) -> Result<JsonValue> {
    let key = Key::CreateBatchBatchYml.as_str();
    let batch: JsonValue = serde_norway::from_str(batch_yml).map_err(|source| {
        let location = source.location().map_or_else(String::new, |location| {
            format!(" at line {}, column {}", location.line(), location.column())
        });
        invalid_argument(format!("BigQuery option {key} is not a valid YAML document{location}"))
    })?;
    if !batch.is_object() {
        return Err(invalid_argument(format!(
            "BigQuery option {key} must be a YAML mapping describing a Dataproc batch"
        )));
    }
    Ok(batch)
}

/// Checks how a completed operation's work ended. Every state but the success state fails,
/// including `CANCELLED` and a job's `ATTEMPT_FAILURE`.
fn finished(what: &str, verdict: &Verdict, completed: &JsonValue, name: &str) -> Result<()> {
    operation_failure(
        completed,
        &format!("the BigQuery {what} {name} failed"),
        "the service reported no reason",
    )?;
    // A `done` operation with neither an error nor a readable state reports no outcome, which is
    // an error rather than an assumption of success.
    let Some(state) = text(completed, verdict.state) else {
        return Err(invalid_data(format!(
            "the BigQuery {what} {name} completed without reporting a terminal state"
        )));
    };
    if state == verdict.success {
        return Ok(());
    }
    let detail = text(completed, verdict.detail).map_or_default(|detail| format!(": {detail}"));
    Err(error(
        format!("the BigQuery {what} {name} finished in state {state}{detail}"),
        if state == "CANCELLED" {
            Status::Cancelled
        } else {
            Status::InvalidData
        },
    ))
}

#[cfg(test)]
mod tests;
