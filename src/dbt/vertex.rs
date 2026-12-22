//! The Vertex AI notebook execution job: a dbt python model with `submission_method: bigframes`
//! is compiled to a notebook in Cloud Storage and executed by Vertex AI. Two inputs arrive under
//! Dataproc keys: `adbc.bigquery.create_batch.batch_id` is the display name and
//! `adbc.bigquery.dataproc.pooling_timeout` bounds the wait. The `gsc` misspellings are part of
//! the dbt 2.0 option contract. No request carries `model_name`.
//!
//! The create returns a long-running operation, polled until `done`; the job is then polled until
//! a terminal `JOB_STATE_*`, because the operation reports only that the create finished. One
//! client-side deadline covers all of it.

use std::collections::HashSet;
use std::fmt::Write as _;
use std::time::Duration;

use adbc_core::error::{Result, Status};
use serde_json::Value as JsonValue;

use super::lro::{LroPoller, PollBackoff, operation_failure, resource_name, rpc_status_error};
use super::resource::{region_segment, resource_path, resource_segment};
use super::statement::Run;
use crate::error::{error, invalid_data, not_found};
use crate::options::BigQueryStatementOption as Key;
use crate::rest::escape_url_component;
use crate::rest::json::encode_json;
use crate::rest::request::Request;
use crate::statement::OptionOnlyOutcome;

/// Detect startup failures quickly, then back off to avoid exhausting the polling quota
/// when several dbt threads run notebooks concurrently.
const INITIAL_POLL_DELAY: Duration = Duration::from_millis(100);
const MAX_POLL_DELAY: Duration = Duration::from_secs(10);

const NO_FAILURE_DETAIL: &str = "the service reported no failure detail";

/// The template filter `notebookRuntimeType = ONE_CLICK`, percent-encoded for the query string.
const ONE_CLICK_FILTER: &str = "notebookRuntimeType%20%3D%20ONE_CLICK";

/// Creates the notebook job and waits for it, answering its resource name, which the Colab Enterprise
/// console shows.
///
/// `pooling_timeout` covers template resolution, creation and job polling. Requests already in
/// flight may overrun it; no further submission or poll starts after expiry.
pub(crate) fn run(run: &Run<'_>) -> Result<OptionOnlyOutcome> {
    let gsc_path = run.required(Key::NotebookExecuteJobGscPath)?;
    let gsc_bucket = run.required(Key::NotebookExecuteJobGscBucket)?;
    let model_file_name = run.required(Key::NotebookExecuteJobModelFileName)?;
    // These reach the request path, and the region also the host, so a value that would redirect
    // the credentialed request is refused.
    let checked = |option, check: fn(_, _) -> Result<_>| check(run.required(option)?, option);
    let parent = checked(Key::NotebookExecuteJobParent, resource_path)?;
    let project = checked(Key::NotebookExecuteJobProject, resource_segment)?;
    let region = checked(Key::NotebookExecuteJobRegion, region_segment)?;
    let template = match run.options.text(Key::NotebookExecuteJobTemplateId) {
        // Interpolated into a resource name, so a `/` would name a different resource.
        Some(id) => Some(format!(
            "projects/{project}/locations/{region}/notebookRuntimeTemplates/{}",
            resource_segment(id, Key::NotebookExecuteJobTemplateId)?
        )),
        None => None,
    };
    let display_name = run.required(Key::CreateBatchBatchId)?;

    let runtime = &run.context.runtime;
    let configuration = run.context.state.configuration(runtime)?;
    let endpoint = configuration.endpoints.vertex(region, Key::NotebookExecuteJobRegion)?;
    let backoff = PollBackoff::new(INITIAL_POLL_DELAY, MAX_POLL_DELAY, run.options.pooling_timeout());
    let mut poller = LroPoller::new(run, endpoint, backoff)?;
    let job = runtime.block_on(Box::pin(async {
        let template = match template {
            Some(template) => template,
            None => Box::pin(one_click_template(&poller, parent)).await?,
        };
        // No `executionTimeout` is set: `pooling_timeout` is a client-side deadline. The display
        // name is how the job is found in the Colab Enterprise console.
        let mut job = serde_json::json!({
            "gcsNotebookSource": {"uri": gsc_path},
            "gcsOutputUri": format!("gs://{gsc_bucket}/{model_file_name}/logs"),
            "displayName": display_name,
            "notebookRuntimeTemplateResourceName": template,
        });
        // An explicit principal overrides the one derived from the credentials, which may name a
        // different principal or none. This is one half of the `execution_identity` oneof; without
        // it the runtime template decides. `executionUser` is never sent: no option names one, and
        // the driver does not guess the execution principal.
        let service_account = run.options.text(Key::NotebookExecuteJobServiceAccount);
        if let Some(service_account) = service_account.or(configuration.execution_principal.as_deref())
            && let Some(fields) = job.as_object_mut()
        {
            fields.insert("serviceAccount".to_owned(), service_account.into());
        }
        execute(&mut poller, parent, display_name, &job).await
    }))?;
    // The model's own writes are not reported, so the row count is unknown.
    Ok(OptionOnlyOutcome::job(None, job))
}

/// Creates `job` in `parent` and waits until it succeeded, answering its resource name.
async fn execute(poller: &mut LroPoller<'_>, parent: &str, display_name: &str, job: &JsonValue) -> Result<String> {
    let what = poller.what;
    let url = poller.resource_url(parent, "/notebookExecutionJobs");
    let context = format!("create the BigQuery {what} {display_name} in {parent}");
    let body = encode_json(job, "the BigQuery Vertex AI notebook execution job")?;
    // No request ID deduplicates a second create, which would run the notebook again.
    let request = Request::post_json(&url, body).run_to_answer();
    let submitted = Box::pin(poller.request(request, &context)).await?;
    let operation_name = resource_name(&submitted, "Vertex AI notebook execution operation")?;
    // The operation is nested under the job it created. Under any other resource, polling that
    // resource would find no `jobState` and might never end.
    let job_name = operation_name
        .split_once("/operations/")
        .map(|(job, _)| job)
        .filter(|job| job.rsplit('/').nth(1) == Some("notebookExecutionJobs"))
        .ok_or_else(|| {
            invalid_data(format!(
                "the BigQuery Vertex AI notebook execution operation {operation_name} does not \
                 name a job; the BigQuery {what} may still be running"
            ))
        })?
        .to_owned();
    poller.name = Some(job_name.clone());
    // Until the create operation is done, cancelling it is the only way to stop the job.
    let created = Box::pin(poller.wait_until_done(
        &poller.resource_url(&operation_name, ""),
        &format!("poll the BigQuery Vertex AI notebook execution operation {operation_name}"),
        submitted,
        &poller.resource_url(&operation_name, ":cancel"),
    ))
    .await?;
    operation_failure(
        &created,
        &format!("the BigQuery {what} {job_name} failed"),
        NO_FAILURE_DETAIL,
    )?;
    // A done operation cannot be cancelled, and Vertex AI has no method that cancels a notebook
    // execution job, so nothing can be asked to stop it.
    Box::pin(wait_for_job(poller, &job_name)).await.map_err(|mut failure| {
        if poller.abandoned(&failure) {
            let _ = write!(
                failure.message,
                "; the BigQuery {} may still be running",
                poller.running()
            );
        }
        failure
    })?;
    Ok(job_name)
}

async fn wait_for_job(poller: &mut LroPoller<'_>, job_name: &str) -> Result<()> {
    let url = poller.resource_url(job_name, "");
    let what = format!("the BigQuery {} {job_name}", poller.what);
    let context = format!("read {what}");
    loop {
        let job = poller.poll(&url, &context).await?;
        // Proto3 JSON omits an enum's zero value and reads `null` as it, so either is the
        // unspecified state.
        let state = match job.get("jobState") {
            None | Some(JsonValue::Null) => "JOB_STATE_UNSPECIFIED",
            Some(state) => state.as_str().unwrap_or_default(),
        };
        if let Some(outcome) = job_outcome(state, &job, &what) {
            return outcome;
        }
    }
}

/// The first `ONE_CLICK` runtime template in `parent`, for a job without a configured one.
///
/// A project without one fails rather than being given one: a template outlives the job and
/// decides the network it runs on.
async fn one_click_template(poller: &LroPoller<'_>, parent: &str) -> Result<String> {
    let mut url = poller.resource_url(parent, &format!("/notebookRuntimeTemplates?filter={ONE_CLICK_FILTER}"));
    let first_page_url_len = url.len();
    let mut page_tokens = HashSet::new();
    let context = format!("list the BigQuery Vertex AI notebook runtime templates in {parent}");
    loop {
        let listed = Box::pin(poller.request(Request::get(&url), &context)).await?;
        let templates = match listed.get("notebookRuntimeTemplates") {
            None | Some(JsonValue::Null) => None,
            Some(JsonValue::Array(templates)) => templates.first(),
            Some(_) => {
                return Err(invalid_data(format!(
                    "the response to {context} has a non-array notebookRuntimeTemplates field"
                )));
            }
        };
        if let Some(template) = templates {
            return resource_name(template, "Vertex AI notebook runtime template");
        }
        // A filtered page can be empty before the end of the collection (AIP-158).
        match listed.get("nextPageToken") {
            None | Some(JsonValue::Null) => break,
            Some(JsonValue::String(token)) if token.is_empty() => break,
            Some(JsonValue::String(token)) => {
                if !page_tokens.insert(token.to_owned()) {
                    return Err(invalid_data(format!("the response to {context} repeated a page token")));
                }
                url.truncate(first_page_url_len);
                let _ = write!(url, "&pageToken={}", escape_url_component(token));
            }
            Some(_) => {
                return Err(invalid_data(format!(
                    "the response to {context} has a non-string nextPageToken field"
                )));
            }
        }
    }
    Err(not_found(format!(
        "{parent} has no ONE_CLICK notebook runtime template; set {} to an existing \
         template, or create a ONE_CLICK template in that project and region",
        Key::NotebookExecuteJobTemplateId.as_str()
    )))
}

/// The `JobState` values while the job may still progress. Any other state, known or not, ends
/// the poll loop: without a `pooling_timeout`, waiting on an unknown state might never end.
const NON_TERMINAL_JOB_STATES: [&str; 7] = [
    "JOB_STATE_UNSPECIFIED",
    "JOB_STATE_QUEUED",
    "JOB_STATE_PENDING",
    "JOB_STATE_RUNNING",
    "JOB_STATE_CANCELLING",
    "JOB_STATE_PAUSED",
    "JOB_STATE_UPDATING",
];

/// The outcome of a terminal `JobState`, or `None` while the job is still running.
///
/// `JOB_STATE_PARTIALLY_SUCCEEDED` is a failure: some cells raised, so the relation is not what
/// the model describes.
fn job_outcome(state: &str, job: &JsonValue, what: &str) -> Option<Result<()>> {
    match state {
        "JOB_STATE_SUCCEEDED" => Some(Ok(())),
        "JOB_STATE_CANCELLED" => Some(Err(error(format!("{what} was cancelled"), Status::Cancelled))),
        "JOB_STATE_EXPIRED" => Some(Err(error(
            format!("{what} expired before it finished"),
            Status::Timeout,
        ))),
        "JOB_STATE_FAILED" | "JOB_STATE_PARTIALLY_SUCCEEDED" => Some(Err(rpc_status_error(
            &format!("{what} finished as {state}"),
            job.get("status"),
            NO_FAILURE_DETAIL,
        ))),
        state if NON_TERMINAL_JOB_STATES.contains(&state) => None,
        state => Some(Err(invalid_data(format!(
            "{what} reported the unrecognized state {state:?}; the driver knows no outcome for \
             it and waits only on {}",
            NON_TERMINAL_JOB_STATES.join(", "),
        )))),
    }
}

#[cfg(test)]
mod tests;
