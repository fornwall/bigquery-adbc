//! One query attempt: submission through to a result page or a failure classified as reissuable
//! or not.
//!
//! The plan's identity selects `jobs.query` or `jobs.insert`. The reissue loop in [`super`]
//! decides whether to try again.

use std::sync::Arc;

use adbc_core::error::{Result, Status};
use bytes::Bytes;

use crate::cancellation::{self, Operation};
use crate::diag::diag;
use crate::error::{invalid_data, with_job_link};
use crate::identifiers::ProjectIdentifier;
use crate::rest::jobs::{JobClient, JobReference, QueryAnswer};
use crate::rest::json::decode_json;

use crate::query::plan::{QueryIdentity, QueryJobCreation, QueryPlan};
use crate::query::request::JobsQueryRequest;
use crate::query::response::{JobResponse, QueryMetadata, QueryPage, QueryResponse};

use super::poll::{confirmed_terminal_query_errors, fetch_job, poll_until_complete};
use super::{Attempt, AttemptFailure, CompletedQuery, QueryResponseDecoder, TerminalFailure};

pub(super) async fn execute_once(
    attempt: Attempt<'_>,
    plan: &QueryPlan,
) -> std::result::Result<CompletedQuery, AttemptFailure> {
    match &plan.identity {
        QueryIdentity::Request(request_id) => execute_jobs_query(attempt, plan, request_id).await,
        QueryIdentity::Job(job_id) => execute_jobs_insert(attempt, plan, job_id).await,
    }
}

/// One `jobs.query` submission, whose response may be the whole result. Only a job-backed
/// response has an identity to register for cancellation or to verify a terminal failure against.
async fn execute_jobs_query(
    attempt: Attempt<'_>,
    plan: &QueryPlan,
    request_id: &str,
) -> std::result::Result<CompletedQuery, AttemptFailure> {
    let Attempt {
        operation, progress, ..
    } = attempt;
    let body = JobsQueryRequest::new(plan, request_id, attempt.decoder.result_mode).encode()?;
    // Registers the job, if the response names one.
    let mut response = submit_jobs_query(
        attempt.client.clone(),
        attempt.decoder,
        plan.project_id.clone(),
        plan.location.clone(),
        body.into(),
        operation,
    )
    .await?;
    let mut metadata = QueryMetadata::default();
    metadata.absorb_query(&mut response);
    if metadata.job_reference.is_none() && plan.job_creation == QueryJobCreation::Required {
        return Err(AttemptFailure::Request(invalid_data(
            "BigQuery query requiring a durable job returned without a job reference",
        )));
    }
    if let (Some(progress), Some(value)) = (progress, metadata.total_bytes_processed) {
        progress.publish_current(value);
    }
    if let Some(terminal) = confirmed_terminal_query_errors(
        attempt,
        &mut response,
        metadata.job_reference.as_ref(),
        &metadata.statement_type,
    )
    .await
    .map_err(|failure| failure.with_job_link(metadata.job_reference.as_ref()))?
    {
        return Err(AttemptFailure::Terminal(terminal));
    }
    if response.job_complete {
        if let Some(progress) = progress {
            progress.complete(response.total_bytes_processed);
        }
        return Ok(completed(attempt, metadata, response.page(), None));
    }
    let reference = metadata
        .job_reference
        .clone()
        .ok_or_else(|| invalid_data("an incomplete BigQuery jobs.query response has no job reference to poll"))?;
    let page = poll_until_complete(attempt, &reference, &mut metadata).await?;
    let job = describe_unnamed_statement(attempt, &mut metadata).await?;
    Ok(completed(attempt, metadata, page, job))
}

/// Fetches the job of a completed query whose responses never named its statement type, which
/// happens when the initial `jobs.query` answer precedes execution, or a replay's 409 stood in
/// for its lost or refused answer: `jobs.getQueryResults` carries neither the statement type nor
/// the session, and the transaction and session bookkeeping need both. The job also serves the
/// result's metadata.
///
/// Best effort, since the query already ran: only cancellation propagates.
async fn describe_unnamed_statement(
    attempt: Attempt<'_>,
    metadata: &mut QueryMetadata,
) -> std::result::Result<Option<JobResponse>, AttemptFailure> {
    let Some(reference) = metadata
        .job_reference
        .clone()
        .filter(|_| metadata.statement_type.is_empty())
    else {
        return Ok(None);
    };
    match fetch_job(attempt.client, attempt.operation, &reference, "query").await {
        Ok(mut job) => {
            metadata.absorb_job(&mut job);
            Ok(Some(job))
        }
        Err(source) if source.status == Status::Cancelled => {
            Err(AttemptFailure::Request(with_job_link(source, Some(&reference))))
        }
        Err(source) => {
            diag!(
                Warn,
                "the BigQuery query's statement type and session are unknown: failed to \
                 describe its job ({source})"
            );
            Ok(None)
        }
    }
}

/// One `jobs.insert` submission: the only route that can dry-run, and the only one whose
/// response is a job resource rather than a result.
async fn execute_jobs_insert(
    attempt: Attempt<'_>,
    plan: &QueryPlan,
    job_id: &str,
) -> std::result::Result<CompletedQuery, AttemptFailure> {
    let Attempt {
        operation, progress, ..
    } = attempt;
    let request = plan.job_request(job_id)?;
    let (canonical, body) = if plan.options.dry_run {
        (None, attempt.client.dry_run(operation, &request, "query").await?)
    } else {
        let (reference, body) = attempt.client.insert(operation, request, "query").await?;
        (Some(reference), body)
    };
    let mut response: JobResponse = decode_json(&body, "the BigQuery jobs.insert response")
        .map_err(|failure| with_job_link(failure, canonical.as_ref()))?;
    if let Some(reference) = canonical.as_ref() {
        cancellation::register_job(operation, reference, response.is_done())
            .map_err(|failure| with_job_link(failure, Some(reference)))?;
    }
    if let (Some(progress), Some(value)) = (progress, response.total_bytes_processed()) {
        progress.publish_current(value);
    }
    if let Some(errors) = response.take_terminal_errors() {
        return Err(AttemptFailure::Terminal(TerminalFailure::new(
            errors,
            canonical,
            response.statement_type(),
            "",
        )));
    }
    if response.is_done()
        && let Some(progress) = progress
    {
        progress.complete(response.total_bytes_processed());
    }
    let mut metadata = QueryMetadata::default();
    // A RUNNING job's statistics are partial, so publish them only for a dry run or a finished
    // job; otherwise the poll and a later jobs.get fill the metadata. Keep the statement type and
    // session ID regardless: getQueryResults returns neither, and the transaction bookkeeping and
    // a session this insert created need both.
    if plan.options.dry_run || response.is_done() {
        metadata.absorb_job(&mut response);
    } else {
        metadata.absorb_running_job(&response);
    }
    metadata.job_reference.clone_from(&canonical);
    if plan.options.dry_run {
        if !response.is_done() {
            return Err(AttemptFailure::Request(invalid_data(
                "a BigQuery dry-run jobs.insert response is missing a completed status",
            )));
        }
        return Ok(completed(attempt, metadata, QueryPage::default(), Some(response)));
    }
    let canonical = canonical.expect("a real jobs.insert returns its job's reference");
    let page = poll_until_complete(attempt, &canonical, &mut metadata).await?;
    let completed_job = if response.is_done() {
        Some(response)
    } else {
        describe_unnamed_statement(attempt, &mut metadata).await?
    };
    Ok(completed(attempt, metadata, page, completed_job))
}

/// A metadata-only completion keeps no page, which leaves its reader empty: `maxResults=0`
/// returns no rows, but can still return a page token.
fn completed(
    attempt: Attempt<'_>,
    metadata: QueryMetadata,
    page: QueryPage,
    completed_job: Option<JobResponse>,
) -> CompletedQuery {
    CompletedQuery {
        metadata,
        page: if attempt.decoder.result_mode.returns_rows() {
            page
        } else {
            QueryPage::default()
        },
        completed_job,
    }
}

/// Confirms the job a `jobs.query` response names, if any, against the requested project and
/// location, taking the location from the response or else the request. BigQuery generates the
/// job ID, so only the project and location are checked.
pub(super) fn canonicalize_query_response_reference(
    response: &mut QueryResponse,
    project_id: &str,
    location: Option<&str>,
) -> Result<()> {
    const RESPONSE: &str = "the BigQuery jobs.query response";
    let Some(returned) = response.job_reference.as_ref() else {
        return Ok(());
    };
    let requested = JobReference::new(project_id, location, returned.job_id.clone());
    let canonical = requested.confirm(Some(returned), RESPONSE)?.with_location(
        (!response.location.is_empty()).then_some(response.location.as_str()),
        RESPONSE,
    )?;
    response.job_reference = Some(canonical);
    Ok(())
}

/// Sends `jobs.query` and registers the job its response names. BigQuery chooses that job's ID, so
/// a cancel leaves the submission to finish: only its answer says which job to cancel.
pub(super) async fn submit_jobs_query(
    client: JobClient,
    decoder: &QueryResponseDecoder,
    project_id: ProjectIdentifier,
    location: Option<Arc<str>>,
    body: Bytes,
    operation: Option<&Operation>,
) -> Result<QueryResponse> {
    let decoder = decoder.clone();
    let registrant = operation.cloned();
    let submission = async move {
        let operation = registrant.as_ref();
        let mut response = match client.query(operation, project_id.as_str(), body).await? {
            QueryAnswer::Response(body) => decoder.decode(body, "the BigQuery jobs.query response", None).await?,
            // The job an earlier attempt created, whose results the poll reads instead.
            QueryAnswer::Replayed(job) => QueryResponse::naming(job),
        };
        canonicalize_query_response_reference(&mut response, project_id.as_str(), location.as_deref())?;
        if let Some(reference) = &response.job_reference {
            cancellation::register_job(operation, reference, response.job_complete)
                .map_err(|failure| with_job_link(failure, Some(reference)))?;
        }
        Ok(response)
    };
    match operation {
        Some(operation) => operation.submit(Box::pin(submission)).await,
        None => submission.await,
    }
}
