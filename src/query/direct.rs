//! Direct REST submission and completion of one logical query.
//!
//! [`JobClient`] retries resend an identical request. This module is the only place that reissues
//! the query itself, always with a fresh request/job identity: for documented terminal BigQuery
//! reasons, only for a statement type a failed job cannot have partly committed, and once in
//! another session when BigQuery refused the query because its session had ended.
//!
//! * [`attempt`]: one submission, through to a result.
//! * [`poll`]: waiting for a submitted job, and telling a failure from a warning.

use std::sync::Arc;
use std::time::Duration;

use adbc_core::error::{Error, Result, Status};

use crate::BigQueryStatementOption;
use crate::cancellation::{self, Operation, gate};
use crate::clients::ClientState;
use crate::error::{append_remedy, driver_defect, failure_reason, job_error, with_job_link};
use crate::identifiers::ProjectIdentifier;
use crate::parameters::QueryParameters;
use crate::query::ExecutionProgress;
use crate::rest::jobs::{JobClient, JobReference};
use crate::rest::model::ErrorProto;
use crate::runtime::SharedRuntime;
use crate::transaction::{TransactionContext, no_active_transaction, session_expired};
use tokio::sync::Semaphore;

mod attempt;
mod poll;

use attempt::execute_once;
pub(super) use poll::fetch_job;
use poll::poll_until_complete;

use super::plan::{QueryJobCreation, QueryPlan};
use super::response::{
    INLINE_RESULT_BYTES, JobResponse, QueryMetadata, QueryPage, QueryResponse,
    reissuable_statement, retryable_job_errors,
};
use super::transaction_end::ended_transaction;
use super::{QueryContext, QueryResultMode, StatementQueryContext, StatementQueryOptions};

/// How many times a query may run again after its initial execution (G47).
const MAX_JOB_REISSUES: usize = 3;

#[derive(Debug)]
pub(super) struct CompletedQuery {
    pub(super) metadata: QueryMetadata,
    pub(super) page: QueryPage,
    /// The finished job's resource, when the attempt already has it, sparing the reader its
    /// `jobs.get`.
    pub(super) completed_job: Option<JobResponse>,
}

/// What every request of one query execution shares.
#[derive(Clone, Copy)]
struct Attempt<'a> {
    client: &'a JobClient,
    decoder: &'a QueryResponseDecoder,
    operation: Option<&'a Operation>,
    progress: Option<&'a ExecutionProgress>,
    /// The caller's failure sentence.
    context: &'a str,
}

pub(super) fn complete_statement_query(
    context: StatementQueryContext<'_>,
    sql: &Arc<str>,
    parameters: Option<QueryParameters>,
    job_creation: QueryJobCreation,
    result_mode: QueryResultMode,
    what: &str,
) -> Result<CompletedQuery> {
    let mut plan = QueryPlan::new(
        context.execution.billing_project_id.as_ref(),
        context.execution.statement_defaults(context.options),
        context.execution.location.as_deref(),
        context.session_id,
        sql.clone(),
        parameters,
        context.options,
        job_creation,
    )?;
    let outcome = complete_in_session(context, &mut plan, result_mode, what);
    let (ended, failure) = match (context.session_id, outcome) {
        (Some(ended), Err(failure)) if session_expired(&failure) => (ended, failure),
        // The caller's COMMIT may have ended the transaction even if its answer was lost.
        (Some(ended), Err(failure)) if no_active_transaction(&failure) => {
            context.transaction.ended_by_statement(ended);
            return Err(failure);
        }
        (_, outcome) => return outcome,
    };
    let session_id = if context.options.dry_run {
        // A dry run in the idle session a committed transaction left fails once BigQuery has
        // ended that session, though it describes the statement as well outside it.
        if !context.transaction.forget_ended_session(ended) {
            return Err(failure);
        }
        None
    } else {
        // The statement that began the transaction can find its session ended right after the
        // `BEGIN` (see `TransactionContext::begin_again`). Only BigQuery's refusal
        // (`resourcesExceeded`) proves none of the statement ran: a script the session's end
        // stopped partway fails with the same message as `invalidQuery`, and may have committed.
        if failure_reason(&failure) != Some("resourcesExceeded") {
            return Err(failure);
        }
        let transaction = TransactionContext::new(
            context.execution,
            context.execution.statement_defaults(context.options),
        );
        let Some(session_id) =
            transaction.begin_again(context.transaction, context.operation, ended)?
        else {
            return Err(failure);
        };
        if let Some(progress) = context.progress {
            progress.restart_job();
        }
        Some(session_id)
    };
    plan.reissue();
    plan.session_id = session_id;
    complete_in_session(context, &mut plan, result_mode, what)
}

fn complete_in_session(
    context: StatementQueryContext<'_>,
    plan: &mut QueryPlan,
    result_mode: QueryResultMode,
    what: &str,
) -> Result<CompletedQuery> {
    let runtime = &context.execution.runtime;
    let client = client_for(runtime, &context.execution.state, plan)?;
    let job_timeout_ms = plan.options.job_timeout_ms;
    context.operation.check()?;
    let outcome: std::result::Result<CompletedQuery, AttemptFailure> = runtime.block_on(async {
        let complete = complete_query_with_progress(
            runtime,
            &client,
            plan,
            result_mode,
            Some(context.operation),
            context.progress,
            what,
        )
        .await?;
        // A statement carries a session only inside the driver's transaction. When the caller's
        // SQL ends that transaction, the next statement must begin a new one.
        if let Some(session_id) = plan.session_id.as_deref()
            && !context.options.dry_run
        {
            match ended_transaction(&client, Some(context.operation), &complete.metadata).await? {
                Some(true) => context.transaction.ended_by_statement(session_id),
                Some(false) => {}
                None => context.transaction.mark_uncertain(session_id),
            }
        }
        Ok(complete)
    });
    outcome.map_err(|failure| {
        // Scripts can commit before failing. A confirmed atomic failure or a submission
        // refused before creating a job leaves the transaction untouched.
        let failed_atomically =
            matches!(&failure, AttemptFailure::Terminal(terminal) if terminal.reissuable_statement);
        let mut failure = explain_job_timeout(failure.into_error(what), job_timeout_ms);
        let not_created =
            failure.details.iter().flatten().any(|(key, value)| {
                key == crate::error::DETAIL_JOB_VERDICT && value == b"not_created"
            });
        if let Some(session_id) = plan.session_id.as_deref()
            && !context.options.dry_run
            && !failed_atomically
            && !not_created
            && !session_expired(&failure)
            && !no_active_transaction(&failure)
        {
            context.transaction.mark_uncertain(session_id);
            append_remedy(
                &mut failure,
                "the transaction state is unknown; use the ADBC commit or rollback call before \
                 executing more SQL; earlier work may already have committed",
            );
        }
        failure
    })
}

/// The client for `plan`, which can look for a job without a location where its datasets are.
fn client_for(
    runtime: &SharedRuntime,
    state: &Arc<ClientState>,
    plan: &QueryPlan,
) -> Result<JobClient> {
    let client = state.rest_job_client(runtime)?;
    Ok(if plan.infers_job_location() {
        client.with_dataset_locations(state.dataset_locations(runtime)?)
    } else {
        client
    })
}

/// Completes a query the driver issues itself (session control, ingest DDL) for its metadata
/// alone.
pub(super) fn complete_context_query(
    runtime: &SharedRuntime,
    state: &Arc<ClientState>,
    billing_project_id: Option<&ProjectIdentifier>,
    context: QueryContext<'_>,
    sql: &str,
    options: &StatementQueryOptions,
    what: &str,
) -> Result<CompletedQuery> {
    let mut plan = QueryPlan::new(
        billing_project_id,
        context.defaults,
        context.location,
        context.session_id,
        Arc::from(sql),
        None,
        options,
        QueryJobCreation::Optional,
    )?;
    let client = client_for(runtime, state, &plan)?;
    runtime
        .block_on(complete_query_with_progress(
            runtime,
            &client,
            &mut plan,
            QueryResultMode::MetadataOnly,
            context.operation,
            None,
            what,
        ))
        .map_err(|failure| failure.into_error(what))
}

/// Executes a fresh query, rerunning the SQL only for terminal transient failures, and publishes
/// each response's reported cost into `progress`.
async fn complete_query_with_progress(
    runtime: &SharedRuntime,
    client: &JobClient,
    plan: &mut QueryPlan,
    result_mode: QueryResultMode,
    operation: Option<&Operation>,
    progress: Option<&ExecutionProgress>,
    context: &str,
) -> std::result::Result<CompletedQuery, AttemptFailure> {
    operation.map_or(Ok(()), Operation::check)?;
    // Describing parameters can run beside an earlier execution; even retries must leave its
    // progress untouched. Dry runs report estimates, not executed work.
    let progress = progress.filter(|_| !plan.options.dry_run);
    if let Some(progress) = progress {
        progress.begin_job();
    }
    let decoder = QueryResponseDecoder::new(runtime, result_mode);
    let attempt = Attempt {
        client,
        decoder: &decoder,
        operation,
        progress,
        context,
    };
    let mut reissues = 0;
    loop {
        match Box::pin(execute_once(attempt, plan)).await {
            Ok(completed) => return Ok(completed),
            Err(AttemptFailure::Terminal(terminal))
                if reissues < MAX_JOB_REISSUES && terminal.may_reissue() =>
            {
                if let Some(progress) = progress {
                    progress.restart_job();
                }
                pause_before_reissue(operation, reissues)
                    .await
                    .map_err(|failure| with_job_link(failure, terminal.job.as_ref()))?;
                plan.reissue();
                reissues += 1;
            }
            Err(failure) => return Err(failure),
        }
    }
}

/// Adds the option name to BigQuery's "Job timed out" error for a caller's statement stopped at
/// its `jobTimeoutMs`. A driver statement's timeout is the driver's own, which no option changes.
fn explain_job_timeout(mut failure: Error, job_timeout_ms: i64) -> Error {
    if job_timeout_ms > 0
        && failure.status == Status::Timeout
        && failure_reason(&failure) == Some("stopped")
    {
        append_remedy(
            &mut failure,
            &format!(
                "BigQuery stops a job that runs longer than {} ({job_timeout_ms} ms)",
                BigQueryStatementOption::JobTimeout.as_str()
            ),
        );
    }
    failure
}

/// Completes a query job named by a partition descriptor without ever reissuing its SQL.
///
/// The job is registered as finished: `ExecutePartitions` ran it to completion before returning
/// the descriptor, so the reader, possibly another principal's, has nothing to cancel remotely.
pub(super) async fn complete_attached_query(
    runtime: &SharedRuntime,
    client: JobClient,
    reference: JobReference,
    operation: Option<&Operation>,
    context: &str,
) -> Result<CompletedQuery> {
    if let Some(operation) = operation {
        operation
            .register_completed_job(&reference)
            .map_err(|failure| with_job_link(failure, Some(&reference)))?;
    }
    let mut metadata = QueryMetadata {
        job_reference: Some(reference.clone()),
        ..QueryMetadata::default()
    };
    let decoder = QueryResponseDecoder::new(runtime, QueryResultMode::Rows);
    let attempt = Attempt {
        client: &client,
        decoder: &decoder,
        operation,
        progress: None,
        context,
    };
    let page = poll_until_complete(attempt, &reference, &mut metadata)
        .await
        .map_err(|failure| failure.into_error(context))?;
    Ok(CompletedQuery {
        metadata,
        page,
        completed_job: None,
    })
}

/// Decodes a query response according to whether its request was allowed to return rows.
///
/// Responses that may carry rows retain the driver-wide conversion permit. Small envelopes decode
/// inline; larger pages use the blocking pool. A `maxResults=0` response is metadata alone and
/// needs no permit. Cancellation is checked around inline decoding and raced against the permit
/// and blocking work; a dropped join future leaves its permit held until decoding ends.
#[derive(Clone)]
pub(super) struct QueryResponseDecoder {
    permits: Arc<Semaphore>,
    result_mode: QueryResultMode,
}

impl QueryResponseDecoder {
    pub(super) fn new(runtime: &SharedRuntime, result_mode: QueryResultMode) -> Self {
        Self {
            permits: runtime.result_conversion_permits(),
            result_mode,
        }
    }

    pub(super) async fn decode(
        &self,
        body: bytes::Bytes,
        what: &'static str,
        operation: Option<&Operation>,
    ) -> Result<QueryResponse> {
        let check = || operation.map_or(Ok(()), Operation::check);
        let response = if !self.result_mode.returns_rows() {
            check()?;
            QueryResponse::decode(&body, what)?
        } else {
            let permit = gate(operation, self.permits.clone().acquire_owned())
                .await?
                .map_err(|_| {
                    driver_defect(format_args!(
                        "BigQuery result decoding stopped because the driver's result-work limit \
                         shut down"
                    ))
                })?;
            if body.len() <= INLINE_RESULT_BYTES {
                let _permit = permit;
                QueryResponse::decode(&body, what)?
            } else {
                gate(operation, QueryResponse::decode_bounded(body, what, permit)).await??
            }
        };
        check()?;
        Ok(response)
    }
}

async fn pause_before_reissue(operation: Option<&Operation>, reissues: usize) -> Result<()> {
    let delay = if cfg!(test) {
        Duration::ZERO
    } else {
        Duration::from_secs(1 << reissues)
    };
    cancellation::sleep(operation, delay).await
}

pub(super) enum AttemptFailure {
    Request(Error),
    Terminal(TerminalFailure),
}

impl AttemptFailure {
    fn into_error(self, context: &str) -> Error {
        match self {
            Self::Request(failure) => failure,
            Self::Terminal(terminal) => job_error(context, terminal.job.as_ref(), &terminal.errors),
        }
    }

    fn with_job_link(self, reference: Option<&JobReference>) -> Self {
        match self {
            Self::Request(failure) => Self::Request(with_job_link(failure, reference)),
            // Terminal failures retain their reference until the reissue policy is resolved.
            terminal @ Self::Terminal(_) => terminal,
        }
    }
}

/// Registers the job a query response names for cancellation, as already finished when the
/// response completed it.
fn register_query_job(
    operation: Option<&Operation>,
    reference: &JobReference,
    complete: bool,
) -> Result<()> {
    match operation {
        Some(operation) if complete => operation.register_completed_job(reference),
        Some(operation) => operation.register_job(reference),
        None => Ok(()),
    }
}

/// A job BigQuery itself reported as failed, and everything the reissue policy decides on.
pub(super) struct TerminalFailure {
    pub(super) errors: Vec<ErrorProto>,
    pub(super) job: Option<JobReference>,
    /// Whether the statement type rules out partial commits before failure.
    reissuable_statement: bool,
}

impl TerminalFailure {
    /// `reported` is the verified job resource's statement type; `fallback`, accumulated from the
    /// query responses, applies when a sparse job resource names none.
    pub(super) fn new(
        errors: Vec<ErrorProto>,
        job: Option<JobReference>,
        reported: &str,
        fallback: &str,
    ) -> Self {
        Self {
            errors,
            job,
            reissuable_statement: reissuable_statement(if reported.is_empty() {
                fallback
            } else {
                reported
            }),
        }
    }

    /// Whether the SQL may run again under a fresh job identity: BigQuery's reason must permit a
    /// fresh job, and the statement must be one a failed job cannot have partly committed.
    fn may_reissue(&self) -> bool {
        self.reissuable_statement && retryable_job_errors(&self.errors)
    }
}

impl From<Error> for AttemptFailure {
    fn from(value: Error) -> Self {
        Self::Request(value)
    }
}

#[cfg(test)]
mod tests;
