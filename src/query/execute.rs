//! Runs one query: submits it, has [`super::wait`] wait for its job, and runs it again where that
//! is safe.
//!
//! [`JobClient`] retries resend an identical request. Only this module runs the SQL itself again,
//! always under a fresh identity: when BigQuery confirms that the job failed for a transient reason
//! and its statement type rules out partly committed work, and once in another session when
//! BigQuery refused the query because its session had ended.

use std::sync::Arc;

use adbc_core::error::{Error, Result, Status};

use crate::cancellation::{self, Operation};
use crate::clients::ClientState;
use crate::diag::diag;
use crate::error::{append_remedy, failure_reason, invalid_data, job_error, with_job_link};
use crate::options::BigQueryStatementOption;
use crate::parameters::QueryParameters;
use crate::rest::jobs::{JobClient, JobReference, QueryAnswer};
use crate::rest::json::decode_json;
use crate::rest::model::ErrorProto;
use crate::runtime::SharedRuntime;
use crate::transaction::{begin_again, no_active_transaction, session_expired};

use super::request::{QueryIdentity, QueryPlan, ResultMode};
use super::response::{JobResponse, QueryMetadata, QueryPage, QueryResponse, decode_response};
use super::transaction_end::{ended_transaction, may_end_transaction};
use super::wait::fetch_job;
use super::{ExecutionContext, ExecutionProgress, QueryScope, StatementQueryContext, StatementQueryOptions};

/// How many times a query may run again after its initial execution.
const MAX_JOB_REISSUES: u32 = 3;

#[derive(Debug)]
pub(super) struct CompletedQuery {
    pub(super) metadata: QueryMetadata,
    /// The first result page, empty unless the caller asked for rows.
    pub(super) page: QueryPage,
    /// The finished job's resource, if the execution received it.
    pub(super) job: Option<JobResponse>,
}

/// Runs a caller's statement, in its transaction's session if it has one.
pub(super) fn execute_statement(
    context: StatementQueryContext<'_>,
    sql: &Arc<str>,
    parameters: Option<QueryParameters>,
    results: ResultMode,
) -> Result<CompletedQuery> {
    let scope = QueryScope {
        billing_project_id: context.execution.billing_project_id.as_ref(),
        defaults: context.execution.statement_defaults(context.options),
        location: context.execution.location.as_deref(),
        session_id: context.session_id,
    };
    let mut plan = QueryPlan::new(scope, sql.clone(), parameters, context.options, results)?;
    let outcome = execute_in_session(context, &mut plan);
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
        // `BEGIN` (see `begin_again`). Only BigQuery's refusal (`resourcesExceeded`) proves none
        // of the statement ran: a script the session's end stopped partway fails with the same
        // message as `invalidQuery`, and may have committed.
        if failure_reason(&failure) != Some("resourcesExceeded") {
            return Err(failure);
        }
        let Some(session_id) = begin_again(context, ended)? else {
            return Err(failure);
        };
        if let Some(progress) = context.progress {
            progress.restart_job();
        }
        Some(session_id)
    };
    plan.reissue();
    plan.session_id = session_id;
    execute_in_session(context, &mut plan)
}

fn execute_in_session(context: StatementQueryContext<'_>, plan: &mut QueryPlan) -> Result<CompletedQuery> {
    let runtime = &context.execution.runtime;
    let client = context.execution.state.rest_job_client(runtime)?;
    context.operation.check()?;
    let dry_run = plan.options.dry_run;
    // A dry run reports an estimate rather than work, and describing parameters can run beside an
    // earlier execution, whose progress stays.
    let unreported = ExecutionProgress::default();
    let execution = Execution {
        runtime,
        client: &client,
        operation: Some(context.operation),
        progress: context.progress.filter(|_| !dry_run).unwrap_or(&unreported),
        what: if dry_run {
            "BigQuery dry run failed"
        } else {
            "BigQuery query execution failed"
        },
    };
    // A statement carries a session only inside the driver's transaction. When the caller's SQL
    // ends that transaction, the next statement must begin a new one.
    let session_id = plan.session_id.clone().filter(|_| !dry_run);
    let outcome: std::result::Result<_, QueryFailure> = runtime.block_on(async {
        let complete = execution.run(plan).await?;
        if let Some(session_id) = &session_id {
            match ended_transaction(&client, Some(context.operation), &complete.metadata).await? {
                Some(true) => context.transaction.ended_by_statement(session_id),
                Some(false) => {}
                None => context.transaction.mark_uncertain(session_id),
            }
        }
        Ok(complete)
    });
    outcome.map_err(|failure| {
        // A failure that BigQuery confirmed leaves the transaction open, unless the SQL ended it
        // first. Any other failure may hide a statement that still runs or succeeded.
        let still_open = match &failure {
            QueryFailure::Request(_) => false,
            QueryFailure::Rejected(_) => !may_end_transaction(&plan.sql),
            QueryFailure::Job(job) => job.atomic || !may_end_transaction(&plan.sql),
        };
        let mut failure = explain_job_timeout(failure.into_error(execution.what), plan.options.job_timeout_ms);
        let not_created = failure
            .details
            .iter()
            .flatten()
            .any(|(key, value)| key == crate::error::DETAIL_JOB_VERDICT && value == b"not_created");
        if let Some(session_id) = &session_id
            && !still_open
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

/// Adds the option name to BigQuery's "Job timed out" error for a statement stopped at its
/// `jobTimeoutMs`.
fn explain_job_timeout(mut failure: Error, job_timeout_ms: i64) -> Error {
    if job_timeout_ms > 0 && failure.status == Status::Timeout && failure_reason(&failure) == Some("stopped") {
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

/// Runs a statement the driver issues itself (session control, ingest DDL) for its metadata. A
/// failed job's error starts with `what`.
pub(super) fn execute_driver_query(
    runtime: &SharedRuntime,
    state: &Arc<ClientState>,
    scope: QueryScope<'_>,
    operation: Option<&Operation>,
    sql: &str,
    options: &StatementQueryOptions,
    what: &str,
) -> Result<QueryMetadata> {
    let mut plan = QueryPlan::new(scope, Arc::from(sql), None, options, ResultMode::Metadata)?;
    let client = state.rest_job_client(runtime)?;
    let execution = Execution {
        runtime,
        client: &client,
        operation,
        progress: &ExecutionProgress::default(),
        what,
    };
    runtime
        .block_on(execution.run(&mut plan))
        .map(|complete| complete.metadata)
        .map_err(|failure| failure.into_error(what))
}

/// Reads the first result page of a job that a partition descriptor names, without ever running its
/// SQL.
///
/// `ExecutePartitions` ran the job to completion before returning the descriptor, so the reader,
/// possibly another principal's, has nothing to register for cancellation.
pub(super) fn attach(
    context: &ExecutionContext,
    reference: &JobReference,
    operation: &Operation,
) -> Result<CompletedQuery> {
    operation.check()?;
    let client = context.state.rest_job_client(&context.runtime)?;
    let execution = Execution {
        runtime: &context.runtime,
        client: &client,
        operation: Some(operation),
        progress: &ExecutionProgress::default(),
        what: "reading BigQuery query partition failed",
    };
    let mut metadata = QueryMetadata {
        job_reference: Some(reference.clone()),
        ..QueryMetadata::default()
    };
    let page = context
        .runtime
        .block_on(execution.wait(reference, ResultMode::Rows, &mut metadata))
        .map_err(|failure| failure.into_error(execution.what))?;
    Ok(CompletedQuery {
        metadata,
        page,
        job: None,
    })
}

/// What every request of one query execution shares.
#[derive(Clone, Copy)]
pub(super) struct Execution<'a> {
    pub(super) runtime: &'a SharedRuntime,
    pub(super) client: &'a JobClient,
    pub(super) operation: Option<&'a Operation>,
    pub(super) progress: &'a ExecutionProgress,
    /// How a failed job's error starts.
    pub(super) what: &'a str,
}

impl Execution<'_> {
    /// Runs `plan` to completion, again under a fresh identity after a failure that permits it.
    async fn run(self, plan: &mut QueryPlan) -> std::result::Result<CompletedQuery, QueryFailure> {
        self.operation.map_or(Ok(()), Operation::check)?;
        self.progress.begin_job();
        let mut reissues = 0;
        loop {
            let outcome = match &plan.identity {
                QueryIdentity::Request(request_id) => Box::pin(self.run_query(plan, request_id)).await,
                QueryIdentity::Job(job_id) => Box::pin(self.run_job(plan, job_id)).await,
            };
            match outcome {
                Ok(mut complete) => {
                    // `maxResults=0` returns no rows, but can still return a page token.
                    if plan.results != ResultMode::Rows {
                        complete.page = QueryPage::default();
                    }
                    return Ok(complete);
                }
                Err(QueryFailure::Job(failed)) if reissues < MAX_JOB_REISSUES && failed.may_reissue() => {
                    self.progress.restart_job();
                    cancellation::sleep(self.operation, self.client.reissue_delay(reissues))
                        .await
                        .map_err(|failure| with_job_link(failure, failed.job.as_ref()))?;
                    plan.reissue();
                    reissues += 1;
                }
                Err(failure) => return Err(failure),
            }
        }
    }

    /// One `jobs.query` submission, whose response may be the whole result. Only a job-backed
    /// response has an identity to register for cancellation or to verify a failure against.
    async fn run_query(self, plan: &QueryPlan, request_id: &str) -> std::result::Result<CompletedQuery, QueryFailure> {
        let mut response = self.submit_query(plan, request_id).await?;
        let mut metadata = QueryMetadata::default();
        metadata.absorb_query(&mut response);
        if metadata.job_reference.is_none() && plan.results == ResultMode::Job {
            return Err(QueryFailure::Request(invalid_data(
                "BigQuery query requiring a durable job returned without a job reference",
            )));
        }
        self.progress.publish_current(metadata.total_bytes_processed);
        self.check_errors(&response, metadata.job_reference.as_ref(), &metadata.statement_type)
            .await
            .map_err(|failure| failure.with_job_link(metadata.job_reference.as_ref()))?;
        if response.job_complete {
            self.progress.complete(response.total_bytes_processed);
            return Ok(CompletedQuery {
                metadata,
                page: response.page(),
                job: None,
            });
        }
        let reference = metadata
            .job_reference
            .clone()
            .ok_or_else(|| invalid_data("an incomplete BigQuery jobs.query response has no job reference to poll"))?;
        let page = self.wait(&reference, plan.results, &mut metadata).await?;
        let job = self.describe_in_session(plan, &mut metadata).await?;
        Ok(CompletedQuery { metadata, page, job })
    }

    /// Sends `jobs.query` and registers the job its response names. BigQuery chooses that job's ID,
    /// so a cancel leaves the submission to finish: only its answer says which job to cancel.
    async fn submit_query(
        self,
        plan: &QueryPlan,
        request_id: &str,
    ) -> std::result::Result<QueryResponse, QueryFailure> {
        let body = plan.query_request(request_id)?.into();
        let (runtime, client, registrant) = (self.runtime.clone(), self.client.clone(), self.operation.cloned());
        let (project_id, location, results) = (plan.project_id.clone(), plan.location.clone(), plan.results);
        let submission = async move {
            let operation = registrant.as_ref();
            let mut response = match client.query(operation, project_id.as_str(), body).await? {
                QueryAnswer::Response(body) => {
                    decode_response(&runtime, results, body, "the BigQuery jobs.query response", None).await?
                }
                // The job an earlier attempt created, whose results the wait reads instead.
                QueryAnswer::Replayed(job) => QueryResponse::naming(job),
                QueryAnswer::Rejected(failure) => return Ok(Err(QueryFailure::Rejected(failure))),
            };
            response.confirm_submitted_job(project_id.as_str(), location.as_deref())?;
            if let Some(reference) = &response.job_reference {
                cancellation::register_job(operation, reference, response.job_complete)
                    .map_err(|failure| with_job_link(failure, Some(reference)))?;
            }
            Ok(Ok(response))
        };
        match self.operation {
            Some(operation) => operation.submit(Box::pin(submission)).await?,
            None => submission.await?,
        }
    }

    /// One `jobs.insert` submission: the only route that can dry-run, and the only one whose
    /// response is a job resource rather than a result.
    async fn run_job(self, plan: &QueryPlan, job_id: &str) -> std::result::Result<CompletedQuery, QueryFailure> {
        let request = plan.job_request(job_id)?;
        let (reference, body) = if plan.options.dry_run {
            (None, self.client.dry_run(self.operation, &request, "query").await?)
        } else {
            let (reference, body) = self.client.insert(self.operation, request, "query").await?;
            (Some(reference), body)
        };
        let mut job: JobResponse = decode_json(&body, "the BigQuery jobs.insert response")
            .map_err(|failure| with_job_link(failure, reference.as_ref()))?;
        if let Some(reference) = &reference {
            cancellation::register_job(self.operation, reference, job.is_done())
                .map_err(|failure| with_job_link(failure, Some(reference)))?;
        }
        self.progress.publish_current(job.total_bytes_processed());
        if let Some(errors) = job.take_terminal_errors() {
            return Err(QueryFailure::Job(JobFailure::new(
                errors,
                reference,
                job.statement_type(),
            )));
        }
        let done = job.is_done();
        let mut metadata = QueryMetadata::default();
        // A RUNNING job's statistics are partial, so keep only its statement type and session,
        // which the wait's responses do not carry.
        if done {
            self.progress.complete(job.total_bytes_processed());
            metadata.absorb_job(&mut job);
        } else {
            metadata.absorb_running_job(&job);
        }
        metadata.job_reference.clone_from(&reference);
        let Some(reference) = reference else {
            if !done {
                return Err(QueryFailure::Request(invalid_data(
                    "a BigQuery dry-run jobs.insert response is missing a completed status",
                )));
            }
            return Ok(CompletedQuery {
                metadata,
                page: QueryPage::default(),
                job: Some(job),
            });
        };
        let page = self.wait(&reference, plan.results, &mut metadata).await?;
        let job = if done {
            Some(job)
        } else {
            self.describe_in_session(plan, &mut metadata).await?
        };
        Ok(CompletedQuery { metadata, page, job })
    }

    /// Fetches the job of a query that ran in a session, or created one, if no response named its
    /// statement type. Both the session and the state of its transaction depend on it, and
    /// `jobs.getQueryResults`, which completed the job, does not carry it. Outside a session only
    /// the result's reader may need the job, and fetches it itself.
    ///
    /// Best effort, since the query already ran: only cancellation propagates.
    async fn describe_in_session(
        self,
        plan: &QueryPlan,
        metadata: &mut QueryMetadata,
    ) -> std::result::Result<Option<JobResponse>, QueryFailure> {
        let in_session = plan.session_id.is_some() || plan.options.create_session;
        let Some(reference) = metadata
            .job_reference
            .clone()
            .filter(|_| in_session && metadata.statement_type.is_empty())
        else {
            return Ok(None);
        };
        match fetch_job(self.client, self.operation, &reference, "query").await {
            Ok(mut job) => {
                metadata.absorb_job(&mut job);
                Ok(Some(job))
            }
            Err(source) if source.status == Status::Cancelled => {
                Err(QueryFailure::Request(with_job_link(source, Some(&reference))))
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
}

#[derive(Debug)]
pub(super) enum QueryFailure {
    /// A request failed or was refused, which proves nothing about the job.
    Request(Error),
    /// BigQuery answered that the query failed, without naming its job. See
    /// [`QueryAnswer::Rejected`].
    Rejected(Error),
    /// BigQuery itself reported the job as failed.
    Job(JobFailure),
}

impl QueryFailure {
    fn into_error(self, what: &str) -> Error {
        match self {
            Self::Request(failure) | Self::Rejected(failure) => failure,
            Self::Job(failed) => job_error(what, failed.job.as_ref(), &failed.errors),
        }
    }

    /// Links a request's failure to its job. A failed job's error gets its link from
    /// [`Self::into_error`], and a rejection has no job.
    pub(super) fn with_job_link(self, reference: Option<&JobReference>) -> Self {
        match self {
            Self::Request(failure) => Self::Request(with_job_link(failure, reference)),
            failed => failed,
        }
    }
}

impl From<Error> for QueryFailure {
    fn from(failure: Error) -> Self {
        Self::Request(failure)
    }
}

/// A failed job, and what decides whether its SQL may run again.
#[derive(Debug)]
pub(super) struct JobFailure {
    /// The job's `status.errorResult`, then its secondary errors and warnings.
    pub(super) errors: Vec<ErrorProto>,
    pub(super) job: Option<JobReference>,
    /// Whether the statement type rules out partial commits before the failure.
    pub(super) atomic: bool,
}

impl JobFailure {
    /// A single statement fails atomically. A script or procedure may have committed earlier
    /// statements before failing, and an absent `statement_type` cannot tell which case applies.
    pub(super) fn new(errors: Vec<ErrorProto>, job: Option<JobReference>, statement_type: &str) -> Self {
        Self {
            errors,
            job,
            atomic: !matches!(statement_type, "" | "SCRIPT" | "CALL"),
        }
    }

    /// Whether the SQL may run again: the job must have committed nothing, and failed for a reason
    /// a fresh job can get past. Only the first error is authoritative.
    ///
    /// `quotaExceeded` is excluded: a new job cannot fix the exhausted project quota that failed
    /// this one. Request-level 403s with that reason are still retried.
    pub(super) fn may_reissue(&self) -> bool {
        self.atomic
            && self.errors.first().is_some_and(|error| {
                matches!(
                    error.reason.as_str(),
                    "backendError"
                        | "jobBackendError"
                        | "jobInternalError"
                        | "rateLimitExceeded"
                        | "jobRateLimitExceeded"
                        | "tableUnavailable"
                        | "internalError"
                )
            })
    }
}

#[cfg(test)]
pub(super) mod tests;
