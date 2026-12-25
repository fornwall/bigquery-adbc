//! Runs one query: submits it, has [`super::wait`] wait for its job, and runs it again where that
//! is safe.
//!
//! [`RestClient`] retries resend an identical request. Only this module runs the SQL itself again,
//! always under a fresh identity: when BigQuery confirms that the job failed for a transient reason
//! and its statement type rules out partly committed work. A dry run is repeated once outside its
//! session if that had ended.

use adbc_core::error::{Error, Result, Status};

use crate::cancellation::{Operation, UNCANCELLABLE};
use crate::error::{JobVerdict, failure_reason, invalid_data, job_error, job_verdict, with_job_link, with_remedy};
use crate::options::BigQueryStatementOption;
use crate::parameters::QueryParameters;
use crate::rest::client::RestClient;
use crate::rest::jobs::{JobReference, QueryAnswer, may_have_run};
use crate::rest::json::decode_message;
use crate::rest::model::ErrorProto;
use crate::transaction::{execution_session, no_active_transaction, session_expired};

use super::request::{QueryIdentity, QueryPlan, ResultMode};
use super::response::{JobResponse, QueryResponse, decode_response};
use super::transaction_end::{ended_transaction, may_end_transaction};
use super::{ExecutionContext, ExecutionProgress, StatementQueryContext, StatementQueryOptions};

/// How many times a query may run again after its initial execution.
const MAX_JOB_REISSUES: u32 = 3;

/// How the error of a query that BigQuery ran and failed starts.
pub(super) const QUERY_FAILED: &str = "BigQuery query execution failed";

/// Runs a caller's statement in its transaction's session, if autocommit is disabled. The first
/// query of a transaction begins it. A dry run, which the statement's options can also ask for,
/// opens no transaction.
pub(super) fn execute_statement(
    context: StatementQueryContext<'_>,
    sql: &str,
    parameters: QueryParameters,
    results: ResultMode,
) -> Result<QueryResponse> {
    let dry_run = context.options.dry_run || results == ResultMode::DryRun;
    let (results, session_id) = if dry_run {
        (ResultMode::DryRun, context.transaction.session_id()?)
    } else {
        (results, execution_session(context)?)
    };
    let mut plan = QueryPlan {
        default_dataset: context.execution.namespace.dataset(),
        session_id: session_id.as_deref(),
        parameters,
        ..QueryPlan::new(context.execution, sql, context.options, results)?
    };
    let outcome = execute_in_session(context, &mut plan);
    let (Err(failure), Some(session_id)) = (&outcome, &session_id) else {
        return outcome;
    };
    if no_active_transaction(failure) {
        // The caller's COMMIT may have ended the transaction even if its answer was lost.
        context.transaction.ended_by_statement(session_id);
    } else if dry_run && session_expired(failure) && context.transaction.forget_ended_session(session_id) {
        // The idle session a committed transaction left has ended, and the dry run describes the
        // statement as well outside it.
        plan.reissue();
        plan.session_id = None;
        return execute_in_session(context, &mut plan);
    }
    outcome
}

fn execute_in_session(context: StatementQueryContext<'_>, plan: &mut QueryPlan<'_>) -> Result<QueryResponse> {
    let dry_run = plan.results == ResultMode::DryRun;
    // A dry run reports an estimate rather than work, and describing parameters can run beside an
    // earlier execution, whose progress stays.
    let unreported = ExecutionProgress::default();
    let (progress, what) = if dry_run {
        (&unreported, "BigQuery dry run failed")
    } else {
        (context.progress, QUERY_FAILED)
    };
    let execution = Execution::new(context.execution, context.operation, progress, what)?;
    context.operation.check()?;
    // A statement carries a session only inside the driver's transaction. When the caller's SQL
    // ends that transaction, the next statement must begin a new one.
    let session_id = plan.session_id.filter(|_| !dry_run);
    let outcome: std::result::Result<_, QueryFailure> = context.execution.runtime.block_on(async {
        let complete = execution.run(plan).await?;
        if let Some(session_id) = session_id {
            match ended_transaction(execution.client, context.operation, &complete).await? {
                Some(true) => context.transaction.ended_by_statement(session_id),
                Some(false) if complete.statement_type == "SELECT" && plan.options.destination_table.is_none() => {
                    context.transaction.only_read(session_id);
                }
                Some(false) => {}
                None => context.transaction.mark_uncertain(session_id, None),
            }
        }
        Ok(complete)
    });
    outcome.map_err(|failure| {
        // A failure that BigQuery confirmed leaves the transaction open, unless the SQL ended it
        // first. Any other failure may hide a statement that still runs or succeeded.
        let still_open = match &failure {
            QueryFailure::Request(_) => false,
            QueryFailure::Rejected(_) => !may_end_transaction(plan.sql),
            QueryFailure::Job(job) => job.atomic || !may_end_transaction(plan.sql),
        };
        let answered = !matches!(&failure, QueryFailure::Request(_));
        let mut failure = explain_job_timeout(failure.into_error(execution.what), plan.options.job_timeout_ms);
        let not_created = job_verdict(&failure) == Some(JobVerdict::NotCreated);
        let Some(session_id) = session_id else {
            return failure;
        };
        if session_expired(&failure) {
            // BigQuery refuses a query in an ended session as `resourcesExceeded`. It reports a
            // script that the session's end stopped partway, and that may have committed, with the
            // same message as `invalidQuery`.
            if (answered || not_created) && failure_reason(&failure) == Some("resourcesExceeded") {
                failure = with_remedy(
                    failure,
                    "the session ended before this query ran, which rolled the transaction back; \
                     call rollback, which reports the same, and then run the whole transaction \
                     again",
                );
            }
        } else if !still_open && !not_created && !no_active_transaction(&failure) {
            let submission = context.operation.take_submission();
            context.transaction.mark_uncertain(session_id, submission);
            failure = with_remedy(
                failure,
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
        failure = with_remedy(
            failure,
            &format!(
                "BigQuery stops a job that runs longer than {} ({job_timeout_ms} ms)",
                BigQueryStatementOption::JobTimeout.as_str()
            ),
        );
    }
    failure
}

/// Runs a statement the driver issues itself (session control, ingest DDL) for `results`. A failed
/// job's error starts with `what`.
///
/// Session control runs as a named job. BigQuery does not deduplicate `BEGIN`, `COMMIT` or
/// `ROLLBACK TRANSACTION` by `jobs.query` request ID, so replaying one whose answer was lost runs
/// it again, and that run's failure hides that the first took effect. A replayed job ID answers
/// 409, which leaves the first job's own verdict to read.
pub(super) fn execute_driver_query(
    context: &ExecutionContext,
    operation: &Operation,
    session_id: Option<&str>,
    sql: &str,
    options: &StatementQueryOptions,
    results: ResultMode,
    what: &str,
) -> Result<QueryResponse> {
    let mut plan = QueryPlan::new(context, sql, options, results)?;
    if session_id.is_some() || options.create_session {
        plan.identity = QueryIdentity::job();
    }
    if session_id.is_some() {
        plan.session_id = session_id;
        plan.default_dataset = context.namespace.dataset();
    }
    let progress = ExecutionProgress::default();
    let execution = Execution::new(context, operation, &progress, what)?;
    context
        .runtime
        .block_on(execution.run(&mut plan))
        .map_err(|failure| failure.into_error(what))
}

/// What every request of one query execution shares.
#[derive(Clone, Copy)]
pub(super) struct Execution<'a> {
    pub(super) context: &'a ExecutionContext,
    pub(super) client: &'a RestClient,
    pub(super) operation: &'a Operation,
    pub(super) progress: &'a ExecutionProgress,
    /// How a failed job's error starts.
    pub(super) what: &'a str,
}

impl<'a> Execution<'a> {
    pub(super) fn new(
        context: &'a ExecutionContext,
        operation: &'a Operation,
        progress: &'a ExecutionProgress,
        what: &'a str,
    ) -> Result<Self> {
        Ok(Self {
            context,
            client: context.state.rest_client(&context.runtime)?,
            operation,
            progress,
            what,
        })
    }

    /// Reads the first result page of a job that a partition descriptor names, without ever running
    /// its SQL.
    ///
    /// `ExecutePartitions` ran the job to completion before returning the descriptor, so the reader,
    /// possibly another principal's, has nothing to register for cancellation, and giving up cancels
    /// nothing.
    pub(super) fn attach(self, reference: JobReference) -> Result<QueryResponse> {
        self.operation.check()?;
        let mut complete = QueryResponse::naming(reference);
        self.context
            .runtime
            .block_on(self.wait(ResultMode::Rows, &mut complete, false))
            .map_err(|failure| failure.into_error(self.what))?;
        Ok(complete)
    }

    /// Runs `plan` to completion, again under a fresh identity after a failure that permits it.
    async fn run(self, plan: &mut QueryPlan<'_>) -> std::result::Result<QueryResponse, QueryFailure> {
        self.operation.check()?;
        self.progress.begin_job();
        let mut reissues = 0;
        loop {
            let outcome = match &plan.identity {
                QueryIdentity::Request(request_id) => Box::pin(self.run_query(plan, request_id)).await,
                QueryIdentity::Job(job_id) => Box::pin(self.run_job(plan, job_id)).await,
            };
            match outcome {
                Ok(mut complete) => {
                    // Both the session and the state of its transaction depend on the statement
                    // type, unless the statement is the driver's own. Outside a session only the
                    // result's reader may need the job, and fetches it itself.
                    let driver_statement = matches!(plan.results, ResultMode::Outcome | ResultMode::Nothing);
                    if (plan.options.create_session || plan.session_id.is_some() && !driver_statement)
                        && complete.job.is_none()
                        && complete.statement_type.is_empty()
                    {
                        self.describe_job(&mut complete).await?;
                    }
                    // `maxResults=0` returns no rows, but can still return a page token.
                    if plan.results != ResultMode::Rows {
                        complete.rows = Default::default();
                        complete.page_token.clear();
                    }
                    return Ok(complete);
                }
                Err(QueryFailure::Job(failed)) if reissues < MAX_JOB_REISSUES && failed.may_reissue() => {
                    self.progress.restart_job();
                    self.operation
                        .sleep(self.client.reissue_delay(reissues))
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
    async fn run_query(
        self,
        plan: &QueryPlan<'_>,
        request_id: &str,
    ) -> std::result::Result<QueryResponse, QueryFailure> {
        let mut complete = self.submit_query(plan, request_id).await?;
        if complete.job_reference.is_none() && plan.results == ResultMode::Job {
            let failure = invalid_data("BigQuery query requiring a durable job returned without a job reference");
            return Err(may_have_run(failure).into());
        }
        self.progress.publish_current(complete.total_bytes_processed);
        self.check_errors(&complete)
            .await
            .map_err(|failure| failure.with_job_link(complete.job_reference.as_ref()))?;
        if complete.job_complete {
            self.progress.complete(complete.total_bytes_processed);
        } else {
            self.wait(plan.results, &mut complete, true).await?;
        }
        Ok(complete)
    }

    /// Sends `jobs.query` and registers the job its response names. BigQuery chooses that job's ID,
    /// so a cancel leaves the submission to finish: only its answer says which job to cancel.
    async fn submit_query(
        self,
        plan: &QueryPlan<'_>,
        request_id: &str,
    ) -> std::result::Result<QueryResponse, QueryFailure> {
        let body = plan.query_request(request_id)?.into();
        let permits = self.context.runtime.result_conversion_permits.clone();
        let (client, operation) = (self.client.clone(), self.operation.clone());
        let (project_id, location) = (plan.project_id.to_owned(), plan.location.map(str::to_owned));
        let results = plan.results;
        let submission = async move {
            let mut response = match client.query(&operation, &project_id, body).await? {
                QueryAnswer::Response(body) => decode_response(
                    &permits,
                    results,
                    body,
                    "the BigQuery jobs.query response",
                    &UNCANCELLABLE,
                )
                .await
                .map_err(may_have_run)?,
                // The job an earlier attempt created, whose results the wait reads instead.
                QueryAnswer::Replayed(job) => QueryResponse::naming(job),
                QueryAnswer::Rejected(failure) => return Ok(Err(QueryFailure::Rejected(failure))),
            };
            response
                .confirm_submitted_job(&project_id, location.as_deref())
                .map_err(may_have_run)?;
            if let Some(reference) = &response.job_reference {
                operation
                    .register_job(reference, response.job_complete)
                    .map_err(|failure| with_job_link(failure, Some(reference)))?;
            }
            Ok(Ok(response))
        };
        self.operation.submit(Box::pin(submission)).await?
    }

    /// One `jobs.insert` submission: the only route that can dry-run, and the only one whose
    /// response is a job resource rather than a result.
    async fn run_job(self, plan: &QueryPlan<'_>, job_id: &str) -> std::result::Result<QueryResponse, QueryFailure> {
        let request = plan.job_request(job_id)?;
        let dry_run = plan.results == ResultMode::DryRun;
        let (reference, body) = if dry_run {
            (None, self.client.dry_run(self.operation, &request, "query").await?)
        } else {
            let (reference, body) = self.client.insert_job(self.operation, request, "query").await?;
            (Some(reference), body)
        };
        let mut job: JobResponse = decode_message(&body, "the BigQuery jobs.insert response")
            .map_err(|failure| with_job_link(failure, reference.as_ref()))?;
        if let Some(reference) = &reference {
            self.operation
                .register_job(reference, job.is_done())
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
        if done {
            self.progress.complete(job.total_bytes_processed());
        }
        let mut complete = QueryResponse {
            job_reference: reference,
            ..QueryResponse::default()
        };
        complete.absorb_job(job);
        match plan.results {
            ResultMode::Nothing => {}
            ResultMode::DryRun | ResultMode::Outcome if done => {}
            ResultMode::DryRun => {
                return Err(QueryFailure::Request(invalid_data(
                    "a BigQuery dry-run jobs.insert response is missing a completed status",
                )));
            }
            results => self.wait(results, &mut complete, true).await?,
        }
        Ok(complete)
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
