//! Submitting a job without ever running it twice.
//!
//! BigQuery deduplicates submissions on an ID the driver chooses: a job ID for `jobs.insert`, a
//! request ID for `jobs.query`. Every attempt at one submission sends the same bytes, so when an
//! answer is lost, the next attempt is refused with a 409 that names the job the first created.
//!
//! An attempt that was sent and not refused *may have created* the job
//! ([`may_have_created`](crate::rest::request::Submission::may_have_created)). From then on no later refusal says what became of the
//! submission: [`RestClient::insert_job`] looks for the job, and a failure says that it may still run.
//! A failed `jobs.insert` with no such attempt carries the `not_created` verdict instead.
//!
//! A cancel stops a submission until it is sent. After that only its answer tells whether a job
//! runs, and where, so the submission finishes in the background and the job is cancelled then.
//! See [`Operation::submit`].

use std::fmt::Write as _;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use adbc_core::error::{Error, Result, Status};
use bytes::Bytes;
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};

use super::JobReference;
use super::reference::{duplicate, duplicate_in};
use crate::cancellation::{Operation, UNCANCELLABLE};
use crate::diag::diag;
use crate::error::{
    JobVerdict, failure_reason, invalid_argument, invalid_data, job_name, with_job_link, with_job_verdict, with_remedy,
};
use crate::options::BigQueryDatabaseOption;
use crate::rest::client::RestClient;
use crate::rest::escape_url_component;
use crate::rest::json::{decode_json, encode_json};
use crate::rest::rejection::service_error;
use crate::rest::request::Request;
use crate::rest::retry::{MAX_ATTEMPTS, RequestFailure, RetryClass};

/// Bounds the search for a job across regions, credentials and every page included.
const JOB_SEARCH_TIMEOUT: Duration = Duration::from_secs(30);

/// How far the local clock may run ahead of BigQuery's for the search to still find the job.
const JOB_SEARCH_CLOCK_SKEW: Duration = Duration::from_secs(300);

/// An encoded `jobs.insert` request bound to its job ID.
///
/// The body is encoded once and replayed byte for byte; private fields keep a retry from pairing
/// the ID with another configuration.
pub(crate) struct JobRequest {
    reference: JobReference,
    body: Bytes,
    /// The table the job writes, which its submission messages name. See [`Self::writing`].
    destination: Option<String>,
}

impl JobRequest {
    /// Wraps the caller's compact configuration in the REST job envelope.
    pub(crate) fn new<C: Serialize>(reference: JobReference, configuration: &C, what: &str) -> Result<Self> {
        #[derive(Serialize)]
        #[serde(rename_all = "camelCase")]
        struct Envelope<'a, C> {
            job_reference: &'a JobReference,
            configuration: &'a C,
        }

        if reference.project_id.is_empty() {
            return Err(invalid_argument(
                "a BigQuery job submission requires a billing project ID",
            ));
        }
        let body = encode_json(
            &Envelope {
                job_reference: &reference,
                configuration,
            },
            what,
        )?
        .into();
        Ok(Self {
            reference,
            body,
            destination: None,
        })
    }

    /// Names `destination`, the table the job writes, in its submission messages.
    pub(crate) fn writing(mut self, destination: impl std::fmt::Display) -> Self {
        self.destination = Some(destination.to_string());
        self
    }

    pub(crate) fn reference(&self) -> &JobReference {
        &self.reference
    }

    /// The encoded job envelope, also used as the metadata part of media `jobs.insert`.
    pub(crate) fn body(&self) -> &[u8] {
        &self.body
    }

    /// `job`, with the table it writes.
    fn named(&self, mut job: String) -> String {
        if let Some(destination) = &self.destination {
            write!(job, " into {destination}").expect("writing to a String cannot fail");
        }
        job
    }
}

/// A job BigQuery has, with its location, and the job resource that says so.
pub(crate) type SubmittedJob = (JobReference, Bytes);

/// What [`RestClient::query`] got back.
#[derive(Debug)]
pub(crate) enum QueryAnswer {
    /// The `jobs.query` response document.
    Response(Bytes),
    /// The job an earlier attempt created, which a replay's 409 named instead of answering.
    Replayed(JobReference),
    /// BigQuery's own answer that the query failed: a 4xx that counts as a refusal (see
    /// [`may_have_created`](crate::rest::request::Submission::may_have_created)), with no earlier
    /// attempt that may have run the query. The query is over, but not undone: a script can commit
    /// before the error that this reports.
    Rejected(Error),
}

impl RestClient {
    /// Submits a job BigQuery only validates, and returns the job resource describing it.
    ///
    /// No job is created, so nothing is registered for cancellation or looked for, and a 409 is
    /// about what the job would write, such as a `CREATE TABLE` of an existing table.
    pub(crate) async fn dry_run(&self, operation: &Operation, request: &JobRequest, what: &str) -> Result<Bytes> {
        let url = self.jobs_url(&request.reference);
        let sending = || Request::post_json(&url, request.body.clone(), "").replayable();
        self.call(operation, &sending, self.timing.service)
            .await
            .map_err(|failure| submission_error(failure, &request.named(format!("dry-run {what} job")), false))
    }

    /// Submits a job, which is registered with `operation` once BigQuery has it.
    ///
    /// A job without a location runs where the data it reads or writes is. The reference returned
    /// names that location, which every later request about the job must carry.
    pub(crate) async fn insert_job(
        &self,
        operation: &Operation,
        request: JobRequest,
        what: &'static str,
    ) -> Result<SubmittedJob> {
        let insertion = Insertion {
            client: self.clone(),
            operation: operation.clone(),
            request,
            what,
        };
        operation.submit(Box::pin(insertion.run())).await
    }

    /// Submits one encoded `jobs.query` request.
    ///
    /// BigQuery answers a replay of a submission that created a job with 409 `duplicate` naming
    /// that job, not with its results, so a replay's 409 is the job to read instead. A first
    /// attempt's 409 is the statement's own failure, such as a `CREATE TABLE` of an existing table.
    ///
    /// A 403 `responseTooLarge` (a result row over 20 MiB) also comes from a query that ran and
    /// kept its job, so it is replayed once to name that job, whose rows only Storage Read can
    /// return.
    ///
    /// A cancel ends the attempts until one may have run the statement. Only a replay names the
    /// job then, so the attempts continue, for a caller that uses [`Operation::submit`].
    pub(crate) async fn query(&self, operation: &Operation, project_id: &str, body: Bytes) -> Result<QueryAnswer> {
        let url = format!("{}/{}/queries", self.projects, escape_url_component(project_id));
        let request = || {
            Request::post_json(&url, body.clone(), "")
                .with_query_result()
                .replayable()
                .run_to_answer()
        };
        let delays = self.timing.service;
        let mut answer = self.call(operation, &request, delays).await;
        if let Err(failure) = &answer {
            let too_large = failure_reason(&failure.error) == Some("responseTooLarge");
            let cancelled = failure.rejection.is_none() && failure.error.status == Status::Cancelled;
            if too_large || (cancelled && failure.unsettled) {
                answer = self.call(&UNCANCELLABLE, &request, delays).await;
                if let Err(failure) = &mut answer {
                    failure.unsettled = true;
                    failure.replayed = true;
                }
            }
        }
        let failure = match answer {
            Ok(body) => return Ok(QueryAnswer::Response(body)),
            Err(failure) => failure,
        };
        let conflict = failure.answered(StatusCode::CONFLICT);
        let (rejected, unsettled) = (failure.rejection.is_some(), failure.unsettled);
        if failure.replayed
            && let Some(job) = conflict.and_then(|body| duplicate_in(body, project_id))
        {
            return Ok(QueryAnswer::Replayed(job));
        }
        let over = rejected && !unsettled && conflict.is_none();
        // A query stopped at its job timeout, for example, was accepted.
        let stopped = failure_reason(&failure.error) == Some("stopped");
        let mut failure = explain_oversized(failure.into_error(match (stopped, rejected && !unsettled) {
            (true, _) => "BigQuery stopped the query",
            (false, true) => "BigQuery rejected the query",
            (false, false) => "failed to submit the BigQuery jobs.query request",
        }));
        if unsettled && !stopped {
            // The last answer is about the last attempt alone, and a caller that resubmits uses a new
            // request ID, which would run the statement again.
            failure = with_remedy(
                failure,
                "BigQuery may still have run this statement; check before running it again",
            );
        }
        if over {
            Ok(QueryAnswer::Rejected(failure))
        } else {
            Err(failure)
        }
    }

    /// Fetches `reference`, which names its location, after a submission that may have created the
    /// job ended in `failure`. Returns that failure, saying the job may still run, if the job
    /// cannot be fetched.
    pub(crate) async fn recover_job(
        &self,
        operation: &Operation,
        reference: &JobReference,
        what: &str,
        failure: Error,
    ) -> Result<Bytes> {
        self.find_job(operation, reference, what).await.map_err(|lookup| {
            if lookup.status == Status::Cancelled {
                return lookup;
            }
            may_still_run(failure, reference)
        })
    }

    /// `jobs.get` of a job that may exist, retrying a 404 for as long as a job takes to appear.
    async fn find_job(&self, operation: &Operation, reference: &JobReference, what: &str) -> Result<Bytes> {
        let url = self.job_url(reference, "");
        self.call(
            operation,
            &|| Request::get(&url, "").of_existing_job(),
            self.timing.prompt,
        )
        .await
        .map_err(|failure| {
            let job = job_name(reference);
            diag!(
                Debug,
                "did not find BigQuery {what} job {job} (status {:?})",
                failure.error.status
            );
            failure.into_error(&format!("failed to look for BigQuery {what} job {job}"))
        })
    }
}

/// One `jobs.insert`, owning its state so that it can outlive a cancelled caller.
struct Insertion {
    client: RestClient,
    operation: Operation,
    request: JobRequest,
    what: &'static str,
}

impl Insertion {
    async fn run(self) -> Result<SubmittedJob> {
        let Self {
            client,
            operation,
            request,
            what,
        } = &self;
        let url = client.jobs_url(&request.reference);
        let submitted_at = SystemTime::now();
        let sending = || {
            Request::post_json(&url, request.body.clone(), "")
                .replayable()
                .run_to_answer()
        };
        let answer = client.call(operation, &sending, client.timing.service).await;
        let created = answer.and_then(|body| {
            let reference = located_by(&request.reference, &body, "the BigQuery jobs.insert response")?;
            Ok((reference, body))
        });
        let failure = match created {
            Ok((reference, body)) => {
                operation.register_job(&reference, false)?;
                return Ok((reference, body));
            }
            Err(failure) => failure,
        };
        let conflict = failure.answered(StatusCode::CONFLICT);
        let named = conflict.and_then(|body| duplicate(body, &request.reference));
        let may_exist = failure.unsettled || conflict.is_some();
        let job = request.named(format!("{what} job {}", job_name(&request.reference)));
        let failure = submission_error(failure, &job, may_exist);
        if !may_exist {
            return Err(with_job_verdict(failure, JobVerdict::NotCreated));
        }
        let mut reference = named
            .filter(|_| request.reference.location.is_none())
            .unwrap_or_else(|| request.reference.clone());
        let found = self.recover(&mut reference, submitted_at).await;
        // A job that was not found may run all the same, so it is cancelled like any other.
        let _ = operation.register_job(&reference, false);
        match found {
            Some(body) => Ok((reference, body)),
            None => Err(may_still_run(failure, &reference)),
        }
    }

    /// Finds a job that an attempt may have created, completing `reference` with what BigQuery says
    /// about it. No step waits on the operation: a cancelled one needs the job to cancel it.
    async fn recover(&self, reference: &mut JobReference, submitted_at: SystemTime) -> Option<Bytes> {
        // Without a location, `jobs.get` looks in the US and EU multi-regions.
        let mut body = self.client.find_job(&UNCANCELLABLE, reference, self.what).await.ok();
        if body.is_none() && reference.location.is_none() {
            *reference = tokio::time::timeout(JOB_SEARCH_TIMEOUT, self.find_location(submitted_at))
                .await
                .ok()??;
            body = self.client.find_job(&UNCANCELLABLE, reference, self.what).await.ok();
        }
        let body = body?;
        *reference = located_by(reference, &body, "the BigQuery jobs.get response").ok()?;
        Some(body)
    }

    /// Looks for the job among the caller's recent jobs in every region, which needs no permission
    /// beyond the one to submit them.
    async fn find_location(&self, submitted_at: SystemTime) -> Option<JobReference> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct RecentJobs {
            #[serde(default)]
            jobs: Vec<NamedJob>,
            #[serde(default)]
            next_page_token: String,
        }

        let client = &self.client;
        let requested = &self.request.reference;
        let earliest = submitted_at
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .saturating_sub(JOB_SEARCH_CLOCK_SKEW)
            .as_millis();
        let base = format!(
            "{}?allUsers=false&projection=minimal&maxResults=100&minCreationTime={earliest}",
            client.jobs_url(requested)
        );
        // A complete listing may lack a job just created, or one in a region out of reach.
        for scan in 1..=MAX_ATTEMPTS {
            let mut url = base.clone();
            loop {
                let page = client
                    .call(&UNCANCELLABLE, &|| Request::get(&url, ""), client.timing.prompt)
                    .await
                    .and_then(|body| Ok(decode_json::<RecentJobs>(&body, "the BigQuery jobs.list response")?))
                    .inspect_err(|failure| {
                        diag!(
                            Debug,
                            "failed to find the location of BigQuery job {} (status {:?})",
                            job_name(requested),
                            failure.error.status
                        );
                    })
                    .ok()?;
                let found = page.jobs.into_iter().filter_map(|job| job.job_reference).find(|job| {
                    requested.matches_identity(job) && job.location.as_ref().is_some_and(|name| !name.is_empty())
                });
                if found.is_some() {
                    return found;
                }
                if page.next_page_token.is_empty() {
                    break;
                }
                url = format!("{base}&pageToken={}", escape_url_component(&page.next_page_token));
            }
            if scan < MAX_ATTEMPTS {
                tokio::time::sleep(client.timing.prompt.delay(RetryClass::Transient, scan)).await;
            }
        }
        None
    }
}

/// A job resource, reduced to the identity it names.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct NamedJob {
    #[serde(default)]
    job_reference: Option<JobReference>,
}

/// The identity `body`, a job resource for `requested`, gives the job, which must name its
/// location.
fn located_by(requested: &JobReference, body: &[u8], response: &str) -> Result<JobReference> {
    let job: NamedJob = decode_json(body, response)?;
    let located = requested.confirm(job.job_reference.as_ref(), response)?;
    if located.location.is_none() {
        return Err(invalid_data(format!(
            "{response} names no location for job {}",
            job_name(&located)
        )));
    }
    Ok(located)
}

/// The failure to submit `job`: BigQuery's rejection of it, unless it `may_exist`. A 409 then says that
/// an earlier attempt created it, and what became of it is unknown until it is fetched.
fn submission_error(failure: RequestFailure, job: &str, may_exist: bool) -> Error {
    let exists = may_exist && failure.answered(StatusCode::CONFLICT).is_some();
    let lead = if failure.rejection.is_some() && !may_exist {
        format!("BigQuery rejected the {job}")
    } else {
        format!("failed to submit the BigQuery {job}")
    };
    let mut failure = explain_oversized(failure.into_error(&lead));
    if exists {
        failure.status = Status::Unknown;
    }
    failure
}

/// A submission's 409: BigQuery says the job exists, created by an earlier attempt whose answer
/// was lost. That is no rejection, and what became of the job is unknown until it is fetched, so
/// it reads as a failure to submit, with [`Status::Unknown`]. `send_context` names the attempt.
pub(crate) fn existing_job(send_context: &str, body: &[u8]) -> Error {
    let mut failure = service_error(&format!("failed to {send_context}"), StatusCode::CONFLICT, body);
    failure.status = Status::Unknown;
    failure
}

/// Says what to change about a submission over BigQuery's 10 MB cap on a query request, SQL and
/// parameter values included. Google's front end refuses a larger body with an HTML 413 before
/// BigQuery reads it, so the rejection has no message of its own. Other requests are capped
/// differently, or cannot come near it, and keep the plain rejection.
fn explain_oversized(mut failure: Error) -> Error {
    if failure.vendor_code == 413 {
        failure = with_remedy(
            failure,
            "BigQuery accepts at most 10 MB per query request, SQL and parameter values \
             included; shorten the SQL, bind smaller values, or load large values with bulk \
             ingest",
        );
    }
    failure
}

/// `failure` ended the submission of job `reference`, which may still run and could not be found.
/// With its location unknown, configuring one would have told where to look.
pub(crate) fn may_still_run(failure: Error, reference: &JobReference) -> Error {
    let mut remedy = format!(
        "BigQuery may still run job {}; recovery did not complete; check the job before running \
         it again",
        job_name(reference)
    );
    if reference.location.is_none() {
        write!(remedy, ", or set {}", BigQueryDatabaseOption::Location.as_str())
            .expect("writing to a String cannot fail");
    }
    with_job_link(with_remedy(failure, &remedy), Some(reference))
}

#[cfg(test)]
mod tests;
