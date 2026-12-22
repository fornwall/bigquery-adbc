//! Submitting a job without ever running it twice.
//!
//! BigQuery deduplicates submissions on an ID the driver chooses: a job ID for `jobs.insert`, a
//! request ID for `jobs.query`. Every attempt at one submission sends the same bytes, so when an
//! answer is lost, the next attempt is refused with a 409 that names the job the first created.
//!
//! An attempt that was sent and not refused *may have created* the job
//! ([`may_have_created`](crate::rest::request::Submission::may_have_created)). From then on no later refusal says what became of the
//! submission: [`JobClient::insert`] looks for the job, and a failure says that it may still run.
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

use super::reference::{duplicate, duplicate_in};
use super::{JobClient, JobReference, MAX_LOOKUP_ATTEMPTS, Retry, relead};
use crate::cancellation::{self, Operation, register_job};
use crate::diag::diag;
use crate::error::{
    JobVerdict, failure_reason, invalid_argument, invalid_data, job_name, with_job_link, with_job_verdict, with_remedy,
};
use crate::options::BigQueryDatabaseOption;
use crate::rest::escape_url_component;
use crate::rest::json::{decode_json, encode_json};
use crate::rest::rejection::service_error;
use crate::rest::request::{Request, submit};
use crate::rest::retry::{MAX_ATTEMPTS, RetryClass, classify};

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

/// What [`JobClient::query`] got back.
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

impl JobClient {
    /// Submits a job BigQuery only validates, and returns the job resource describing it.
    ///
    /// No job is created, so nothing is registered for cancellation or looked for, and a 409 is
    /// about what the job would write, such as a `CREATE TABLE` of an existing table.
    pub(crate) async fn dry_run(
        &self,
        operation: Option<&Operation>,
        request: &JobRequest,
        what: &str,
    ) -> Result<Bytes> {
        let job = request.named(format!("dry-run {what} job"));
        let send_context = format!("submit the BigQuery {job}");
        let error_context = format!("BigQuery rejected the {job}");
        let url = self.jobs_url(&request.reference);
        let plan = Retry::new(self.timing.service, &error_context);
        self.retrying(operation, plan, &mut || {
            Request::post_json(&url, request.body.clone(), &send_context)
        })
        .await
        .map_err(explain_oversized)
    }

    /// Submits a job, which is registered with `operation` once BigQuery has it.
    ///
    /// A job without a location runs where the data it reads or writes is. The reference returned
    /// names that location, which every later request about the job must carry.
    pub(crate) async fn insert(
        &self,
        operation: Option<&Operation>,
        request: JobRequest,
        what: &'static str,
    ) -> Result<SubmittedJob> {
        let insertion = Insertion {
            client: self.clone(),
            operation: operation.cloned(),
            request,
            what,
        };
        match operation {
            Some(operation) => operation.submit(Box::pin(insertion.run())).await,
            None => insertion.run().await,
        }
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
    pub(crate) async fn query(
        &self,
        operation: Option<&Operation>,
        project_id: &str,
        body: Bytes,
    ) -> Result<QueryAnswer> {
        let url = format!("{}/{}/queries", self.projects, escape_url_component(project_id));
        let send_context = "submit the BigQuery jobs.query request";
        let rejected = "BigQuery rejected the query";
        let mut replayed_too_large = false;
        let mut may_have_run = false;
        let mut attempt = 0;
        loop {
            attempt += 1;
            let operation = operation.filter(|_| !may_have_run);
            let request = Request::post_json(&url, body.clone(), send_context)
                .with_query_result()
                .run_to_answer();
            let submission = submit(operation, &self.credentials, &self.http, request).await;
            may_have_run |= submission.may_have_created();
            let answered = submission.answer.is_ok();
            if attempt > 1
                && let Ok((StatusCode::CONFLICT, body)) = &submission.answer
                && let Some(job) = duplicate_in(body, project_id)
            {
                return Ok(QueryAnswer::Replayed(job));
            }
            let (class, mut failure) = match classify(submission.answer, rejected) {
                Ok(body) => return Ok(QueryAnswer::Response(body)),
                Err((class, failure)) => (class, explain_oversized(failure)),
            };
            if !replayed_too_large && attempt < MAX_ATTEMPTS && failure_reason(&failure) == Some("responseTooLarge") {
                replayed_too_large = true;
                may_have_run = true;
                continue;
            }
            if class == RetryClass::Final || attempt == MAX_ATTEMPTS {
                if failure_reason(&failure) == Some("stopped") {
                    // A query stopped at its job timeout, for example, was accepted.
                    relead(&mut failure, rejected, "BigQuery stopped the query");
                } else if attempt > 1 && may_have_run {
                    // The answer to a replay is about the replay alone, and a caller that resubmits
                    // uses a new request ID, which would run the statement again.
                    relead(&mut failure, rejected, &format!("failed to {send_context}"));
                    failure = with_remedy(
                        failure,
                        "BigQuery may still have run this statement; check before running it again",
                    );
                }
                return if answered && !may_have_run {
                    Ok(QueryAnswer::Rejected(failure))
                } else {
                    Err(failure)
                };
            }
            diag!(
                Debug,
                "retrying an ambiguous BigQuery jobs.query submission with the same request ID \
                 after attempt {attempt} ({:?})",
                failure.status
            );
            let operation = operation.filter(|_| !may_have_run);
            cancellation::sleep(operation, self.timing.service.delay(class, attempt)).await?;
        }
    }

    /// Fetches `reference`, which names its location, after a submission that may have created the
    /// job ended in `failure`. Returns that failure, saying the job may still run, if the job
    /// cannot be fetched.
    pub(crate) async fn recover(
        &self,
        operation: Option<&Operation>,
        reference: &JobReference,
        what: &str,
        failure: Error,
    ) -> Result<Bytes> {
        self.find(operation, reference, what).await.map_err(|lookup| {
            if lookup.status == Status::Cancelled {
                return lookup;
            }
            may_still_run(failure, reference)
        })
    }

    /// `jobs.get` of a job that may exist, retrying a 404 for as long as a job takes to appear.
    async fn find(&self, operation: Option<&Operation>, reference: &JobReference, what: &str) -> Result<Bytes> {
        let url = self.job_url(reference, "");
        let send_context = format!("look for BigQuery {what} job {}", job_name(reference));
        let error_context = format!("failed to {send_context}");
        let plan = Retry {
            attempts: MAX_LOOKUP_ATTEMPTS,
            ..Retry::for_job(self.timing.prompt, &error_context)
        };
        self.retrying(operation, plan, &mut || Request::get(&url, &send_context))
            .await
            .inspect_err(|failure| {
                diag!(
                    Debug,
                    "did not find BigQuery {what} job {} (status {:?})",
                    job_name(reference),
                    failure.status
                );
            })
    }
}

/// One `jobs.insert`, owning its state so that it can outlive a cancelled caller.
struct Insertion {
    client: JobClient,
    operation: Option<Operation>,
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
        let operation = operation.as_ref();
        let job = request.named(format!("{what} job {}", job_name(&request.reference)));
        let send_context = format!("submit the BigQuery {job}");
        let failed = format!("failed to {send_context}");
        let rejected = format!("BigQuery rejected the {job}");
        let url = client.jobs_url(&request.reference);
        let submitted_at = SystemTime::now();
        let mut may_exist = false;
        let mut attempt = 0;
        // The failure that ended the attempts, and the job as a 409 named it.
        let (failure, named) = loop {
            attempt += 1;
            let sending = Request::post_json(&url, request.body.clone(), &send_context).run_to_answer();
            let submission = submit(operation, &client.credentials, &client.http, sending).await;
            may_exist |= submission.may_have_created();
            let answer = match submission.answer {
                Ok((StatusCode::CONFLICT, body)) => {
                    break (existing_job(&send_context, &body), duplicate(&body, &request.reference));
                }
                // A refusal is no verdict on an earlier attempt that may have created the job.
                answer => classify(answer, if may_exist { &failed } else { &rejected }),
            };
            let (class, failure) = match answer {
                Ok(body) => match located_by(&request.reference, &body, "the BigQuery jobs.insert response") {
                    Ok(reference) => {
                        register_job(operation, &reference, false)?;
                        return Ok((reference, body));
                    }
                    Err(failure) => break (failure, None),
                },
                Err((class, failure)) => (class, explain_oversized(failure)),
            };
            if class == RetryClass::Final || attempt == MAX_ATTEMPTS {
                break (failure, None);
            }
            diag!(
                Debug,
                "retrying a BigQuery job submission with the same job ID {} after attempt {attempt} ({:?})",
                request.reference.job_id,
                failure.status
            );
            // A cancelled submission is not sent again: that could only start a job to cancel.
            if let Err(cancelled) = cancellation::sleep(operation, client.timing.service.delay(class, attempt)).await {
                break (cancelled, None);
            }
        };
        if !may_exist {
            return Err(with_job_verdict(failure, JobVerdict::NotCreated));
        }
        let mut reference = named
            .filter(|_| request.reference.location.is_none())
            .unwrap_or_else(|| request.reference.clone());
        let found = self.recover(&mut reference, submitted_at).await;
        // A job that was not found may run all the same, so it is cancelled like any other.
        let _ = register_job(operation, &reference, false);
        match found {
            Some(body) => Ok((reference, body)),
            None => Err(may_still_run(failure, &reference)),
        }
    }

    /// Finds a job that an attempt may have created, completing `reference` with what BigQuery says
    /// about it. No step waits on the operation: a cancelled one needs the job to cancel it.
    async fn recover(&self, reference: &mut JobReference, submitted_at: SystemTime) -> Option<Bytes> {
        // Without a location, `jobs.get` looks in the US and EU multi-regions.
        let mut body = self.client.find(None, reference, self.what).await.ok();
        if body.is_none() && reference.location.is_none() {
            *reference = tokio::time::timeout(JOB_SEARCH_TIMEOUT, self.find_location(submitted_at))
                .await
                .ok()??;
            body = self.client.find(None, reference, self.what).await.ok();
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
        let send_context = format!("find the location of BigQuery job {}", job_name(requested));
        let error_context = format!("failed to {send_context}");
        // A complete listing may lack a job just created, or one in a region out of reach.
        for scan in 1..=MAX_LOOKUP_ATTEMPTS {
            let mut url = base.clone();
            loop {
                let plan = Retry::new(client.timing.prompt, &error_context);
                let page = client
                    .retrying(None, plan, &mut || Request::get(&url, &send_context))
                    .await
                    .and_then(|body| decode_json::<RecentJobs>(&body, "the BigQuery jobs.list response"))
                    .inspect_err(|failure| diag!(Debug, "{error_context} (status {:?})", failure.status))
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
            if scan < MAX_LOOKUP_ATTEMPTS {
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
