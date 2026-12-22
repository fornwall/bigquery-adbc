use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::time::{SystemTime, UNIX_EPOCH};

use adbc_core::CancelHandle as _;
use adbc_core::error::{Error, Result, Status};
use bytes::Bytes;
use google_cloud_auth::credentials::{CacheableResource, Credentials, CredentialsProvider, EntityTag};
use google_cloud_gax::error::CredentialsError;
use http::HeaderMap;
use serde_json::{Value as JsonValue, json};

use super::{JOB_SEARCH_CLOCK_SKEW, JOB_SEARCH_TIMEOUT, JobRequest, QueryAnswer, SubmittedJob};
use crate::cancellation::{Cancellation, OperationCancelHandle, UNCANCELLABLE};
use crate::error::{DETAIL_JOB_ID, JobVerdict, job_verdict};
use crate::rest::client::RestClient;
use crate::rest::jobs::JobReference;
use crate::test_support::UNREACHABLE_ENDPOINT;
use crate::test_support::cancellation::{job_client, operation_at};
use crate::test_support::errors::assert_detail;
use crate::test_support::http::{CapturedRequest, CapturedServer, capture_requests_responding, error_body};

const MAX_ATTEMPTS: usize = crate::rest::retry::MAX_ATTEMPTS as usize;

/// The region of a job that `jobs.get` finds only when told where to look.
const REGION: &str = "asia-northeast1";

const GET: &str = "GET /job-a";
const GET_IN_EU: &str = "GET /job-a?location=EU";
const GET_IN_REGION: &str = "GET /job-a?location=asia-northeast1";
const CANCEL_IN_EU: &str = "POST /job-a/cancel?location=EU";
const CANCEL_IN_REGION: &str = "POST /job-a/cancel?location=asia-northeast1";

#[derive(Clone)]
enum Answer {
    Json(u16, JsonValue),
    /// The connection is dropped once the request is read.
    Lost,
}

use Answer::{Json, Lost};

/// A number of identical requests, named as [`route`] names them, and the answer to each.
type Step = (usize, &'static str, Answer);

/// The answers to one submission, and the requests it is expected to send for them.
struct Script {
    endpoint: String,
    server: CapturedServer,
    routes: Vec<&'static str>,
}

impl Script {
    fn new(steps: Vec<Step>) -> Self {
        Self::observed(steps, |_| {})
    }

    /// Calls `observe` with the index of each request before answering it.
    fn observed(steps: Vec<Step>, mut observe: impl FnMut(usize) + Send + 'static) -> Self {
        let (routes, answers): (Vec<_>, Vec<_>) = steps
            .into_iter()
            .flat_map(|(count, route, answer)| vec![(route, answer); count])
            .unzip();
        let mut answers = answers.into_iter().enumerate();
        let (endpoint, server) = capture_requests_responding(routes.len(), move |_| {
            let (index, answer) = answers.next().unwrap();
            observe(index);
            match answer {
                Json(status, body) => Some((status, body)),
                Lost => None,
            }
        });
        Self {
            endpoint,
            server,
            routes,
        }
    }

    /// Waits for the last request and checks them all. Every attempt at a submission is identical.
    #[track_caller]
    fn played(self) -> Vec<CapturedRequest> {
        let requests = self.server.join().unwrap();
        assert_eq!(requests.iter().map(route).collect::<Vec<_>>(), self.routes);
        for request in requests.iter().filter(|request| route(request) == "POST") {
            assert_eq!(request.raw_body, requests[0].raw_body);
        }
        requests
    }
}

/// `request` relative to the billing project's jobs, as in `GET /job-a?location=EU`. `POST` submits
/// a job, and `LIST` is a search for one, followed by the page it continues at.
fn route(request: &CapturedRequest) -> String {
    let path = request.path();
    let path = path
        .strip_prefix("/bigquery/v2/projects/billing%2Fproject/jobs")
        .unwrap_or(path);
    if path.starts_with("?allUsers=false&projection=minimal&maxResults=100&minCreationTime=") {
        let page = path.split_once("&pageToken=").map(|(_, token)| format!(" {token}"));
        return format!("LIST{}", page.unwrap_or_default());
    }
    let (method, _) = request.line.split_once(' ').unwrap();
    format!("{method} {path}").trim_end().to_owned()
}

fn refused(status: u16, reason: &str, message: &str) -> Answer {
    Json(status, error_body(reason, message))
}

fn unavailable() -> Answer {
    refused(503, "backendError", "try later")
}

fn limited() -> Answer {
    refused(429, "rateLimitExceeded", "slow down")
}

fn invisible() -> Answer {
    refused(404, "notFound", "Not found: Job")
}

fn exists(what: &str) -> Answer {
    refused(409, "duplicate", &format!("Already Exists: {what}"))
}

fn exists_in_region() -> Answer {
    exists("Job billing/project:asia-northeast1.job-a")
}

/// Google's front end refuses a body over the request cap before BigQuery reads it.
fn too_large() -> Answer {
    let page = "<!DOCTYPE html><title>Error 413 (Request Entity Too Large)!!1</title>";
    Json(413, json!(page))
}

const REQUEST_CAP: &str = "; BigQuery accepts at most 10 MB per query request, SQL and parameter \
    values included; shorten the SQL, bind smaller values, or load large values with bulk ingest";

fn resource(project_id: &str, job_id: &str, location: &str) -> JsonValue {
    json!({
        "jobReference": {"projectId": project_id, "jobId": job_id, "location": location},
        "status": {"state": "RUNNING"}
    })
}

fn job_in(location: &str) -> Answer {
    Json(200, resource("billing/project", "job-a", location))
}

fn listed(jobs: &[JsonValue], next_page_token: &str) -> Answer {
    Json(200, json!({"jobs": jobs, "nextPageToken": next_page_token}))
}

fn request_in(project_id: &str, location: Option<&str>) -> JobRequest {
    let reference = JobReference::new(project_id, location, "job-a".to_owned());
    let configuration = json!({"query": {"query": "select 1", "useLegacySql": false}});
    JobRequest::new(reference, &configuration, "the test job").unwrap()
}

fn request(location: Option<&str>) -> JobRequest {
    request_in("billing/project", location)
}

/// Submits [`request`] to `endpoint` under an operation, whose job is then cancelled. Any request
/// that sends goes to the same endpoint, so a script that stages none proves there was no job.
fn insert(endpoint: &str, location: Option<&str>) -> Result<SubmittedJob> {
    let (runtime, client) = job_client(endpoint);
    insert_with(&runtime, &client, endpoint, location)
}

fn insert_with(
    runtime: &crate::runtime::SharedRuntime,
    client: &RestClient,
    endpoint: &str,
    location: Option<&str>,
) -> Result<SubmittedJob> {
    let (cancellation, operation) = operation_at(runtime, endpoint);
    let answer = runtime.block_on(client.insert_job(&operation, request(location), "query"));
    let _ = OperationCancelHandle(cancellation).try_cancel();
    answer
}

#[test]
fn an_accepted_submission_is_sent_once() {
    for (location, named) in [(Some("EU"), json!("EU")), (None, JsonValue::Null)] {
        let script = Script::new(vec![(1, "POST", job_in("EU")), (1, CANCEL_IN_EU, Json(200, json!({})))]);
        let (reference, body) = insert(&script.endpoint, location).unwrap();
        assert_eq!(
            reference,
            JobReference::new("billing/project", Some("EU"), "job-a".to_owned())
        );
        assert_eq!(
            body,
            serde_json::to_vec(&resource("billing/project", "job-a", "EU")).unwrap()
        );

        let sent = &script.played()[0].body;
        assert_eq!(sent["jobReference"]["projectId"], "billing/project");
        assert_eq!(sent["jobReference"]["jobId"], "job-a");
        assert_eq!(sent["jobReference"]["location"], named);
        assert_eq!(sent["configuration"]["query"]["useLegacySql"], false);
    }
}

/// A submission is sent again, byte for byte, after a lost answer or a refusal BigQuery documents
/// as temporary. The reason decides for a 400 or a 403.
#[test]
fn a_temporary_failure_is_resubmitted() {
    for answer in [
        Lost,
        unavailable(),
        limited(),
        refused(408, "", ""),
        refused(403, "rateLimitExceeded", "slow down"),
        refused(400, "jobRateLimitExceeded", "slow down"),
        refused(400, "jobBackendError", "try later"),
        refused(400, "jobInternalError", "try later"),
        refused(400, "tableUnavailable", "try later"),
    ] {
        let script = Script::new(vec![
            (1, "POST", answer),
            (1, "POST", job_in("EU")),
            (1, CANCEL_IN_EU, Json(200, json!({}))),
        ]);
        insert(&script.endpoint, Some("EU")).unwrap();
        script.played();
    }
}

/// Once an attempt may have created the job, the submission succeeds if the job is found, whatever
/// the later attempts were answered.
#[test]
fn a_job_whose_answer_was_lost_is_found() {
    let eu = Some("EU");
    for (location, steps) in [
        // Every answer lost.
        (eu, vec![(MAX_ATTEMPTS, "POST", Lost), (1, GET_IN_EU, job_in("EU"))]),
        // Without a location, `jobs.get` finds a job in the US or EU.
        (None, vec![(MAX_ATTEMPTS, "POST", Lost), (1, GET, job_in("EU"))]),
        // An answer that names no job, another one or no location is no better than a lost one.
        (
            eu,
            vec![(1, "POST", Json(200, json!({}))), (1, GET_IN_EU, job_in("EU"))],
        ),
        (
            eu,
            vec![
                (1, "POST", Json(200, resource("billing/project", "job-b", "EU"))),
                (1, GET_IN_EU, job_in("EU")),
            ],
        ),
        (
            None,
            vec![
                (
                    1,
                    "POST",
                    Json(
                        200,
                        json!({"jobReference": {"projectId": "billing/project", "jobId": "job-a"}}),
                    ),
                ),
                (1, GET, job_in("EU")),
            ],
        ),
        // The refusal of a replay says nothing about the attempt before it. A replayed COMMIT, for
        // one, finds no transaction.
        (
            eu,
            vec![
                (1, "POST", unavailable()),
                (1, "POST", refused(400, "invalidQuery", "No active transaction found")),
                (1, GET_IN_EU, job_in("EU")),
            ],
        ),
        // A 409 says the job exists, and where if the request did not.
        (
            None,
            vec![
                (1, "POST", Lost),
                (1, "POST", exists_in_region()),
                (1, GET_IN_REGION, job_in(REGION)),
            ],
        ),
        // A job can take a moment to appear. The configured location wins over the 409's.
        (
            eu,
            vec![
                (1, "POST", exists_in_region()),
                (1, GET_IN_EU, invisible()),
                (1, GET_IN_EU, unavailable()),
                (1, GET_IN_EU, job_in("EU")),
            ],
        ),
        // Elsewhere, the job is looked for in the caller's recent jobs, every page of them, and
        // again if it is not there yet.
        (
            None,
            vec![
                (1, "POST", unavailable()),
                (1, "POST", exists("something")),
                (MAX_ATTEMPTS, GET, invisible()),
                (1, "LIST", listed(&[], "")),
                (1, "LIST", unavailable()),
                (
                    1,
                    "LIST",
                    listed(
                        &[
                            json!({}),
                            resource("billing/project", "job-a-prefixed", "EU"),
                            resource("other-project", "job-a", "EU"),
                            resource("billing/project", "job-a", ""),
                        ],
                        "next /+?",
                    ),
                ),
                (
                    1,
                    "LIST next%20%2F%2B%3F",
                    listed(&[resource("billing/project", "job-a", REGION)], ""),
                ),
                (1, GET_IN_REGION, job_in(REGION)),
            ],
        ),
    ] {
        let Some((_, _, Json(_, found))) = steps.last().cloned() else {
            panic!("a search that succeeds ends with the job");
        };
        let cancel = if found["jobReference"]["location"] == "EU" {
            CANCEL_IN_EU
        } else {
            CANCEL_IN_REGION
        };
        let script = Script::new([steps, vec![(1, cancel, Json(200, json!({})))]].concat());
        let (reference, body) = insert(&script.endpoint, location).unwrap();
        assert_eq!(json!(reference), found["jobReference"]);
        assert_eq!(body, serde_json::to_vec(&found).unwrap());
        script.played();
    }
}

/// Only BigQuery's exact wording for this job says where it runs.
#[test]
fn a_conflict_about_anything_else_names_no_location() {
    for what in [
        "Table billing/project:dataset.table",
        "Job billing/project:asia-northeast1.other-job",
        "Job other-project:asia-northeast1.job-a",
        "Job billing/project:asia northeast1.job-a",
        "Job billing/project:.job-a",
    ] {
        let script = Script::new(vec![
            (1, "POST", exists(what)),
            (1, GET, job_in("EU")),
            (1, CANCEL_IN_EU, Json(200, json!({}))),
        ]);
        insert(&script.endpoint, None).unwrap();
        script.played();
    }
}

/// BigQuery answers a request for a project number with the project's ID, which every later
/// request then uses, however the job was found.
#[test]
fn a_project_number_resolves_to_its_id() {
    let canonical = || Json(200, resource("domain:canonical", "job-a", REGION));
    let named = exists("Job domain:canonical:asia-northeast1.job-a");
    let get = "GET /bigquery/v2/projects/domain%3Acanonical/jobs/job-a?location=asia-northeast1";
    for steps in [
        vec![(1, "POST /bigquery/v2/projects/123456789/jobs", canonical())],
        vec![
            (1, "POST /bigquery/v2/projects/123456789/jobs", named),
            (1, get, canonical()),
        ],
    ] {
        let script = Script::new(steps);
        let (runtime, client) = job_client(&script.endpoint);
        let request = request_in("123456789", None);
        let (reference, _) = runtime
            .block_on(client.insert_job(&UNCANCELLABLE, request, "query"))
            .unwrap();
        assert_eq!(reference.project_id, "domain:canonical");
        script.played();
    }
}

/// A job that may exist and cannot be found is named in the error, which keeps what the submission
/// was answered and claims no verdict. The job is cancelled all the same.
#[test]
fn a_job_that_cannot_be_found_may_still_run() {
    let eu = Some("EU");
    let found_in_region = || listed(&[resource("billing/project", "job-a", REGION)], "");
    for (location, steps, status, reported, named) in [
        (
            eu,
            vec![
                (MAX_ATTEMPTS, "POST", unavailable()),
                (MAX_ATTEMPTS, GET_IN_EU, invisible()),
            ],
            Status::IO,
            "backendError: try later (HTTP 503)",
            "EU.job-a",
        ),
        (
            eu,
            vec![(MAX_ATTEMPTS, "POST", unavailable()), (MAX_ATTEMPTS, GET_IN_EU, Lost)],
            Status::IO,
            "backendError: try later (HTTP 503)",
            "EU.job-a",
        ),
        // The refusal that ends the attempts is no verdict on those before it.
        (
            eu,
            vec![
                (MAX_ATTEMPTS - 1, "POST", unavailable()),
                (1, "POST", limited()),
                (MAX_ATTEMPTS, GET_IN_EU, invisible()),
            ],
            Status::IO,
            "rateLimitExceeded: slow down (HTTP 429)",
            "EU.job-a",
        ),
        (
            eu,
            vec![
                (1, "POST", unavailable()),
                (1, "POST", refused(403, "accessDenied", "denied")),
                (MAX_ATTEMPTS, GET_IN_EU, invisible()),
            ],
            Status::Unauthorized,
            "accessDenied: denied (HTTP 403)",
            "EU.job-a",
        ),
        // A job that exists was not rejected; its outcome is unknown.
        (
            None,
            vec![
                (1, "POST", exists_in_region()),
                (1, GET_IN_REGION, refused(403, "accessDenied", "denied")),
            ],
            Status::Unknown,
            "duplicate: Already Exists: Job billing/project:asia-northeast1.job-a (HTTP 409)",
            "asia-northeast1.job-a",
        ),
        (
            None,
            vec![
                (1, "POST", exists_in_region()),
                (
                    1,
                    GET_IN_REGION,
                    Json(200, resource("billing/project", "job-b", REGION)),
                ),
            ],
            Status::Unknown,
            "duplicate: Already Exists: Job billing/project:asia-northeast1.job-a (HTTP 409)",
            "asia-northeast1.job-a",
        ),
        // Found by the listing alone.
        (
            None,
            vec![
                (MAX_ATTEMPTS, "POST", unavailable()),
                (MAX_ATTEMPTS, GET, invisible()),
                (1, "LIST", found_in_region()),
                (1, GET_IN_REGION, refused(403, "accessDenied", "denied")),
            ],
            Status::IO,
            "backendError: try later (HTTP 503)",
            "asia-northeast1.job-a",
        ),
        // Found nowhere, or nowhere that answers.
        (
            None,
            vec![
                (MAX_ATTEMPTS, "POST", unavailable()),
                (MAX_ATTEMPTS, GET, invisible()),
                (MAX_ATTEMPTS, "LIST", listed(&[], "")),
            ],
            Status::IO,
            "backendError: try later (HTTP 503)",
            "job-a",
        ),
        (
            None,
            vec![
                (MAX_ATTEMPTS, "POST", unavailable()),
                (MAX_ATTEMPTS, GET, invisible()),
                (1, "LIST", refused(403, "accessDenied", "denied")),
            ],
            Status::IO,
            "backendError: try later (HTTP 503)",
            "job-a",
        ),
        (
            None,
            vec![
                (MAX_ATTEMPTS, "POST", unavailable()),
                (MAX_ATTEMPTS, GET, invisible()),
                (1, "LIST", Json(200, json!({"jobs": "invalid"}))),
            ],
            Status::IO,
            "backendError: try later (HTTP 503)",
            "job-a",
        ),
    ] {
        let (cancel, remedy) = match named {
            "EU.job-a" => (CANCEL_IN_EU, ""),
            "job-a" => ("POST /job-a/cancel", ", or set bigquery.location"),
            _ => (CANCEL_IN_REGION, ""),
        };
        let script = Script::new([steps, vec![(1, cancel, Json(200, json!({})))]].concat());
        let failure = insert(&script.endpoint, location).unwrap_err();
        script.played();
        let requested = location.map_or("job-a", |_| "EU.job-a");
        let message = format!(
            "failed to submit the BigQuery query job billing/project:{requested}: {reported}; \
             BigQuery may still run job billing/project:{named}; recovery did not complete; check \
             the job before running it again{remedy}"
        );
        assert!(failure.message.starts_with(&message), "{}", failure.message);
        assert_eq!(failure.status, status, "{}", failure.message);
        assert_eq!(job_verdict(&failure), None);
        assert_detail(&failure, DETAIL_JOB_ID, format!("billing/project:{named}").as_bytes());
    }
}

/// A refusal proves that no job exists if every attempt was refused. Nothing is looked for or
/// cancelled, and the error says so.
#[test]
fn a_refused_submission_created_no_job() {
    for (answer, count, status, reported) in [
        (
            refused(400, "invalidQuery", "Syntax error"),
            1,
            Status::InvalidArguments,
            "invalidQuery: Syntax error (HTTP 400)",
        ),
        (
            refused(403, "accessDenied", "denied"),
            1,
            Status::Unauthorized,
            "accessDenied: denied (HTTP 403)",
        ),
        (
            refused(403, "blocked", "denied by policy"),
            1,
            Status::Unauthorized,
            "blocked: denied by policy (HTTP 403)",
        ),
        (
            refused(403, "responseTooLarge", "too large"),
            1,
            Status::InvalidArguments,
            "responseTooLarge: too large (HTTP 403)",
        ),
        // A copy from a missing table.
        (
            refused(404, "notFound", "Not found: Table"),
            1,
            Status::NotFound,
            "notFound: Not found: Table (HTTP 404)",
        ),
        (
            limited(),
            MAX_ATTEMPTS,
            Status::IO,
            "rateLimitExceeded: slow down (HTTP 429)",
        ),
        (
            too_large(),
            1,
            Status::InvalidArguments,
            &format!("Payload Too Large (HTTP 413){REQUEST_CAP}"),
        ),
    ] {
        for location in [Some("EU"), None] {
            let script = Script::new(vec![(count, "POST", answer.clone())]);
            let failure = insert(&script.endpoint, location).unwrap_err();
            let named = location.map_or("job-a", |_| "EU.job-a");
            assert_eq!(
                failure.message,
                format!("BigQuery rejected the query job billing/project:{named}: {reported}")
            );
            assert_eq!(failure.status, status);
            assert_eq!(job_verdict(&failure), Some(JobVerdict::NotCreated));
            script.played();
        }
    }
}

#[test]
fn a_rejection_names_the_table_the_job_writes() {
    let script = Script::new(vec![(1, "POST", refused(400, "invalid", "Bad table"))]);
    let (runtime, client) = job_client(&script.endpoint);
    let request = request(Some("EU")).writing("p.d.t");
    let failure = runtime
        .block_on(client.insert_job(&UNCANCELLABLE, request, "copy"))
        .unwrap_err();
    assert_eq!(
        failure.message,
        "BigQuery rejected the copy job billing/project:EU.job-a into p.d.t: invalid: Bad table (HTTP 400)"
    );
    script.played();
}

/// An expired `temporary_access_token` is reported with its remedy, and created nothing either.
#[test]
fn an_unauthenticated_submission_created_no_job() {
    let script = Script::new(vec![(1, "POST", refused(401, "authError", "expired"))]);
    let (runtime, client) = job_client(&script.endpoint);
    let client = client.with_unauthenticated_remedy(Some("set a fresh token".to_owned()));
    let failure = insert_with(&runtime, &client, &script.endpoint, None).unwrap_err();
    assert_eq!(failure.status, Status::Unauthenticated);
    assert!(failure.message.contains("set a fresh token"), "{}", failure.message);
    assert_eq!(job_verdict(&failure), Some(JobVerdict::NotCreated));
    script.played();
}

/// Credentials whose token requests, counted from zero, are answered by the closure.
struct Minting<F> {
    requests: Arc<AtomicUsize>,
    mint: F,
}

impl<F> std::fmt::Debug for Minting<F> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Minting")
    }
}

impl<F> CredentialsProvider for Minting<F>
where
    F: Fn(usize) -> std::result::Result<(), CredentialsError> + Send + Sync + 'static,
{
    async fn headers(
        &self,
        _extensions: http::Extensions,
    ) -> std::result::Result<CacheableResource<HeaderMap>, CredentialsError> {
        (self.mint)(self.requests.fetch_add(1, Ordering::Relaxed))?;
        Ok(CacheableResource::New {
            entity_tag: EntityTag::new(),
            data: HeaderMap::new(),
        })
    }

    async fn universe_domain(&self) -> Option<String> {
        Some("googleapis.com".to_owned())
    }
}

/// A client that asks `mint` for its tokens, and the number of times it has.
fn minting_client(
    endpoint: &str,
    mint: impl Fn(usize) -> std::result::Result<(), CredentialsError> + Send + Sync + 'static,
) -> (RestClient, Arc<AtomicUsize>) {
    let requests = Arc::<AtomicUsize>::default();
    let credentials = Credentials::from(Minting {
        requests: requests.clone(),
        mint,
    });
    (RestClient::for_test_with(credentials, endpoint), requests)
}

/// The failure of a token service that is unavailable, which is worth a retry.
fn no_token() -> CredentialsError {
    let unavailable = crate::error::CredentialFailure {
        layer: crate::error::CredentialLayer::Impersonation,
        failure: crate::error::TokenFailure::Unavailable(Some(503)),
        detail: None,
    };
    CredentialsError::from_source(true, unavailable)
}

/// An attempt that could not connect or mint its token was never sent, so it leaves what is known
/// about the job as it was, before any other attempt or after a refused one.
#[test]
fn an_attempt_that_was_not_sent_created_nothing() {
    let assert_not_sent = |inserted: Error, queried: Error| {
        assert_eq!(job_verdict(&inserted), Some(JobVerdict::NotCreated));
        assert!(!queried.message.contains("may still have run"), "{}", queried.message);
        for failure in [inserted, queried] {
            assert_eq!(failure.status, Status::IO, "{}", failure.message);
        }
    };
    let query = |runtime: &crate::runtime::SharedRuntime, client: &RestClient| {
        runtime
            .block_on(client.query(&UNCANCELLABLE, "p", Bytes::from_static(b"{}")))
            .unwrap_err()
    };

    let (runtime, client) = job_client(UNREACHABLE_ENDPOINT);
    let queried = query(&runtime, &client);
    for location in [Some("EU"), None] {
        let inserted = insert_with(&runtime, &client, UNREACHABLE_ENDPOINT, location).unwrap_err();
        assert_not_sent(inserted, queried.clone());
    }

    let refused_then_no_token = |route| {
        let script = Script::new(vec![(1, route, limited())]);
        let (client, mints) = minting_client(
            &script.endpoint,
            |attempt| if attempt == 0 { Ok(()) } else { Err(no_token()) },
        );
        (script, client, mints)
    };
    let (script, client, mints) = refused_then_no_token("POST /bigquery/v2/projects/p/queries");
    let queried = query(&runtime, &client);
    script.played();
    assert_eq!(mints.load(Ordering::Relaxed), MAX_ATTEMPTS);
    for location in [Some("EU"), None] {
        let (script, client, mints) = refused_then_no_token("POST");
        let inserted = insert_with(&runtime, &client, &script.endpoint, location).unwrap_err();
        script.played();
        assert_eq!(mints.load(Ordering::Relaxed), MAX_ATTEMPTS);
        assert_not_sent(inserted, queried.clone());
    }
}

/// A cancel returns to the caller at once, and the submission it interrupted, which may be creating
/// the job, finishes in the background. It is not sent again. The job is cancelled where it runs,
/// even if it cannot be fetched.
#[test]
fn a_job_submitted_while_cancelling_is_cancelled() {
    for (location, steps) in [
        (Some("EU"), vec![(1, "POST", job_in("EU"))]),
        (None, vec![(1, "POST", job_in(REGION))]),
        (
            Some("EU"),
            vec![(1, "POST", unavailable()), (1, GET_IN_EU, job_in("EU"))],
        ),
        (
            Some("EU"),
            vec![(1, "POST", Lost), (MAX_ATTEMPTS, GET_IN_EU, invisible())],
        ),
        (
            None,
            vec![
                (1, "POST", exists_in_region()),
                (1, GET_IN_REGION, refused(403, "accessDenied", "denied")),
            ],
        ),
        (
            None,
            vec![
                (1, "POST", Lost),
                (MAX_ATTEMPTS, GET, invisible()),
                (1, "LIST", listed(&[resource("billing/project", "job-a", REGION)], "")),
                (1, GET_IN_REGION, job_in(REGION)),
            ],
        ),
    ] {
        let cancel = location.map_or(CANCEL_IN_REGION, |_| CANCEL_IN_EU);
        let (submitting, submitted) = mpsc::channel::<Arc<Cancellation>>();
        let (returning, returned) = mpsc::channel::<()>();
        let script = Script::observed(
            [steps, vec![(1, cancel, Json(200, json!({})))]].concat(),
            move |request| {
                if request == 0 {
                    OperationCancelHandle(submitted.recv().unwrap()).try_cancel().unwrap();
                    returned.recv().unwrap();
                }
            },
        );
        let (runtime, client) = job_client(&script.endpoint);
        let (cancellation, operation) = operation_at(&runtime, &script.endpoint);
        submitting.send(cancellation).unwrap();
        let failure = runtime
            .block_on(client.insert_job(&operation, request(location), "query"))
            .unwrap_err();
        assert_eq!(failure.status, Status::Cancelled);
        returning.send(()).unwrap();
        script.played();
    }
}

/// A cancel before the submission is sent, or while it waits to be sent again after a refusal, ends
/// it there: no job exists to look for or cancel.
#[test]
fn a_cancelled_submission_is_not_sent() {
    for location in [Some("EU"), None] {
        for (cancelled_at, steps) in [(0, vec![]), (1, vec![(1, "POST", limited())])] {
            let script = Script::new(steps);
            let (runtime, _) = job_client(&script.endpoint);
            let (cancellation, operation) = operation_at(&runtime, &script.endpoint);
            let handle = OperationCancelHandle(cancellation);
            // The token arrives after the cancel, as it can when it takes a moment to mint.
            let (client, mints) = minting_client(&script.endpoint, move |attempt| {
                if attempt == cancelled_at {
                    handle.try_cancel().unwrap();
                }
                Ok(())
            });
            for _ in 0..2 {
                let failure = runtime
                    .block_on(client.insert_job(&operation, request(location), "query"))
                    .unwrap_err();
                assert_eq!(failure.status, Status::Cancelled);
            }
            assert_eq!(mints.load(Ordering::Relaxed), cancelled_at + 1);
            script.played();
        }
    }
}

/// A dry run creates no job: whatever it is answered, and whenever it is cancelled, nothing is
/// looked for or cancelled. Its 409 is about the table it would create.
#[test]
fn a_dry_run_leaves_no_job_behind() {
    let dry_run = |script: &Script, submitting: Option<mpsc::Sender<Arc<Cancellation>>>| {
        let (runtime, client) = job_client(&script.endpoint);
        let (cancellation, operation) = operation_at(&runtime, &script.endpoint);
        if let Some(submitting) = submitting {
            submitting.send(cancellation.clone()).unwrap();
        }
        let answer = runtime.block_on(client.dry_run(&operation, &request(None), "query"));
        let _ = OperationCancelHandle(cancellation).try_cancel();
        answer
    };
    let validated = || Json(200, json!({"status": {"state": "DONE"}}));
    let script = Script::new(vec![(1, "POST", unavailable()), (1, "POST", validated())]);
    dry_run(&script, None).unwrap();
    script.played();

    for (count, answer, status, reported) in [
        (
            1,
            refused(400, "invalidQuery", "Syntax error"),
            Status::InvalidArguments,
            "invalidQuery: Syntax error (HTTP 400)",
        ),
        (
            1,
            exists("Table p:d.existing"),
            Status::AlreadyExists,
            "duplicate: Already Exists: Table p:d.existing (HTTP 409)",
        ),
        (
            1,
            too_large(),
            Status::InvalidArguments,
            &format!("Payload Too Large (HTTP 413){REQUEST_CAP}"),
        ),
        (
            MAX_ATTEMPTS,
            unavailable(),
            Status::IO,
            "backendError: try later (HTTP 503)",
        ),
    ] {
        let script = Script::new(vec![(count, "POST", answer)]);
        let failure = dry_run(&script, None).unwrap_err();
        assert_eq!(
            failure.message,
            format!("BigQuery rejected the dry-run query job: {reported}")
        );
        assert_eq!(failure.status, status);
        assert_eq!(job_verdict(&failure), None);
        script.played();
    }

    for last in [0, MAX_ATTEMPTS - 1] {
        let (submitting, submitted) = mpsc::channel::<Arc<Cancellation>>();
        let script = Script::observed(vec![(last + 1, "POST", unavailable())], move |request| {
            if request == last {
                OperationCancelHandle(submitted.recv().unwrap()).try_cancel().unwrap();
            }
        });
        let failure = dry_run(&script, Some(submitting)).unwrap_err();
        assert_eq!(failure.status, Status::Cancelled);
        script.played();
    }
}

/// The job listing reaches back past the submission by the clock skew it allows for.
#[test]
fn the_listing_starts_before_the_submission() {
    let earliest = |time: SystemTime| (time.duration_since(UNIX_EPOCH).unwrap() - JOB_SEARCH_CLOCK_SKEW).as_millis();
    let script = Script::new(vec![
        (1, "POST", exists("something")),
        (MAX_ATTEMPTS, GET, invisible()),
        (1, "LIST", refused(403, "accessDenied", "denied")),
        (1, "POST /job-a/cancel", Json(200, json!({}))),
    ]);
    let before = earliest(SystemTime::now());
    insert(&script.endpoint, None).unwrap_err();
    let after = earliest(SystemTime::now());
    let requests = script.played();
    let (_, sent) = requests[1 + MAX_ATTEMPTS]
        .path()
        .split_once("minCreationTime=")
        .unwrap();
    assert!((before..=after).contains(&sent.parse().unwrap()), "{sent}");
}

/// The deadline covers every page, so a listing that never ends cannot hold the caller.
#[test]
fn the_search_for_a_job_ends_at_its_deadline() {
    const PAGES: usize = 3;
    let page_time = JOB_SEARCH_TIMEOUT.div_f64(3.0);
    let (requested, mut requests) = tokio::sync::mpsc::unbounded_channel();
    let (finish, finished) = mpsc::channel::<()>();
    let script = Script::observed(
        vec![
            (1, "POST", exists("something")),
            // A refusal needs no backoff, which the paused clock would never end.
            (1, GET, refused(403, "accessDenied", "denied")),
            (1, "LIST", listed(&[], "repeated")),
            (PAGES - 1, "LIST repeated", listed(&[], "repeated")),
        ],
        move |request| {
            requested.send(request).unwrap();
            if request == 1 + PAGES {
                // Unanswered until the search has ended.
                let _ = finished.recv();
            }
        },
    );
    let client = RestClient::for_test(&script.endpoint);
    crate::test_support::block_on_paused_clock(async {
        let started = tokio::time::Instant::now();
        let mut insertion = std::pin::pin!(client.insert_job(&UNCANCELLABLE, request(None), "query"));
        let failure = loop {
            tokio::select! {
                biased;
                answer = &mut insertion => break answer.unwrap_err(),
                Some(request) = requests.recv() => if request > 1 {
                    tokio::time::advance(page_time).await;
                }
            }
        };
        assert_eq!(started.elapsed(), JOB_SEARCH_TIMEOUT);
        assert!(
            failure.message.contains("BigQuery may still run job"),
            "{}",
            failure.message
        );
    });
    drop(finish);
    script.played();
}

const QUERIES: &str = "POST /bigquery/v2/projects/p/queries";

/// What becomes of a `jobs.query`, named by the job a replay's 409 names.
#[test]
fn a_replayed_query_names_the_job_it_started() {
    for (steps, job) in [
        (
            vec![(1, QUERIES, unavailable()), (1, QUERIES, Json(200, json!({})))],
            None,
        ),
        (
            vec![(1, QUERIES, Lost), (1, QUERIES, exists("Job p:US.job_Ab-1_c"))],
            Some("job_Ab-1_c"),
        ),
        // A query whose row is too large for an answer ran, and kept its job.
        (
            vec![
                (1, QUERIES, refused(403, "responseTooLarge", "exceeds max row limit")),
                (1, QUERIES, exists("Job p:US.job_large")),
            ],
            Some("job_large"),
        ),
        // A rate limit can be the failure of a job that ran, which the caller then reads.
        (
            vec![
                (
                    1,
                    QUERIES,
                    refused(403, "rateLimitExceeded", "too many table update operations"),
                ),
                (1, QUERIES, exists("Job p:US.job_failed")),
            ],
            Some("job_failed"),
        ),
    ] {
        let script = Script::new(steps);
        let (runtime, client) = job_client(&script.endpoint);
        let answer = runtime
            .block_on(client.query(&UNCANCELLABLE, "p", Bytes::from_static(b"{}")))
            .unwrap();
        let replayed = match answer {
            QueryAnswer::Response(_) => None,
            QueryAnswer::Replayed(reference) => Some(reference),
            QueryAnswer::Rejected(failure) => panic!("{failure:?}"),
        };
        assert_eq!(
            replayed,
            job.map(|id| JobReference::new("p", Some("US"), id.to_owned()))
        );
        let requests = script.played();
        assert_eq!(requests[0].raw_body, requests[1].raw_body);
    }
}

/// The last answer is about the last attempt. Unless every attempt was refused, the statement may
/// have run, and a caller that sends it again does so under a new request ID.
#[test]
fn a_failed_query_says_whether_it_may_have_run() {
    const REJECTED: &str = "BigQuery rejected the query: ";
    const SUBMIT: &str = "failed to submit the BigQuery jobs.query request: ";
    const MAY_HAVE_RUN: &str = "; BigQuery may still have run this statement; check before running it again";
    let too_large_row = || refused(403, "responseTooLarge", "exceeds max row limit");
    for (steps, status, lead, reported) in [
        (
            vec![(1, refused(400, "invalidQuery", "Syntax error"))],
            Status::InvalidArguments,
            REJECTED,
            "invalidQuery: Syntax error (HTTP 400)",
        ),
        // The statement's own failure: only a replay's 409 can be about its job.
        (
            vec![(1, exists("Job p:US.job-a"))],
            Status::AlreadyExists,
            REJECTED,
            "duplicate: Already Exists: Job p:US.job-a (HTTP 409)",
        ),
        // The refused attempt started no job, or the 409 would name it.
        (
            vec![(1, limited()), (1, exists("Table p:d.t"))],
            Status::AlreadyExists,
            REJECTED,
            "duplicate: Already Exists: Table p:d.t (HTTP 409)",
        ),
        (
            vec![(1, too_large())],
            Status::InvalidArguments,
            REJECTED,
            &format!("Payload Too Large (HTTP 413){REQUEST_CAP}"),
        ),
        (
            vec![(MAX_ATTEMPTS, limited())],
            Status::IO,
            REJECTED,
            "rateLimitExceeded: slow down (HTTP 429)",
        ),
        (
            vec![(1, refused(400, "stopped", "Job timed out"))],
            Status::InvalidArguments,
            "BigQuery stopped the query: ",
            "stopped: Job timed out (HTTP 400)",
        ),
        (
            vec![(MAX_ATTEMPTS, unavailable())],
            Status::IO,
            SUBMIT,
            "backendError: try later (HTTP 503)",
        ),
        (vec![(MAX_ATTEMPTS, Lost)], Status::IO, SUBMIT, ""),
        (
            vec![(MAX_ATTEMPTS - 1, unavailable()), (1, limited())],
            Status::IO,
            SUBMIT,
            "rateLimitExceeded: slow down (HTTP 429)",
        ),
        (
            vec![
                (1, unavailable()),
                (1, refused(400, "invalidQuery", "No active transaction found")),
            ],
            Status::InvalidArguments,
            SUBMIT,
            "invalidQuery: No active transaction found (HTTP 400)",
        ),
        (
            vec![(1, unavailable()), (1, exists("Job other:US.job-a"))],
            Status::AlreadyExists,
            SUBMIT,
            "duplicate: Already Exists: Job other:US.job-a (HTTP 409)",
        ),
        (
            vec![(1, unavailable()), (1, exists("Job p:US.job a"))],
            Status::AlreadyExists,
            SUBMIT,
            "duplicate: Already Exists: Job p:US.job a (HTTP 409)",
        ),
        // Replayed once.
        (
            vec![(2, too_large_row())],
            Status::InvalidArguments,
            SUBMIT,
            "responseTooLarge: exceeds max row limit (HTTP 403)",
        ),
    ] {
        let steps = steps.into_iter().map(|(count, answer)| (count, QUERIES, answer));
        let script = Script::new(steps.collect());
        let (runtime, client) = job_client(&script.endpoint);
        let (failure, rejected) = match runtime.block_on(client.query(&UNCANCELLABLE, "p", Bytes::from_static(b"{}"))) {
            Ok(QueryAnswer::Rejected(failure)) => (failure, true),
            Err(failure) => (failure, false),
            Ok(answer) => panic!("unexpected {answer:?}"),
        };
        script.played();
        // A 409 never counts as a refusal, though the first attempt's is the statement's failure.
        assert_eq!(
            rejected,
            lead != SUBMIT && status != Status::AlreadyExists,
            "{}",
            failure.message
        );
        let suffix = if lead == SUBMIT { MAY_HAVE_RUN } else { "" };
        assert_eq!(failure.status, status, "{}", failure.message);
        assert!(failure.message.starts_with(lead), "{}", failure.message);
        assert!(
            failure.message.ends_with(&format!("{reported}{suffix}")),
            "{}",
            failure.message
        );
    }
}

/// A cancelled query is sent again only if it may have run, to learn its job.
#[test]
fn a_cancelled_query_is_replayed_only_to_name_its_job() {
    let started = || (1, QUERIES, exists("Job p:EU.job-a"));
    for (steps, recovered) in [
        (vec![(1, QUERIES, limited())], false),
        (
            vec![(1, QUERIES, unavailable()), (1, QUERIES, limited()), started()],
            true,
        ),
        (
            vec![
                (1, QUERIES, refused(403, "responseTooLarge", "exceeds max row limit")),
                started(),
            ],
            true,
        ),
    ] {
        let (submitting, submitted) = mpsc::channel::<Arc<Cancellation>>();
        let script = Script::observed(steps, move |request| {
            if request == 0 {
                OperationCancelHandle(submitted.recv().unwrap()).try_cancel().unwrap();
            }
        });
        let (runtime, client) = job_client(&script.endpoint);
        let (cancellation, operation) = operation_at(&runtime, &script.endpoint);
        submitting.send(cancellation).unwrap();
        match runtime.block_on(client.query(&operation, "p", Bytes::from_static(b"{}"))) {
            Ok(QueryAnswer::Replayed(job)) => assert!(recovered && job.job_id == "job-a", "{job:?}"),
            Ok(answer) => panic!("unexpected {answer:?}"),
            Err(failure) => assert!(!recovered && failure.status == Status::Cancelled, "{failure:?}"),
        }
        script.played();
    }
}

#[test]
fn a_job_request_needs_a_billing_project() {
    let reference = JobReference::new("", None, "job-a".to_owned());
    let failure = JobRequest::new(reference, &json!({}), "the test job").err().unwrap();
    assert_eq!(failure.status, Status::InvalidArguments);
}
