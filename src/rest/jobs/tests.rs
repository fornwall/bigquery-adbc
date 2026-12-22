use std::time::Duration;

use adbc_core::error::Status;
use serde_json::json;

use super::{JobReference, JobRequest, QueryResultsRead, RestClient};
use crate::cancellation::UNCANCELLABLE;
use crate::test_support::cancellation::job_client;
use crate::test_support::credentials::{authorized_user_json, token_grant};
use crate::test_support::errors::assert_failure;
use crate::test_support::http::{capture_requests, error_body, ok};

const MAX_ATTEMPTS: usize = crate::rest::retry::MAX_ATTEMPTS as usize;

/// BigQuery maps a failed job's `errorResult` onto every read of its results, so a completion
/// read rejected with a reason only a query can earn names the failed job. A reason that may be
/// about the read itself keeps the read's wording. Either way the read is not repeated: the
/// job-level reasons BigQuery reports under 400 are retried on submission, but on a read they are
/// the job's own failure, still reported as `IO` so the completion poll can confirm it against
/// `jobs.get` and reissue the query.
#[test]
fn a_rejected_completion_read_names_a_failed_job() {
    let reference = JobReference::new("billing", Some("EU"), "job_1".to_owned());
    let failed = "BigQuery query job billing:EU.job_1 failed";
    let read = "failed to get the BigQuery query results";
    let page = "failed to get the BigQuery query result page";
    for (status, reason, lead, expected) in [
        (400, "invalidQuery", failed, Status::InvalidArguments),
        (400, "bytesBilledLimitExceeded", failed, Status::InvalidArguments),
        (403, "accessDenied", read, Status::Unauthorized),
        // BigQuery also answers a read of a succeeded job this way when one row exceeds its
        // 20 MiB response row limit (verified live).
        (403, "responseTooLarge", read, Status::InvalidArguments),
        (400, "jobRateLimitExceeded", read, Status::IO),
        (400, "jobBackendError", read, Status::IO),
        (400, "jobInternalError", read, Status::IO),
        (400, "tableUnavailable", read, Status::IO),
        // A page of a finished query can be refused for its token.
        (400, "invalid", page, Status::InvalidArguments),
    ] {
        let kind = if lead == page {
            QueryResultsRead::Page
        } else {
            QueryResultsRead::Completion
        };
        let (endpoint, captured) = capture_requests(vec![(status, error_body(reason, "late failure"))]);
        let (runtime, client) = job_client(&endpoint);
        let failure = runtime
            .block_on(client.get_query_results(&UNCANCELLABLE, &reference, None, 0, kind))
            .unwrap_err();
        assert_eq!(captured.join().unwrap().len(), 1, "{reason}");
        assert_eq!(
            failure.message,
            format!("{lead}: {reason}: late failure (HTTP {status})")
        );
        assert_eq!(failure.status, expected, "{reason}");
    }
}

/// Both reads escape the names in their URLs and repeat an identical request after a transient
/// failure. The child listing asks for the one newest child with full statistics.
#[test]
fn a_read_carries_its_parameters() {
    let (endpoint, captured) = capture_requests(vec![
        (500, error_body("backendError", "later")),
        ok(json!({"jobComplete": true, "rows": []})),
        (503, error_body("backendError", "later")),
        ok(json!({"jobs": []})),
    ]);
    let (runtime, client) = job_client(&endpoint);
    let job = JobReference::new("billing/project", Some("EU west/1"), "job/id".to_owned());
    runtime.block_on(async {
        let page = Some("page/token +");
        let results = client.get_query_results(&UNCANCELLABLE, &job, page, 10_000, QueryResultsRead::Page);
        results.await.unwrap();
        client.latest_child_job(&UNCANCELLABLE, &job).await.unwrap();
    });

    let captured = captured.served(4);
    let paths: Vec<_> = captured.iter().map(|request| request.path()).collect();
    let results = "/bigquery/v2/projects/billing%2Fproject/queries/job%2Fid?maxResults=10000&timeoutMs=45000&formatOptions.useInt64Timestamp=true&location=EU%20west%2F1&pageToken=page%2Ftoken%20%2B";
    let child = "/bigquery/v2/projects/billing%2Fproject/jobs?parentJobId=job%2Fid&maxResults=1&projection=full";
    assert_eq!(paths, [results, results, child, child]);
    assert!(captured.iter().all(|request| request.raw_body.is_empty()));
}

/// A job poll retries a quota failure as it does a 5xx, and a 404 as a job not yet visible, so a
/// load, copy, or python model survives the same rate-limit episode as a concurrent query.
#[test]
fn a_job_poll_retries_a_quota_and_a_missing_job() {
    let throttled = || (429, error_body("rateLimitExceeded", "slow down"));
    let reference = JobReference::new("billing/project", Some("EU"), "polled".to_owned());
    let survived = vec![
        throttled(),
        (403, error_body("quotaExceeded", "over quota")),
        (404, error_body("notFound", "not visible")),
        ok(json!({"status":{"state":"DONE"}})),
    ];
    for (answers, succeeds) in [(survived, true), (vec![throttled(); MAX_ATTEMPTS], false)] {
        let sent = answers.len();
        let (endpoint, captured) = capture_requests(answers);
        let (runtime, client) = job_client(&endpoint);
        let polled = runtime.block_on(client.poll_job(&UNCANCELLABLE, &reference, "copy"));
        if succeeds {
            polled.unwrap();
        } else {
            // The last attempt's failure is reported.
            assert_failure(&polled.unwrap_err(), Status::IO, &["rateLimitExceeded: slow down"]);
        }
        for request in captured.served(sent) {
            let expected = "GET /bigquery/v2/projects/billing%2Fproject/jobs/polled?location=EU ";
            assert!(request.line.starts_with(expected), "{}", request.line);
        }
    }
}

/// Every cancel attempt, retries included, addresses the exact job by project, ID, and location
/// with the framed empty body BigQuery requires.
#[test]
fn every_cancel_attempt_is_a_framed_empty_post() {
    let unavailable = (500, error_body("backendError", "later"));
    let (endpoint, captured) = capture_requests(vec![unavailable, ok(json!({"job": {}}))]);
    let (runtime, client) = job_client(&endpoint);
    let reference = JobReference::new("billing/project", Some("EU"), "job/one".to_owned());
    runtime.block_on(client.cancel_job(&reference, "query")).unwrap();
    for request in captured.served(2) {
        let expected = "POST /bigquery/v2/projects/billing%2Fproject/jobs/job%2Fone/cancel?location=EU ";
        assert!(request.line.starts_with(expected), "{}", request.line);
        assert_eq!(request.header("content-length"), Some("0"));
        assert!(request.raw_body.is_empty());
    }
}

#[test]
fn a_cancel_uses_refreshed_credentials() {
    let submitted = json!({"jobReference": {"projectId": "billing/project", "jobId": "refresh-job", "location": "EU"}});
    let (token_endpoint, tokens) = capture_requests(["submission-token", "refreshed-token"].map(token_grant).into());
    let (endpoint, requests) = capture_requests(vec![ok(submitted), ok(json!({}))]);
    crate::test_support::block_on_paused_clock(async {
        let credentials = google_cloud_auth::credentials::user_account::Builder::new(authorized_user_json())
            .with_token_uri(format!("{token_endpoint}/token"))
            .build()
            .unwrap();
        let client = RestClient::for_test_with(credentials, &endpoint);
        // Retain the cancellation client before submission; both clones must share refreshes.
        let cancellation_client = client.clone();
        let reference = JobReference::new("billing/project", Some("EU"), "refresh-job".to_owned());
        let request = JobRequest::new(reference, &json!({}), "the test job").unwrap();
        let (submitted, _) = client.insert_job(&UNCANCELLABLE, request, "query").await.unwrap();
        tokio::time::advance(Duration::from_secs(3601)).await;
        cancellation_client.cancel_job(&submitted, "query").await.unwrap();
    });
    let requests = requests.join().unwrap();
    assert_eq!(requests[0].header("authorization"), Some("Bearer submission-token"));
    assert_eq!(requests[1].header("authorization"), Some("Bearer refreshed-token"));
    assert_eq!(
        requests[1].path(),
        "/bigquery/v2/projects/billing%2Fproject/jobs/refresh-job/cancel?location=EU"
    );
    tokens.served(2);
}

/// Each wait is random up to its bound, so the longest of many draws tells the bound.
#[test]
fn reruns_of_a_failed_job_wait_longer_each_time() {
    let (_runtime, mut client) = job_client(crate::test_support::UNREACHABLE_ENDPOINT);
    client.timing = crate::rest::retry::Timing::default();
    for (reissues, seconds) in [(0, 1), (1, 4), (2, 8)] {
        let bound = Duration::from_secs(seconds);
        let longest = (0..200).map(|_| client.reissue_delay(reissues)).max().unwrap();
        assert!(longest <= bound && longest > bound / 2, "{reissues}: {longest:?}");
    }
}

/// The window opens at the first failure and any answer closes it, so only failures with no answer
/// between them use it up. A failure that retrying cannot help ends the wait unchanged.
#[test]
fn a_wait_outage_counts_consecutive_failures() {
    use tokio::time::{Instant, advance};

    const LIMIT: Duration = Duration::from_secs(600);
    const SECOND: Duration = Duration::from_secs(1);
    let unavailable = || crate::error::error("unavailable", Status::IO);
    let job = JobReference::new("project", Some("EU"), "job".to_owned());
    let outage = |cancels| super::WaitOutage {
        limit: LIMIT,
        since: None,
        cancels,
    };
    crate::test_support::block_on_paused_clock(async {
        let mut waiting = outage(true);
        waiting.outlast(unavailable(), &job, Instant::now()).unwrap();
        advance(LIMIT - SECOND).await;
        waiting.outlast(unavailable(), &job, Instant::now()).unwrap();

        waiting.end();
        advance(LIMIT - SECOND).await;
        waiting.outlast(unavailable(), &job, Instant::now()).unwrap();

        advance(LIMIT).await;
        let spent = waiting.outlast(unavailable(), &job, Instant::now()).unwrap_err();
        assert_failure(
            &spent,
            Status::IO,
            &[
                "project:EU.job",
                "after 600 s of failed requests and is cancelling it if unfinished",
            ],
        );

        let denied = crate::error::error("denied", Status::Unauthorized);
        let denied = waiting.outlast(denied, &job, Instant::now()).unwrap_err();
        assert_eq!(denied.message, "denied");

        // Requests that hang spend the window inside one round, which it opened with, and
        // the error says how long that took. Without an operation, no job is cancelled.
        let mut hanging = outage(false);
        let started = Instant::now();
        advance(LIMIT + 6 * SECOND).await;
        let spent = hanging.outlast(unavailable(), &job, started).unwrap_err();
        assert_failure(
            &spent,
            Status::IO,
            &["after 606 s of failed requests; check the job before running this again"],
        );
    });
}
