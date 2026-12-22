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
    ] {
        let (endpoint, captured) = capture_requests(vec![(status, error_body(reason, "late failure"))]);
        let (runtime, client) = job_client(&endpoint);
        let failure = runtime
            .block_on(client.get_query_results(&UNCANCELLABLE, &reference, None, 0, QueryResultsRead::Completion))
            .unwrap_err();
        assert_eq!(captured.join().unwrap().len(), 1, "{reason}");
        assert_eq!(
            failure.message,
            format!("{lead}: {reason}: late failure (HTTP {status})")
        );
        assert_eq!(failure.status, expected, "{reason}");
    }
}

#[test]
fn a_results_read_carries_its_parameters() {
    let (endpoint, captured) = capture_requests(vec![
        (500, error_body("backendError", "later")),
        ok(json!({"jobComplete": true, "rows": []})),
    ]);
    let (runtime, client) = job_client(&endpoint);
    let reference = JobReference::new("billing/project", Some("EU west/1"), "job/id".to_owned());

    runtime
        .block_on(client.get_query_results(
            &UNCANCELLABLE,
            &reference,
            Some("page/token +"),
            10_000,
            QueryResultsRead::Page,
        ))
        .unwrap();

    let captured = captured.served(2);
    for request in captured {
        assert_eq!(
            request.path(),
            "/bigquery/v2/projects/billing%2Fproject/queries/job%2Fid?maxResults=10000&timeoutMs=45000&formatOptions.useInt64Timestamp=true&location=EU%20west%2F1&pageToken=page%2Ftoken%20%2B"
        );
        assert!(request.raw_body.is_empty());
    }
}

/// The child listing asks for the one newest child with full statistics, and retries a transient
/// failure.
#[test]
fn a_scripts_latest_child_is_one_full_job() {
    let (endpoint, captured) = capture_requests(vec![
        (503, error_body("backendError", "later")),
        ok(json!({"jobs": []})),
    ]);
    let (runtime, client) = job_client(&endpoint);
    let reference = JobReference::new("billing/project", Some("EU"), "job/id".to_owned());

    runtime
        .block_on(client.latest_child_job(&UNCANCELLABLE, &reference))
        .unwrap();

    let captured = captured.served(2);
    for request in captured {
        assert_eq!(
            request.path(),
            "/bigquery/v2/projects/billing%2Fproject/jobs?parentJobId=job%2Fid&maxResults=1&projection=full"
        );
    }
}

/// A job poll retries a quota failure as it does a 5xx, and a 404 as a job not yet visible, so a
/// load, copy, or python model survives the same rate-limit episode as a concurrent query.
#[test]
fn a_job_poll_retries_a_quota_and_a_missing_job() {
    let throttled = || (429, error_body("rateLimitExceeded", "slow down"));
    let reference = JobReference::new("billing/project", Some("EU"), "polled".to_owned());
    let (endpoint, captured) = capture_requests(vec![
        throttled(),
        (403, error_body("quotaExceeded", "over quota")),
        (404, error_body("notFound", "not visible")),
        ok(json!({"status":{"state":"DONE"}})),
    ]);
    let (runtime, polling) = job_client(&endpoint);

    runtime
        .block_on(polling.poll_job(&UNCANCELLABLE, &reference, "copy"))
        .unwrap();

    let captured = captured.served(4);
    for request in &captured {
        assert!(
            request
                .line
                .starts_with("GET /bigquery/v2/projects/billing%2Fproject/jobs/polled?location=EU "),
            "{}",
            request.line
        );
    }

    // The last attempt's failure is reported.
    let budget = MAX_ATTEMPTS;
    let (throttled_endpoint, captured) = capture_requests(std::iter::repeat_with(throttled).take(budget).collect());
    let (runtime, throttled_polling) = job_client(&throttled_endpoint);

    let failure = runtime
        .block_on(throttled_polling.poll_job(&UNCANCELLABLE, &reference, "copy"))
        .unwrap_err();

    assert_failure(&failure, Status::IO, &["rateLimitExceeded: slow down"]);
    captured.served(budget);
}

/// Every cancel attempt, retries included, addresses the exact job by project, ID, and location
/// with the framed empty body BigQuery requires. An accepted cancel sends one request
/// (`AdbcStatementCancel` blocks on this loop); a transient failure repeats the identical request.
#[test]
fn every_cancel_attempt_is_a_framed_empty_post() {
    let accepted = || ok(json!({"job": {}}));
    let unavailable = || (500, error_body("backendError", "later"));
    for (staged, attempts) in [(vec![accepted()], 1), (vec![unavailable(), accepted()], 2)] {
        let (endpoint, captured) = capture_requests(staged);
        let (runtime, client) = job_client(&endpoint);
        let reference = JobReference::new("billing/project", Some("EU"), "job/one".to_owned());

        runtime.block_on(client.cancel_job(&reference, "query")).unwrap();

        let captured = captured.join().unwrap();
        assert_eq!(
            captured.len(),
            attempts,
            "a cancel issues one request per staged rejection and no more"
        );
        for request in captured {
            assert_eq!(
                request.path(),
                "/bigquery/v2/projects/billing%2Fproject/jobs/job%2Fone/cancel?location=EU"
            );
            assert!(request.line.starts_with("POST "));
            assert_eq!(request.header("content-length"), Some("0"));
            assert!(request.raw_body.is_empty());
        }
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
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
        .block_on(async {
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
