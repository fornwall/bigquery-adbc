//! The failed-job retry signal must come from a terminal job resource, never a request error.

use super::*;
use crate::error::{DETAIL_JOB_ERROR_REASON, DETAIL_JOB_VERDICT};

fn detail<'a>(failure: &'a Error, key: &str) -> Option<&'a [u8]> {
    let mut matching = failure
        .details
        .iter()
        .flatten()
        .filter(|(name, _)| name == key);
    let value = matching.next().map(|(_, value)| value.as_slice());
    assert!(matching.next().is_none(), "duplicate {key}: {failure:?}");
    value
}

#[test]
fn a_failed_insert_carries_the_authoritative_job_error_reason() {
    let plan = plan(StatementQueryOptions {
        priority: BigQueryQueryPriority::Batch,
        ..StatementQueryOptions::default()
    });
    let (endpoint, captured) = capture_requests(vec![ok(json!({
        "jobReference": {"projectId": "project", "jobId": plan.job_id(), "location": "EU"},
        "status": {
            "state": "DONE",
            "errorResult": {"reason": "backendError", "message": "primary"},
            "errors": [{"reason": "stopped", "message": "secondary"}]
        }
    }))]);
    // No statement type is reported, so the driver leaves any resubmission to the caller.
    let failure = run(&endpoint, plan).unwrap_err();

    assert_eq!(
        detail(&failure, DETAIL_JOB_ERROR_REASON),
        Some(b"backendError".as_slice())
    );
    assert_eq!(
        detail(&failure, DETAIL_JOB_VERDICT),
        Some(b"failed".as_slice())
    );
    assert_failure(
        &failure,
        Status::IO,
        &[
            "primary",
            "secondary",
            "(Query: https://console.cloud.google.com/",
        ],
    );
    captured.served(1);
}

#[test]
fn request_errors_never_carry_a_job_error_reason() {
    for priority in [
        BigQueryQueryPriority::Interactive,
        BigQueryQueryPriority::Batch,
    ] {
        for (status, reason, attempts) in [
            (403, "accessDenied", 1),
            (
                503,
                "backendError",
                crate::rest::retry::MAX_ATTEMPTS as usize,
            ),
        ] {
            let (endpoint, captured) =
                capture_requests(vec![
                    (status, error_body(reason, "request failed"));
                    attempts
                ]);
            let failure = run(
                &endpoint,
                plan(StatementQueryOptions {
                    priority,
                    ..StatementQueryOptions::default()
                }),
            )
            .unwrap_err();

            assert_eq!(
                detail(&failure, DETAIL_JOB_ERROR_REASON),
                None,
                "{failure:?}"
            );
            captured.served(attempts);
        }
    }
}

#[test]
fn query_results_need_a_done_and_failed_job_to_carry_a_job_error_reason() {
    for (state, expected) in [
        ("DONE", Some(b"invalidQuery".as_slice())),
        ("RUNNING", None),
        ("", None),
    ] {
        let reference = json!({"projectId": "project", "jobId": "job", "location": "EU"});
        let (endpoint, captured) = capture_requests(vec![
            ok(json!({
                "jobComplete": true,
                "jobReference": reference,
                "errors": [{"reason": "backendError", "message": "unverified"}]
            })),
            ok(json!({
                "jobReference": reference,
                "status": {
                    "state": state,
                    "errorResult": {"reason": "invalidQuery", "message": "authoritative"},
                    "errors": [{"reason": "backendError", "message": "secondary"}]
                }
            })),
        ]);
        let failure = run(&endpoint, plan(StatementQueryOptions::default())).unwrap_err();

        assert_eq!(
            detail(&failure, DETAIL_JOB_ERROR_REASON),
            expected,
            "{state}: {failure:?}"
        );
        assert_eq!(
            detail(&failure, DETAIL_JOB_VERDICT),
            expected.map(|_| b"failed".as_slice()),
            "{state}: {failure:?}"
        );
        captured.served(2);
    }
}

#[test]
fn an_insert_error_result_before_done_is_polled_without_a_job_failure_tag() {
    for state in ["PENDING", "RUNNING", ""] {
        let plan = plan(StatementQueryOptions {
            priority: BigQueryQueryPriority::Batch,
            ..StatementQueryOptions::default()
        });
        let (endpoint, captured) = capture_requests(vec![
            ok(json!({
                "jobReference": {"projectId": "project", "jobId": plan.job_id(), "location": "EU"},
                "status": {"state": state, "errorResult": {"reason": "backendError"}}
            })),
            (403, error_body("accessDenied", "poll denied")),
        ]);
        let failure = run(&endpoint, plan).unwrap_err();

        assert_eq!(failure.status, Status::Unauthorized);
        assert_eq!(detail(&failure, DETAIL_JOB_ERROR_REASON), None);
        assert_eq!(detail(&failure, DETAIL_JOB_VERDICT), None);
        captured.served(2);
    }
}

#[test]
fn a_failed_dry_run_does_not_claim_a_durable_job_failed() {
    let (endpoint, captured) = capture_requests(vec![ok(json!({
        "status": {"state": "DONE", "errorResult": {"reason": "invalidQuery"}}
    }))]);
    let failure = run(
        &endpoint,
        plan(StatementQueryOptions {
            dry_run: true,
            ..StatementQueryOptions::default()
        }),
    )
    .unwrap_err();

    assert_eq!(failure.status, Status::InvalidArguments);
    assert_eq!(detail(&failure, DETAIL_JOB_ERROR_REASON), None);
    captured.served(1);
}
