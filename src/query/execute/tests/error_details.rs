//! The failed-job retry signal must come from a terminal job resource, never a request error.

use super::*;
use crate::error::DETAIL_JOB_VERDICT;

/// A job that has not finished has not failed, whatever `errorResult` its answer holds.
#[test]
fn only_a_done_job_carries_its_error_reason() {
    for state in ["DONE", "PENDING", "RUNNING", ""] {
        let options = batch();
        let plan = plan(&options);
        let mut responses = vec![about(
            &job_id(&plan),
            json!({"status": {
                "state": state,
                "errorResult": {"reason": "backendError", "message": "primary"},
                "errors": [{"reason": "stopped", "message": "secondary"}]
            }}),
        )];
        let done = state == "DONE";
        if !done {
            responses.push((403, error_body("accessDenied", "poll denied")));
        }
        let staged = responses.len();
        let (endpoint, captured) = capture_requests(responses);
        // No statement type is reported, so the driver leaves any resubmission to the caller.
        let failure = run(&endpoint, plan).unwrap_err();
        captured.served(staged);

        let reason = unique_detail(&failure, DETAIL_JOB_ERROR_REASON);
        assert_eq!(reason, done.then_some(b"backendError".as_slice()), "{state}");
        let verdict = unique_detail(&failure, DETAIL_JOB_VERDICT);
        assert_eq!(verdict, done.then_some(b"failed".as_slice()), "{state}");
        if done {
            let link = "(Query: https://console.cloud.google.com/";
            assert_failure(&failure, Status::IO, &["primary", "secondary", link]);
        } else {
            assert_eq!(failure.status, Status::Unauthorized);
        }
    }
}

#[test]
fn request_errors_never_carry_a_job_error_reason() {
    for options in [StatementQueryOptions::default(), batch()] {
        for (status, reason, attempts) in [
            (403, "accessDenied", 1),
            (503, "backendError", crate::rest::retry::MAX_ATTEMPTS as usize),
        ] {
            let (endpoint, captured) = capture_requests(vec![(status, error_body(reason, "request failed")); attempts]);
            let failure = run(&endpoint, plan(&options)).unwrap_err();
            assert_eq!(unique_detail(&failure, DETAIL_JOB_ERROR_REASON), None, "{failure:?}");
            captured.served(attempts);
        }
    }
}
