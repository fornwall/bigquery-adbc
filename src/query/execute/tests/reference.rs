//! The job reference a response names, the location it is bound to, and the
//! job link a failure carries.

use super::*;
use crate::query::response::QueryResponse;
use crate::test_support::errors::assert_message_omits;

/// Whether the query fails at once or when its job is polled, only a failure that a job is known for
/// links to it, once, where BigQuery says that it runs.
#[test]
fn a_failure_after_submission_links_to_its_job() {
    const LINK: &str =
        " (Query: https://console.cloud.google.com/bigquery?project=project&j=bq:us-central1:job&page=queryresults)";
    let reference = json!({"projectId": "project", "jobId": "job", "location": "us-central1"});
    let error = json!({"reason": "invalidQuery", "message": "division by zero", "location": "query"});
    let failed = [
        ok(json!({"jobComplete": true, "jobReference": reference, "errors": [error]})),
        ok(json!({"jobReference": reference, "status": {"state": "DONE", "errorResult": error}})),
    ];
    let denied = [(403, error_body("accessDenied", "access denied"))];
    for polled in [false, true] {
        let after_submission = |answers: &[(u16, serde_json::Value)]| {
            let mut responses = Vec::new();
            if polled {
                responses.push(ok(json!({"jobComplete": false, "jobReference": reference})));
            }
            responses.extend_from_slice(answers);
            let staged = responses.len();
            let (endpoint, captured) = capture_requests(responses);
            let failure = run(&endpoint, plan_at(&StatementQueryOptions::default(), None)).unwrap_err();
            captured.served(staged);
            failure
        };
        let failure = after_submission(&failed);
        let message = "invalidQuery: division by zero (field: query)";
        assert_failure(&failure, Status::InvalidArguments, &[message]);
        assert_eq!(failure.sqlstate, b"42000".map(|byte| byte.cast_signed()));
        assert!(failure.message.ends_with(LINK), "{failure}");
        assert_eq!(failure.message.matches("https://").count(), 1);

        let failure = after_submission(&denied);
        assert_failure(&failure, Status::Unauthorized, &["access denied"]);
        if polled {
            assert!(failure.message.ends_with(LINK), "{failure}");
        } else {
            assert_message_omits(&failure, &["https://"]);
        }
    }
}

/// Later requests address a job as BigQuery last named it: by the location it returned (`US`), not
/// the configured one (`us`), and by a project ID where a project number was configured. Only
/// `jobs.query` and `jobs.getQueryResults` resolve the number; `jobs.insert` echoes it.
#[test]
fn both_routes_use_the_reference_bigquery_returns() {
    for options in [StatementQueryOptions::default(), batch()] {
        let mut plan = plan_at(&options, Some("us"));
        plan.project_id = "123456789";
        let inserted = (options.priority == QueryPriority::Batch).then(|| job_id(&plan));
        let job_id = inserted.as_deref().unwrap_or("query-job");
        let named = |project: &str| json!({"projectId": project, "jobId": job_id, "location": "US"});

        let mut responses = Vec::new();
        if inserted.is_some() {
            responses.push(ok(
                json!({"jobReference": named("123456789"), "status": {"state": "RUNNING"}}),
            ));
        }
        let canonical = named("canonical-project");
        responses.extend([
            ok(json!({"jobComplete": false, "jobReference": canonical})),
            ok(json!({"jobComplete": true, "jobReference": canonical})),
        ]);
        let (endpoint, captured) = capture_requests(responses);
        let completed = run(&endpoint, plan).unwrap();
        assert_eq!(
            completed.job_reference.unwrap(),
            JobReference::new("canonical-project", Some("US"), job_id.to_owned())
        );

        let poll = |project: &str| {
            format!(
                "/bigquery/v2/projects/{project}/queries/{job_id}?maxResults=1000&timeoutMs=45000&formatOptions.useInt64Timestamp=true&location=US"
            )
        };
        let captured = captured.join().unwrap();
        let paths = captured.iter().map(CapturedRequest::path).collect::<Vec<_>>();
        if inserted.is_some() {
            let insert = "/bigquery/v2/projects/123456789/jobs";
            assert_eq!(paths, [insert, &poll("123456789"), &poll("canonical-project")]);
            assert_eq!(captured[0].body["jobReference"]["location"], "us");
        } else {
            let query = "/bigquery/v2/projects/123456789/queries";
            assert_eq!(paths, [query, &poll("canonical-project")]);
            assert_eq!(captured[0].body["location"], "us");
        }
    }
}

#[test]
fn a_query_answer_must_name_the_requested_project() {
    let confirm = |reference: serde_json::Value, location| {
        let (_, body) = ok(json!({"jobComplete": false, "jobReference": reference}));
        let mut response = QueryResponse::decode(body.to_string().as_bytes(), "response").unwrap();
        response.confirm_submitted_job("project", location)?;
        Ok::<_, Error>(response.job_reference.unwrap().location)
    };
    let unplaced = confirm(json!({"projectId": "project", "jobId": "job"}), None);
    assert_eq!(unplaced.unwrap(), None);
    let foreign = confirm(job_reference("other", "job"), Some("EU"));
    assert_eq!(foreign.unwrap_err().status, Status::InvalidData);
}
