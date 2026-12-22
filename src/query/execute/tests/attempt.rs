//! `jobs.query`, `jobs.insert`, and the wire invariants of each.

use super::*;

/// A partition names its job, and an incomplete query is polled through it. BigQuery took the
/// statement of every answer here, so it may have run.
#[test]
fn an_unusable_query_answer_is_an_error() {
    let jobless = |complete: bool| json!({"jobComplete": complete, "queryId": "jobless-query"});
    let unnamed = "returned without a job reference";
    for (results, answer, expected) in [
        (ResultMode::Job, jobless(false), unnamed),
        (ResultMode::Job, jobless(true), unnamed),
        (ResultMode::Rows, jobless(false), "no job reference to poll"),
        (
            ResultMode::Rows,
            json!({"jobComplete": true, "jobReference": {"projectId": "elsewhere", "jobId": "job"}}),
            "elsewhere",
        ),
        (ResultMode::Rows, json!("not a response"), "jobs.query response"),
    ] {
        let (endpoint, captured) = capture_requests(vec![ok(answer)]);
        let options = StatementQueryOptions::default();
        let plan = QueryPlan {
            results,
            ..plan(&options)
        };
        let failure = run(&endpoint, plan).unwrap_err();

        assert_failure(&failure, Status::InvalidData, &[expected, "may still have run"]);
        captured.served(1);
    }
}

/// A dry run has no job to name or to wait for, so its failure carries no verdict on one, and an
/// answer that is not final describes nothing.
#[test]
fn a_dry_run_names_no_job() {
    let dry_run = |answer: serde_json::Value| {
        let (endpoint, captured) = capture_requests(vec![ok(answer)]);
        let outcome = run(&endpoint, dry_run_plan(&StatementQueryOptions::default()));
        (outcome, captured.served(1).remove(0))
    };
    let (completed, request) = dry_run(json!({
        "configuration": {"dryRun": true},
        "jobReference": {"projectId": "project", "location": "US"},
        "statistics": {"query": {"schema": {"fields": []}, "undeclaredQueryParameters": []}},
        "status": {"state": "DONE"}
    }));
    let completed = completed.unwrap();
    assert!(completed.job_reference.is_none());
    assert!(completed.schema.is_some());
    assert_eq!(completed.undeclared_query_parameters, Some(Vec::new()));
    assert!(request.path().starts_with("/bigquery/v2/projects/project/jobs"));
    assert!(request.body["jobReference"].get("location").is_none());
    assert_eq!(request.body["configuration"]["dryRun"], true);

    let (unfinished, _) = dry_run(json!({"status": {"state": "RUNNING"}}));
    assert_eq!(unfinished.unwrap_err().status, Status::InvalidData);

    let (failed, _) = dry_run(json!({"status": {"state": "DONE", "errorResult": {"reason": "invalidQuery"}}}));
    let failure = failed.unwrap_err();
    assert_eq!(failure.status, Status::InvalidArguments);
    assert_eq!(unique_detail(&failure, DETAIL_JOB_ERROR_REASON), None);
}

#[test]
fn an_inserted_job_is_read_by_the_id_it_was_given() {
    let reservation = "projects/project/locations/EU/reservations/analytics";
    let options = StatementQueryOptions {
        reservation: Some(Arc::from(reservation)),
        ..batch()
    };
    let plan = plan(&options);
    let job_id = job_id(&plan);
    let (endpoint, captured) = capture_requests(vec![
        about(
            &job_id,
            json!({
                "statistics": {"query": {"statementType": "SELECT", "totalBytesBilled": "9"}},
                "status": {"state": "DONE"}
            }),
        ),
        about(
            &job_id,
            json!({"jobComplete": true, "rows": [{"f": [{"v": "7"}]}], "pageToken": "next-page"}),
        ),
    ]);
    let completed = run(&endpoint, plan).unwrap();
    assert!(completed.job.is_some());
    assert_eq!(completed.total_bytes_billed, Some(9));
    assert_eq!(completed.rows.len(), 1);
    assert_eq!(completed.page_token, "next-page");

    let captured = captured.served(2);
    assert!(captured[0].path().starts_with("/bigquery/v2/projects/project/jobs"));
    assert_eq!(captured[0].body["jobReference"], job_reference("project", &job_id));
    assert_eq!(captured[0].body["configuration"]["reservation"], reservation);
    let poll = captured[1].path();
    assert!(poll.contains(&format!("/queries/{job_id}?maxResults=1000&")), "{poll}");
    assert!(poll.ends_with("&location=EU"), "{poll}");
}

#[test]
fn a_running_job_gives_its_session_but_no_cost() {
    let options = StatementQueryOptions {
        create_session: true,
        ..batch()
    };
    let plan = plan(&options);
    let job_id = job_id(&plan);
    let (endpoint, captured) = capture_requests(vec![
        about(
            &job_id,
            json!({
                "statistics": {
                    "totalBytesProcessed": "1",
                    "query": {"statementType": "SELECT"},
                    "sessionInfo": {"sessionId": "created-session"}
                },
                "status": {"state": "RUNNING"}
            }),
        ),
        about(&job_id, json!({"jobComplete": true, "totalBytesProcessed": "2"})),
    ]);
    let completed = run(&endpoint, plan).unwrap();

    assert_eq!(completed.session_id(), Some("created-session"));
    assert_eq!(completed.total_bytes_processed, Some(2));
    captured.served(2);
}

/// A job stopped by `bigquery.query.job_timeout` is a TIMEOUT naming the option; a `stopped` job
/// someone cancelled stays CANCELLED.
#[test]
fn a_job_timeout_is_a_timeout_naming_the_option() {
    for (message, expected) in [
        ("Job timed out after 2 sec", Status::Timeout),
        ("User requested cancellation", Status::Cancelled),
    ] {
        let message = format!("Job execution was cancelled: {message}");
        let (endpoint, captured) = capture_requests(vec![(499, error_body("stopped", &message))]);
        let options = StatementQueryOptions {
            job_timeout_ms: 2000,
            ..StatementQueryOptions::default()
        };
        let failure = explain_job_timeout(run(&endpoint, plan(&options)).unwrap_err(), 2000);
        captured.served(1);
        assert_failure(&failure, expected, &["BigQuery stopped the query: stopped: "]);
        let remedy = "; BigQuery stops a job that runs longer than bigquery.query.job_timeout (2000 ms)";
        assert_eq!(
            failure.message.ends_with(remedy),
            expected == Status::Timeout,
            "{failure}"
        );
    }
}
