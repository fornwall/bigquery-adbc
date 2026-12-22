//! `jobs.query`, `jobs.insert`, and the wire invariants of each.

use super::*;

/// A transport failure can lose the response to a `jobs.query` BigQuery accepted; its replay then
/// gets 409 `duplicate` naming the job, whose results the query reads instead of failing.
#[test]
fn a_replayed_query_reads_its_first_attempts_job() {
    let (endpoint, captured) = capture_requests(vec![
        (503, error_body("backendError", "lost")),
        (409, error_body("duplicate", "Already Exists: Job project:EU.job_first")),
        ok(json!({
            "jobComplete": true,
            "jobReference": {"projectId":"project","jobId":"job_first","location":"EU"},
            "schema": {"fields":[{"name":"value","type":"INTEGER"}]},
            "rows": [{"f":[{"v":"7"}]}],
            "totalRows": "1"
        })),
    ]);
    let completed = run(&endpoint, plan(&StatementQueryOptions::default())).unwrap();

    assert_eq!(
        completed.job_reference,
        Some(JobReference::new("project", Some("EU"), "job_first".to_owned()))
    );
    assert_eq!(completed.rows.len(), 1);
    let captured = captured.served(3);
    assert_eq!(captured[0].raw_body, captured[1].raw_body);
    assert!(
        captured[2]
            .path()
            .starts_with("/bigquery/v2/projects/project/queries/job_first?"),
        "{}",
        captured[2].path()
    );
}

/// A partition names its job, and an incomplete query is polled through it.
#[test]
fn a_needed_job_reference_must_be_returned() {
    for (results, complete, expected) in [
        (ResultMode::Job, false, "returned without a job reference"),
        (ResultMode::Job, true, "returned without a job reference"),
        (ResultMode::Rows, false, "no job reference to poll"),
    ] {
        let (endpoint, captured) =
            capture_requests(vec![ok(json!({"jobComplete": complete, "queryId": "jobless-query"}))]);
        let options = StatementQueryOptions::default();
        let plan = QueryPlan {
            results,
            ..plan(&options)
        };
        let failure = run(&endpoint, plan).unwrap_err();

        assert_failure(&failure, Status::InvalidData, &[expected]);
        captured.served(1);
    }
}

#[test]
fn a_dry_run_names_no_job() {
    let (endpoint, captured) = capture_requests(vec![ok(json!({
        "configuration":{"dryRun":true},
        "jobReference":{"projectId":"project","location":"US"},
        "statistics":{"query":{"schema":{"fields":[]},"undeclaredQueryParameters":[]}},
        "status":{"state":"DONE"}
    }))]);
    let completed = run(&endpoint, dry_run_plan(&StatementQueryOptions::default())).unwrap();
    assert!(completed.job_reference.is_none());
    assert!(completed.schema.is_some());
    assert_eq!(completed.undeclared_query_parameters, Some(Vec::new()));

    let captured = captured.served(1);
    assert!(captured[0].path().starts_with("/bigquery/v2/projects/project/jobs"));
    assert!(captured[0].body["jobReference"].get("location").is_none());
    assert_eq!(captured[0].body["configuration"]["dryRun"], true);
}

#[test]
fn an_inserted_job_is_read_by_the_id_it_was_given() {
    let options = StatementQueryOptions {
        priority: QueryPriority::Batch,
        reservation: Some(Arc::from("projects/project/locations/EU/reservations/analytics")),
        ..StatementQueryOptions::default()
    };
    let plan = plan(&options);
    let job_id = job_id(&plan);
    let (endpoint, captured) = capture_requests(vec![
        ok(json!({
            "jobReference":{"projectId":"project","jobId":job_id,"location":"EU"},
            "statistics":{"query":{"statementType":"SELECT","totalBytesBilled":"9"}},
            "status":{"state":"DONE"}
        })),
        ok(json!({
            "jobComplete":true,
            "jobReference":{"projectId":"project","jobId":job_id,"location":"EU"},
            "schema":{"fields":[{"name":"value","type":"INTEGER"}]},
            "rows":[{"f":[{"v":"7"}]}],
            "pageToken":"next-page"
        })),
    ]);
    let completed = run(&endpoint, plan).unwrap();
    assert!(completed.job.is_some());
    assert_eq!(completed.total_bytes_billed, Some(9));
    assert_eq!(completed.rows.len(), 1);
    assert_eq!(completed.page_token, "next-page");

    let captured = captured.served(2);
    assert_eq!(captured[0].body["jobReference"]["jobId"], job_id);
    // A configured location is sent, and every later request carries it.
    assert_eq!(captured[0].body["jobReference"]["location"], "EU");
    assert!(captured[1].path().ends_with("&location=EU"));
    assert_eq!(
        captured[0].body["configuration"]["reservation"],
        "projects/project/locations/EU/reservations/analytics"
    );
    assert!(captured[0].path().starts_with("/bigquery/v2/projects/project/jobs"));
    assert!(
        captured[1]
            .path()
            .contains(&format!("/queries/{job_id}?maxResults=1000&"))
    );
}

#[test]
fn a_running_job_gives_its_session_but_no_cost() {
    let options = StatementQueryOptions {
        priority: QueryPriority::Batch,
        create_session: true,
        ..StatementQueryOptions::default()
    };
    let plan = plan(&options);
    let job_id = job_id(&plan);
    let (endpoint, captured) = capture_requests(vec![
        ok(json!({
            "jobReference":{"projectId":"project","jobId":job_id,"location":"EU"},
            "statistics":{
                "totalBytesProcessed":"1",
                "query":{"statementType":"SELECT"},
                "sessionInfo":{"sessionId":"created-session"}
            },
            "status":{"state":"RUNNING"}
        })),
        ok(json!({
            "jobComplete":true,
            "jobReference":{"projectId":"project","jobId":job_id,"location":"EU"},
            "schema":{"fields":[]},
            "totalBytesProcessed":"2"
        })),
    ]);
    let completed = run(&endpoint, plan).unwrap();

    assert_eq!(completed.session_id(), Some("created-session"));
    assert_eq!(
        completed.total_bytes_processed,
        Some(2),
        "the RUNNING insert's partial costs must not replace the completed poll"
    );
    captured.served(2);
}

#[test]
fn a_dry_run_must_be_done() {
    let (endpoint, captured) = capture_requests(vec![ok(
        json!({"configuration":{"dryRun":true},"status":{"state":"RUNNING"}}),
    )]);
    let failure = run(&endpoint, dry_run_plan(&StatementQueryOptions::default())).unwrap_err();
    assert_eq!(failure.status, Status::InvalidData);
    captured.served(1);
}

/// A job stopped by `bigquery.query.job_timeout` is a TIMEOUT naming the option; a `stopped` job
/// someone cancelled stays CANCELLED.
#[test]
fn a_job_timeout_is_a_timeout_naming_the_option() {
    for (message, expected) in [
        (
            "Job execution was cancelled: Job timed out after 2 sec",
            Status::Timeout,
        ),
        (
            "Job execution was cancelled: User requested cancellation",
            Status::Cancelled,
        ),
    ] {
        let (endpoint, captured) = capture_requests(vec![(499, error_body("stopped", message))]);
        let failure = run(
            &endpoint,
            plan(&StatementQueryOptions {
                job_timeout_ms: 2000,
                ..StatementQueryOptions::default()
            }),
        )
        .unwrap_err();
        let failure = explain_job_timeout(failure, 2000);
        assert_eq!(captured.join().unwrap().len(), 1, "{message}");
        assert_eq!(failure.status, expected, "{message}");
        assert!(
            failure.message.starts_with("BigQuery stopped the query: stopped: "),
            "{}",
            failure.message
        );
        let remedy = "; BigQuery stops a job that runs longer than bigquery.query.job_timeout \
                      (2000 ms)";
        assert_eq!(
            failure.message.ends_with(remedy),
            expected == Status::Timeout,
            "{}",
            failure.message
        );
    }
}
