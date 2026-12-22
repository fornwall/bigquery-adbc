//! The driver-wide result-decode permit, and the progress a query publishes without spending
//! an extra request on it.

use super::*;
use crate::cancellation::UNCANCELLABLE;
use crate::rows::RestRows;
use crate::test_support::http::{capture_requests_responding, job_reference, ok};

#[test]
fn row_pages_wait_for_the_decode_permit() {
    for (poll, row_count) in [(false, 1), (false, 1_024), (true, 1_024)] {
        let count = if poll { 2 } else { 1 };
        let (arrived, wait_for_page) = mpsc::sync_channel(0);
        let (release, released) = mpsc::sync_channel(0);
        let (endpoint, server) = capture_requests_responding(count, move |request| {
            let job = job_reference("project", "decode-job");
            if poll && request.line.starts_with("POST") {
                return Some(ok(
                    json!({"jobComplete": false, "jobReference": job, "statementType": "SELECT"}),
                ));
            }
            if poll {
                assert!(request.path().contains("maxResults=1000&"));
            }
            arrived.send(()).unwrap();
            released.recv().unwrap();
            let rows: Vec<_> = (0..row_count).map(|i| json!({"f":[{"v": i.to_string()}]})).collect();
            Some(ok(json!({
                "jobComplete": true, "jobReference": job,
                "schema": {"fields": [{"name":"value","type":"INTEGER"}]}, "rows": rows
            })))
        });
        let context = execution_with_one_result_worker(&endpoint);
        let runtime = context.runtime.clone();
        let acquire = || runtime.result_conversion_permits.clone().try_acquire_owned().unwrap();
        // Polling must release the first response's permit before requesting the next page.
        let permit = (!poll).then(acquire);
        let execute = thread::spawn(move || {
            let options = StatementQueryOptions::default();
            complete(&context, plan_at(&options, poll.then_some("EU")))
        });
        wait_for_page.recv_timeout(Duration::from_secs(5)).unwrap();
        let permit = permit.unwrap_or_else(acquire);
        release.send(()).unwrap();
        server.served(count);
        thread::sleep(Duration::from_millis(100));
        assert!(!execute.is_finished(), "decoded a page without a permit (poll={poll})");
        drop(permit);
        let rows = execute.join().unwrap().unwrap().rows;
        assert_eq!(rows.iter().map(RestRows::len).sum::<usize>(), row_count);
    }
}

/// A response that carries no rows is decoded without the permit, so a full conversion queue cannot
/// hold up DML. A page BigQuery sends regardless is dropped.
#[test]
fn a_response_without_rows_needs_no_decode_permit() {
    let (endpoint, captured) = capture_requests(vec![ok(json!({
        "jobComplete": true,
        "jobReference": {"projectId":"project","jobId":"query-1","location":"EU"},
        "schema": {"fields":[{"name":"value","type":"INTEGER"}]},
        "rows": [{"f":[{"v":"7"}]}],
        "pageToken": "must-not-be-fetched",
        "statementType": "SELECT"
    }))]);
    let context = execution_with_one_result_worker(&endpoint);
    let permit = context
        .runtime
        .result_conversion_permits
        .clone()
        .try_acquire_owned()
        .unwrap();
    let (finished, completion) = mpsc::channel();
    let execute = thread::spawn(move || {
        let options = StatementQueryOptions::default();
        let plan = metadata_only(plan_at(&options, None));
        finished.send(complete(&context, plan)).unwrap();
    });
    let completed = completion.recv_timeout(Duration::from_secs(5));
    // Released before asserting, so that a query that did wait for the permit ends.
    drop(permit);
    execute.join().unwrap();
    let completed = completed.expect("the query waited for the decode permit").unwrap();

    assert!(completed.schema.is_some());
    assert!(completed.rows.is_empty());
    assert!(completed.page_token.is_empty());
    assert_eq!(captured.served(1)[0].body["maxResults"], 0);
}

#[test]
fn every_response_publishes_its_progress() {
    let (poll_seen, wait_for_poll) = mpsc::sync_channel(0);
    let (release, released) = mpsc::sync_channel(0);
    let job = job_reference("project", "progress-job");
    let mut responses = [
        json!({"jobComplete": false, "jobReference": job, "statementType": "SELECT", "totalBytesProcessed": "17"}),
        json!({"jobComplete": false, "jobReference": job, "totalBytesProcessed": "23"}),
        json!({"jobComplete": true, "jobReference": job, "schema": {"fields": []}, "totalBytesProcessed": "29"}),
    ]
    .into_iter();
    let (endpoint, server) = capture_requests_responding(responses.len(), move |request| {
        if request.line.starts_with("GET") {
            poll_seen.send(()).unwrap();
            released.recv().unwrap();
        }
        responses.next().map(ok)
    });

    let context = ExecutionContext::for_test(&endpoint);
    let progress = Arc::new(ExecutionProgress::default());
    let executing_progress = Arc::clone(&progress);
    let execute = thread::spawn(move || {
        let options = StatementQueryOptions::default();
        complete_reporting(&context, plan(&options), &UNCANCELLABLE, &executing_progress)
    });

    for current in [17.0, 23.0] {
        wait_for_poll.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(progress.current(), current);
        assert_eq!(progress.maximum(), 0.0);
        release.send(()).unwrap();
    }
    let completed = execute.join().unwrap().unwrap();
    assert_eq!(completed.total_bytes_processed, Some(29));
    assert_eq!(progress.current(), 29.0);
    assert_eq!(progress.maximum(), 29.0);

    let requests = server.served(3);
    assert_eq!(requests[0].path(), "/bigquery/v2/projects/project/queries");
    for request in &requests[1..] {
        assert!(
            request
                .path()
                .starts_with("/bigquery/v2/projects/project/queries/progress-job?maxResults=1000&timeoutMs=45000")
        );
    }
}
