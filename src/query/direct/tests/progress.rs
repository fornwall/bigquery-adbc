//! The driver-wide result-decode permit, and the progress a query publishes without spending
//! an extra request on it.

use super::*;
use crate::test_support::http::{capture_requests_responding, job_reference, ok};

#[test]
fn initial_and_polled_row_pages_wait_for_the_decode_permit() {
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
                assert!(request.path().contains("maxResults=100000"));
            }
            arrived.send(()).unwrap();
            released.recv().unwrap();
            let rows: Vec<_> = (0..row_count)
                .map(|i| json!({"f":[{"v": i.to_string()}]}))
                .collect();
            Some(ok(json!({
                "jobComplete": true, "jobReference": job,
                "schema": {"fields": [{"name":"value","type":"INTEGER"}]}, "rows": rows
            })))
        });
        let (runtime, client) = client_with_one_result_worker(&endpoint);
        let acquire = || {
            runtime
                .result_conversion_permits()
                .try_acquire_owned()
                .unwrap()
        };
        // Polling must release the first response's permit before requesting the next page.
        let permit = (!poll).then(acquire);
        let worker = runtime.clone();
        let execute = thread::spawn(move || {
            complete(
                &worker,
                &client,
                plan_at(StatementQueryOptions::default(), poll.then_some("EU")),
                QueryResultMode::Rows,
                "test",
            )
        });
        wait_for_page.recv_timeout(Duration::from_secs(5)).unwrap();
        let permit = permit.unwrap_or_else(acquire);
        release.send(()).unwrap();
        server.served(count);
        thread::sleep(Duration::from_millis(100));
        assert!(
            !execute.is_finished(),
            "decoded a page without a permit (poll={poll})"
        );
        drop(permit);
        assert_eq!(execute.join().unwrap().unwrap().page.rows.len(), row_count);
    }
}

#[test]
fn natural_query_responses_publish_progress_without_an_extra_request() {
    let (poll_seen, wait_for_poll) = mpsc::sync_channel(0);
    let (release, released) = mpsc::sync_channel(0);
    let job = job_reference("project", "progress-job");
    let mut responses = [
        json!({"jobComplete": false, "jobReference": job, "statementType": "SELECT", "totalBytesProcessed": "17"}),
        json!({"jobComplete": false, "jobReference": job, "totalBytesProcessed": "23"}),
        json!({"jobComplete": true, "jobReference": job, "schema": {"fields": []}, "totalBytesProcessed": "29"}),
    ].into_iter();
    let (endpoint, server) = capture_requests_responding(responses.len(), move |request| {
        if request.line.starts_with("GET") {
            poll_seen.send(()).unwrap();
            released.recv().unwrap();
        }
        responses.next().map(ok)
    });

    let (runtime, client) = job_client(&endpoint);
    let progress = Arc::new(ExecutionProgress::default());
    let executing_progress = Arc::clone(&progress);
    let execute = thread::spawn(move || {
        runtime
            .block_on(complete_query_with_progress(
                &runtime,
                &client,
                &mut plan(StatementQueryOptions::default()),
                QueryResultMode::Rows,
                None,
                Some(&executing_progress),
                "test",
            ))
            .map_err(|failure| failure.into_error("test"))
    });

    for current in [17.0, 23.0] {
        wait_for_poll.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(progress.current(), current);
        assert_eq!(progress.maximum(), 0.0);
        release.send(()).unwrap();
    }
    let completed = execute.join().unwrap().unwrap();
    assert_eq!(completed.metadata.total_bytes_processed, Some(29));
    assert_eq!(progress.current(), 29.0);
    assert_eq!(progress.maximum(), 29.0);

    let requests = server.served(3);
    assert_eq!(requests[0].path(), "/bigquery/v2/projects/project/queries");
    for request in &requests[1..] {
        assert!(request.path().starts_with(
            "/bigquery/v2/projects/project/queries/progress-job?maxResults=100000&timeoutMs=45000"
        ));
    }
}
