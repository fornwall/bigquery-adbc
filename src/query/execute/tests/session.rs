//! The one named `BEGIN TRANSACTION` job that creates a transaction's session and begins the
//! transaction in it.

use super::*;
use crate::test_support::http::{capture_requests_responding, ok};

/// Begins a transaction in a new session at `endpoint`, in `location`.
fn begin_in_new_session_at(endpoint: &str, location: Option<&str>) -> Result<Arc<str>> {
    crate::query::begin_in_new_session(&ExecutionContext {
        location: location.map(Arc::from),
        ..ExecutionContext::for_test(endpoint)
    })
}

/// One `BEGIN` job creates the session: its RUNNING answer already names the session and the
/// statement, so the poll that completes it is the only other request. Without a location, the
/// job runs where BigQuery places it, and the poll goes there.
#[test]
fn one_job_creates_the_session_and_transaction() {
    for location in [Some("EU"), None] {
        let placed = location.unwrap_or("US");
        let mut index = 0;
        let (endpoint, captured) = capture_requests_responding(2, move |request| {
            index += 1;
            if index > 1 {
                return Some(completed_poll(request, placed));
            }
            let mut reference = request.body["jobReference"].clone();
            reference["location"] = json!(placed);
            Some(ok(json!({
                "jobReference": reference,
                "status": {"state": "RUNNING"},
                "statistics": {
                    "query": {"statementType": "BEGIN_TRANSACTION"},
                    "sessionInfo": {"sessionId": "session-created"}
                }
            })))
        });
        let session = begin_in_new_session_at(&endpoint, location).unwrap();
        assert_eq!(&*session, "session-created", "{location:?}");

        let captured = captured.served(2);
        let insert = &captured[0];
        assert!(
            insert.line.starts_with("POST /bigquery/v2/projects/project/jobs"),
            "{}",
            insert.line
        );
        let query = &insert.body["configuration"]["query"];
        assert_eq!(query["query"], "BEGIN TRANSACTION");
        assert_eq!(query["createSession"], true);
        assert!(query["connectionProperties"].is_null(), "{query}");
        assert_eq!(insert.body["jobReference"]["location"].as_str(), location);
        let poll = captured[1].path();
        assert!(poll.contains(&format!("location={placed}")), "{poll}");
    }
}
