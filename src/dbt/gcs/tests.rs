use adbc_core::error::Status;
use adbc_core::{Connection as _, Statement as _};
use serde_json::json;

use crate::BigQueryStatement;
use crate::options::{BigQueryDatabaseOption, BigQueryStatementOption as Key};
use crate::test_support::UNREACHABLE_ENDPOINT;
use crate::test_support::driver::{execute_option_only, test_connection_with};
use crate::test_support::errors::assert_failure;
use crate::test_support::http::{CapturedRequest, capture_requests, error_body, ok};
use crate::test_support::options::set_option;

/// An upload as dbt configures one, the `SELECT 1` placeholder included, to Cloud Storage at
/// `endpoint`. BigQuery points at a closed port, so a query fails rather than reaching the mock.
fn upload(endpoint: &str, content: &str) -> BigQueryStatement {
    let storage = (BigQueryDatabaseOption::GcsEndpoint.into(), endpoint.into());
    let mut statement = test_connection_with(UNREACHABLE_ENDPOINT, [storage])
        .new_statement()
        .unwrap();
    for (option, value) in [
        (Key::WriteGcsBucket, "dbt.python"),
        (Key::WriteGcsObjectName, "analytics/my model.py"),
        (Key::WriteGcsContent, content),
    ] {
        set_option(&mut statement, option, value);
    }
    statement.set_sql_query("SELECT 1").unwrap();
    statement
}

/// The multipart insert of `content` under `request`'s own boundary.
#[track_caller]
fn assert_uploads(request: &CapturedRequest, content: &str) {
    assert_eq!(
        request.line,
        "POST /upload/storage/v1/b/dbt.python/o?uploadType=multipart&name=analytics%2Fmy%20model.py HTTP/1.1"
    );
    let content_type = request.header("content-type").unwrap();
    let boundary = content_type.strip_prefix("multipart/related; boundary=").unwrap();
    assert!(boundary.starts_with("adbc_gcs_"), "{boundary}");
    assert_eq!(
        String::from_utf8_lossy(&request.raw_body),
        format!(
            "--{boundary}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n\
             {{\"bucket\":\"dbt.python\",\"name\":\"analytics/my model.py\"}}\r\n\
             --{boundary}\r\nContent-Type: text/plain; charset=utf-8\r\n\r\n\
             {content}\r\n--{boundary}--\r\n"
        )
    );
}

#[test]
fn a_model_source_is_uploaded_verbatim_in_one_request() {
    const CONTENT: &str = "def model(dbt, session):\n    return session.table(\"raw\")\n";
    let (endpoint, captured) = capture_requests(vec![ok(json!({"kind": "storage#object"}))]);
    assert_eq!(execute_option_only(&mut upload(&endpoint, CONTENT)), (-1, None));
    assert_uploads(&captured.served(1)[0], CONTENT);
}

/// A replay writes the same bytes, so a transient failure resends the upload. Empty content, which
/// leaves the option unset, writes an empty object.
#[test]
fn a_transiently_failed_upload_is_resent() {
    let (endpoint, captured) = capture_requests(vec![
        (503, error_body("backendError", "unavailable")),
        ok(json!({"kind": "storage#object"})),
    ]);
    assert_eq!(upload(&endpoint, "").execute_update().unwrap(), None);
    let requests = captured.served(2);
    assert_uploads(&requests[0], "");
    assert_eq!(requests[0].raw_body, requests[1].raw_body);
}

/// The job that dbt submits next would run what the object held before.
#[test]
fn an_answer_that_is_no_object_is_a_failed_upload() {
    let (endpoint, captured) = capture_requests(vec![ok(json!("sign in to the network"))]);
    let failure = upload(&endpoint, "").execute_update().unwrap_err();
    let expected = ["failed to write Cloud Storage object gs://dbt.python/analytics/my model.py"];
    assert_failure(&failure, Status::InvalidData, &expected);
    captured.served(1);
}
