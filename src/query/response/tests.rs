use adbc_core::error::Status;

use super::*;
use crate::rest::json::decode_json;
use crate::test_support::errors::assert_message_omits;
use serde_json::json;

#[test]
fn a_poll_keeps_what_it_omits() {
    let mut complete = QueryResponse::decode(
        br#"{
            "jobComplete": false,
            "errors": [{"reason": "stopped"}],
            "pageToken": "stale",
            "queryId": "query-id",
            "jobReference": {"projectId":"p","jobId":"j"},
            "statementType": "SCRIPT",
            "totalBytesBilled": "11",
            "totalSlotMs": "12",
            "sessionInfo": {"sessionId":"session"}
        }"#,
        "initial response",
    )
    .unwrap();
    let poll = QueryResponse::decode(
        br#"{
            "jobComplete": true,
            "totalRows": "1",
            "totalBytesProcessed": "10",
            "schema": {"fields":[]},
            "rows": []
        }"#,
        "poll response",
    )
    .unwrap();
    complete.rows_exceed_rest = true;
    complete.absorb(poll);
    assert_eq!(complete.query_id, "query-id");
    assert_eq!(complete.statement_type, "SCRIPT");
    assert_eq!(complete.job_reference.as_ref().unwrap().job_id, "j");
    assert_eq!(complete.total_bytes_billed, Some(11));
    assert_eq!(complete.total_slot_ms, Some(12));
    assert_eq!(complete.total_bytes_processed, Some(10));
    assert_eq!(complete.session_id(), Some("session"));
    assert!(complete.rows_exceed_rest);
    // Completion, errors and the page are the latest response's alone.
    assert!(complete.job_complete && complete.errors.is_empty() && complete.page_token.is_empty());
}

#[test]
fn a_job_response_reads_what_the_driver_uses() {
    let response = decode_json::<JobResponse>(
        br#"{
            "jobReference":{"projectId":"p","jobId":"j","location":"us"},
            "configuration":{"dryRun":true,"query":{"destinationTable":{"projectId":"p","datasetId":"d","tableId":"t"}}},
            "statistics":{
                "totalBytesProcessed":"21",
                "totalSlotMs":22,
                "sessionInfo":{"sessionId":"s"},
                "query":{
                    "statementType":"SELECT",
                    "totalBytesBilled":"23",
                    "numDmlAffectedRows":"24",
                    "schema":{"fields":[]},
                    "undeclaredQueryParameters":[]
                }
            },
            "status":{"state":"DONE"}
        }"#,
        "job response",
    )
    .unwrap();
    let mut complete = QueryResponse::default();
    complete.absorb_job(response);
    assert_eq!(complete.total_bytes_processed, Some(21));
    assert_eq!(complete.total_slot_ms, Some(22));
    assert_eq!(complete.total_bytes_billed, Some(23));
    assert_eq!(complete.num_dml_affected_rows, Some(24));
    assert_eq!(complete.statement_type, "SELECT");
    assert_eq!(complete.session_id(), Some("s"));
    assert!(complete.schema.is_some());
    assert!(complete.job.unwrap().destination_table().is_some());
}

#[test]
fn malformed_response_fields_do_not_echo_values() {
    let secret = "private-response-value";
    for body in [
        format!(r#"{{"totalBytesProcessed":"{secret}"}}"#),
        format!(r#"{{"jobComplete":"{secret}"}}"#),
        format!(r#"{{"jobReference":"{secret}"}}"#),
        format!(r#"{{"rows":[{{"f":"{secret}"}}]}}"#),
    ] {
        let failure = QueryResponse::decode(body.as_bytes(), "query response").unwrap_err();
        assert_eq!(failure.status, Status::InvalidData);
        assert!(
            failure.message.starts_with("failed to decode query response: "),
            "{}",
            failure.message,
        );
        assert_message_omits(&failure, &[secret]);
    }
}

/// Only `errorResult` marks a job failed (`errors` may hold warnings alone), and it is put first,
/// whatever else `status.errors` holds, with its repeat there dropped.
#[test]
fn terminal_errors_lead_with_the_error_result() {
    let timed_out = json!({"reason": "stopped", "message": "Job timed out"});
    for (mut status, expected) in [
        (json!({"errors": [{"reason": "warning"}]}), None),
        (
            json!({"errorResult": {"reason": "invalidQuery"}}),
            Some(vec!["invalidQuery"]),
        ),
        (
            json!({
                "errorResult": {"reason": "backendError"},
                "errors": [{"message": "Job execution was cancelled"}, {"reason": "warning"}]
            }),
            Some(vec!["backendError", "", "warning"]),
        ),
        (
            json!({
                "errorResult": timed_out,
                "errors": [{"message": "secondary failure"}, timed_out]
            }),
            Some(vec!["stopped", ""]),
        ),
    ] {
        status["state"] = json!("DONE");
        let body = serde_json::to_vec(&json!({"status": status})).unwrap();
        let mut response = decode_json::<JobResponse>(&body, "job response").unwrap();
        let errors = response.take_terminal_errors();
        let reasons = errors
            .as_ref()
            .map(|errors| errors.iter().map(|error| error.reason.as_str()).collect());
        assert_eq!(reasons, expected, "{status}");
    }
}

#[test]
fn a_poll_keeps_the_jobs_location_and_id() {
    let expected = JobReference::new("p", Some("EU"), "j".to_owned());
    let confirm = |body: &str| {
        let poll = QueryResponse::decode(body.as_bytes(), "poll").unwrap();
        poll.confirm_polled_job(&expected)
    };
    assert_eq!(
        confirm(r#"{"jobReference":{"projectId":"p","jobId":"j"}}"#).unwrap(),
        expected
    );
    let mismatch = confirm(r#"{"jobReference":{"projectId":"p","jobId":"other","location":"EU"}}"#);
    assert_eq!(mismatch.unwrap_err().status, Status::InvalidData);
}

/// BigQuery omits the list when a dry run finds no parameters, so it is empty rather than unknown
/// where there are query statistics, unless an earlier answer had one.
#[test]
fn omitted_parameters_are_empty_only_with_statistics() {
    let listed =
        r#"{"statistics":{"query":{"undeclaredQueryParameters":[{"name":"value","parameterType":{"type":"INT64"}}]}}}"#;
    let omitted = r#"{"statistics":{"query":{}}}"#;
    for (jobs, expected) in [
        (vec!["{}"], None),
        (vec![r#"{"statistics":{}}"#], None),
        (vec![omitted], Some(0)),
        (vec![listed, omitted], Some(1)),
    ] {
        let mut complete = QueryResponse {
            job_complete: true,
            ..QueryResponse::default()
        };
        for job in &jobs {
            complete.absorb_job(decode_json(job.as_bytes(), "parameter discovery").unwrap());
        }
        let parameters = complete.undeclared_query_parameters.as_ref().map(Vec::len);
        assert_eq!(parameters, expected, "{jobs:?}");
    }
}

#[test]
fn a_described_schema_carries_the_reported_statistics() {
    let described = |metadata: &QueryResponse| metadata.described_schema().unwrap();
    let metadata = QueryResponse {
        query_id: "query-id".to_owned(),
        statement_type: "UPDATE".to_owned(),
        total_bytes_billed: Some(11),
        total_bytes_processed: Some(12),
        total_slot_ms: Some(13),
        num_dml_affected_rows: Some(14),
        ..QueryResponse::default()
    };
    let schema = described(&metadata);
    for (key, expected) in [
        ("BIGQUERY:query_id", "query-id"),
        ("BIGQUERY:statistics:query:statement_type", "UPDATE"),
        ("BIGQUERY:Statistics:Query:StatementType", "UPDATE"),
        ("BIGQUERY:statistics:query:total_bytes_billed", "11"),
        ("BIGQUERY:Statistics:Query:TotalBytesBilled", "11"),
        ("BIGQUERY:statistics:query:total_bytes_processed", "12"),
        ("BIGQUERY:Statistics:Query:TotalBytesProcessed", "12"),
        ("BIGQUERY:statistics:total_bytes_processed", "12"),
        ("BIGQUERY:Statistics:TotalBytesProcessed", "12"),
        ("BIGQUERY:statistics:query:slot_millis", "13"),
        ("BIGQUERY:Statistics:Query:SlotMillis", "13"),
        ("BIGQUERY:statistics:query:num_dml_affected_rows", "14"),
        ("BIGQUERY:Statistics:Query:NumDMLAffectedRows", "14"),
    ] {
        assert_eq!(schema.metadata()[key], expected, "{key}");
    }
    assert_eq!(schema.metadata().len(), metadata::JOB_KEYS.len());
    for key in metadata::JOB_KEYS {
        assert!(schema.metadata().contains_key(key), "missing {key}");
    }

    // An unreported statistic has no key, unlike a reported zero.
    assert!(described(&QueryResponse::default()).metadata().is_empty());
    let zero = described(&QueryResponse {
        num_dml_affected_rows: Some(0),
        ..QueryResponse::default()
    });
    assert_eq!(zero.metadata().len(), 2);
    assert_eq!(zero.metadata()[metadata::NUM_DML_AFFECTED_ROWS], "0");
}

#[test]
fn only_a_select_must_have_a_result_schema() {
    let schema_of = |statement_type: &str| {
        QueryResponse {
            statement_type: statement_type.to_owned(),
            ..QueryResponse::default()
        }
        .result_schema()
    };
    assert_eq!(schema_of("SELECT").unwrap_err().status, Status::InvalidData);
    for statement_type in ["UPDATE", "SCRIPT", ""] {
        assert!(schema_of(statement_type).unwrap().fields().is_empty());
    }
}
