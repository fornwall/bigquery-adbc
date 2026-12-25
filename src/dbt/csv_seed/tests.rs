use std::collections::BTreeMap;
use std::fs::File;
use std::sync::Arc;
use std::time::SystemTime;

use adbc_core::error::{Result, Status};
use adbc_core::{CancelHandle as _, Optionable as _, Statement as _};
use arrow_schema::{DataType, Field, Schema};
use serde_json::{Value as JsonValue, json};

use super::{build_load_request, open_seed, submit_csv_load};
use crate::cancellation::{Cancellation, Operation, OperationCancelHandle};
use crate::error::{DETAIL_JOB_ID, DETAIL_JOB_VERDICT};
use crate::options::{BigQueryStatementOption as Key, CreateDisposition, WriteDisposition};
use crate::query::{QualifiedTableName, StatementQueryOptions};
use crate::rest::client::RestClient;
use crate::rest::jobs::{JobReference, JobRequest, next_identity};
use crate::rest::model::{TableFieldSchema, TableSchema};
use crate::rest::request::{Body, Request};
use crate::rest::retry::MAX_ATTEMPTS;
use crate::rest::upload::{multipart_related, multipart_related_file};
use crate::runtime::{SharedRuntime, new_runtime};
use crate::test_support::arrow::ipc_schema;
use crate::test_support::cancellation::operation_at;
use crate::test_support::driver::{test_statement, test_statement_at};
use crate::test_support::errors::{assert_detail, assert_failure, assert_message, assert_message_omits};
use crate::test_support::http::{
    capture_requests, capture_requests_gated, capture_requests_responding, error_body, job_reference, ok,
};
use crate::test_support::options::{assert_string_option, set_option, set_option_error};

fn reference() -> JobReference {
    JobReference::new("example-project", Some("EU"), "csv-job".to_owned())
}

/// `csv-job` in `state`, with the `statistics` BigQuery reports for it.
fn job(state: &str, statistics: &JsonValue) -> (u16, JsonValue) {
    ok(json!({
        "jobReference": job_reference("example-project", "csv-job"),
        "status": {"state": state},
        "statistics": statistics,
    }))
}

/// What BigQuery answers a resent upload whose first attempt created `csv-job`.
fn job_exists() -> (u16, JsonValue) {
    let exists = "Already Exists: Job example-project:EU.csv-job";
    (409, error_body("duplicate", exists))
}

/// One seed load whose cancels and job reads go to `endpoint`.
struct Load {
    runtime: SharedRuntime,
    cancellation: Arc<Cancellation>,
    operation: Operation,
    client: RestClient,
}

impl Load {
    fn at(endpoint: &str) -> Self {
        let runtime = new_runtime().unwrap();
        let (cancellation, operation) = operation_at(&runtime, endpoint);
        let client = RestClient::for_test(endpoint);
        Self {
            runtime,
            cancellation,
            operation,
            client,
        }
    }

    /// Uploads what `open` opens to `endpoint`, and answers the rows loaded.
    fn upload(&self, endpoint: &str, open: &(dyn Fn() -> Result<reqwest::Body> + Sync)) -> Result<Option<i64>> {
        let url = format!("{endpoint}/upload");
        let upload = Request::post_media(&url, "multipart/related; boundary=test", Body::Stream(open)).replayable();
        let job = JobRequest::new(reference(), &json!({}), "the test job")?;
        let loaded = submit_csv_load(&self.operation, &self.client, &upload, &job);
        self.runtime.block_on(loaded).map(|job| job.rows())
    }

    fn submit(&self, endpoint: &str) -> Result<Option<i64>> {
        self.upload(endpoint, &|| Ok(bytes::Bytes::from_static(b"media").into()))
    }

    fn cancel(&self) {
        OperationCancelHandle(self.cancellation.clone()).try_cancel().unwrap();
    }
}

#[test]
fn a_load_job_has_its_schema_and_job_options() {
    let schema = TableSchema {
        fields: vec![TableFieldSchema {
            name: "id".to_owned(),
            r#type: "INTEGER".to_owned(),
            ..TableFieldSchema::default()
        }],
        ..TableSchema::default()
    };
    let options = StatementQueryOptions {
        create_disposition: CreateDisposition::CreateNever,
        write_disposition: WriteDisposition::WriteTruncate,
        job_timeout_ms: 12_345,
        labels: Some(Arc::new(BTreeMap::from([("dbt_node".to_owned(), "seed".to_owned())]))),
        reservation: Some(Arc::from("projects/p/locations/EU/reservations/r")),
        ..StatementQueryOptions::default()
    };
    let destination =
        QualifiedTableName::parse_option("seed", "example-project.sq_scratch.seed", &Default::default()).unwrap();
    let request = build_load_request(&options, &destination, &schema, ";", reference()).unwrap();
    let body: JsonValue = serde_json::from_slice(request.body()).unwrap();

    assert_eq!(
        body,
        json!({
            "jobReference": {"projectId": "example-project", "jobId": "csv-job", "location": "EU"},
            "configuration": {
                "load": {
                    "schema": {"fields": [{"name": "id", "type": "INTEGER"}]},
                    "destinationTable": {
                        "projectId": "example-project",
                        "datasetId": "sq_scratch",
                        "tableId": "seed",
                    },
                    "createDisposition": "CREATE_NEVER",
                    "writeDisposition": "WRITE_TRUNCATE",
                    "fieldDelimiter": ";",
                    "skipLeadingRows": 1,
                    "allowQuotedNewlines": true,
                    "sourceFormat": "CSV",
                    "autodetect": false,
                },
                "jobTimeoutMs": "12345",
                "labels": {"dbt_node": "seed"},
                "reservation": "projects/p/locations/EU/reservations/r",
            },
        })
    );

    // Without a disposition the load replaces nothing.
    let defaults = StatementQueryOptions::default();
    let request = build_load_request(&defaults, &destination, &schema, ";", reference()).unwrap();
    let body: JsonValue = serde_json::from_slice(request.body()).unwrap();
    assert_eq!(body["configuration"]["load"]["writeDisposition"], "WRITE_EMPTY");
}

/// The seed is streamed byte for byte, and the job is polled where it runs, through a 404 while it
/// is not visible yet.
#[test]
fn an_accepted_upload_is_polled_until_its_job_is_done() {
    let (endpoint, captured) = capture_requests(vec![
        job("RUNNING", &json!({})),
        (404, error_body("notFound", "not visible yet")),
        job("DONE", &json!({"load": {"outputRows": "42"}})),
    ]);
    let metadata = br#"{"configuration":{"load":{"sourceFormat":"CSV"}}}"#;
    let csv = b"id,label\r\n1,\"exact \x00 bytes\nwith LF\r\nwith CRLF\"\r\n2,final\n";
    let path = std::env::temp_dir().join(format!("bigquery-adbc-csv-{}.csv", std::process::id()));
    std::fs::write(&path, csv).unwrap();

    let rows = Load::at(&endpoint).upload(&endpoint, &|| {
        let (file, opened) = open_seed(path.to_str().unwrap())?;
        Ok(multipart_related_file("test", metadata, file, opened.len()))
    });
    std::fs::remove_file(&path).unwrap();
    assert_eq!(rows.unwrap(), Some(42));

    let captured = captured.served(3);
    let expected = multipart_related("test", metadata, csv, "text/csv");
    assert_eq!(captured[0].raw_body, expected);
    assert_eq!(
        captured[0].header("content-length"),
        Some(expected.len().to_string().as_str())
    );
    for poll in &captured[1..] {
        assert_eq!(
            poll.line,
            "GET /bigquery/v2/projects/example-project/jobs/csv-job?location=EU HTTP/1.1"
        );
    }
}

/// An upload can create its job although its answer is lost. The resend then meets a 409 that names
/// the job, whose rows are reported.
#[test]
fn a_resend_finds_the_job_of_a_lost_answer() {
    let (endpoint, captured) = capture_requests(vec![
        (500, error_body("backendError", "later")),
        job_exists(),
        job("DONE", &json!({"load": {"outputRows": 7}})),
    ]);
    assert_eq!(Load::at(&endpoint).submit(&endpoint).unwrap(), Some(7));
    let captured = captured.served(3);
    for upload in &captured[..2] {
        assert_eq!(upload.raw_body, b"media");
    }
    assert!(captured[2].line.starts_with("GET "), "{}", captured[2].line);
}

/// A file that changed may hold only a part of the seed, so it is not sent again. The first upload can
/// have loaded the seed all the same, so its job is looked for.
#[test]
fn a_changed_seed_is_not_sent_again() {
    let truncate: fn(&File) = |file| file.set_len(4).unwrap();
    let extend: fn(&File) = |file| file.set_len(10).unwrap();
    let touch: fn(&File) = |file| file.set_modified(SystemTime::UNIX_EPOCH).unwrap();
    let schema = ipc_schema(&Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    let path = std::env::temp_dir().join(next_identity("csv-changed-"));
    let changed = format!("CSV seed file {path:?} changed during the upload");
    for (change, (status, reason), lookups, found) in [
        (truncate, (503, "backendError"), MAX_ATTEMPTS as usize, false),
        (extend, (503, "backendError"), 1, true),
        // The failure of a job, which the upload may have created.
        (touch, (400, "jobInternalError"), 1, true),
    ] {
        std::fs::write(&path, b"id\n1\n2\n").unwrap();
        let file = path.clone();
        let (endpoint, server) = capture_requests_responding(1 + lookups, move |request| {
            if request.line.starts_with("POST ") {
                change(&File::options().write(true).open(&file).unwrap());
                return Some((status, error_body(reason, "later")));
            }
            if !found {
                return Some((404, error_body("notFound", "Not found: Job")));
            }
            let (_, job) = request.path().split_once("/jobs/").unwrap();
            Some(ok(json!({
                "jobReference": job_reference("fixture-project", job.trim_end_matches("?location=EU")),
                "status": {"state": "DONE"},
                "statistics": {"load": {"outputRows": "2"}},
            })))
        });
        let mut statement = test_statement_at(&endpoint);
        set_option(&mut statement, Key::CsvFilepath, path.to_str().unwrap());
        set_option(&mut statement, Key::CsvSchema, schema.clone());
        set_option(&mut statement, Key::DestinationTable, "data_set.seed");
        statement.set_sql_query("").unwrap();

        let outcome = statement.execute_update();

        if found {
            assert_eq!(outcome.unwrap(), Some(2));
        } else {
            assert_failure(
                &outcome.unwrap_err(),
                Status::InvalidState,
                &[&changed, "may still run"],
            );
        }
        server.served(1 + lookups);
    }
    std::fs::remove_file(path).unwrap();
}

#[test]
fn a_cancel_during_reconciliation_cancels_the_job() {
    let (cancel_endpoint, cancels) = capture_requests(vec![ok(json!({}))]);
    let mut load = Load::at(&cancel_endpoint);
    let handle = OperationCancelHandle(load.cancellation.clone());
    let (jobs_endpoint, reconciliations) = capture_requests_gated(vec![job("DONE", &json!({}))], move || {
        handle.try_cancel().unwrap();
        true
    });
    load.client = RestClient::for_test(&jobs_endpoint);
    let (upload_endpoint, uploads) =
        capture_requests(vec![(500, error_body("backendError", "ambiguous")), job_exists()]);

    let failure = load.submit(&upload_endpoint).unwrap_err();

    assert_eq!(failure.status, Status::Cancelled);
    uploads.served(2);
    reconciliations.served(1);
    cancels.served(1);
}

/// An upload BigQuery may have accepted, whose job recovery then cannot fetch or read, names that
/// job, with its console link, as one that may still run: after lost answers, after an answer that
/// does not decode, and after a fetched job that does not decode.
#[test]
fn an_unrecovered_upload_says_its_job_may_still_run() {
    let attempts = MAX_ATTEMPTS as usize;
    let unavailable = || vec![(503, error_body("backendError", "reconcile")); attempts];
    let lost = (500, error_body("backendError", "ambiguous"));
    let malformed = ok(json!({"jobReference": 5}));
    for (answers, fetched, reported) in [
        (vec![lost.clone(); attempts], unavailable(), "backendError: ambiguous"),
        // Not a cancel by the caller.
        (
            vec![lost.clone(); attempts],
            vec![(499, error_body("stopped", "reconcile"))],
            "backendError: ambiguous",
        ),
        (vec![malformed.clone()], unavailable(), "unexpected JSON structure"),
        // The fetched job is read like an accepted answer, which is reconciled once more.
        (
            vec![lost, job_exists()],
            vec![malformed.clone(), malformed],
            "unexpected JSON structure",
        ),
    ] {
        let (cancel_endpoint, cancels) = capture_requests(vec![ok(json!({}))]);
        let mut load = Load::at(&cancel_endpoint);
        let fetches = fetched.len();
        let (jobs_endpoint, reconciliations) = capture_requests(fetched);
        load.client = RestClient::for_test(&jobs_endpoint);
        let sent = answers.len();
        let (upload_endpoint, uploads) = capture_requests(answers);

        let failure = load.submit(&upload_endpoint).unwrap_err();
        load.operation.finish();

        assert_message(
            &failure,
            &[
                reported,
                "BigQuery may still run job example-project:EU.csv-job",
                "j=bq:EU:csv-job",
            ],
        );
        assert_detail(&failure, DETAIL_JOB_ID, b"example-project:EU.csv-job");
        uploads.served(sent);
        reconciliations.served(fetches);
        cancels.stop();
    }
}

/// A refused upload created no job, so a later cancel has nothing to address: it would answer 404
/// and warn that the job may keep running. That includes the 409 BigQuery answers a `WRITE_EMPTY`
/// load into a table with rows with. A rate-limited upload applied nothing either, so it is resent
/// until the attempts run out.
#[test]
fn a_refused_upload_leaves_no_job_to_cancel() {
    for (code, reason, status, uploads) in [
        (400, "invalid", Status::InvalidArguments, 1),
        (409, "duplicate", Status::AlreadyExists, 1),
        (429, "rateLimitExceeded", Status::IO, MAX_ATTEMPTS as usize),
    ] {
        let (endpoint, server) = capture_requests(vec![(code, error_body(reason, "refused")); uploads]);
        let load = Load::at(&endpoint);

        let failure = load.submit(&endpoint).unwrap_err();

        assert_failure(&failure, status, &["BigQuery rejected the CSV load job", reason]);
        assert_message_omits(&failure, &["may still run"]);
        assert_detail(&failure, DETAIL_JOB_VERDICT, b"not_created");
        load.cancel();
        assert_eq!(server.stop().len(), uploads, "only the uploads reached the mock");
    }
}

/// A 400 job failure may come from a job the upload created, so the resend under the same ID can
/// meet a 409 naming that job. That is no refusal: the job is fetched, and its own failure is
/// reported with its link. When it never shows, the error says it may still run, and ending the
/// operation cancels it.
#[test]
fn a_resend_that_finds_its_job_reports_that_job() {
    let failed = ok(json!({
        "jobReference": job_reference("example-project", "csv-job"),
        "status": {"state": "DONE", "errorResult": {"reason": "jobInternalError", "message": "failed"}},
    }));
    let mut invisible = vec![(404, error_body("notFound", "Not found: Job")); MAX_ATTEMPTS as usize];
    invisible.push(ok(json!({})));
    for (fetched, status, reported) in [
        (vec![failed], Status::IO, "jobInternalError: failed"),
        (
            invisible,
            Status::Unknown,
            "BigQuery may still run job example-project:EU.csv-job",
        ),
    ] {
        let fetches = fetched.len();
        let mut responses = vec![(400, error_body("jobInternalError", "internal")), job_exists()];
        responses.extend(fetched);
        let (endpoint, server) = capture_requests(responses);
        let load = Load::at(&endpoint);

        let failure = load.submit(&endpoint).unwrap_err();

        assert_failure(&failure, status, &[reported, "j=bq:EU:csv-job"]);
        assert_detail(&failure, DETAIL_JOB_ID, b"example-project:EU.csv-job");
        load.cancel();
        load.operation.finish();
        let requests = server.stop();
        assert_eq!(requests.len(), 2 + fetches);
        assert!(requests[2].line.starts_with("GET "), "{}", requests[2].line);
    }
}

/// A path naming no readable regular file is `INVALID_ARGUMENT`, not the retryable `IO`, since
/// retrying cannot fix it.
#[test]
fn an_unusable_seed_file_is_an_invalid_argument() {
    let directory = std::env::temp_dir();
    for path in [directory.join("adbc-no-such-seed.csv"), directory] {
        let name = path.to_str().unwrap();
        // The message quotes the path, which doubles a Windows path's backslashes.
        assert_failure(
            &open_seed(name).unwrap_err(),
            Status::InvalidArguments,
            &[&format!("{name:?}")],
        );
    }
}

/// An empty value clears either option, as it does every other dbt option.
#[test]
fn delimiter_and_schema_are_validated_when_set() {
    let mut statement = test_statement();
    let schema = ipc_schema(&Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    for (delimiter, read_back) in [("|", "|"), ("", ",")] {
        set_option(&mut statement, Key::CsvDelimiter, delimiter);
        assert_string_option(&statement, Key::CsvDelimiter, Some(read_back));
    }
    set_option(&mut statement, Key::CsvSchema, schema.clone());
    for delimiter in ["::", "\u{a7}"] {
        let failure = set_option_error(&mut statement, Key::CsvDelimiter, delimiter);
        assert_failure(&failure, Status::InvalidArguments, &[Key::CsvDelimiter.as_str()]);
    }
    for encoded in [b"not IPC".to_vec(), ipc_schema(&Schema::empty())] {
        let failure = set_option_error(&mut statement, Key::CsvSchema, encoded);
        assert_eq!(failure.status, Status::InvalidArguments);
    }
    assert_eq!(statement.get_option_bytes(Key::CsvSchema.into()).unwrap(), schema);
    set_option(&mut statement, Key::CsvSchema, Vec::new());
    let unset = statement.get_option_bytes(Key::CsvSchema.into()).unwrap_err();
    assert_eq!(unset.status, Status::NotFound);
}
