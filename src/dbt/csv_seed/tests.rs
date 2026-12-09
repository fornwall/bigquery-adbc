use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use adbc_core::CancelHandle as _;
use adbc_core::error::Status;
use arrow_schema::{DataType, Field, Schema};
use serde_json::{Value as JsonValue, json};

use super::{CsvSeedOptions, build_load_request, open_seed, submit_csv_load};
use crate::arrow_ipc_bigquery::encode_schema_fixture;
use crate::cancellation::{Cancellation, Operation, OperationCancelHandle};
use crate::dbt::jobs::LoadOrCopyJob;
use crate::error::{DETAIL_JOB_ID, DETAIL_JOB_VERDICT};
use crate::options::{CreateDisposition, WriteDisposition};
use crate::query::{QualifiedTableName, StatementQueryOptions};
use crate::rest::client::rest_client;
use crate::rest::jobs::{JobClient, JobReference};
use crate::rest::model::{TableFieldSchema, TableSchema};
use crate::rest::request::{Request, RequestBody, multipart_related, multipart_related_file};
use crate::rest::retry::{MAX_ATTEMPTS, RetryDelays};
use crate::runtime::{SharedRuntime, new_runtime};
use crate::test_support::cancellation::operation_at;
use crate::test_support::errors::{assert_detail, assert_failure, assert_message, assert_message_omits};
use crate::test_support::http::{
    capture_requests, capture_requests_gated, capture_requests_until_stopped, error_body, job_reference, ok,
};

fn destination() -> QualifiedTableName {
    QualifiedTableName::parse_option(
        crate::options::BigQueryStatementOption::DestinationTable.as_str(),
        "example-project.sq_scratch.seed",
        None,
        None,
    )
    .unwrap()
}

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

fn cancellable_at(endpoint: &str) -> (SharedRuntime, Arc<Cancellation>, Operation) {
    let runtime = new_runtime().unwrap();
    let (cancellation, operation) = operation_at(&runtime, endpoint);
    (runtime, cancellation, operation)
}

/// Sends one media upload through `submit_csv_load`, as [`CsvSeedOptions::execute`] does, failing the test
/// if it is resent.
fn submit(
    runtime: &SharedRuntime,
    operation: &Operation,
    jobs: &JobClient,
    url: &str,
    body: RequestBody,
) -> adbc_core::error::Result<LoadOrCopyJob> {
    let mut body = Some(body);
    submit_each(runtime, operation, jobs, &mut || {
        Ok(upload(url, body.take().expect("the upload is not resent")))
    })
}

/// Sends the uploads `uploads` makes, one per attempt, through `submit_csv_load`.
fn submit_each<'r>(
    runtime: &SharedRuntime,
    operation: &Operation,
    jobs: &JobClient,
    uploads: &mut dyn FnMut() -> adbc_core::error::Result<Request<'r>>,
) -> adbc_core::error::Result<LoadOrCopyJob> {
    let credentials = google_cloud_auth::credentials::anonymous::Builder::new().build();
    let client = rest_client("CSV load test").unwrap();
    runtime.block_on(submit_csv_load(
        operation,
        &credentials,
        &client,
        jobs,
        uploads,
        &reference(),
        "CSV load job",
        RetryDelays::flat(Duration::from_millis(1)),
    ))
}

fn upload(url: &str, body: RequestBody) -> Request<'_> {
    Request::post_media(
        url,
        "multipart/related; boundary=test",
        body,
        "submit the BigQuery CSV load job",
    )
}

#[test]
fn load_metadata_is_compact_explicit_and_keeps_job_options() {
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
    let request = build_load_request(&options, &destination(), &schema, ';', reference()).unwrap();
    let body: serde_json::Value = serde_json::from_slice(request.body()).unwrap();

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
}

#[test]
fn successful_upload_polls_the_exact_regional_job_and_reads_string_counts() {
    let (endpoint, captured) = capture_requests(vec![
        job("RUNNING", &json!({})),
        (
            404,
            json!({"error":{"errors":[{"reason":"notFound","message":"not visible yet"}]}}),
        ),
        job("DONE", &json!({"load": {"outputRows": "42"}})),
    ]);
    let (runtime, _cancellation, operation) = cancellable_at(&endpoint);
    let jobs = JobClient::for_test(&endpoint);
    let url = format!("{endpoint}/upload/bigquery/v2/projects/example-project/jobs?uploadType=multipart");
    let metadata = br#"{"configuration":{"load":{"sourceFormat":"CSV"}}}"#;
    let csv = b"id,label\r\n1,\"exact \x00 bytes\nwith LF\r\nwith CRLF\"\r\n2,final\n";
    let path = std::env::temp_dir().join(format!("bigquery-adbc-csv-{}.csv", std::process::id()));
    std::fs::write(&path, csv).unwrap();
    let (file, length) = open_seed(path.to_str().unwrap()).unwrap();
    let body = multipart_related_file("test", metadata, file, length, "text/csv").unwrap();
    assert!(body.is_streaming(), "the complete request is not buffered");
    let expected = multipart_related("test", metadata, csv, "text/csv");

    let rows = submit(&runtime, &operation, &jobs, &url, body).unwrap().output_rows();
    operation.finish();
    assert_eq!(rows, Some(42));

    let captured = captured.served(3);
    assert_eq!(
        captured[0].path(),
        "/upload/bigquery/v2/projects/example-project/jobs?uploadType=multipart"
    );
    assert_eq!(
        captured[0].header("content-type"),
        Some("multipart/related; boundary=test")
    );
    assert_eq!(
        captured[0].header("content-length"),
        Some(expected.len().to_string().as_str())
    );
    assert_eq!(captured[0].raw_body, expected);
    assert_eq!(
        captured[1].path(),
        "/bigquery/v2/projects/example-project/jobs/csv-job?location=EU"
    );
    assert_eq!(captured[1].line, captured[2].line);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn ambiguous_upload_is_reconciled_without_replaying_the_media() {
    let (endpoint, captured) = capture_requests(vec![
        (
            500,
            json!({"error":{"errors":[{"reason":"backendError","message":"later"}]}}),
        ),
        job("DONE", &json!({"load": {"outputRows": 7}})),
    ]);
    let (runtime, _cancellation, operation) = cancellable_at(&endpoint);
    let jobs = JobClient::for_test(&endpoint);
    let url = format!("{endpoint}/upload/bigquery/v2/projects/example-project/jobs?uploadType=multipart");

    assert_eq!(
        submit(
            &runtime,
            &operation,
            &jobs,
            &url,
            bytes::Bytes::from_static(b"large-media").into(),
        )
        .unwrap()
        .output_rows(),
        Some(7)
    );
    operation.finish();

    let captured = captured.join().unwrap();
    assert_eq!(captured.len(), 2, "the media POST is never replayed");
    assert!(captured[0].line.starts_with("POST "));
    assert!(captured[1].line.starts_with("GET "));
    assert_eq!(captured[0].raw_body, b"large-media");
    assert!(captured[1].raw_body.is_empty());
}

#[test]
fn cancellation_during_reconciliation_stops_after_confirming_the_one_shot_upload() {
    let (cancel_endpoint, cancels) = capture_requests(vec![ok(json!({}))]);
    let (runtime, cancellation, operation) = cancellable_at(&cancel_endpoint);
    let handle = OperationCancelHandle(cancellation);
    let (jobs_endpoint, reconciliations) = capture_requests_gated(vec![job("DONE", &json!({}))], move || {
        handle.try_cancel().unwrap();
        true
    });
    let jobs = JobClient::for_test(&jobs_endpoint);
    let (upload_endpoint, uploads) = capture_requests(vec![(
        500,
        json!({"error":{"errors":[{"reason":"backendError","message":"ambiguous"}]}}),
    )]);

    let failure = submit(
        &runtime,
        &operation,
        &jobs,
        &format!("{upload_endpoint}/upload"),
        bytes::Bytes::from_static(b"large-media").into(),
    )
    .unwrap_err();
    operation.finish();

    assert_eq!(failure.status, Status::Cancelled);
    assert_eq!(uploads.join().unwrap().len(), 1);
    assert_eq!(reconciliations.join().unwrap().len(), 1);
    assert_eq!(cancels.join().unwrap().len(), 1);
}

/// An upload BigQuery may have accepted, whose job recovery then cannot fetch or read, names that
/// job, with its console link, as one that may still run: after a lost answer, after an answer
/// that does not decode, and after a fetched job that does not decode.
#[test]
fn an_unrecovered_upload_says_its_job_may_still_run() {
    let attempts = crate::rest::jobs::MAX_RECONCILIATION_ATTEMPTS as usize;
    let unavailable = || vec![(503, error_body("backendError", "reconcile")); attempts];
    let lost = (500, error_body("backendError", "ambiguous"));
    let malformed = ok(json!({"jobReference": 5}));
    for (upload, fetched, reported) in [
        (lost.clone(), unavailable(), "backendError: reconcile (HTTP 503)"),
        (malformed.clone(), unavailable(), "backendError: reconcile (HTTP 503)"),
        // The fetched job is read like an accepted answer, which is reconciled once more.
        (lost, vec![malformed.clone(), malformed], "unexpected JSON structure"),
    ] {
        let (cancel_endpoint, cancels) = capture_requests_until_stopped(vec![ok(json!({}))]);
        let (runtime, _cancellation, operation) = cancellable_at(&cancel_endpoint);
        let fetches = fetched.len();
        let (jobs_endpoint, reconciliations) = capture_requests(fetched);
        let (upload_endpoint, uploads) = capture_requests(vec![upload]);

        let failure = submit(
            &runtime,
            &operation,
            &JobClient::for_test(&jobs_endpoint),
            &format!("{upload_endpoint}/upload"),
            bytes::Bytes::from_static(b"large-media").into(),
        )
        .unwrap_err();
        operation.finish();

        assert_message(
            &failure,
            &[
                reported,
                "; BigQuery may still run job example-project:EU.csv-job; recovery did not \
                 complete; check the job before running it again (Query: ",
                "j=bq:EU:csv-job",
            ],
        );
        assert_detail(&failure, DETAIL_JOB_ID, b"example-project:EU.csv-job");
        uploads.served(1);
        reconciliations.served(fetches);
        cancels.stop();
    }
}

/// A refused upload created no job, so a later cancel has nothing to address: it would answer 404
/// and warn that the job may keep running. The error says BigQuery rejected the job and that it
/// was not created, as a refused `jobs.insert` does. That includes the 409 BigQuery answers a
/// `WRITE_EMPTY` load into a table with rows with. A rate-limited upload applied nothing either,
/// so it is resent until the attempts run out.
#[test]
fn a_refused_upload_leaves_no_job_to_cancel() {
    for (code, reason, status, uploads) in [
        (400, "invalid", Status::InvalidArguments, 1),
        (409, "duplicate", Status::AlreadyExists, 1),
        (429, "rateLimitExceeded", Status::IO, MAX_ATTEMPTS as usize),
    ] {
        let (endpoint, server) = capture_requests_until_stopped(vec![(code, error_body(reason, "refused")); uploads]);
        let (runtime, cancellation, operation) = cancellable_at(&endpoint);
        let url = format!("{endpoint}/upload");

        let failure = submit_each(&runtime, &operation, &JobClient::for_test(&endpoint), &mut || {
            Ok(upload(&url, bytes::Bytes::new().into()))
        })
        .unwrap_err();
        assert_failure(
            &failure,
            status,
            &[&format!(
                "BigQuery rejected the CSV load job: {reason}: refused (HTTP {code})"
            )],
        );
        assert_message_omits(&failure, &["may still run"]);
        assert_detail(&failure, DETAIL_JOB_VERDICT, b"not_created");
        OperationCancelHandle(cancellation).try_cancel().unwrap();

        assert_eq!(server.stop().len(), uploads, "only the uploads reached the mock");
    }
}

/// An upload that could not connect, or that BigQuery refused as rate-limited, created no job, so
/// it is sent again, and the job a later upload creates is the one waited for.
#[test]
fn an_upload_that_created_no_job_is_resent() {
    let (endpoint, server) = capture_requests(vec![
        (429, error_body("rateLimitExceeded", "slow down")),
        job("RUNNING", &json!({})),
        job("DONE", &json!({"load": {"outputRows": "3"}})),
    ]);
    let (runtime, _cancellation, operation) = cancellable_at(&endpoint);
    let unreachable = format!("{}/upload", crate::test_support::UNREACHABLE_ENDPOINT);
    let reachable = format!("{endpoint}/upload");
    let mut urls = [&unreachable, &reachable, &reachable].into_iter();

    let rows = submit_each(&runtime, &operation, &JobClient::for_test(&endpoint), &mut || {
        let url = urls.next().expect("no third upload");
        Ok(upload(url, bytes::Bytes::from_static(b"media").into()))
    })
    .unwrap()
    .output_rows();
    operation.finish();
    assert_eq!(rows, Some(3));

    let requests = server.served(3);
    for upload in &requests[..2] {
        assert!(upload.line.starts_with("POST /upload "), "{}", upload.line);
        assert_eq!(upload.raw_body, b"media");
    }
    assert!(requests[2].line.starts_with("GET "), "{}", requests[2].line);
}

/// A 400 job failure may come from a job the upload created, so the resend under the same ID can
/// meet a 409 naming that job. That is no refusal: the job is fetched, and its own failure is
/// reported with its link. When it never shows, the error says it may still run, and ending the
/// operation cancels it.
#[test]
fn a_resend_that_finds_its_job_reports_that_job() {
    let attempts = crate::rest::jobs::MAX_RECONCILIATION_ATTEMPTS as usize;
    let failed = ok(json!({
        "jobReference": job_reference("example-project", "csv-job"),
        "status": {
            "state": "DONE",
            "errorResult": {"reason": "jobInternalError", "message": "internal"},
        },
    }));
    let mut invisible = vec![(404, error_body("notFound", "Not found: Job")); attempts];
    invisible.push(ok(json!({})));
    for (fetched, status, reported) in [
        (
            vec![failed],
            Status::IO,
            "BigQuery CSV load job failed (job example-project:EU.csv-job): jobInternalError: \
             internal",
        ),
        (
            invisible,
            Status::Unknown,
            "failed to submit the BigQuery CSV load job: duplicate: Already Exists: Job \
             example-project:EU.csv-job (HTTP 409); BigQuery may still run job \
             example-project:EU.csv-job",
        ),
    ] {
        let fetches = fetched.len();
        let mut responses = vec![
            (400, error_body("jobInternalError", "internal")),
            (
                409,
                error_body("duplicate", "Already Exists: Job example-project:EU.csv-job"),
            ),
        ];
        responses.extend(fetched);
        let (endpoint, server) = capture_requests_until_stopped(responses);
        let (runtime, cancellation, operation) = cancellable_at(&endpoint);
        let url = format!("{endpoint}/upload");

        let failure = submit_each(&runtime, &operation, &JobClient::for_test(&endpoint), &mut || {
            Ok(upload(&url, bytes::Bytes::from_static(b"media").into()))
        })
        .unwrap_err();

        assert_failure(&failure, status, &[reported, "j=bq:EU:csv-job"]);
        assert_detail(&failure, DETAIL_JOB_ID, b"example-project:EU.csv-job");
        OperationCancelHandle(cancellation).try_cancel().unwrap();
        operation.finish();
        let requests = server.stop();
        assert_eq!(requests.len(), 2 + fetches);
        assert!(requests[2].line.starts_with("GET "), "{}", requests[2].line);
    }
}

/// A path naming no readable regular file is `INVALID_ARGUMENT`, not the retryable `IO`, since
/// retrying cannot fix it.
#[test]
fn an_unusable_seed_file_is_an_invalid_argument() {
    let path = std::env::temp_dir().join(format!("adbc-missing-seed-{}.csv", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let name = path.to_str().unwrap().to_owned();
    // The message quotes the path, which doubles a Windows path's backslashes.
    assert_failure(
        &open_seed(&name).unwrap_err(),
        Status::InvalidArguments,
        &[&format!("{name:?}")],
    );
    let directory = std::env::temp_dir();
    let failure = open_seed(directory.to_str().unwrap()).unwrap_err();
    assert_eq!(failure.status, Status::InvalidArguments, "{}", failure.message);

    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;

        assert!(
            std::process::Command::new("mkfifo")
                .arg(&path)
                .status()
                .unwrap()
                .success()
        );
        let (send, receive) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || send.send(open_seed(&name).unwrap_err()).unwrap());
        let failure = receive.recv_timeout(Duration::from_secs(1));
        // Release a blocking reader before asserting, so a regression cannot hang the suite.
        let _writer = std::fs::OpenOptions::new()
            .write(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(&path);
        std::fs::remove_file(&path).unwrap();
        let failure = failure.expect("opening a FIFO must not wait for a writer");
        assert_eq!(failure.status, Status::InvalidArguments);
        worker.join().unwrap();
    }
}

/// An empty value clears either option, as it does every other dbt option.
#[test]
fn delimiter_and_schema_are_validated_when_set() {
    let mut options = CsvSeedOptions::default();
    assert_eq!(options.delimiter, ',');
    options.set_delimiter("|").unwrap();
    assert_eq!(options.delimiter, '|');
    options.set_delimiter("").unwrap();
    assert_eq!(options.delimiter, ',');
    for delimiter in ["::", "\u{a7}"] {
        assert_failure(
            &options.set_delimiter(delimiter).unwrap_err(),
            Status::InvalidArguments,
            &["adbc.bigquery.ingest.csv_delimiter"],
        );
    }
    for encoded in [b"not IPC".to_vec(), encode_schema_fixture(&Schema::empty())] {
        assert_eq!(
            options.set_schema(encoded).unwrap_err().status,
            Status::InvalidArguments
        );
    }
    let schema = encode_schema_fixture(&Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    options.set_schema(schema.clone()).unwrap();
    assert_eq!(options.encoded_schema(), Some(schema.as_slice()));
    options.set_schema(Vec::new()).unwrap();
    assert_eq!(options.encoded_schema(), None);
}
