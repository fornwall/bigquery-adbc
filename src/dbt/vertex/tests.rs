use adbc_core::error::Status;
use adbc_core::{Connection as _, Statement as _};
use serde_json::{Value as JsonValue, json};

use super::{NON_TERMINAL_JOB_STATES, job_outcome};
use crate::BigQueryStatement;
use crate::options::{AuthenticationType, BigQueryDatabaseOption as Database, BigQueryStatementOption as Key};
use crate::test_support::UNREACHABLE_ENDPOINT;
use crate::test_support::credentials::service_account_json;
use crate::test_support::driver::{execute_option_only, test_connection_with};
use crate::test_support::errors::{assert_failure, assert_message_omits};
use crate::test_support::http::{capture_requests, error_body, ok};
use crate::test_support::options::{assert_string_option, set_option};

const PARENT: &str = "projects/data-project/locations/us-central1";
const TEMPLATE: &str = "projects/data-project/locations/us-central1/notebookRuntimeTemplates/1234";
const JOB: &str = "projects/data-project/locations/us-central1/notebookExecutionJobs/nej-1";
const LRO: &str = "projects/data-project/locations/us-central1/notebookExecutionJobs/nej-1/operations/op-1";
const SERVICE_ACCOUNT: &str = "dbt-runner@data-project.iam.gserviceaccount.com";

/// A `bigframes` model as dbt submits one, the `SELECT 1` placeholder included, to Vertex AI at
/// `endpoint`. BigQuery points at a closed port, so a query fails rather than reaching the mock.
fn notebook(
    endpoint: &str,
    options: impl IntoIterator<Item = (Database, String)>,
    template_id: &str,
    pooling_timeout: &str,
) -> BigQueryStatement {
    let options = options
        .into_iter()
        .chain([(Database::VertexEndpoint, endpoint.to_owned())])
        .map(|(option, value)| (option.into(), value.into()));
    let mut statement = test_connection_with(UNREACHABLE_ENDPOINT, options)
        .new_statement()
        .unwrap();
    for (option, value) in [
        (Key::NotebookExecuteJobGscPath, "gs://dbt-python/analytics/my_model.py"),
        (Key::NotebookExecuteJobModelFileName, "analytics/my_model.py"),
        (Key::NotebookExecuteJobModelName, "my_model"),
        (Key::NotebookExecuteJobGscBucket, "dbt-python"),
        (Key::NotebookExecuteJobParent, PARENT),
        (Key::NotebookExecuteJobProject, "data-project"),
        (Key::NotebookExecuteJobRegion, "us-central1"),
        (Key::NotebookExecuteJobTemplateId, template_id),
        (Key::CreateBatchBatchId, "5e2a7c18-batch"),
        (Key::DataprocPoolingTimeout, pooling_timeout),
    ] {
        set_option(&mut statement, option, value);
    }
    statement.set_sql_query("SELECT 1").unwrap();
    statement
}

/// A [`notebook`] whose template is configured, with an unbounded wait.
fn templated(endpoint: &str) -> BigQueryStatement {
    notebook(endpoint, [], "4242", "0")
}

/// A [`notebook`] that has to look its template up.
fn untemplated(endpoint: &str) -> BigQueryStatement {
    notebook(endpoint, [], "", "0")
}

fn lro(done: bool) -> (u16, JsonValue) {
    ok(json!({"name": LRO, "done": done}))
}

fn job(state: &str) -> (u16, JsonValue) {
    ok(json!({"name": JOB, "jobState": state}))
}

/// The template listing is a read, so a lost answer resends it, and a page can be empty before the
/// last. The create has no request ID to deduplicate it by, so only a rate limit, which applied
/// nothing, resends it.
#[test]
fn a_bigframes_model_runs_one_notebook_job() {
    let (endpoint, captured) = capture_requests(vec![
        (503, error_body("backendError", "unavailable")),
        ok(json!({"nextPageToken": "first+/=&"})),
        ok(json!({"notebookRuntimeTemplates": [], "nextPageToken": "second"})),
        ok(json!({"notebookRuntimeTemplates": [{"name": TEMPLATE}]})),
        (429, error_body("rateLimitExceeded", "slow down")),
        lro(false),
        lro(true),
        job("JOB_STATE_RUNNING"),
        job("JOB_STATE_SUCCEEDED"),
    ]);

    assert_eq!(
        execute_option_only(&mut untemplated(&endpoint)),
        (-1, Some(JOB.to_owned()))
    );

    let requests = captured.served(9);
    let list = format!("/v1/{PARENT}/notebookRuntimeTemplates?filter=notebookRuntimeType%20%3D%20ONE_CLICK");
    for (request, page) in requests
        .iter()
        .zip(["", "", "&pageToken=first%2B%2F%3D%26", "&pageToken=second"])
    {
        assert_eq!(request.line, format!("GET {list}{page} HTTP/1.1"));
    }
    for create in &requests[4..6] {
        assert_eq!(create.line, format!("POST /v1/{PARENT}/notebookExecutionJobs HTTP/1.1"));
        assert_eq!(
            create.body,
            json!({
                "gcsNotebookSource": {"uri": "gs://dbt-python/analytics/my_model.py"},
                "gcsOutputUri": "gs://dbt-python/analytics/my_model.py/logs",
                "displayName": "5e2a7c18-batch",
                "notebookRuntimeTemplateResourceName": TEMPLATE,
            })
        );
    }
    for (poll, resource) in requests[6..].iter().zip([LRO, JOB, JOB]) {
        assert_eq!(poll.line, format!("GET /v1/{resource} HTTP/1.1"));
    }
}

/// A listing that names no template creates none, and one that repeats a page token is refused
/// rather than followed forever.
#[test]
fn a_template_listing_that_names_no_template_fails() {
    let next = |token: &str| json!({"nextPageToken": token});
    for (pages, status, expected) in [
        (
            vec![json!({"notebookRuntimeTemplates": []})],
            Status::NotFound,
            Key::NotebookExecuteJobTemplateId.as_str(),
        ),
        (vec![next("next"), next("")], Status::NotFound, PARENT),
        (
            vec![next("a"), next("b"), next("a")],
            Status::InvalidData,
            "repeated a page token",
        ),
        (
            vec![json!({"notebookRuntimeTemplates": {}})],
            Status::InvalidData,
            "non-array",
        ),
        (
            vec![json!({"notebookRuntimeTemplates": [{"name": ""}]})],
            Status::InvalidData,
            "no resource name",
        ),
        (vec![json!({"nextPageToken": 1})], Status::InvalidData, "non-string"),
    ] {
        let count = pages.len();
        let (endpoint, captured) = capture_requests(pages.into_iter().map(ok).collect());
        let failure = untemplated(&endpoint).execute_update().unwrap_err();
        assert_failure(&failure, status, &[expected]);
        captured.served(count);
    }
}

/// A refusal ends the run, and so does a create operation that finished with an error, which is
/// then the outcome. The mock has an answer to spare, so a request sent after either would show.
#[test]
fn a_refused_request_names_the_resource_it_addressed() {
    let denied = || (403, error_body("accessDenied", "denied"));
    let failed = ok(json!({"name": LRO, "done": true, "error": {"code": 7, "message": "no access"}}));
    let display_name = format!("5e2a7c18-batch in {PARENT}");
    for (template_id, mut responses, expected) in [
        ("", vec![denied()], &[PARENT][..]),
        ("4242", vec![denied()], &[&display_name]),
        ("4242", vec![lro(false), denied()], &[LRO, "may still be running"]),
        ("4242", vec![failed], &[JOB, "no access"]),
        ("4242", vec![lro(true), denied()], &[JOB, "may still be running"]),
    ] {
        let count = responses.len();
        responses.push(job("JOB_STATE_SUCCEEDED"));
        let (endpoint, server) = capture_requests(responses);
        let outcome = notebook(&endpoint, [], template_id, "0").execute_update();
        assert_eq!(server.stop().len(), count, "a request followed {expected:?}");
        let failure = outcome.unwrap_err();
        assert_failure(&failure, Status::Unauthorized, expected);
        assert_message_omits(&failure, &["may have started"]);
    }
}

/// Nothing names the job a create without a verdict may have started, so only the error can say
/// so. The create has no request ID, so it is not sent again: that could run the notebook twice.
#[test]
fn a_create_that_may_have_started_is_not_resent() {
    let unavailable = (503, error_body("backendError", "unavailable"));
    let (endpoint, server) = capture_requests(vec![unavailable; 2]);
    let failure = templated(&endpoint).execute_update().unwrap_err();
    assert_eq!(server.stop().len(), 1, "the create was sent again");
    assert_failure(&failure, Status::IO, &["may have started"]);
}

/// Polling a resource that is no job would find no `jobState` and might never end.
#[test]
fn an_operation_without_a_job_is_not_polled() {
    let operation = format!("{PARENT}/operations/op-1");
    for (name, expected) in [("", "may have started"), (&operation, "may still be running")] {
        let (endpoint, captured) = capture_requests(vec![ok(json!({"name": name, "done": true}))]);
        let failure = templated(&endpoint).execute_update().unwrap_err();
        assert_failure(&failure, Status::InvalidData, &[name, expected]);
        captured.served(1);
    }
}

/// One deadline covers the create operation and the job. Until the operation is done, cancelling
/// it stops the job; afterwards Vertex AI has no method that does, so the error says the job may
/// still be running instead of claiming it was asked to stop.
#[test]
fn a_deadline_cancels_only_a_job_being_created() {
    for (created, polled, cancelled, expected) in [
        (false, lro(false), true, "was asked to stop"),
        (true, job("JOB_STATE_RUNNING"), false, "may still be running"),
    ] {
        let mut responses = vec![lro(created)];
        responses.resize(32, polled);
        let (endpoint, server) = capture_requests(responses);

        let failure = notebook(&endpoint, [], "4242", "1").execute_update().unwrap_err();

        let pooling_timeout = Key::DataprocPoolingTimeout.as_str();
        assert_failure(&failure, Status::Timeout, &[pooling_timeout, JOB, expected]);
        let requests = server.stop();
        let cancels = requests.iter().filter(|request| request.path().ends_with(":cancel"));
        assert_eq!(cancels.count(), usize::from(cancelled));
        if cancelled {
            assert_eq!(requests.last().unwrap().line, format!("POST /v1/{LRO}:cancel HTTP/1.1"));
        }
    }
}

/// An unrecognized state ends the wait, which might otherwise never end.
#[test]
fn a_job_state_decides_the_outcome() {
    for state in NON_TERMINAL_JOB_STATES {
        assert!(job_outcome(state, &json!({}), JOB).is_none(), "{state}");
    }
    job_outcome("JOB_STATE_SUCCEEDED", &json!({}), JOB).unwrap().unwrap();
    let denied = json!({"status": {"code": 7, "message": "cannot read gs://dbt-python"}});
    let raised = json!({"status": {"code": 3, "message": "cell 2 raised ValueError"}});
    for (state, job, status, expected) in [
        ("JOB_STATE_CANCELLED", json!({}), Status::Cancelled, "cancelled"),
        ("JOB_STATE_EXPIRED", json!({}), Status::Timeout, "expired"),
        ("JOB_STATE_FAILED", json!({}), Status::Unknown, "JOB_STATE_FAILED"),
        (
            "JOB_STATE_FAILED",
            denied,
            Status::Unauthorized,
            "cannot read gs://dbt-python",
        ),
        (
            "JOB_STATE_PARTIALLY_SUCCEEDED",
            raised,
            Status::InvalidArguments,
            "cell 2 raised ValueError",
        ),
        (
            "JOB_STATE_SOMETHING_NEW",
            json!({}),
            Status::InvalidData,
            "JOB_STATE_SOMETHING_NEW",
        ),
        ("", json!({}), Status::InvalidData, "unrecognized"),
    ] {
        let failure = job_outcome(state, &job, JOB).unwrap().unwrap_err();
        assert_failure(&failure, status, &[JOB, expected]);
    }
}

/// Proto3 JSON omits an enum's zero value and reads `null` as it, so either keeps the wait going,
/// while a `jobState` that is not a string names no state to wait on.
#[test]
fn only_an_absent_or_null_job_state_reads_as_unspecified() {
    let (endpoint, captured) = capture_requests(vec![
        lro(true),
        ok(json!({"name": JOB})),
        ok(json!({"name": JOB, "jobState": null})),
        ok(json!({"name": JOB, "jobState": 3})),
    ]);
    let failure = templated(&endpoint).execute_update().unwrap_err();
    assert_eq!(failure.status, Status::InvalidData, "{}", failure.message);
    captured.served(4);
}

/// A named service account runs the notebook; otherwise the credentials' own, if they name one, and
/// otherwise the template decides. A configured template ID is used without a listing.
#[test]
fn the_notebook_service_account_has_a_default() {
    const EXPLICIT: &str = "notebooks@data-project.iam.gserviceaccount.com";
    // The mock is a plaintext endpoint, which credentials are sent to only when that is allowed.
    let service_account = || {
        vec![
            (
                Database::AuthenticationType,
                AuthenticationType::JsonCredentialString.as_str().to_owned(),
            ),
            (
                Database::AuthenticationCredentials,
                service_account_json(SERVICE_ACCOUNT).to_string(),
            ),
            (Database::AllowUntrustedEndpoint, "true".to_owned()),
        ]
    };
    for (credentials, configured, expected) in [
        (Vec::new(), "", None),
        (Vec::new(), EXPLICIT, Some(EXPLICIT)),
        (service_account(), "", Some(SERVICE_ACCOUNT)),
        (service_account(), EXPLICIT, Some(EXPLICIT)),
    ] {
        let (endpoint, captured) = capture_requests(vec![lro(true), job("JOB_STATE_SUCCEEDED")]);
        let mut statement = notebook(&endpoint, credentials, "4242", "0");
        set_option(&mut statement, Key::NotebookExecuteJobServiceAccount, configured);
        assert_string_option(
            &statement,
            Key::NotebookExecuteJobServiceAccount,
            (!configured.is_empty()).then_some(configured),
        );

        assert_eq!(statement.execute_update().unwrap(), None);

        let create = &captured.served(2)[0].body;
        assert_eq!(create.get("serviceAccount").and_then(JsonValue::as_str), expected);
        assert_eq!(create.get("executionUser"), None);
        assert_eq!(
            create["notebookRuntimeTemplateResourceName"],
            format!("{PARENT}/notebookRuntimeTemplates/4242")
        );
    }
}
