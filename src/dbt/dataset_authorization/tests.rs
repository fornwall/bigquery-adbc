use adbc_core::Statement as _;
use adbc_core::error::Status;
use serde_json::json;

use crate::BigQueryStatement;
use crate::options::BigQueryStatementOption;
use crate::test_support::driver::{execute_option_only, test_statement, test_statement_at};
use crate::test_support::http::{capture_requests, capture_requests_responding, error_body, ok};

use super::{ViewAuthorizations, parse_view_authorizations};
use crate::test_support::errors::{assert_failure, assert_message_omits};
use crate::test_support::options::{assert_string_option, option_string, set_option, set_option_error};

const OPTION: BigQueryStatementOption = BigQueryStatementOption::AuthorizeViewToDatasets;

/// The option value authorizing one view on one dataset, which is what dbt sends.
fn payload(view: &str, project: &str, dataset: &str) -> String {
    json!({view: [{"project": project, "dataset": dataset}]}).to_string()
}

/// Parses `value` with the `data-project` default project and `dataset`, if any.
fn parse(value: &str, dataset: Option<&str>) -> adbc_core::error::Result<Option<ViewAuthorizations>> {
    let project = crate::identifiers::ProjectIdentifier::try_new("data-project").unwrap();
    parse_view_authorizations(value, Some(&project), dataset)
}

/// A statement against `endpoint` that authorizes `view` on `data-project.raw`.
fn authorizing_at(endpoint: &str, view: &str) -> BigQueryStatement {
    let mut statement = test_statement_at(endpoint);
    set_option(&mut statement, OPTION, payload(view, "data-project", "raw"));
    statement
}

/// The one view every request scenario below authorizes.
const GRANTED_VIEW: &str = "data-project.analytics.granted_view";

/// A view mapped to no datasets is dropped while parsing, so it neither selects this operation
/// nor deselects another one; a payload of only such views clears the option, as `{}` does.
#[test]
fn view_authorizations_round_trip_sorted_fully_qualified_and_deduplicated() {
    let mut statement = test_statement();
    assert_string_option(&statement, OPTION, None);

    let unsorted = json!({
        "data-project.analytics.z_view": [
            {"project": "data-project", "dataset": "raw_second"},
            {"project": "data-project", "dataset": "raw_first"},
            {"project": "data-project", "dataset": "raw_first"},
        ],
        "data-project.analytics.a_view": [
            {"project": "other-project", "dataset": "raw_first"},
        ],
        "data-project.analytics.empty_view": [],
    });
    set_option(&mut statement, OPTION, unsorted.to_string());
    assert_eq!(
        option_string(&statement, OPTION),
        r#"{"data-project.analytics.a_view":[{"dataset":"raw_first","project":"other-project"}],"data-project.analytics.z_view":[{"dataset":"raw_first","project":"data-project"},{"dataset":"raw_second","project":"data-project"}]}"#
    );

    for value in ["", "{}", r#"{"data-project.analytics.empty_view":[]}"#] {
        set_option(&mut statement, OPTION, value);
        assert_string_option(&statement, OPTION, None);
    }
}

#[test]
fn malformed_payloads_are_rejected_before_execution_without_echoing_them() {
    const SECRET: &str = "authorize-view-secret-sentinel";
    let mut statement = test_statement();
    let accepted = payload("data-project.analytics.model", "data-project", "raw");
    set_option(&mut statement, OPTION, accepted);

    for (name, value) in [
        ("not JSON", format!("{{{SECRET}")),
        ("not an object", json!([SECRET]).to_string()),
        ("datasets not an array", json!({"v": SECRET}).to_string()),
        (
            "dataset not an object",
            json!({"data-project.analytics.v": [SECRET]}).to_string(),
        ),
        (
            "missing project",
            json!({"data-project.analytics.v": [{"dataset": SECRET}]}).to_string(),
        ),
        (
            "empty dataset",
            json!({"data-project.analytics.v": [{"project": "data-project", "dataset": ""}]}).to_string(),
        ),
        (
            "dataset is not an identifier",
            json!({"data-project.analytics.v": [{"project": "data-project", "dataset": "raw-dataset"}]}).to_string(),
        ),
        (
            "project contains a resource separator",
            json!({"data-project.analytics.v": [{"project": "path/segment", "dataset": "raw"}]}).to_string(),
        ),
        (
            "unparsable view name",
            json!({"project..view": [{"project": "data-project", "dataset": "raw"}]}).to_string(),
        ),
    ] {
        let error = set_option_error(&mut statement, OPTION, value);
        assert_eq!(error.status, Status::InvalidArguments, "{name}");
        assert_message_omits(&error, &[SECRET]);
    }
    assert_eq!(
        option_string(&statement, OPTION),
        json!({"data-project.analytics.model": [{"dataset": "raw", "project": "data-project"}]}).to_string(),
        "a rejected payload must not replace the previous value"
    );

    // A payload that is not JSON reports where parsing stopped, without quoting the payload.
    let error = parse_view_authorizations("{\n  \"data-project.analytics.v\": [oops]\n}", None, None).unwrap_err();
    assert_eq!(
        error.message,
        format!(
            "BigQuery option {} must be valid JSON: syntax error at line 2 column 32",
            OPTION.as_str()
        )
    );
}

#[test]
fn view_names_resolve_one_two_and_three_part_spellings() {
    let views = parse(
        &json!({
            "solo_view": [{"project": "data-project", "dataset": "raw"}],
            "other_dataset.paired_view": [{"project": "data-project", "dataset": "raw"}],
            "other-project.other_dataset.full_view": [
                {"project": "data-project", "dataset": "raw"}
            ],
        })
        .to_string(),
        Some("analytics"),
    )
    .unwrap()
    .unwrap();
    let names = views.iter().map(|(view, _)| view.as_option_value()).collect::<Vec<_>>();
    assert_eq!(
        names,
        vec![
            "data-project.analytics.solo_view",
            "data-project.other_dataset.paired_view",
            "other-project.other_dataset.full_view",
        ]
    );

    // A one-part name needs both defaults, a two-part name only the project. A view mapped to no
    // datasets is still named, so one a bare name cannot resolve is reported too.
    for value in [
        payload("solo_view", "data-project", "raw"),
        json!({"solo_view": []}).to_string(),
    ] {
        assert_eq!(parse(&value, None).unwrap_err().status, Status::InvalidArguments);
    }
}

/// The patch replaces the whole list under the fetched ETag, so existing entries survive it and a
/// concurrent change fails it. Domain-scoped projects, whose names hold dots and a colon, survive
/// both the path and the view reference.
#[test]
fn a_grant_appends_the_view_under_the_fetched_etag() {
    let existing = json!([
        {"role": "OWNER", "userByEmail": "owner@example.com"},
        {"view": {"projectId": "data-project", "datasetId": "analytics", "tableId": "another_view"}},
    ]);
    let (endpoint, captured) = capture_requests(vec![
        ok(json!({"etag": "dataset-etag", "access": existing})),
        ok(json!({})),
    ]);
    let mut statement = test_statement_at(&endpoint);
    let view = "analytics.example.com:project.marts.customer_view";
    set_option(&mut statement, OPTION, payload(view, "example.com:source", "raw"));
    statement
        .set_sql_query("/* bigquery-adbc: model.project.granted_view */\nnone")
        .unwrap();

    assert_eq!(execute_option_only(&mut statement), (0, None));

    let requests = captured.served(2);
    let dataset = "/bigquery/v2/projects/example.com%3Asource/datasets/raw";
    assert_eq!(requests[0].path(), format!("{dataset}?fields=access%2Cetag"));
    assert_eq!(requests[1].path(), format!("{dataset}?fields=etag"));
    assert_eq!(requests[1].header("If-Match"), Some("dataset-etag"));
    let granted = json!({"view": {
        "projectId": "analytics.example.com:project", "datasetId": "marts", "tableId": "customer_view"
    }});
    assert_eq!(requests[1].body, json!({"access": [existing[0], existing[1], granted]}));
}

/// BigQuery canonicalizes a numeric view project before storing its grant. Repeating the grant
/// must find that canonical entry without confusing a same-named view in another project.
#[test]
fn numeric_view_projects_are_resolved_before_comparing_or_appending_grants() {
    let canonical = json!({"tables": [{"tableReference": {"projectId": "data-project"}}]});
    let other_view = json!({"view": {
        "projectId": "another-project", "datasetId": "analytics", "tableId": "granted_view"
    }});
    let (endpoint, captured) = capture_requests(vec![
        ok(canonical.clone()),
        ok(json!({"etag": "first-etag", "access": [other_view]})),
        ok(json!({})),
        ok(canonical),
        ok(json!({"etag": "second-etag", "access": [other_view, granted_entry()]})),
    ]);
    let mut statement = test_statement_at(&endpoint);
    let configured = payload("123456789.analytics.granted_view", "987654321", "raw");
    set_option(&mut statement, OPTION, configured.clone());
    assert_eq!(statement.execute_update().unwrap(), Some(0));
    assert_eq!(statement.execute_update().unwrap(), Some(0));
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&option_string(&statement, OPTION)).unwrap(),
        serde_json::from_str::<serde_json::Value>(&configured).unwrap(),
        "execution must preserve the configured spelling"
    );

    let requests = captured.join().unwrap();
    assert_eq!(requests.len(), 5, "a repeated grant must issue no patch");
    assert_eq!(
        requests[0].path(),
        "/bigquery/v2/projects/123456789/datasets/analytics/tables?maxResults=1&fields=tables%28tableReference%28projectId%29%29"
    );
    assert_eq!(requests[3].path(), requests[0].path());
    assert_eq!(
        requests[1].path(),
        "/bigquery/v2/projects/987654321/datasets/raw?fields=access%2Cetag"
    );
    assert_eq!(requests[2].header("If-Match"), Some("first-etag"));
    assert_eq!(requests[2].body["access"], json!([other_view, granted_entry()]));
}

/// Authorization itself needs no view-list permission. Canonical names keep that contract;
/// numeric names that cannot be resolved fail before changing any source dataset, and a denied
/// lookup explains how to avoid the extra permission.
#[test]
fn a_numeric_view_project_must_resolve_to_a_canonical_one_before_any_grant() {
    let unresolved = ["no canonical project ID"];
    let mut cases = vec![(
        (403, error_body("accessDenied", "view listing denied")),
        Status::Unauthorized,
        &["canonical project ID", "bigquery.tables.list", "view listing denied"][..],
    )];
    cases.extend(
        [
            json!({}),
            json!({"tables": [{"tableReference": {}}]}),
            json!({"tables": [{"tableReference": {"projectId": "123456789"}}]}),
            json!({"tables": [{"tableReference": {"projectId": "other/project"}}]}),
        ]
        .map(|metadata| (ok(metadata), Status::InvalidData, &unresolved[..])),
    );
    for (response, status, expected) in cases {
        let (endpoint, captured) = capture_requests(vec![response]);
        let mut statement = authorizing_at(&endpoint, "123456789.analytics.granted_view");
        let failure = statement.execute_update().unwrap_err();
        assert_failure(&failure, status, expected);
        if status == Status::Unauthorized {
            assert_eq!(failure.vendor_code, 403);
        }
        assert_eq!(captured.join().unwrap().len(), 1);
    }
}

/// dbt sends one view per statement, but the option maps any number of views to any number of
/// datasets: each pair is visited once, in order, and patched only if it is not listed.
#[test]
fn multiple_views_and_datasets_visit_every_pair() {
    let listing = |view: &str| {
        let view = json!({"projectId": "data-project", "datasetId": "analytics", "tableId": view});
        ok(json!({"etag": "etag", "access": [{"view": view}]}))
    };
    let (endpoint, captured) = capture_requests(vec![
        listing("first_view"),
        listing("second_view"),
        ok(json!({})),
        listing("first_view"),
        ok(json!({})),
        listing("second_view"),
    ]);
    let mut statement = test_statement_at(&endpoint);
    let datasets = json!([
        {"project": "data-project", "dataset": "raw_alpha"},
        {"project": "data-project", "dataset": "raw_beta"},
    ]);
    let views = json!({
        "data-project.analytics.first_view": datasets,
        "data-project.analytics.second_view": datasets,
    });
    set_option(&mut statement, OPTION, views.to_string());
    assert_eq!(statement.execute_update().unwrap(), Some(0));

    let requests = captured.served(6);
    let expected = [
        ("GET", "raw_alpha"),
        ("GET", "raw_beta"),
        ("PATCH", "raw_beta"),
        ("GET", "raw_alpha"),
        ("PATCH", "raw_alpha"),
        ("GET", "raw_beta"),
    ];
    for (request, (method, dataset)) in requests.iter().zip(expected) {
        let target = format!("{method} /bigquery/v2/projects/data-project/datasets/{dataset}?");
        assert!(request.line.starts_with(&target), "{}", request.line);
    }
}

/// An access-list entry other than the granted view, which every re-read must keep.
fn other_entry() -> serde_json::Value {
    json!({"role": "READER", "userByEmail": "analyst@example.com"})
}

/// The granted view as an existing access-list entry.
fn granted_entry() -> serde_json::Value {
    json!({"view": {"projectId": "data-project", "datasetId": "analytics",
        "tableId": "granted_view"}})
}

fn precondition_failed() -> (u16, serde_json::Value) {
    (
        412,
        json!({"error": {"code": 412, "message": "Precondition check failed."}}),
    )
}

/// A patch that lost the `If-Match` race re-reads the list and patches again under the fresh
/// ETag, keeping the entry the other writer added.
#[test]
fn a_lost_etag_race_is_patched_again_under_the_fresh_etag() {
    let (endpoint, captured) = capture_requests(vec![
        ok(json!({"etag": "stale-etag", "access": []})),
        precondition_failed(),
        ok(json!({"etag": "fresh-etag", "access": [other_entry()]})),
        ok(json!({})),
    ]);
    let mut statement = authorizing_at(&endpoint, GRANTED_VIEW);

    assert_eq!(statement.execute_update().unwrap(), Some(0));

    let requests = captured.join().unwrap();
    assert_eq!(requests[1].header("If-Match"), Some("stale-etag"));
    assert!(requests[2].line.starts_with("GET "), "{}", requests[2].line);
    assert_eq!(requests[3].header("If-Match"), Some("fresh-etag"));
    assert_eq!(requests[3].body["access"], json!([other_entry(), granted_entry()]));
}

/// A patch that may have applied unseen (a 503 or a lost answer) is not replayed: the re-read
/// shows the view listed, so nothing more is sent.
#[test]
fn an_ambiguous_access_list_patch_is_confirmed_by_a_reread() {
    let (endpoint, captured) = capture_requests(vec![
        ok(json!({"etag": "dataset-etag", "access": []})),
        (503, error_body("backendError", "Backend error.")),
        ok(json!({"etag": "applied-etag", "access": [granted_entry()]})),
    ]);
    let mut statement = authorizing_at(&endpoint, GRANTED_VIEW);

    assert_eq!(statement.execute_update().unwrap(), Some(0));
    let requests = captured.join().unwrap();
    assert_eq!(requests.len(), 3, "a read, the patch, and the confirming read");
    assert!(requests[2].line.starts_with("GET "), "{}", requests[2].line);
}

/// Losing every round to another writer is `INVALID_STATE`; a patch that is never answered is an
/// I/O failure, named once.
#[test]
fn a_grant_gives_up_after_bounded_rounds() {
    let rounds = super::MAX_GRANT_ROUNDS as usize;
    for (patched, status, expected) in [
        (
            Some(precondition_failed()),
            Status::InvalidState,
            "kept changing concurrently",
        ),
        (None, Status::IO, "error sending request"),
    ] {
        let (endpoint, captured) = capture_requests_responding(2 * rounds, move |request| {
            let read = request.line.starts_with("GET ");
            if read {
                Some(ok(json!({"etag": "dataset-etag", "access": []})))
            } else {
                patched.clone()
            }
        });

        let failure = authorizing_at(&endpoint, GRANTED_VIEW).execute_update().unwrap_err();
        assert_failure(&failure, status, &[expected, "data-project.raw"]);
        assert_eq!(failure.message.matches(GRANTED_VIEW).count(), 1, "{}", failure.message);
        captured.served(2 * rounds);
    }
}

/// dbt grants each authorized view in its own statement, back to back, and BigQuery answers more
/// than about five access-list updates per dataset in ten seconds with `rateLimitExceeded`. That
/// rejection applied nothing, so the patch is resent under the same ETag instead of failing the
/// view model.
#[test]
fn a_rate_limited_access_list_patch_is_resent_under_the_same_etag() {
    let (endpoint, captured) = capture_requests(vec![
        ok(json!({"etag": "dataset-etag", "access": []})),
        (
            403,
            error_body(
                "rateLimitExceeded",
                "Exceeded rate limits: too many dataset metadata update operations for this \
                 dataset.",
            ),
        ),
        ok(json!({})),
    ]);
    let mut statement = authorizing_at(&endpoint, GRANTED_VIEW);

    assert_eq!(statement.execute_update().unwrap(), Some(0));

    let requests = captured.served(3);
    for patch in &requests[1..] {
        assert!(patch.line.starts_with("PATCH "), "{}", patch.line);
        assert_eq!(patch.header("If-Match"), Some("dataset-etag"));
        assert_eq!(
            patch.body["access"][0]["view"]["tableId"], "granted_view",
            "{}",
            patch.body
        );
    }
}

/// A missing source dataset is `NotFound`. An empty ETag would send no `If-Match`, so a dataset
/// that reports none is refused rather than blind-written. Either way, no patch follows the get.
#[test]
fn a_dataset_that_cannot_be_patched_fails_after_the_get() {
    for (response, status, expected) in [
        (
            (404, error_body("notFound", "Not found: Dataset data-project:raw")),
            Status::NotFound,
            "data-project.raw",
        ),
        (ok(json!({"access": []})), Status::InvalidData, "no ETag"),
    ] {
        let (endpoint, captured) = capture_requests(vec![response]);
        let mut statement = authorizing_at(&endpoint, GRANTED_VIEW);

        let error = statement.execute_update().unwrap_err();
        assert_failure(&error, status, &[expected, "data-project.raw"]);
        captured.served(1);
    }
}
