//! What a listing makes of a table or dataset that BigQuery refuses to show, for objects and
//! statistics alike, and which tables have statistics.

use super::*;
use crate::test_support::http::{capture_requests_responding, google_rejection};

/// A refused request's answer, with no reason when `reason` is empty.
fn forbidden(reason: &str) -> (u16, serde_json::Value) {
    google_rejection(403, "", reason, "Forbidden")
}

/// The refusal of an exact table does not say whether the table or its dataset is missing, so one
/// `datasets.get` settles it: an inaccessible table never manufactures a dataset. `tables.get`
/// answers a name that cannot be a table ID with 400 `invalid` rather than 404 (verified live: `a*b`
/// and `a ?b#`), which matches no table either.
#[test]
fn an_unavailable_table_has_its_dataset_checked() {
    let missing = || (404, not_found_response());
    for (depth, refusal) in [
        (Some(ObjectDepth::Tables), forbidden("accessDenied")),
        (Some(ObjectDepth::Columns), forbidden("")),
        (Some(ObjectDepth::Tables), missing()),
        (None, (400, error_body("invalid", "Invalid table ID \"a*b\"."))),
    ] {
        for (found, expected) in [
            (ok(json!({})), "test-project[dataset[]]"),
            (missing(), "test-project[]"),
        ] {
            let (listed, paths) = answering(vec![refusal.clone(), found], |connection| {
                listing(connection, depth, None, Some("dataset"), Some("secret"))
            });
            assert_eq!(listed, expected, "{refusal:?}");
            assert!(paths[0].starts_with("test-project/datasets/dataset/tables/secret?"));
            assert!(paths[1].starts_with("test-project/datasets/dataset?"));
        }
    }
}

/// Quota, billing and service-restriction failures, and a disabled API reported only in
/// `ErrorInfo`, do not mean that a table is invisible, nor does a request the driver got wrong. They
/// fail the call, whether the table was listed or named.
#[test]
fn discovery_reports_other_refusals() {
    let disabled = json!({"error": {
        "message": "BigQuery API is disabled",
        "details": [{
            "@type": "type.googleapis.com/google.rpc.ErrorInfo",
            "reason": "SERVICE_DISABLED",
            "domain": "googleapis.com"
        }]
    }});
    for (refusal, reason, status) in [
        (forbidden("quotaExceeded"), "quotaExceeded", Status::IO),
        (
            forbidden("billingNotEnabled"),
            "billingNotEnabled",
            Status::Unauthorized,
        ),
        (forbidden("someFutureReason"), "someFutureReason", Status::Unauthorized),
        ((403, disabled), "BigQuery API is disabled", Status::InvalidState),
        (
            (400, error_body("invalidParameter", "Invalid field selection")),
            "invalidParameter",
            Status::InvalidArguments,
        ),
    ] {
        for (depth, table_name) in [(Some(ObjectDepth::Columns), None), (None, Some("secret"))] {
            let mut responses = Vec::new();
            if table_name.is_none() {
                responses.push(ok(json!({"tables": [listed_table("secret")]})));
            }
            let listed = responses.len();
            // One answer per attempt the retry policy can make; a final failure is answered once.
            responses.extend(vec![refusal.clone(); crate::rest::retry::MAX_ATTEMPTS as usize]);
            let (failure, paths) = asking(capture_requests(responses), |connection| {
                discover_metadata(connection, depth, None, Some("dataset"), table_name).err()
            });
            assert_failure(&failure.unwrap(), status, &[reason, "test-project.dataset.secret"]);
            assert!(paths.len() > listed);
            assert!(paths[listed..].iter().all(|path| path.contains("/tables/secret?")));
        }
    }
}

/// Only discovery of objects inside a dataset suppresses access denials. Resolving the
/// `db_schema` filter (`datasets.get` for an exact name after a denied `tables.list`, or the
/// `datasets.list` walk for a pattern) and an explicit schema request still report the refusal.
#[test]
fn dataset_and_schema_denials_are_reported() {
    for depth in [Some(ObjectDepth::Columns), None] {
        for (db_schema, requests) in [("dataset", 2), ("%", 1)] {
            let (failure, paths) = answering(vec![forbidden("accessDenied"); requests], |connection| {
                discover_metadata(connection, depth, None, Some(db_schema), None).err()
            });
            assert_eq!(failure.unwrap().status, Status::Unauthorized);
            assert!(!paths.last().unwrap().contains("/tables"));
        }
    }
    let (described, _) = answering(vec![forbidden("accessDenied")], |connection| {
        connection.get_table_schema(None, Some("dataset"), "secret")
    });
    assert_eq!(described.unwrap_err().status, Status::Unauthorized);
}

/// With `all=true`, the walk can return a dataset whose tables a custom role without
/// `bigquery.tables.list` cannot enumerate. It drops out and every other dataset still arrives;
/// a quota or billing 403 still fails the call.
#[test]
fn an_unlistable_dataset_is_left_out() {
    for (depth, reason, requests) in [
        (Some(ObjectDepth::Tables), "accessDenied", 3),
        (Some(ObjectDepth::Columns), "", 4),
        (None, "accessDenied", 4),
    ] {
        // The two datasets' listings run concurrently, so each request is answered by path.
        let server = capture_requests_responding(requests, move |request| {
            if request.path().contains("/datasets/denied/") {
                return Some(forbidden(reason));
            }
            let mut answer = described_table();
            answer["numRows"] = json!("42");
            answer["tables"] = json!([listed_table("events")]);
            answer["datasets"] = json!([dataset("denied"), dataset("visible")]);
            Some(ok(answer))
        });
        let (listed, paths) = asking(server, |c| listing(c, depth, None, Some("%"), None));
        assert_eq!(listed, "test-project[visible[events]]", "{depth:?}");
        assert_eq!(paths.len(), requests);
    }

    let responses = vec![
        ok(json!({"datasets": [dataset("denied")]})),
        forbidden("billingNotEnabled"),
    ];
    let (failure, _) = answering(responses, |connection| {
        discover_metadata(connection, Some(ObjectDepth::Tables), None, Some("%"), None).err()
    });
    assert_failure(&failure.unwrap(), Status::Unauthorized, &["test-project.denied"]);
}

/// A dataset deleted after it was listed answers 404 for its tables, whether on the first page or
/// on a later one. It drops out, with the tables already listed, and every other dataset still
/// arrives.
#[test]
fn a_dataset_deleted_during_a_listing_is_left_out() {
    for on_a_later_page in [false, true] {
        let server = capture_requests_responding(4, move |request| {
            let path = request.path();
            if !path.contains("/datasets/deleted/") {
                return Some(ok(json!({
                    "datasets": [dataset("deleted"), dataset("kept")],
                    "tables": [listed_table("events")]
                })));
            }
            Some(if path.contains("pageToken=") == on_a_later_page {
                (404, not_found_response())
            } else {
                ok(json!({"tables": [listed_table("early")], "nextPageToken": "later"}))
            })
        });
        let (listed, paths) = asking(server, |c| listing(c, Some(ObjectDepth::Tables), None, Some("%"), None));
        assert_eq!(listed, "test-project[kept[events]]");
        assert_eq!(paths.len(), 3 + usize::from(on_a_later_page), "{paths:?}");
    }
}

/// A dataset named outright is scanned without the initial `datasets.get`. When its
/// `tables.list` is denied, `datasets.get` still runs so a refusal names the dataset, and a
/// dataset the principal may get but not list drops out, as from a pattern. A 404 needs no
/// second request.
#[test]
fn an_unlistable_exact_dataset_is_checked() {
    for depth in [Some(ObjectDepth::Tables), None] {
        for responses in [
            vec![forbidden("accessDenied"), ok(json!({}))],
            vec![(404, not_found_response())],
        ] {
            let (listed, paths) = answering(responses, |c| listing(c, depth, None, Some("dataset"), None));
            assert_eq!(listed, "test-project[]", "{depth:?}");
            assert!(paths[0].starts_with("test-project/datasets/dataset/tables?"));
            assert!(
                paths[1..]
                    .iter()
                    .all(|path| path.starts_with("test-project/datasets/dataset?"))
            );
        }
    }
}

/// BigQuery describes a view or external table with zero rows and zero bytes, so neither may
/// surface as an empty table. Listed ones are never described; one named exactly is described to
/// learn its type and then left out, keeping its dataset. Approximate statistics are the same
/// exact ones.
#[test]
fn views_and_external_tables_report_no_statistics() {
    let tables = ["EXTERNAL", "TABLE", "VIEW"]
        .map(|table_type| json!({"tableReference": {"tableId": table_type}, "type": table_type}));
    let described = |table_type: &str| ok(json!({"type": table_type, "numRows": "0"}));
    for approximate in [false, true] {
        let responses = vec![ok(json!({"tables": tables})), described("TABLE")];
        let (batch, paths) = answering(responses, |connection| {
            only_batch(connection.get_statistics(None, Some("dataset"), None, approximate))
        });
        assert_eq!(outline(&batch), "test-project[dataset[TABLE]]");
        assert!(paths[1].contains("/tables/TABLE?"));
    }
    for table_type in ["VIEW", "EXTERNAL"] {
        let (listed, _) = answering(vec![described(table_type)], |connection| {
            listing(connection, None, None, Some("dataset"), Some("events"))
        });
        assert_eq!(listed, "test-project[dataset[]]", "{table_type}");
    }
}
