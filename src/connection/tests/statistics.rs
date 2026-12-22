//! `statistics.rs`: `get_statistics`, and how discovery treats a table or dataset a 403 hides.

use super::*;
use crate::test_support::http::{capture_requests_responding, google_rejection};

/// A refused request's answer, with no reason when `reason` is empty.
fn forbidden(reason: &str) -> (u16, serde_json::Value) {
    google_rejection(403, "", reason, "Forbidden")
}

/// A `tables.get` failure for an exact table filter does not say whether the table or the dataset
/// is missing, so one `datasets.get` settles it and nothing more goes out; an inaccessible table
/// never manufactures a dataset. `tables.get` answers a name that cannot be a table ID with 400
/// `invalid` rather than 404 (verified live: `a*b` and `a ?b#`), which matches no table either.
#[test]
fn an_unavailable_table_has_its_dataset_checked() {
    for depth in [Some(ObjectDepth::Tables), Some(ObjectDepth::Columns), None] {
        for table in [
            forbidden("accessDenied"),
            forbidden(""),
            (404, not_found_response()),
            (400, error_body("invalid", "Invalid table ID \"a*b\".")),
        ] {
            for (found, expected) in [
                (ok(json!({})), "test-project[dataset[]]"),
                ((404, not_found_response()), "test-project[]"),
            ] {
                let (listed, paths) = answering(vec![table.clone(), found], |connection| {
                    listing(connection, depth, None, Some("dataset"), Some("secret"))
                });
                assert_eq!(listed, expected, "{depth:?}");
                assert!(paths[0].contains("/tables/secret?"));
                assert!(!paths[1].contains("/tables"));
            }
        }
    }
}

/// Quota, billing and service-restriction failures, and a disabled API reported only in
/// `ErrorInfo`, do not mean a table is invisible, so they fail both discovery paths.
#[test]
fn discovery_reports_other_403_reasons() {
    let disabled = json!({"error": {
        "message": "BigQuery API is disabled",
        "details": [{
            "@type": "type.googleapis.com/google.rpc.ErrorInfo",
            "reason": "SERVICE_DISABLED",
            "domain": "googleapis.com"
        }]
    }});
    for (reason, refusal, status) in [
        ("rateLimitExceeded", None, Status::IO),
        ("quotaExceeded", None, Status::IO),
        ("billingNotEnabled", None, Status::Unauthorized),
        ("blocked", None, Status::Unauthorized),
        ("responseTooLarge", None, Status::InvalidArguments),
        ("someFutureReason", None, Status::Unauthorized),
        ("BigQuery API is disabled", Some((403, disabled)), Status::InvalidState),
    ] {
        let refusal = refusal.unwrap_or_else(|| forbidden(reason));
        for depth in [Some(ObjectDepth::Columns), None] {
            for table_name in [None, Some("secret")] {
                let mut responses = Vec::new();
                if table_name.is_none() {
                    responses.push(ok(json!({"tables": [listed_table("secret")]})));
                }
                let listed = responses.len();
                // One answer per attempt the retry policy can make; a final failure is answered
                // once.
                responses.extend(vec![refusal.clone(); crate::rest::retry::MAX_ATTEMPTS as usize]);
                let (failure, paths) = asking(capture_requests(responses), Some("test-project"), |connection| {
                    discover_metadata(connection, depth, None, Some("dataset"), table_name).err()
                });
                let failure = failure.expect("a service restriction must fail discovery");
                assert_failure(&failure, status, &[reason, "test-project.dataset.secret"]);
                assert!(paths.len() > listed);
                assert!(paths[listed..].iter().all(|path| path.contains("/tables/secret?")));
            }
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
    for depth in [Some(ObjectDepth::Tables), Some(ObjectDepth::Columns), None] {
        for reason in ["accessDenied", ""] {
            // The two datasets' listings run concurrently, so each request is answered by path.
            let requests = if depth == Some(ObjectDepth::Tables) { 3 } else { 4 };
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
            let (listed, paths) = asking(server, Some("test-project"), |connection| {
                listing(connection, depth, None, Some("%"), None)
            });
            assert_eq!(listed, "test-project[visible[events]]", "{depth:?}");
            assert_eq!(paths.len(), requests);
        }

        // A 403 that does not mean "invisible" still fails the whole call.
        let responses = vec![ok(json!({"datasets": [dataset("denied")]})), forbidden("quotaExceeded")];
        let (failure, _) = answering(responses, |connection| {
            discover_metadata(connection, depth, None, Some("%"), None).err()
        });
        let failure = failure.expect("a quota 403 is not an inaccessible dataset");
        assert_failure(&failure, Status::IO, &["test-project.denied"]);
    }
}

/// A dataset named outright is scanned without the initial `datasets.get`. When its
/// `tables.list` is denied, `datasets.get` still runs so a refusal names the dataset, and a
/// dataset the principal may get but not list drops out, as from a pattern. A 404 needs no
/// second request.
#[test]
fn an_unlistable_exact_dataset_is_checked() {
    for depth in [Some(ObjectDepth::Tables), Some(ObjectDepth::Columns), None] {
        for responses in [
            vec![forbidden("accessDenied"), ok(json!({}))],
            vec![(404, not_found_response())],
        ] {
            let (listed, paths) = answering(responses, |c| listing(c, depth, None, Some("dataset"), None));
            assert_eq!(listed, "test-project[]", "{depth:?}");
            assert!(paths[0].starts_with("test-project/datasets/dataset/tables?maxResults=1000&"));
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
    let of_type = |table_type: &str| {
        let mut table = listed_table(table_type);
        table["type"] = json!(table_type);
        table
    };
    for approximate in [false, true] {
        let tables = ["EXTERNAL", "TABLE", "VIEW"].map(of_type);
        let responses = vec![
            ok(json!({ "tables": tables })),
            ok(json!({"type": "TABLE", "numRows": "42"})),
        ];
        let (batch, paths) = answering(responses, |connection| {
            only_batch(connection.get_statistics(None, Some("dataset"), None, approximate))
        });
        assert_eq!(outline(&batch), "test-project[dataset[TABLE]]");
        assert!(paths[1].contains("/tables/TABLE?"));
    }

    for table_type in ["VIEW", "EXTERNAL"] {
        let described = json!({"type": table_type, "numRows": "0", "numTotalLogicalBytes": "0"});
        let (listed, _) = answering(vec![ok(described)], |connection| {
            listing(connection, None, None, Some("dataset"), Some("events"))
        });
        assert_eq!(listed, "test-project[dataset[]]", "{table_type}");
    }
}
