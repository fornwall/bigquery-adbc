//! `table_metadata.rs`: the dataset and table walks, their page tokens, the describe fan-out,
//! and how a listing reports a metadata error.

use super::*;
use crate::test_support::errors::assert_message_omits;

/// Cancellation reaches a resent table request that BigQuery does not answer.
#[test]
fn discovery_can_be_cancelled_while_it_retries() {
    use crate::test_support::http::capture_requests_responding;
    use std::sync::mpsc;
    use std::time::Duration;

    for exact in [false, true] {
        let (seen, received) = mpsc::channel();
        let (release, released) = mpsc::channel();
        let count = 2;
        let mut attempts = 0;
        let (endpoint, requests) = capture_requests_responding(count, move |request| {
            if !request.path().contains("/tables") {
                return Some((200, json!({})));
            }
            attempts += 1;
            if attempts == 1 {
                return Some((503, json!({"error": {"message": "backend failure"}})));
            }
            seen.send(()).unwrap();
            released.recv().unwrap();
            None
        });
        let connection = anonymous_connection_at(&endpoint);
        let cancel = connection.get_cancel_handle();
        let (finished, result) = mpsc::channel();
        let worker = thread::spawn(move || {
            let failure = connection
                .get_objects(
                    ObjectDepth::Tables,
                    None,
                    Some("dataset"),
                    exact.then_some("events"),
                    None,
                    None,
                )
                .err()
                .expect("discovery must be cancelled");
            finished.send(failure).unwrap();
        });
        received.recv_timeout(Duration::from_secs(30)).unwrap();
        cancel.try_cancel().unwrap();
        let result = result.recv_timeout(Duration::from_secs(30));
        release.send(()).unwrap();
        let failure = result.unwrap();
        worker.join().unwrap();
        assert_eq!(requests.join().unwrap().len(), count);
        assert_eq!(failure.status, Status::Cancelled);
    }
}

/// dbt 2.0 classifies a missing relation by the literal `404 Not Found:` substring in
/// the message (`is_bigquery_not_found_error`), ignoring the ADBC status, so both
/// missing-table shapes must contain that exact spelling.
#[test]
fn missing_table_errors_say_404_not_found() {
    // A missing table, and a table or dataset ID BigQuery rejects, which ADBC GetTableSchema
    // also reports as missing. All keep the rejection's structured details.
    for (status, body, reason, message) in [
        (
            reqwest::StatusCode::NOT_FOUND,
            br#"{"error": {"errors": [{"reason": "notFound", "message": "Not found: Table p:d.t"}], "message": "Not found: Table p:d.t"}}"#.as_slice(),
            "notFound",
            "failed to get BigQuery table metadata for p.d.t: 404 Not Found: notFound: Not found: \
             Table p:d.t (HTTP 404)",
        ),
        (
            reqwest::StatusCode::BAD_REQUEST,
            br#"{"error": {"errors": [{"reason": "invalid", "message": "Invalid table ID"}], "message": "Invalid table ID"}}"#.as_slice(),
            "invalid",
            "failed to get BigQuery table metadata for p.d.t: 404 Not Found: BigQuery rejected the \
             dataset or table ID: invalid: Invalid table ID (HTTP 400)",
        ),
        (
            reqwest::StatusCode::BAD_REQUEST,
            br#"{"error": {"errors": [{"reason": "invalid", "message": "Invalid dataset ID \"d\""}], "message": "Invalid dataset ID \"d\""}}"#.as_slice(),
            "invalid",
            "failed to get BigQuery table metadata for p.d.t: 404 Not Found: BigQuery rejected the \
             dataset or table ID: invalid: Invalid dataset ID \"d\" (HTTP 400)",
        ),
    ] {
        let source = MetadataError::Rejected(status, bytes::Bytes::from_static(body));
        let converted = table_metadata_error("p", "d", "t", source);
        assert_eq!(converted.status, Status::NotFound);
        assert_eq!(converted.message, message);
        assert_eq!(
            converted.details,
            Some(vec![
                (
                    crate::error::DETAIL_REASON.to_owned(),
                    reason.as_bytes().to_vec()
                ),
                (
                    crate::error::DETAIL_HTTP_STATUS.to_owned(),
                    status.as_u16().to_string().into_bytes()
                ),
            ])
        );
    }

    let source = MetadataError::Rejected(
        reqwest::StatusCode::FORBIDDEN,
        bytes::Bytes::from_static(br#"{"error": {"message": "Access Denied"}}"#),
    );
    let converted = table_metadata_error("p", "d", "t", source);
    assert_eq!(converted.status, Status::Unauthorized);
    assert_message_omits(&converted, &["404 Not Found:"]);

    // A failure that never reached the service keeps its status, reported under the caller's
    // own account of the operation that was running.
    let converted = table_metadata_error(
        "p",
        "d",
        "t",
        MetadataError::from(crate::error::error("the statement was cancelled", Status::Cancelled)),
    );
    assert_eq!(converted.status, Status::Cancelled);
    assert_eq!(
        converted.message,
        "failed to get BigQuery table metadata for p.d.t: the statement was cancelled"
    );
}

/// dbt 2.0 panics on an unknown BigQuery table type, so only the five REST kinds pass through;
/// anything else, including an omitted type, is `TABLE`. Listings spell a materialized view as
/// `INFORMATION_SCHEMA.TABLES` does, and `get_table_schema`'s `Type` keeps the REST spelling.
#[test]
fn an_unknown_table_type_is_reported_as_table() {
    for (kind, reported) in [
        ("TABLE", "TABLE"),
        ("VIEW", "VIEW"),
        ("EXTERNAL", "EXTERNAL"),
        ("MATERIALIZED_VIEW", "MATERIALIZED VIEW"),
        ("SNAPSHOT", "SNAPSHOT"),
    ] {
        assert_eq!(bigquery_table_type(kind), kind);
        assert_eq!(reported_table_type(kind), reported);
    }
    // The empty type BigQuery omits, a type it might grow, the INFORMATION_SCHEMA spellings the
    // REST API never sends, and a casing it does not send.
    for unknown in ["", "SEMANTIC_VIEW", "BASE TABLE", "MATERIALIZED VIEW", "CLONE", "view"] {
        assert_eq!(bigquery_table_type(unknown), "TABLE", "{unknown}");
        assert_eq!(reported_table_type(unknown), "TABLE", "{unknown}");
    }
}

/// A `get_objects` filter accepts the INFORMATION_SCHEMA name of a table and the REST spelling of
/// a materialized view, and matches every other entry exactly.
#[test]
fn table_type_filters_accept_other_spellings() {
    for (requested, expected) in [
        ("BASE TABLE", "TABLE"),
        ("MATERIALIZED_VIEW", "MATERIALIZED VIEW"),
        ("MATERIALIZED VIEW", "MATERIALIZED VIEW"),
        ("TABLE", "TABLE"),
        ("CLONE", "CLONE"),
        ("base table", "base table"),
    ] {
        assert_eq!(requested_table_type(requested), expected, "{requested}");
    }
}

/// Both walks keep every page's rows, send the previous page's token, and stop only at an empty
/// token. Every dataset page sends `all=true`, so hidden datasets reach GetObjects too.
#[test]
fn listings_follow_every_page_token() {
    let dataset: fn(&str) -> serde_json::Value = |dataset_id| json!({"datasetReference": {"datasetId": dataset_id}});
    for (depth, db_schema, key, entry, path, fields) in [
        (
            ObjectDepth::Schemas,
            None,
            "datasets",
            dataset,
            "datasets?",
            "fields=datasets%28datasetReference%28datasetId%29%29%2CnextPageToken&all=true",
        ),
        (
            ObjectDepth::Tables,
            Some("dataset"),
            "tables",
            listed_table as fn(&str) -> serde_json::Value,
            "datasets/dataset/tables?",
            "fields=nextPageToken%2Ctables%28tableReference%28datasetId%2CtableId%29%2Ctype%29",
        ),
    ] {
        let (endpoint, requests) = capture_requests(vec![
            ok(json!({key: [entry("alpha")], "nextPageToken": "page-2"})),
            ok(json!({key: [entry("_hidden")], "nextPageToken": "page-3"})),
            (200, json!({key: [entry("gamma")]})),
        ]);
        let connection = anonymous_connection_at(&endpoint);

        let batch = objects_batch(&connection, depth, db_schema, None, None);
        let schemas = child_structs(batch.column(1));
        let names = if depth == ObjectDepth::Schemas {
            strings(schemas.column(0))
        } else {
            strings(child_structs(schemas.column(1)).column(0))
        };
        assert_eq!(names, ["_hidden", "alpha", "gamma"], "{key}");

        let prefix = format!("/bigquery/v2/projects/test-project/{path}maxResults=1000&");
        assert_eq!(
            paths(&requests.join().unwrap()),
            [
                format!("{prefix}{fields}"),
                format!("{prefix}pageToken=page-2&{fields}"),
                format!("{prefix}pageToken=page-3&{fields}"),
            ]
        );
    }
}

/// A repeated token would otherwise loop forever while the result grows without bound.
#[test]
fn a_repeated_page_token_is_refused() {
    let dataset = |dataset_id: &str| json!({"datasetReference": {"datasetId": dataset_id}});
    let (endpoint, requests) = capture_requests(vec![
        ok(json!({"datasets": [dataset("alpha")], "nextPageToken": "stuck"})),
        ok(json!({"datasets": [dataset("beta")], "nextPageToken": "stuck"})),
    ]);
    let connection = anonymous_connection_at(&endpoint);

    let failure = connection
        .get_objects(ObjectDepth::Schemas, None, None, None, None, None)
        .err()
        .expect("a repeated page token is refused");
    assert_failure(&failure, Status::InvalidData, &["repeated a page token"]);

    // The walk stopped at the repeat rather than requesting "stuck" a third time.
    requests.served(2);
}

/// More tables than are requested at once.
#[test]
fn every_listed_table_is_described_once() {
    let (endpoint, requests) = capture_requests(crowded_dataset_responses(TABLES));
    let connection = anonymous_connection_at(&endpoint);

    let batch = objects_batch(&connection, ObjectDepth::Columns, Some("dataset"), None, None);
    let tables = child_structs(child_structs(batch.column(1)).column(1));
    assert_eq!(
        strings(tables.column(0)),
        (0..TABLES).map(|index| format!("table-{index:02}")).collect::<Vec<_>>()
    );
    assert_eq!(child_structs(tables.column(2)).len(), TABLES);

    let mut described = requests
        .join()
        .unwrap()
        .iter()
        .filter_map(|request| Some(request.path().split("/tables/").nth(1)?.to_owned()))
        .collect::<Vec<_>>();
    described.sort_unstable();
    assert_eq!(
        described,
        (0..TABLES)
            .map(|index| {
                format!("table-{index:02}?view=BASIC&fields=schema%2CtableConstraints%2CtableReference%28datasetId%2CtableId%29%2Ctype")
            })
            .collect::<Vec<_>>()
    );
}

/// A table dropped after it was listed answers 404, and another user's anonymous result table 403.
/// Either drops out alone: an escaping 404 would read as a missing dataset.
#[test]
fn an_unreadable_table_leaves_the_others_listed() {
    for depth in [Some(ObjectDepth::Columns), None] {
        for refusal in [
            (404, not_found_response()),
            (403, error_body("accessDenied", "Forbidden")),
        ] {
            let mut responses = crowded_dataset_responses(TABLES);
            for (_, metadata) in &mut responses[1..] {
                metadata["numRows"] = json!("42");
            }
            responses[1] = refusal;
            let (endpoint, requests) = capture_requests(responses);
            let connection = anonymous_connection_at(&endpoint);

            let batch = only_batch(discover_metadata(&connection, depth, None, Some("dataset"), None));
            let schemas = child_structs(batch.column(1));
            assert_eq!(strings(schemas.column(0)), ["dataset"]);
            // Which table is asked about first is up to the walk; that only one is dropped is not.
            assert_eq!(child_structs(schemas.column(1)).len(), TABLES - 1);
            requests.served(TABLES + 1);
        }
    }
}

/// Every dataset's `tables.list` is in flight at once. The server holds its answers until every
/// listing has arrived, which a sequential walk never reaches.
#[test]
fn datasets_are_listed_concurrently() {
    use crate::test_support::http::{accept, mock_listener, read_captured_request, retire, write_response};

    const DATASETS: usize = 4;
    let (listener, endpoint) = mock_listener();
    let server = thread::spawn(move || {
        let mut held = Vec::new();
        while held.len() < DATASETS {
            let mut stream = accept(&listener, None).unwrap();
            let Some(request) = read_captured_request(&mut stream) else {
                continue;
            };
            let path = request.path();
            if let Some(dataset) = path
                .strip_prefix("/bigquery/v2/projects/test-project/datasets/")
                .and_then(|rest| rest.split_once("/tables?"))
            {
                held.push((stream, dataset.0.to_owned()));
            } else {
                let datasets = (0..DATASETS)
                    .map(|index| json!({"datasetReference": {"datasetId": format!("d{index}")}}))
                    .collect::<Vec<_>>();
                write_response(&mut stream, 200, &json!({ "datasets": datasets }));
            }
        }
        retire(listener);
        for (mut stream, dataset) in held {
            write_response(
                &mut stream,
                200,
                &json!({"tables": [listed_table(&format!("{dataset}_table"))]}),
            );
        }
    });
    let connection = anonymous_connection_at(&endpoint);

    let batch = objects_batch(&connection, ObjectDepth::Tables, None, None, None);
    server.join().unwrap();
    let schemas = child_structs(batch.column(1));
    let tables = child_structs(schemas.column(1));
    assert_eq!(
        strings(tables.column(0)),
        (0..DATASETS).map(|index| format!("d{index}_table")).collect::<Vec<_>>()
    );
}
