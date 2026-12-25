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
    const TABLE: TableId<'_> = TableId {
        project_id: "p",
        dataset_id: "d",
        table_id: "t",
    };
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
        let source = RequestFailure::rejected(status, bytes::Bytes::from_static(body));
        let converted = table_metadata_error(TABLE, source);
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

    let source = RequestFailure::rejected(
        reqwest::StatusCode::FORBIDDEN,
        bytes::Bytes::from_static(br#"{"error": {"message": "Access Denied"}}"#),
    );
    let converted = table_metadata_error(TABLE, source);
    assert_eq!(converted.status, Status::Unauthorized);
    assert_message_omits(&converted, &["404 Not Found:"]);

    // A failure that never reached the service keeps its status, reported under the caller's
    // own account of the operation that was running.
    let converted = table_metadata_error(
        TABLE,
        RequestFailure::from(crate::error::error("the statement was cancelled", Status::Cancelled)),
    );
    assert_eq!(converted.status, Status::Cancelled);
    assert_eq!(
        converted.message,
        "failed to get BigQuery table metadata for p.d.t: the statement was cancelled"
    );
}

/// dbt 2.0 panics on an unknown BigQuery table type, so a type the REST API might grow, an omitted one
/// and a casing it does not send are each `TABLE`.
#[test]
fn an_unknown_table_type_is_reported_as_table() {
    for (rest_type, reported) in [
        ("TABLE", "TABLE"),
        ("VIEW", "VIEW"),
        ("EXTERNAL", "EXTERNAL"),
        ("MATERIALIZED_VIEW", "MATERIALIZED VIEW"),
        ("SNAPSHOT", "SNAPSHOT"),
        ("", "TABLE"),
        ("SEMANTIC_VIEW", "TABLE"),
        ("view", "TABLE"),
    ] {
        assert_eq!(reported_table_type(rest_type), reported, "{rest_type}");
        assert!(crate::connection::info::TABLE_TYPES.contains(&reported));
    }
}

/// Both walks keep every page's rows, send the previous page's token, and stop only at an empty
/// token. Every dataset page sends `all=true`, so hidden datasets reach GetObjects too, and asks for
/// the locations that BigQuery left out. The test of `diag.rs` looks for the one warning about them.
#[test]
fn listings_follow_every_page_token() {
    for (depth, db_schema, expected, path, fields) in [
        (
            ObjectDepth::Schemas,
            None,
            "test-project[_hidden, alpha, gamma]",
            "test-project/datasets?maxResults=1000&",
            "fields=datasets%28datasetReference%28datasetId%29%29%2CnextPageToken%2Cunreachable&all=true",
        ),
        (
            ObjectDepth::Tables,
            Some("dataset"),
            "test-project[dataset[_hidden, alpha, gamma]]",
            "test-project/datasets/dataset/tables?maxResults=1000&",
            "fields=nextPageToken%2Ctables%28tableReference%28datasetId%2CtableId%29%2Ctype%29",
        ),
    ] {
        let page = |name, next, unreachable: &[&str]| {
            ok(json!({
                "datasets": [dataset(name)],
                "tables": [listed_table(name)],
                "nextPageToken": next,
                "unreachable": unreachable
            }))
        };
        let pages = vec![
            page("alpha", "page-2", &["europe-west5"]),
            page("_hidden", "page-3", &["asia-south2", "europe-west5"]),
            page("gamma", "", &[]),
        ];
        let (listed, paths) = answering(pages, |c| listing(c, Some(depth), None, db_schema, None));
        assert_eq!(listed, expected);
        assert_eq!(
            paths,
            ["", "pageToken=page-2&", "pageToken=page-3&"].map(|token| format!("{path}{token}{fields}"))
        );
    }
}

/// A repeated token would otherwise loop forever while the result grows without bound.
#[test]
fn a_repeated_page_token_is_refused() {
    for (depth, db_schema) in [(ObjectDepth::Schemas, None), (ObjectDepth::Tables, Some("dataset"))] {
        // The walk stops at the repeat rather than requesting "stuck" a third time.
        let (failure, _) = answering(vec![ok(json!({"nextPageToken": "stuck"})); 2], |connection| {
            discover_metadata(connection, Some(depth), None, db_schema, None).err()
        });
        let failure = failure.expect("a repeated page token is refused");
        assert_failure(&failure, Status::InvalidData, &["repeated a page token"]);
    }
}

/// More tables than are requested at once.
#[test]
fn every_listed_table_is_described_once() {
    let names = (0..TABLES).map(|index| format!("table-{index:02}")).collect::<Vec<_>>();
    let (batch, mut paths) = answering(crowded_dataset_responses(TABLES), |connection| {
        objects_batch(connection, ObjectDepth::Columns, Some("dataset"), None, None)
    });
    assert_eq!(outline(&batch), format!("test-project[dataset[{}]]", names.join(", ")));
    assert_eq!(child_structs(listed_tables(&batch).column(2)).len(), TABLES);

    let mut described = paths.split_off(1);
    described.sort_unstable();
    let fields = "schema%2CtableConstraints%2CtableReference%28datasetId%2CtableId%29%2Ctype";
    let expected = names
        .iter()
        .map(|name| format!("test-project/datasets/dataset/tables/{name}?view=BASIC&fields={fields}"));
    assert_eq!(described, expected.collect::<Vec<_>>());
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
            let (listed, _) = answering(responses, |c| listing(c, depth, None, Some("dataset"), None));
            // Which table is asked about first is up to the walk; that only one is dropped is not.
            assert!(listed.starts_with("test-project[dataset["), "{listed}");
            assert_eq!(listed.matches("table-").count(), TABLES - 1);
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
                let datasets = ["d0", "d1", "d2", "d3"].map(dataset);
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

    let listed = listing(&connection, Some(ObjectDepth::Tables), None, None, None);
    server.join().unwrap();
    assert_eq!(
        listed,
        "test-project[d0[d0_table], d1[d1_table], d2[d2_table], d3[d3_table]]"
    );
}
