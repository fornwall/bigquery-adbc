use adbc_core::error::Status;
use std::collections::BTreeMap;

use super::{DatasetId, MetadataClient, TableId, TableView};
use crate::test_support::http::{
    capture_requests, capture_requests_responding, capture_requests_until_stopped, error_body, ok,
};

const DATASET: DatasetId<'_> = DatasetId {
    project_id: "p",
    dataset_id: "d",
};

const TABLE: TableId<'_> = TableId {
    project_id: "p",
    dataset_id: "d",
    table_id: "t",
};

fn client() -> MetadataClient {
    client_at(crate::test_support::UNREACHABLE_ENDPOINT)
}

/// An anonymous client on `endpoint`.
fn client_at(endpoint: &str) -> MetadataClient {
    // Building any reqwest client needs the rustls provider the driver runtime installs.
    crate::runtime::install_crypto_provider();
    MetadataClient::new(
        google_cloud_auth::credentials::anonymous::Builder::new().build(),
        Some(endpoint),
        crate::rest::client::rest_client("metadata test").unwrap(),
        crate::test_support::short_timing(),
    )
}

#[test]
fn a_listing_page_has_entries_and_a_continuation() {
    let runtime = crate::runtime::new_runtime().unwrap();
    let (endpoint, captured) = capture_requests(vec![
        ok(serde_json::json!({
            "kind": "bigquery#datasetList",
            "nextPageToken": "page-2",
            "datasets": [
                {"datasetReference": {"projectId": "p", "datasetId": "first"}},
                {"id": "p:second"}
            ]
        })),
        ok(serde_json::json!({"tables": [
            {"tableReference": {"datasetId": "d", "tableId": "events"}, "type": "VIEW"}
        ]})),
    ]);
    let client = client_at(&endpoint);

    let page = runtime
        .block_on(client.list_datasets(None, "p", 1, "", true))
        .ok()
        .unwrap();
    assert_eq!(page.items, ["first".to_owned(), String::new()]);
    assert_eq!(page.next_page_token, "page-2");

    let page = runtime.block_on(client.list_tables(None, DATASET, "")).ok().unwrap();
    let reference = page.items[0].reference.as_ref().unwrap();
    assert_eq!(
        (reference.dataset_id.as_str(), reference.table_id.as_str()),
        ("d", "events")
    );
    assert_eq!(page.items[0].table_type, "VIEW");
    assert!(page.next_page_token.is_empty());
    captured.served(2);
}

/// `datasets.get` names the dataset BigQuery resolved the request to, which an exact metadata
/// filter reports; an answer without the reference names nothing.
#[test]
fn a_dataset_lookup_decodes_the_name_bigquery_resolved() {
    let runtime = crate::runtime::new_runtime().unwrap();
    for (response, expected) in [
        (
            serde_json::json!({"datasetReference": {"projectId": "p", "datasetId": "d"}}),
            "d",
        ),
        (serde_json::json!({}), ""),
    ] {
        let (endpoint, captured) = capture_requests(vec![(200, response)]);
        let client = client_at(&endpoint);
        let dataset = DatasetId {
            project_id: "p",
            dataset_id: "D",
        };
        let resolved = runtime.block_on(client.get_dataset(None, dataset)).ok().unwrap();
        assert_eq!(resolved, expected);
        assert_eq!(
            captured.join().unwrap()[0].path(),
            "/bigquery/v2/projects/p/datasets/D?fields=datasetReference%28datasetId%29"
        );
    }
}

/// Every dataset has a location, so a response without one is malformed, not a dataset that runs
/// jobs anywhere.
#[test]
fn a_dataset_location_lookup_requires_a_location() {
    let runtime = crate::runtime::new_runtime().unwrap();
    for (response, expected) in [
        (
            serde_json::json!({"location": "asia-northeast1"}),
            Ok("asia-northeast1"),
        ),
        (serde_json::json!({}), Err(())),
        (serde_json::json!({"location": ""}), Err(())),
    ] {
        let (endpoint, captured) = capture_requests(vec![(200, response)]);
        let client = client_at(&endpoint);
        let location = runtime.block_on(client.get_dataset_location(None, DATASET));
        captured.join().unwrap();
        match (location, expected) {
            (Ok(location), Ok(expected)) => assert_eq!(location, expected),
            (Err(failure), Err(())) => {
                let failure = failure.into_error("context");
                assert_eq!(failure.status, Status::InvalidData);
                assert_eq!(
                    failure.message,
                    "context: BigQuery returned dataset metadata without a location"
                );
            }
            (location, _) => panic!("unexpected lookup result: {:?}", location.ok()),
        }
    }
}

/// `get_table_schema` takes its table name from the caller, so a name carrying a slash or a
/// query delimiter must stay one path segment rather than reshaping the request.
#[test]
fn a_table_name_stays_one_path_segment() {
    let client = client();
    assert_eq!(
        client.table_url(TableId {
            project_id: "test-project",
            dataset_id: "dataset",
            table_id: "../../evil?view=FULL#",
        }),
        "http://127.0.0.1:1/bigquery/v2/projects/test-project/datasets/dataset/tables/\
         ..%2F..%2Fevil%3Fview%3DFULL%23"
    );
}

/// Every metadata request selects only the fields its caller consumes, and the percent-encoded
/// selector parses back as one query value.
#[test]
fn requests_select_the_fields_they_read() {
    let client = client();
    let dataset = DatasetId {
        project_id: "test-project",
        dataset_id: "dataset",
    };
    let table = TableId {
        project_id: "test-project",
        dataset_id: "dataset",
        table_id: "events",
    };
    let table_path = "/bigquery/v2/projects/test-project/datasets/dataset/tables/events";

    // Every view carries the BigQuery view it asks for.
    for (view, fields, view_parameter) in [
        // The views a metadata listing describes with carry the resolved names.
        (TableView::Type, "tableReference(datasetId,tableId),type", "BASIC"),
        (TableView::Schema, "schema", "BASIC"),
        (
            TableView::Constraints,
            "tableConstraints,tableReference(datasetId,tableId),type",
            "BASIC",
        ),
        (
            TableView::Basic,
            "schema,tableConstraints,tableReference(datasetId,tableId),type",
            "BASIC",
        ),
        (
            TableView::StorageStats,
            "lastModifiedTime,numActiveLogicalBytes,numBytes,numLongTermBytes,\
             numLongTermLogicalBytes,numPartitions,numPhysicalBytes,numRows,\
             numTimeTravelPhysicalBytes,numTotalLogicalBytes,numTotalPhysicalBytes,\
             streamingBuffer,tableReference(datasetId,tableId),type",
            "STORAGE_STATS",
        ),
        (
            TableView::Configuration,
            "clustering,description,encryptionConfiguration,expirationTime,\
             externalDataConfiguration,labels,materializedView,maxStaleness,\
             rangePartitioning,requirePartitionFilter,resourceTags,schema,timePartitioning,\
             type,view",
            "BASIC",
        ),
    ] {
        assert_url(
            &client.table_get_url(table, view),
            table_path,
            &[("fields", fields), ("view", view_parameter)],
        );
    }

    assert_url(
        &client.dataset_list_url("test-project", 1, "next/page", true),
        "/bigquery/v2/projects/test-project/datasets",
        &[
            ("all", "true"),
            ("fields", "datasets(datasetReference(datasetId)),nextPageToken"),
            ("maxResults", "1"),
            ("pageToken", "next/page"),
        ],
    );
    assert_url(
        &client.dataset_list_url("test-project", 1, "", false),
        "/bigquery/v2/projects/test-project/datasets",
        &[
            ("fields", "datasets(datasetReference(datasetId)),nextPageToken"),
            ("maxResults", "1"),
        ],
    );
    assert_url(
        &client.table_list_url(dataset, "next/page"),
        "/bigquery/v2/projects/test-project/datasets/dataset/tables",
        &[
            ("fields", "nextPageToken,tables(tableReference(datasetId,tableId),type)"),
            ("maxResults", "1000"),
            ("pageToken", "next/page"),
        ],
    );
}

fn assert_url(url: &str, expected_path: &str, expected_query: &[(&str, &str)]) {
    let parsed = reqwest::Url::parse(url).unwrap();
    assert_eq!(parsed.path(), expected_path);
    let query = parsed
        .query_pairs()
        .map(|(name, value)| (name.into_owned(), value.into_owned()))
        .collect::<BTreeMap<_, _>>();
    let expected = expected_query
        .iter()
        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
        .collect::<BTreeMap<_, _>>();
    assert_eq!(query, expected, "{url}");
}

/// A metadata read retries a 5xx or quota failure up to the attempt budget, and returns a verdict
/// on the resource at once.
#[test]
fn a_read_retries_transient_failures_only() {
    let rejection = |code: u16, reason: &str| (code, error_body(reason, "refused"));
    let budget = usize::try_from(crate::rest::retry::MAX_ATTEMPTS).unwrap();
    for (responses, expected) in [
        (
            vec![
                rejection(503, "backendError"),
                rejection(403, "rateLimitExceeded"),
                ok(serde_json::json!({})),
            ],
            None,
        ),
        (vec![rejection(404, "notFound")], Some(Status::NotFound)),
        (vec![rejection(403, "accessDenied")], Some(Status::Unauthorized)),
        (vec![rejection(503, "backendError"); budget], Some(Status::IO)),
    ] {
        let runtime = crate::runtime::new_runtime().unwrap();
        let requests = responses.len();
        let (endpoint, captured) = capture_requests(responses);
        let client = client_at(&endpoint);
        let status = runtime
            .block_on(client.get_dataset(None, DATASET))
            .err()
            .map(|failure| failure.into_error("failed to check p.d").status);
        assert_eq!(status, expected);
        assert_eq!(captured.join().unwrap().len(), requests, "{expected:?}");
    }
}

/// A request that never reached an answer is named by the caller's context, and keeps the
/// status, details and vendor code it was already classified with.
#[test]
fn a_failed_read_keeps_its_classification() {
    let mut failure = crate::error::error("refused", Status::IO);
    crate::error::record_http_status(&mut failure, reqwest::StatusCode::SERVICE_UNAVAILABLE);
    let converted = super::MetadataError::from(failure).into_error("failed to check ingest target p.d.t");
    assert_eq!(converted.message, "failed to check ingest target p.d.t: refused");
    assert_eq!(converted.status, Status::IO);
    assert_eq!(converted.vendor_code, 503);
    assert_eq!(
        converted.details,
        Some(vec![(crate::error::DETAIL_HTTP_STATUS.to_owned(), b"503".to_vec())])
    );
}

/// A blind patch waiting out its backoff after a 503 stops as soon as its operation is cancelled.
/// The hour-long backoff would otherwise outlast the test's wait.
#[test]
fn a_patch_can_be_cancelled_during_its_backoff() {
    use std::sync::mpsc;
    use std::time::Duration;

    use adbc_core::CancelHandle as _;

    use crate::cancellation::OperationCancelHandle;

    use crate::rest::retry::{RetryDelays, Schedule};

    let (endpoint, captured) = capture_requests(vec![(503, error_body("backendError", "Backend error."))]);
    let runtime = crate::runtime::new_runtime().unwrap();
    let client = MetadataClient {
        delays: RetryDelays::uniform(Schedule::new(Duration::from_secs(3600), Duration::from_secs(3600), 2.0)),
        ..client_at(&endpoint)
    };
    let (cancellation, operation) =
        crate::test_support::cancellation::operation(&runtime, crate::clients::ClientState::for_test());
    let (finished, result) = mpsc::channel();
    let patch_operation = operation.clone();
    let patch = std::thread::spawn(move || {
        let outcome =
            runtime.block_on(client.patch_table_description(Some(&patch_operation), TABLE, "A documented relation."));
        finished
            .send(outcome.err().map(|failure| failure.into_error("update p.d.t")))
            .unwrap();
    });

    // The mock has written the 503; give the driver a moment to read it and start its backoff.
    captured.served(1);
    std::thread::sleep(Duration::from_millis(100));
    OperationCancelHandle(cancellation).try_cancel().unwrap();

    let failure = result
        .recv_timeout(Duration::from_secs(30))
        .expect("cancellation must end the backoff")
        .expect("a cancelled patch must not succeed");
    assert_eq!(failure.status, Status::Cancelled, "{failure:?}");
    patch.join().unwrap();
    operation.finish();
}

/// A read that never got an answer is named once, by the caller's context, and not again by the
/// request beneath it.
#[test]
fn an_unanswered_read_is_named_once() {
    let attempts = usize::try_from(crate::rest::retry::MAX_ATTEMPTS).unwrap();
    // Every request is read whole and its connection closed without an answer.
    let (endpoint, captured) = capture_requests_responding(attempts, |_| None);
    let runtime = crate::runtime::new_runtime().unwrap();
    let client = client_at(&endpoint);
    let failure = runtime
        .block_on(client.get_dataset(None, DATASET))
        .expect_err("an unanswered read must fail")
        .into_error("failed to check p.d");
    assert_eq!(failure.status, Status::IO);
    assert!(
        failure
            .message
            .starts_with("failed to check p.d: error sending request"),
        "{}",
        failure.message
    );
    captured.served(attempts);
}

/// `tables.insert` is resent only after a rate-limit rejection, which applied nothing: a replay
/// after a 5xx might follow an unseen success and turn it into a 409. A failure made of rate limits
/// alone says that no table was created. The mock has an answer to spare, which a resend would use.
#[test]
fn a_table_insert_is_resent_only_after_a_rate_limit() {
    let schema = crate::rest::model::TableSchema::default();
    let limited = || (429, error_body("rateLimitExceeded", "slow down"));
    let budget = usize::try_from(crate::rest::retry::MAX_ATTEMPTS).unwrap();
    for (mut responses, expected) in [
        (
            vec![
                limited(),
                (403, error_body("rateLimitExceeded", "slow down")),
                ok(serde_json::json!({"etag": "e"})),
            ],
            None,
        ),
        (
            vec![limited(), (503, error_body("backendError", "unavailable"))],
            Some((Status::IO, true)),
        ),
        (vec![limited(); budget], Some((Status::IO, false))),
        (
            vec![(409, error_body("duplicate", "Already Exists: Table p:d.t"))],
            Some((Status::AlreadyExists, true)),
        ),
    ] {
        let runtime = crate::runtime::new_runtime().unwrap();
        let requests = responses.len();
        responses.push(limited());
        let (endpoint, server) = capture_requests_until_stopped(responses);
        let answer = runtime.block_on(client_at(&endpoint).insert_table(None, TABLE, &schema));
        let failure = answer.err().map(|failure| {
            let may_have_applied = failure.may_have_applied();
            (failure.into_error("failed to create p.d.t").status, may_have_applied)
        });
        let captured = server.stop();
        assert_eq!(captured.len(), requests, "the insert was sent again: {expected:?}");
        assert_eq!(failure, expected);
        for request in &captured {
            assert_eq!(request.raw_body, captured[0].raw_body);
            assert_eq!(request.path(), "/bigquery/v2/projects/p/datasets/d/tables?fields=etag");
        }
    }
}

/// BigQuery's 10 MB request cap is a query's, which `crate::rest::jobs` explains. A metadata
/// write refused as too large keeps the plain rejection.
#[test]
fn a_write_refused_as_too_large_is_not_explained() {
    let runtime = crate::runtime::new_runtime().unwrap();
    let (endpoint, captured) = capture_requests(vec![(413, serde_json::json!("<!DOCTYPE html>"))]);
    let failure = runtime
        .block_on(client_at(&endpoint).patch_table_description(None, TABLE, "described"))
        .map_err(|failure| failure.into_error("failed to describe p.d.t"))
        .unwrap_err();
    assert_eq!(captured.join().unwrap().len(), 1);
    assert_eq!(failure.status, Status::InvalidArguments);
    assert_eq!(
        failure.message,
        "failed to describe p.d.t: Payload Too Large (HTTP 413)"
    );
}
