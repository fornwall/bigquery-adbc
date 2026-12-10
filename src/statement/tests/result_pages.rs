//! Results that do not fit in their first page and are read over REST, because the read session is
//! refused or Storage Read is turned off.

use super::*;
use crate::options::BigQueryDatabaseOption;
use crate::test_support::driver::test_connection_with;
use crate::test_support::grpc::{INVALID_ARGUMENT, MockPlan, StorageMock};
use crate::test_support::http::error_body;

const ROWS: usize = 12_000;

/// The first row and the row limit of the page that a request asks for.
fn requested_page(request: &CapturedRequest) -> Option<(usize, usize)> {
    if request.line.starts_with("POST ") {
        let limit = request.body["maxResults"].as_u64().unwrap();
        return Some((0, usize::try_from(limit).unwrap()));
    }
    let (_, query) = request.path().split_once("/queries/job_pages?")?;
    let parameter = |name: &str| query.split('&').find_map(|pair| pair.strip_prefix(name)?.parse().ok());
    Some((parameter("pageToken=").unwrap_or(0), parameter("maxResults=").unwrap()))
}

/// Answers for a job whose result is the numbers below [`ROWS`], in the pages asked for. As
/// BigQuery does, refuses a page with the row `too_large` and names the job to a repeated query.
fn answer(request: &CapturedRequest, too_large: Option<usize>, refused_query: &mut bool) -> (u16, serde_json::Value) {
    let Some((first, limit)) = requested_page(request) else {
        let table = json!({"projectId": "fixture-project", "datasetId": "_anon", "tableId": "results"});
        return done_job(
            "job_pages",
            json!({
                "configuration": {"query": {"destinationTable": table}},
                "statistics": {"query": {"statementType": "SELECT"}}
            }),
        );
    };
    if *refused_query && request.line.starts_with("POST ") {
        let message = "Already Exists: Job fixture-project:EU.job_pages";
        return (409, error_body("duplicate", message));
    }
    let end = ROWS.min(first + limit);
    if too_large.is_some_and(|row| (first..end).contains(&row)) {
        *refused_query |= request.line.starts_with("POST ");
        return (403, error_body("responseTooLarge", "exceeds max row limit"));
    }
    let rows: Vec<_> = (first..end).map(|row| json!({"f": [{"v": row.to_string()}]})).collect();
    let mut page = json!({
        "statementType": "SELECT",
        "schema": integer_schema("n"),
        "totalRows": ROWS.to_string(),
        "rows": rows
    });
    if end < ROWS {
        page["pageToken"] = json!(end.to_string());
    }
    completed_job("job_pages", page)
}

/// The rows of a result, the failure that ended them, and the pages asked for.
type Outcome = (Vec<i64>, Option<String>, Vec<(usize, usize)>);

/// Reads the result from a query or from its partition, with its read session refused.
fn read(partition: bool, too_large: Option<usize>, requests: usize) -> Outcome {
    read_with(true, partition, too_large, requests)
}

/// [`read`], but the statement turns Storage Read off unless `storage_read`.
fn read_with(storage_read: bool, partition: bool, too_large: Option<usize>, requests: usize) -> Outcome {
    let runtime = crate::runtime::new_runtime().unwrap();
    let storage = StorageMock::start(
        &runtime,
        MockPlan {
            session_refusals: vec![INVALID_ARGUMENT],
            ..MockPlan::default()
        },
    );
    let mut refused_query = false;
    let (endpoint, server) = capture_requests_responding(requests, move |request| {
        Some(answer(request, too_large, &mut refused_query))
    });
    let storage_endpoint = storage.endpoint().to_owned().into();
    let mut connection = test_connection_with(
        &endpoint,
        [(BigQueryDatabaseOption::StorageEndpoint.into(), storage_endpoint)],
    );
    let mut statement = connection.new_statement().unwrap();
    statement.set_sql_query("SELECT n FROM t").unwrap();
    set_option(&mut statement, BqOption::UseStorageApiDisabledClient, !storage_read);

    let reader = if partition {
        let result = statement.execute_partitions().unwrap();
        connection.read_partition(&result.partitions[0]).unwrap()
    } else {
        statement.execute().unwrap()
    };
    let mut rows = Vec::new();
    let mut failure = None;
    for batch in reader {
        match batch {
            Ok(batch) => rows.extend_from_slice(typed::<Int64Array>(batch.column(0)).values()),
            Err(error) => failure = Some(error.to_string()),
        }
    }
    assert_eq!(
        storage.session_user_agents().len(),
        usize::from(storage_read),
        "Storage Read was not tried as often as expected"
    );
    let pages = server.served(requests).iter().filter_map(requested_page).collect();
    (rows, failure, pages)
}

/// The first page's rows are kept and reading goes on from its token, so a refused read session
/// neither loses nor repeats a row.
#[test]
fn a_refused_read_session_goes_on_over_rest() {
    let every_row: Vec<_> = (0..i64::try_from(ROWS).unwrap()).collect();

    let (rows, failure, pages) = read(false, None, 3);
    assert_eq!(failure, None);
    assert_eq!(pages, [(0, 10_000), (10_000, 100_000)]);
    assert!(rows == every_row, "the query returned {} rows", rows.len());

    let (rows, failure, pages) = read(true, None, 4);
    assert_eq!(failure, None);
    assert_eq!(pages, [(0, 0), (0, 1_000), (1_000, 100_000)]);
    assert!(rows == every_row, "the partition returned {} rows", rows.len());
}

/// The connection that reads this partition would use Storage Read.
#[test]
fn a_partition_keeps_the_options_of_its_statement() {
    let (rows, failure, _) = read_with(false, true, None, 4);
    assert_eq!(failure, None);
    assert_eq!(rows.len(), ROWS);
}

/// REST cannot return a row over 20 MiB. One after the first page ends the result with an error
/// that says how to read it, never as if the rows before it were all.
#[test]
fn a_row_too_large_for_a_further_page_fails_the_read() {
    for (partition, too_large, requests, expected_pages) in [
        (false, 11_000, 3, vec![(0, 10_000), (10_000, 100_000)]),
        // The answer to the query would hold the row, but the first page of its job does not.
        (
            false,
            5_000,
            5,
            vec![(0, 10_000), (0, 10_000), (0, 1_000), (1_000, 100_000)],
        ),
        (true, 5_000, 4, vec![(0, 0), (0, 1_000), (1_000, 100_000)]),
    ] {
        let (rows, failure, pages) = read(partition, Some(too_large), requests);
        assert_eq!(pages, expected_pages);
        assert!(rows.iter().copied().eq(0..i64::try_from(rows.len()).unwrap()));
        assert!(rows.len() <= too_large, "read {} rows", rows.len());
        let failure = failure.expect("the result ended as if it were complete");
        for part in [
            "exceeds max row limit",
            "bigquery.query.use_storage_api_disabled_client",
            "job_pages",
        ] {
            assert!(failure.contains(part), "{failure}");
        }
    }
}
