use std::sync::{Arc, mpsc};
use std::time::Duration;

use arrow_array::Int64Array;
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_schema::{DataType, Field, Schema};
use serde_json::json;

use super::*;
use crate::pipeline::QUERY_RESULT_BUFFER_SIZE;
use crate::rows::RestValue;
use crate::runtime::new_runtime;
use crate::test_support::UNREACHABLE_ENDPOINT;
use crate::test_support::cancellation::job_client;
use crate::test_support::http::{
    accept, capture_requests, capture_requests_gated, mock_listener, ok, read_captured_request, retire, write_response,
};

fn row(value: impl Copy + ToString) -> RestRow {
    RestRow {
        cells: vec![RestValue::String(value.to_string())],
    }
}

fn values(rows: Vec<RestRow>) -> Vec<String> {
    rows.into_iter()
        .map(|row| row.cells.into_iter().next().unwrap().as_str().unwrap().to_owned())
        .collect()
}

/// A pager over `rows` and, with a token, further pages of job `project:EU.job`.
fn pager(client: RestClient, rows: Vec<RestRow>, page_token: Option<&str>) -> Pager {
    Pager {
        client,
        reference: page_token.map(|_| JobReference::new("project", Some("EU"), "job".to_owned())),
        operation: None,
        rows: rows.into_iter(),
        page_token: page_token.map(ToOwned::to_owned),
    }
}

/// The driver error inside a failed read.
fn driver_error(failure: &ArrowError) -> &adbc_core::error::Error {
    let ArrowError::ExternalError(source) = failure else {
        panic!("expected an embedded driver error, got {failure:?}");
    };
    source.downcast_ref().unwrap()
}

fn integer_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, true)]))
}

#[test]
fn a_short_page_reuses_its_row_allocation() {
    let (runtime, client) = job_client(UNREACHABLE_ENDPOINT);
    let rows = vec![row("first"), row("second")];
    let allocation = rows.as_ptr();
    let mut pager = pager(client, rows, None);
    let sink = ResultSink::for_test();
    let batch = runtime.block_on(pager.next_batch(&sink)).unwrap().unwrap();
    assert_eq!(batch.as_ptr(), allocation);
    assert_eq!(values(batch), ["first", "second"]);
}

#[test]
fn a_page_splits_into_batches_in_order() {
    for row_count in [BATCH_SIZE - 1, BATCH_SIZE, BATCH_SIZE + 1, 2 * BATCH_SIZE + 1] {
        let (runtime, client) = job_client(UNREACHABLE_ENDPOINT);
        let mut pager = pager(client, (0..row_count).map(row).collect(), None);
        let sink = ResultSink::for_test();
        let mut actual = Vec::new();
        loop {
            let batch = runtime.block_on(pager.next_batch(&sink)).unwrap().unwrap();
            if batch.is_empty() {
                assert_eq!(batch.capacity(), 0);
                break;
            }
            assert!(batch.len() <= BATCH_SIZE);
            actual.extend(values(batch));
        }
        let expected = (0..row_count).map(|index| index.to_string());
        assert_eq!(actual, expected.collect::<Vec<_>>());
    }
}

#[test]
fn further_pages_follow_their_tokens() {
    let (endpoint, captured) = capture_requests(vec![
        ok(json!({
            "jobComplete":true,
            "jobReference":{"projectId":"project","jobId":"job","location":"EU"},
            "rows":[{"f":[{"v":"second"}]}],
            "pageToken":"next +/token"
        })),
        ok(json!({
            "jobComplete":true,
            "jobReference":{"projectId":"project","jobId":"job"},
            "rows":[],
            "pageToken":"last/token"
        })),
        ok(json!({
            "jobComplete":true,
            "rows":[{"f":[{"v":"third"}]}],
            "errors":[{"reason":"warning","message":"successful page warning"}]
        })),
    ]);
    let (runtime, client) = job_client(&endpoint);
    let mut pager = pager(client, vec![row("first")], Some("first/token ?"));
    let sink = ResultSink::for_test();
    for expected in ["first", "second", "third"] {
        let rows = runtime.block_on(pager.next_batch(&sink)).unwrap().unwrap();
        assert_eq!(values(rows), [expected]);
    }
    let rows = runtime.block_on(pager.next_batch(&sink)).unwrap().unwrap();
    assert!(rows.is_empty(), "the last page has no token to follow");

    let captured = captured.served(3);
    let expected_prefix = "/bigquery/v2/projects/project/queries/job?maxResults=100000&timeoutMs=45000&formatOptions.useInt64Timestamp=true&location=EU&pageToken=";
    assert_eq!(captured[0].path(), format!("{expected_prefix}first%2Ftoken%20%3F"));
    assert_eq!(captured[1].path(), format!("{expected_prefix}next%20%2B%2Ftoken"));
    assert_eq!(captured[2].path(), format!("{expected_prefix}last%2Ftoken"));
}

#[test]
fn a_repeated_page_token_is_rejected() {
    let (endpoint, captured) = capture_requests(vec![ok(json!({
        "jobComplete":true,
        "rows":[{"f":[{"v":"duplicate"}]}],
        "pageToken":"same"
    }))]);
    let (runtime, client) = job_client(&endpoint);
    let mut pager = pager(client, vec![row("first")], Some("same"));
    let sink = ResultSink::for_test();
    let rows = runtime.block_on(pager.next_batch(&sink)).unwrap().unwrap();
    assert_eq!(values(rows), ["first"]);
    let failure = runtime.block_on(pager.next_batch(&sink)).unwrap_err();
    assert!(failure.to_string().contains("repeated a query result page token"));
    let failure = driver_error(&failure);
    assert_eq!(failure.status, adbc_core::error::Status::InvalidData);
    assert!(failure.message.ends_with(
        " (Query: https://console.cloud.google.com/bigquery?project=project&j=bq:EU:job&page=queryresults)"
    ));
    captured.served(1);
}

#[test]
fn a_page_of_another_job_is_rejected() {
    let (endpoint, captured) = capture_requests(vec![ok(json!({
        "jobComplete":true,
        "jobReference":{"projectId":"project","jobId":"other","location":"EU"},
        "rows":[{"f":[{"v":"poisoned"}]}]
    }))]);
    let (runtime, client) = job_client(&endpoint);
    let mut pager = pager(client, Vec::new(), Some("next"));
    let sink = ResultSink::for_test();
    let failure = runtime.block_on(pager.next_batch(&sink)).unwrap_err();
    assert!(
        failure
            .to_string()
            .contains("names job project:EU.other, but the request was for job project:EU.job"),
        "{failure}"
    );
    let failure = driver_error(&failure);
    assert_eq!(failure.status, adbc_core::error::Status::InvalidData);

    // The refusal comes before the page is handed on: the rejected page's rows are dropped
    // rather than buffered, so the pager has nothing left to deliver and no token to follow.
    let rows = runtime.block_on(pager.next_batch(&sink)).unwrap().unwrap();
    assert!(rows.is_empty(), "a rejected page delivered its rows");
    captured.served(1);
}

#[test]
fn rows_at_hand_do_not_wait_for_the_next_page() {
    for concurrency in [1, 10] {
        for row_count in [1, BATCH_SIZE, 10_000] {
            let (requested, request_received) = tokio::sync::oneshot::channel();
            let (release, wait_for_release) = mpsc::channel();
            let (endpoint, captured) = capture_requests_gated(
                vec![ok(json!({"jobComplete":true,"rows":[{"f":[{"v":"10000"}]}]}))],
                // No wall-clock bound on the reader: a pager that withheld resident rows until
                // this page arrived would never send the release, and the gate's own timeout
                // then drops the page whose row the test waits for below.
                move || {
                    requested.send(()).unwrap();
                    wait_for_release.recv_timeout(Duration::from_secs(60)).is_ok()
                },
            );
            let runtime = new_runtime().unwrap();
            let rows = (0..row_count).map(row).collect();
            let pager = pager(RestClient::for_test(&endpoint), rows, Some("next"));
            let schema = integer_schema();
            let (sink, mut batches) = ResultSink::for_test_reading(schema);
            let mut options = QueryResultOptions::default();
            options.set_prefetch_concurrency("prefetch", concurrency).unwrap();
            let producer = runtime.spawn(deliver_pages(pager, sink, options));
            runtime.block_on(async {
                tokio::time::timeout(Duration::from_secs(5), request_received)
                    .await
                    .unwrap()
                    .unwrap();
                // The server cannot answer until every resident row has reached the reader.
                // This detects both cross-page batch filling and conversion head-of-line waits.
                let mut next = 0;
                while next < row_count {
                    let batch = batches.next().await.unwrap();
                    let values = batch.column(0).as_primitive::<Int64Type>();
                    for &value in values.values() {
                        assert_eq!(value, i64::try_from(next).unwrap());
                        next += 1;
                    }
                }
                release.send(()).unwrap();
                assert_eq!(next, row_count);
                let last = batches.next().await.unwrap();
                assert_eq!(last.num_rows(), 1);
                assert_eq!(last.column(0).as_primitive::<Int64Type>().value(0), 10_000);
                assert!(batches.next().await.is_none());
                producer.await.unwrap().unwrap();
            });
            captured.served(1);
        }
    }
}

/// An error names a row by its place in the whole result, not in its page or batch.
#[test]
fn a_bad_value_is_named_by_its_result_row() {
    let page = json!({"jobComplete": true, "rows": [{"f": [{"v": "1"}]}, {"f": [{"v": "x"}]}]});
    let (endpoint, captured) = capture_requests(vec![ok(page)]);
    let (runtime, client) = job_client(&endpoint);
    let pager = pager(client, (0..=BATCH_SIZE).map(row).collect(), Some("next"));
    let (sink, _batches) = ResultSink::for_test_reading(integer_schema());
    let failure = runtime
        .block_on(deliver_pages(pager, sink, QueryResultOptions::default()))
        .unwrap_err();
    assert!(failure.to_string().contains("row 1026"), "{failure}");
    captured.served(1);
}

/// A started blocking conversion stops cooperatively when its tasks are dropped or its operation
/// is cancelled, and a cancelled one reports no batch.
#[test]
fn a_started_conversion_stops_on_drop_or_cancel() {
    let runtime = new_runtime().unwrap();
    for drop_tasks in [true, false] {
        let operation_cancellation = crate::cancellation::Cancellation::new(
            runtime.clone(),
            crate::clients::ClientState::for_test(),
            "statement",
        );
        let cancellation = ResultPipelineCancellation::new(Some(operation_cancellation.begin()));
        let conversion_cancellation = cancellation.clone();
        let (started_sender, started_receiver) = mpsc::channel();
        let (stopped_sender, stopped_receiver) = mpsc::channel();
        let mut conversions = ConversionTasks::new(cancellation);
        conversions.push(
            runtime.spawn_blocking(move || {
                started_sender.send(()).unwrap();
                while !conversion_cancellation.is_cancelled() {
                    std::thread::yield_now();
                }
                stopped_sender.send(()).unwrap();
                Ok(None)
            }),
            0,
        );
        started_receiver.recv_timeout(Duration::from_secs(5)).unwrap();

        if drop_tasks {
            drop(conversions);
            stopped_receiver.recv_timeout(Duration::from_secs(5)).unwrap();
            continue;
        }
        adbc_core::CancelHandle::try_cancel(&crate::cancellation::OperationCancelHandle(operation_cancellation))
            .unwrap();
        stopped_receiver.recv_timeout(Duration::from_secs(5)).unwrap();
        let converted = runtime.block_on(conversions.next()).unwrap().unwrap();
        assert!(converted.unwrap().is_none());
    }
}

/// One conversion always proceeds; beyond it, neither the prefetch width nor the byte window may
/// be exceeded, and delivering a conversion returns its bytes to the window.
#[test]
fn the_conversion_window_bounds_count_and_bytes() {
    let runtime = new_runtime().unwrap();
    let spawn = || runtime.spawn(async { Ok(None) });
    let mut conversions = ConversionTasks::new(ResultPipelineCancellation::new(None));
    assert!(conversions.may_start(1));
    conversions.push(spawn(), 2 * CONVERSION_WINDOW_BYTES);
    assert!(!conversions.may_start(10), "a full byte window admitted a conversion");

    runtime.block_on(conversions.next()).unwrap().unwrap().unwrap();
    assert!(conversions.may_start(1));
    conversions.push(spawn(), 1);
    assert!(conversions.may_start(2));
    assert!(!conversions.may_start(1), "the prefetch width was exceeded");
    conversions.push(spawn(), CONVERSION_WINDOW_BYTES - 1);
    assert!(!conversions.may_start(10));
    runtime.block_on(conversions.next()).unwrap().unwrap().unwrap();
    runtime.block_on(conversions.next()).unwrap().unwrap().unwrap();
    assert!(conversions.is_empty());
    assert_eq!(conversions.bytes, 0);
}

#[test]
fn a_skewed_page_charges_its_wide_batch() {
    const PAYLOAD_BYTES: usize = 8 * 1024 * 1024;
    const ROWS: usize = 16 * BATCH_SIZE;
    let body = format!(
        r#"{{"rows":[{{"f":[{{"v":"{}"}}]}}{}]}}"#,
        "x".repeat(PAYLOAD_BYTES),
        r#",{"f":[{"v":null}]}"#.repeat(ROWS - 1),
    );
    let page = QueryResponse::decode(body.as_bytes(), "skewed fixture").unwrap().page();
    let previous_charge = (page.encoded_len / page.rows.len()) * BATCH_SIZE;
    let runtime = new_runtime().unwrap();
    let mut pager = pager(RestClient::for_test(UNREACHABLE_ENDPOINT), page.rows, None);
    let batch = runtime
        .block_on(pager.next_batch(&ResultSink::for_test()))
        .unwrap()
        .unwrap();
    assert_eq!(batch.len(), BATCH_SIZE);
    // The first row's initially unsized cell vector has capacity four; every later row learns
    // its single-cell width. Inline nulls allocate nothing outside those vectors.
    let expected = PAYLOAD_BYTES + (BATCH_SIZE + 3) * size_of::<RestValue>() + BATCH_SIZE * size_of::<RestRow>();
    let charged = conversion_input_bytes(&batch);
    assert_eq!(charged, expected);
    assert!(previous_charge < PAYLOAD_BYTES / 8);

    let mut conversions = ConversionTasks::new(ResultPipelineCancellation::new(None));
    for _ in 0..8 {
        assert!(conversions.may_start(10));
        conversions.push(runtime.spawn(async { Ok(None) }), charged);
    }
    assert!(!conversions.may_start(10));
    assert!(8 * previous_charge < CONVERSION_WINDOW_BYTES);
}

/// A conversion that panicked reaches the reader as the driver defect it is, not as a bare
/// `JoinError` without a status.
#[test]
fn a_panicked_conversion_is_a_driver_defect() {
    let runtime = new_runtime().unwrap();
    let (sink, _batches) = ResultSink::for_test_reading(Arc::new(Schema::empty()));
    let mut conversions = ConversionTasks::new(sink.cancellation.clone());
    conversions.push(
        runtime.spawn_blocking(|| -> ConversionResult { panic!("conversion exploded") }),
        0,
    );

    let failure = runtime
        .block_on(async { deliver_conversion(conversions.next().await, &sink).await })
        .unwrap_err();
    let error = driver_error(&failure);
    assert_eq!(error.status, adbc_core::error::Status::Internal);
    assert!(
        error.message.contains("conversion exploded")
            && error.message.ends_with(
                "; this is a driver defect, report it at \
                 https://github.com/fornwall/bigquery-adbc/issues"
            ),
        "{}",
        error.message
    );
}

/// A reader pausing past the HTTP request timeout while a page request is in flight must not cost
/// that request: an unpolled request still runs out its timeout and is retried.
///
/// Time is paused. Tokio does not advance it while a blocking task runs, so each real-time wait
/// runs on the blocking pool, and a paused `sleep` returns only once the runtime is idle, here
/// with the producer parked on delivery.
#[test]
fn a_paused_reader_does_not_repeat_a_page_request() {
    const EVENT_TIMEOUT: Duration = Duration::from_secs(30);
    let (listener, endpoint) = mock_listener();
    let (stop, stopped) = mpsc::channel::<()>();
    let (received_sender, received) = mpsc::channel();
    let (answer, answered) = mpsc::channel::<()>();
    let (hung_up_sender, hung_up) = mpsc::channel();
    let server = std::thread::spawn(move || {
        let mut served = 0;
        while let Some(mut stream) = accept(&listener, Some(&stopped)) {
            if read_captured_request(&mut stream).is_none() {
                continue;
            }
            served += 1;
            if served == 1 {
                let _ = received_sender.send(());
                let _ = answered.recv();
            }
            write_response(
                &mut stream,
                200,
                &json!({"jobComplete": true, "rows": [{"f": [{"v": "2"}]}]}),
            );
            if served == 1 {
                // The client closes a `Connection: close` exchange once it has the response.
                let _ = std::io::Read::read(&mut stream, &mut [0; 1]);
                let _ = hung_up_sender.send(());
            }
        }
        retire(listener);
        served
    });

    crate::runtime::install_crypto_provider();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    let client = RestClient::for_test(&endpoint);
    let pager = pager(client, vec![row(1)], Some("next"));
    let schema = integer_schema();
    let filler = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![0]))]).unwrap();
    let (sink, mut batches) = ResultSink::for_test_reading(schema);
    let values = runtime.block_on(async move {
        // Fill the reader's queue, so the first converted batch waits for the reader.
        for _ in 0..QUERY_RESULT_BUFFER_SIZE {
            assert!(sink.deliver(filler.clone()).await);
        }
        let producer = tokio::spawn(deliver_pages(pager, sink, QueryResultOptions::default()));
        tokio::task::spawn_blocking(move || received.recv_timeout(EVENT_TIMEOUT))
            .await
            .unwrap()
            .expect("the page request never reached the server");
        // The producer is now parked delivering the first page's batch.
        tokio::time::sleep(Duration::from_millis(1)).await;
        answer.send(()).unwrap();
        let _ = tokio::task::spawn_blocking(move || hung_up.recv_timeout(EVENT_TIMEOUT)).await;
        tokio::time::sleep(Duration::from_millis(1)).await;

        // The reader resumes long after the request timeout. A retry needs the socket again, so
        // the clock stays where it is until the queue is drained.
        let (resume, resumed) = mpsc::channel::<()>();
        let hold = tokio::task::spawn_blocking(move || resumed.recv());
        tokio::time::advance(Duration::from_secs(61)).await;
        let mut values = Vec::new();
        while let Some(batch) = batches.next().await {
            values.extend_from_slice(batch.column(0).as_primitive::<Int64Type>().values());
        }
        producer.await.unwrap().unwrap();
        resume.send(()).unwrap();
        hold.await.unwrap().unwrap();
        values
    });
    assert_eq!(values.len(), QUERY_RESULT_BUFFER_SIZE + 2);
    assert_eq!(values[QUERY_RESULT_BUFFER_SIZE..], [1, 2]);
    stop.send(()).unwrap();
    assert_eq!(server.join().unwrap(), 1, "the page was requested again");
}
