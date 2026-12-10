//! Tests for the shared client's connection pool and per-request timeout budgets.

use std::sync::Arc;
use std::time::Duration;

use reqwest::header::HeaderValue;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};

use super::{
    CONNECT_TIMEOUT, MEDIA_RESPONSE_BODY_TIMEOUT, MEDIA_RESPONSE_LIMIT, REQUEST_RESPONSE_LIMIT, REQUEST_TIMEOUT,
    RestClient, TimeoutBudget, Transport, UPLOAD_PROGRESS_TIMEOUT, USER_AGENT, build_http, http_builder, rest_client,
};
use crate::rest::request::{Request, send};
use crate::test_support::errors::{assert_failure, assert_message};
use crate::test_support::http::ok;
use crate::test_support::short_timing;

fn anonymous() -> google_cloud_auth::credentials::Credentials {
    google_cloud_auth::credentials::anonymous::Builder::new().build()
}

/// The production client on a pool of its own, without the proxies that would see loopback mocks.
fn http1_client() -> RestClient {
    client_on(http_builder())
}

/// [`http1_client`], speaking HTTP/2 without the TLS negotiation production uses.
fn http2_client() -> RestClient {
    client_on(http_builder().http2_prior_knowledge())
}

/// [`http2_client`], giving up a connection that is silent for two seconds.
fn impatient_http2_client() -> RestClient {
    client_on(
        http_builder()
            .http2_prior_knowledge()
            .http2_keep_alive_interval(Duration::from_secs(1))
            .http2_keep_alive_timeout(Duration::from_secs(1)),
    )
}

/// Runs `future` on a single thread, where a connection is always pinged.
///
/// On several threads, hyper can poll a connection between sending a request and counting it as
/// open. It then takes the connection for idle and starts no timer for the ping.
fn block_on_one_thread(future: impl Future<Output = ()>) {
    crate::runtime::install_crypto_provider();
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(future);
}

fn client_on(builder: reqwest::ClientBuilder) -> RestClient {
    RestClient {
        transport: Arc::new(Transport {
            http: build_http("test", builder.no_proxy()).unwrap(),
            idle: None,
        }),
        user_agent: HeaderValue::from_static(USER_AGENT),
        unauthenticated_remedy: None,
        upload_progress_timeout: UPLOAD_PROGRESS_TIMEOUT,
        request_timeout: REQUEST_TIMEOUT,
    }
}

/// A loopback listener and its `http://` endpoint.
async fn listen() -> (TcpListener, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    (listener, endpoint)
}

/// Accepts one connection and reads its request head, through the blank line.
async fn accept_head(listener: &TcpListener) -> (TcpStream, Vec<u8>) {
    let (mut socket, _) = listener.accept().await.unwrap();
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        head.push(socket.read_u8().await.unwrap());
    }
    (socket, head)
}

/// Sends GOAWAY and waits for the client to leave. A client that resets the socket instead of
/// closing it ends the connection with an error (seen on Windows CI), so only another stream fails.
async fn close_after_last_stream(mut connection: h2::server::Connection<TcpStream, bytes::Bytes>) {
    connection.graceful_shutdown();
    if let Some(Ok((request, _))) = connection.accept().await {
        panic!("unexpected HTTP/2 stream to {}", request.uri());
    }
}

#[test]
fn redirects_are_not_followed() {
    use crate::test_support::http::{capture_requests_until_stopped, redirect_once};

    let runtime = crate::runtime::new_runtime().unwrap();
    let client = http1_client();
    let credentials = anonymous();
    for status in [301, 302, 303, 307, 308] {
        let (target, redirected) = capture_requests_until_stopped(vec![ok(serde_json::json!({}))]);
        let (endpoint, server) = redirect_once(status, format!("{target}/untrusted"));
        let result = runtime.block_on(send(
            None,
            &credentials,
            &client,
            Request::post_json(&endpoint, r#"{"query":"SELECT 'private data'"}"#, "run query"),
        ));
        let original = server.join().unwrap();
        let redirected = redirected.stop();
        assert!(redirected.is_empty(), "HTTP {status} followed a redirect");
        assert_eq!(original.sql(), "SELECT 'private data'");
        assert_eq!(result.unwrap().0.as_u16(), status);
    }
}

/// HTTP/2 prior knowledge matches production's ALPN without test certificates. A refused stream,
/// which reqwest may replay for any method, primes the pool as HTTP/2; the server then holds both
/// concurrent responses until it has seen both streams, which HTTP/1.1 could not carry on one
/// socket.
#[test]
fn json_and_media_requests_share_one_http2_connection() {
    let runtime = crate::runtime::new_runtime().unwrap();
    runtime.block_on(async {
        let (listener, endpoint) = listen().await;
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut connection = h2::server::handshake(socket).await.unwrap();

            let (refused, mut response) = connection.accept().await.unwrap().unwrap();
            assert_eq!(refused.version(), http::Version::HTTP_2);
            assert_eq!(refused.uri().path(), "/prime");
            response.send_reset(h2::Reason::REFUSED_STREAM);

            let (prime, mut response) = tokio::time::timeout(Duration::from_secs(10), connection.accept())
                .await
                .expect("reqwest did not retry the safely refused HTTP/2 stream")
                .unwrap()
                .unwrap();
            assert_eq!(prime.version(), http::Version::HTTP_2);
            assert_eq!(prime.uri().path(), "/prime");
            response.send_response(http::Response::new(()), true).unwrap();

            let first = tokio::time::timeout(Duration::from_secs(10), connection.accept())
                .await
                .expect("the first concurrent HTTP/2 stream did not arrive")
                .unwrap()
                .unwrap();
            let second = tokio::time::timeout(Duration::from_secs(10), connection.accept())
                .await
                .expect("the second request opened another connection instead of a stream")
                .unwrap()
                .unwrap();
            let mut paths = [first.0.uri().path(), second.0.uri().path()];
            paths.sort_unstable();
            assert_eq!(paths, ["/first", "/second"]);

            for (request, mut response) in [first, second] {
                assert_eq!(request.version(), http::Version::HTTP_2);
                let path = request.uri().path();
                let mut stream = response.send_response(http::Response::new(()), false).unwrap();
                stream
                    .send_data(bytes::Bytes::copy_from_slice(path.as_bytes()), true)
                    .unwrap();
            }
            close_after_last_stream(connection).await;
        });

        let client = http2_client();
        let credentials = anonymous();
        let (status, body) = send(
            None,
            &credentials,
            &client,
            Request::get(&format!("{endpoint}/prime"), "prime the connection"),
        )
        .await
        .unwrap();
        assert!(status.is_success());
        assert!(body.is_empty());

        let first_url = format!("{endpoint}/first");
        let second_url = format!("{endpoint}/second");
        let first = send(
            None,
            &credentials,
            &client,
            Request::get(&first_url, "send the first concurrent request"),
        );
        let media_client = client.clone();
        let second = send(
            None,
            &credentials,
            &media_client,
            Request::post_media(
                &second_url,
                "application/octet-stream",
                bytes::Bytes::new(),
                "send the concurrent media request",
            ),
        );
        let (first, second) = tokio::join!(first, second);
        assert_eq!(first.unwrap().1, bytes::Bytes::from_static(b"/first"));
        assert_eq!(second.unwrap().1, bytes::Bytes::from_static(b"/second"));
        server.await.unwrap();
    });
}

/// A peer that keeps its socket but stops answering, such as a wedged proxy, looks healthy to TCP
/// keepalive, and every retry would multiplex onto it. The stream's unanswered ping closes the
/// connection, so the next attempt opens another.
#[test]
fn a_retry_leaves_a_silent_http2_connection() {
    block_on_one_thread(async {
        let (listener, endpoint) = listen().await;
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut stalled = h2::server::handshake(socket).await.unwrap();
            let (_, mut response) = stalled.accept().await.unwrap().unwrap();
            response.send_response(http::Response::new(()), true).unwrap();
            // Reading the next request flushes that answer. Nothing polls the connection after.
            let _unanswered = stalled.accept().await.unwrap().unwrap();

            let (socket, _) = listener.accept().await.unwrap();
            let mut connection = h2::server::handshake(socket).await.unwrap();
            let (_, mut response) = connection.accept().await.unwrap().unwrap();
            response.send_response(http::Response::new(()), true).unwrap();
            close_after_last_stream(connection).await;
        });

        let client = impatient_http2_client();
        let jobs = crate::rest::jobs::JobClient::new(anonymous(), Some(&endpoint), client, short_timing());
        let job = crate::rest::jobs::JobReference::new("p", None, "job".to_owned());
        jobs.poll(None, &job, "copy").await.unwrap();

        tokio::time::timeout(Duration::from_secs(30), jobs.poll(None, &job, "copy"))
            .await
            .expect("the retries stayed on the stalled connection")
            .unwrap();
        server.await.unwrap();
    });
}

/// An unanswered ping ends a request before any of the driver's limits has passed, so its error
/// names none.
#[test]
fn a_silent_connection_names_no_limit() {
    block_on_one_thread(async {
        let (listener, endpoint) = listen().await;
        tokio::spawn(async move {
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                tokio::spawn(async move {
                    let mut connection = h2::server::handshake(socket).await.unwrap();
                    let _unanswered = connection.accept().await;
                    // Keeps the connection open, with nothing polling it, until the runtime ends.
                    std::future::pending::<()>().await;
                });
            }
        });
        let credentials = anonymous();
        let failure = async |request| {
            let client = impatient_http2_client();
            send(None, &credentials, &client, request).await.unwrap_err()
        };
        let upload = Request::post_media(&endpoint, "text/csv", bytes::Bytes::new(), "reach it");
        let (plain, query, upload) = tokio::join!(
            failure(Request::get(&endpoint, "reach it")),
            failure(Request::get(&endpoint, "reach it").with_query_result()),
            failure(upload),
        );
        for failure in [plain, query, upload] {
            assert_eq!(failure.status, adbc_core::error::Status::Timeout);
            assert_eq!(failure.message, "failed to reach it: the connection stopped responding");
        }
    });
}

/// The endpoint takes the connection and never answers the TLS handshake.
#[test]
fn a_stalled_handshake_names_the_connect_timeout() {
    crate::test_support::block_on_paused_clock(async {
        let (_listener, endpoint) = listen().await;
        let url = endpoint.replace("http:", "https:");
        let (client, credentials) = (http1_client(), anonymous());
        let (result, ()) = tokio::join!(
            send(None, &credentials, &client, Request::get(&url, "reach it")),
            tokio::time::advance(CONNECT_TIMEOUT)
        );
        assert_failure(
            &result.unwrap_err(),
            adbc_core::error::Status::Timeout,
            &["failed to reach it: the driver's fixed 30 s HTTP connect timeout elapsed"],
        );
    });
}

/// Only a plain request has a whole-request deadline on the shared client.
#[test]
fn each_budget_sets_its_own_deadline() {
    // Building any reqwest client needs the rustls provider the driver runtime installs.
    let _runtime = crate::runtime::new_runtime().unwrap();
    let client = rest_client("test").unwrap();
    for (budget, timeout) in [
        (TimeoutBudget::Request, Some(&REQUEST_TIMEOUT)),
        (TimeoutBudget::QueryResult, None),
        (TimeoutBudget::MediaUpload, None),
    ] {
        let request = client
            .request(reqwest::Method::POST, "http://127.0.0.1:1/", budget)
            .build()
            .unwrap();
        assert_eq!(request.timeout(), timeout, "{budget:?}");
    }

    assert!(
        CONNECT_TIMEOUT < REQUEST_TIMEOUT && REQUEST_TIMEOUT < UPLOAD_PROGRESS_TIMEOUT,
        "a connect must give up before a whole request, and a request before a stalled upload"
    );
}

/// Both ways an endpoint can exceed the buffer limit are refused, naming the limit: an announced
/// `Content-Length` before any body byte is read, and an unannounced body as it streams.
#[test]
fn an_oversized_response_is_refused() {
    let runtime = crate::runtime::new_runtime().unwrap();
    runtime.block_on(async {
        let (listener, endpoint) = listen().await;
        let over = MEDIA_RESPONSE_LIMIT + (1 << 20);
        let server = tokio::spawn(async move {
            // Announced: a length over the ceiling, and then no body at all.
            let (mut announced, _) = accept_head(&listener).await;
            let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {over}\r\n\r\n");
            announced.write_all(head.as_bytes()).await.unwrap();
            announced.flush().await.unwrap();

            // Streamed: no length at all, so only the ceiling can end it.
            let (mut streamed, _) = accept_head(&listener).await;
            let head = b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n";
            streamed.write_all(head).await.unwrap();
            let chunk = vec![b'x'; 64 * 1024];
            for _ in 0..over.div_ceil(chunk.len()) {
                // The driver stops reading at its ceiling, so this write fails partway through.
                if streamed.write_all(&chunk).await.is_err() {
                    break;
                }
            }
        });

        // Plain HTTP/1.1 against a hand-written response, so the test owns the exact framing.
        let client = http1_client();
        let credentials = anonymous();
        for (path, expected) in [
            (
                "/announced",
                format!("the service announced a {over}-byte response body"),
            ),
            ("/streamed", "the response body kept arriving".to_owned()),
        ] {
            let url = format!("{endpoint}{path}");
            let failure = send(
                None,
                &credentials,
                &client,
                Request::post_media(&url, "application/octet-stream", bytes::Bytes::new(), "upload the seed"),
            )
            .await
            .unwrap_err();
            assert_eq!(failure.status, adbc_core::error::Status::InvalidData);
            assert_message(&failure, &[&expected, &format!("{MEDIA_RESPONSE_LIMIT}-byte limit")]);
            assert!(
                failure.message.starts_with("failed to upload the seed"),
                "{}",
                failure.message
            );
        }
        server.await.unwrap();
    });
}

/// The request ceiling clears BigQuery's largest result page: one row at its 20 MiB limit, every
/// byte of which JSON may spell in six, with room for the rest of the response. The upload
/// ceiling, for one small resource document, is the tighter of the two.
#[test]
fn the_largest_result_page_fits_the_response_limit() {
    const BIGQUERY_MAXIMUM_ROW: usize = 20 << 20;
    const JSON_ESCAPE_GROWTH: usize = "\\u0001".len();
    assert!(TimeoutBudget::MediaUpload.response_limit() < TimeoutBudget::Request.response_limit());
    assert_eq!(TimeoutBudget::Request.response_limit(), REQUEST_RESPONSE_LIMIT);
    assert_eq!(TimeoutBudget::QueryResult.response_limit(), REQUEST_RESPONSE_LIMIT);
    const { assert!(MEDIA_RESPONSE_LIMIT < BIGQUERY_MAXIMUM_ROW) };
    const {
        assert!(REQUEST_RESPONSE_LIMIT - BIGQUERY_MAXIMUM_ROW * JSON_ESCAPE_GROWTH > 4 << 20);
    };
}

/// Both the initial response and later result pages may take longer than the header budget to
/// download. The long poll also spends part of that budget before it sends its first body byte.
#[test]
fn arriving_results_outlast_the_request_timeout() {
    use crate::rest::jobs::{JobClient, JobReference, QueryAnswer, QueryResultsRead};

    let runtime = crate::runtime::new_runtime().unwrap();
    runtime.block_on(async {
        let (listener, endpoint) = listen().await;
        let window = Duration::from_secs(1);
        let body = b"      {}";
        let server = tokio::spawn(async move {
            for method in ["POST", "GET"] {
                let (mut socket, head) = accept_head(&listener).await;
                assert!(head.starts_with(method.as_bytes()));
                if method == "POST" {
                    let mut request_body = [0; 2];
                    socket.read_exact(&mut request_body).await.unwrap();
                    assert_eq!(&request_body, b"{}");
                }
                tokio::time::sleep(window / 2).await;
                socket
                    .write_all(
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        )
                        .as_bytes(),
                    )
                    .await
                    .unwrap();
                for (index, byte) in body.iter().enumerate() {
                    if index != 0 {
                        tokio::time::sleep(window / 4).await;
                    }
                    // A client that wrongly applies a whole-response timeout closes the socket;
                    // leave the failure to its assertion rather than panicking in the server.
                    if socket.write_all(&[*byte]).await.is_err() {
                        return;
                    }
                }
            }
        });

        let client = RestClient {
            request_timeout: window,
            ..http1_client()
        };
        let jobs = JobClient::new(anonymous(), Some(&endpoint), client, short_timing());
        let began = tokio::time::Instant::now();
        let QueryAnswer::Response(first) = jobs.query(None, "p", bytes::Bytes::from_static(b"{}")).await.unwrap()
        else {
            panic!("unexpected replay of the initial query");
        };
        assert_eq!(first.as_ref(), body);
        assert!(began.elapsed() > window * 2);
        let reference = JobReference::new("p", None, "job".to_owned());
        let began = tokio::time::Instant::now();
        let page = jobs
            .get_query_results(None, &reference, Some("next"), 10, QueryResultsRead::Page)
            .await
            .unwrap();
        assert_eq!(page.as_ref(), body);
        assert!(began.elapsed() > window * 2);
        server.await.unwrap();
    });
}

/// Removing the whole-request deadline must leave both a silent endpoint and a partially sent
/// result bounded, and cancellation must still interrupt a body whose progress budget remains.
#[test]
fn a_stalled_query_response_times_out_or_is_cancelled() {
    use adbc_core::CancelHandle as _;
    use adbc_core::error::Status;

    let runtime = crate::runtime::new_runtime().unwrap();
    runtime.block_on(async {
        for (answer_headers, cancel, expected) in [
            (false, false, "response-header timeout"),
            (true, false, "response-body progress timeout"),
            (true, true, "operation was cancelled"),
        ] {
            let (listener, endpoint) = listen().await;
            let url = format!("{endpoint}/query");
            let (accepted, ready) = tokio::sync::oneshot::channel();
            let (finished, stop) = tokio::sync::oneshot::channel::<()>();
            let server = tokio::spawn(async move {
                let (mut socket, _) = accept_head(&listener).await;
                if answer_headers {
                    socket
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{")
                        .await
                        .unwrap();
                }
                accepted.send(()).unwrap();
                // A server that neither closes nor supplies the missing bytes.
                let _ = stop.await;
            });
            let client = RestClient {
                request_timeout: Duration::from_secs(1),
                ..http1_client()
            };
            let (cancellation, operation) =
                crate::test_support::cancellation::operation(&runtime, crate::clients::ClientState::for_test());
            let credentials = anonymous();
            let request = Request::get(&url, "read query results").with_query_result();
            let sending = send(Some(&operation), &credentials, &client, request);
            let cancelling = async {
                ready.await.unwrap();
                if cancel {
                    crate::cancellation::OperationCancelHandle(cancellation)
                        .try_cancel()
                        .unwrap();
                }
            };
            let (result, ()) =
                tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(sending, cancelling) })
                    .await
                    .expect("the query request remained blocked");
            let _ = finished.send(());
            server.await.unwrap();
            let failure = result.unwrap_err();
            assert_eq!(failure.status, if cancel { Status::Cancelled } else { Status::Timeout });
            assert_message(&failure, &[expected]);
        }
    });
}

/// A media upload's small reply has a fixed body deadline of its own, and a `Request` body only its
/// whole-request deadline: a reply that stops one byte short fails when its budget's deadline passes.
#[test]
fn a_stalled_reply_body_fails_at_its_budgets_deadline() {
    for (media, deadline, expected) in [
        (
            true,
            MEDIA_RESPONSE_BODY_TIMEOUT,
            "fixed 120 s HTTP response-body timeout",
        ),
        (false, REQUEST_TIMEOUT, "fixed 60 s HTTP request timeout"),
    ] {
        crate::test_support::block_on_paused_clock(async {
            let (listener, endpoint) = listen().await;
            let url = format!("{endpoint}/reply");
            let (written, headers_written) = tokio::sync::oneshot::channel();
            tokio::spawn(async move {
                let (mut socket, _) = accept_head(&listener).await;
                let head = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{";
                socket.write_all(head).await.unwrap();
                written.send(()).unwrap();
                // Keeps the connection open without the missing byte until the runtime ends.
                std::future::pending::<()>().await;
            });
            let client = http1_client();
            let credentials = anonymous();
            let request = if media {
                Request::post_media(&url, "application/octet-stream", bytes::Bytes::new(), "upload it")
            } else {
                Request::get(&url, "describe it")
            };
            let started = tokio::time::Instant::now();
            let mut sending = std::pin::pin!(send(None, &credentials, &client, request));
            tokio::select! {
                biased;
                result = &mut sending => panic!("answered before the body stalled: {result:?}"),
                written = headers_written => written.unwrap(),
            }
            let failure = loop {
                tokio::select! {
                    biased;
                    result = &mut sending => break result.unwrap_err(),
                    () = tokio::task::yield_now() => {}
                }
                let elapsed = started.elapsed();
                assert!(
                    elapsed <= deadline + Duration::from_secs(5),
                    "no deadline ended the body"
                );
                tokio::time::advance(Duration::from_secs(1)).await;
            };
            assert!(started.elapsed() >= deadline, "{:?}", started.elapsed());
            assert_eq!(failure.status, adbc_core::error::Status::Timeout, "{}", failure.message);
            assert_message(&failure, &[expected]);
        });
    }
}

/// How the upload endpoint in [`upload_through`] treats the body it is sent.
#[derive(Clone, Copy)]
enum UploadEndpoint {
    /// Reads at most `bytes` every `pause`, then answers once it has all of them.
    Paced { bytes: usize, pause: Duration },
    /// Reads the request headers and nothing more.
    Stalled,
    /// Reads the whole body and never answers.
    Silent,
}

/// Sends a `size`-byte media upload to an endpoint that behaves as `endpoint` says, under a
/// shortened upload progress timeout.
fn upload_through(
    endpoint: UploadEndpoint,
    size: usize,
    progress_timeout: Duration,
) -> adbc_core::error::Result<reqwest::StatusCode> {
    let runtime = crate::runtime::new_runtime().unwrap();
    runtime.block_on(async {
        let (listener, url) = listen().await;
        let url = format!("{url}/upload");
        let (finished, mut stop) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            let (mut socket, _) = accept_head(&listener).await;
            let mut buffer = vec![0_u8; 1 << 20];
            let mut seen = 0;
            match endpoint {
                UploadEndpoint::Paced { bytes, pause } => {
                    while seen < size {
                        // A client that timed out closes or resets; the test reports its error.
                        let Ok(read @ 1..) = socket.read(&mut buffer[..bytes]).await else {
                            return;
                        };
                        seen += read;
                        tokio::time::sleep(pause).await;
                    }
                    socket
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}")
                        .await
                        .unwrap();
                }
                UploadEndpoint::Stalled => {}
                UploadEndpoint::Silent => {
                    while seen < size {
                        seen += socket.read(&mut buffer).await.unwrap();
                    }
                }
            }
            // Holds the connection open until the client has given up on it.
            let _ = (&mut stop).await;
        });

        let client = RestClient {
            upload_progress_timeout: progress_timeout,
            ..http1_client()
        };
        let credentials = anonymous();
        let answer = send(
            None,
            &credentials,
            &client,
            Request::post_media(
                &url,
                "application/octet-stream",
                bytes::Bytes::from(vec![b'x'; size]),
                "upload the seed",
            ),
        )
        .await;
        let _ = finished.send(());
        server.await.unwrap();
        answer.map(|(status, _)| status)
    })
}

/// A seed can take far longer to send than any fixed deadline, so an upload that keeps moving
/// is never timed out, however long it takes.
///
/// The transport takes frames as the kernel frees buffer space, so gaps between frames grow with
/// the buffer (megabytes on macOS) over the read rate. The body and rate keep them under the
/// window.
#[test]
fn a_moving_upload_outlasts_the_progress_timeout() {
    let progress_timeout = Duration::from_secs(1);
    let started = std::time::Instant::now();
    let status = upload_through(
        UploadEndpoint::Paced {
            bytes: 256 * 1024,
            pause: Duration::from_millis(5),
        },
        128 << 20,
        progress_timeout,
    )
    .unwrap();
    assert_eq!(status, reqwest::StatusCode::OK);
    assert!(
        started.elapsed() > progress_timeout * 2,
        "the upload finished within {:?}, too fast to show anything",
        started.elapsed()
    );
}

/// An upload the endpoint stops taking, and one it takes whole but never answers, are both
/// timed out, naming the budget that fired.
#[test]
fn an_upload_that_stops_moving_is_timed_out() {
    for (endpoint, size) in [(UploadEndpoint::Stalled, 32 << 20), (UploadEndpoint::Silent, 1024)] {
        let failure = upload_through(endpoint, size, Duration::from_millis(300)).unwrap_err();
        assert_eq!(failure.status, adbc_core::error::Status::Timeout);
        assert_message(&failure, &["failed to upload the seed", "HTTP upload progress timeout"]);
    }
}

/// Every request names the driver and its version, as the Go driver's requests name it, and asks
/// for compact JSON whether or not its URL already has a query.
#[test]
fn requests_name_the_driver_and_ask_for_compact_json() {
    let runtime = crate::runtime::new_runtime().unwrap();
    let (endpoint, captured) =
        crate::test_support::http::capture_requests(vec![ok(serde_json::json!({})), ok(serde_json::json!({}))]);
    let credentials = anonymous();
    let client = rest_client("test").unwrap();
    for target in ["/agent", "/agent?fields=etag"] {
        let url = format!("{endpoint}{target}");
        runtime
            .block_on(send(None, &credentials, &client, Request::get(&url, "describe it")))
            .unwrap();
    }
    let captured = captured.join().unwrap();
    for (request, target) in captured.iter().zip(["/agent", "/agent?fields=etag"]) {
        assert_eq!(request.path(), target);
        assert!(request.compact, "{target}");
        assert_eq!(
            request.header("user-agent"),
            Some(concat!("bigquery-adbc/", env!("CARGO_PKG_VERSION")))
        );
    }
}

/// A pool dropped by the last client of one database's generation serves the driver's next
/// database, connection included, with that database's own user agent. A pool still in use is not
/// shared, and another driver never takes it.
#[test]
fn a_closed_databases_pool_serves_the_next_one() {
    use super::{IdlePools, pooled_rest_client};
    use crate::test_support::http::{SerialRuntime, keep_alive_server};

    // On a driver's multi-thread runtime, which connection serves each request is a race.
    let runtime = SerialRuntime::new();
    let (pools, other_driver) = (IdlePools::new(), IdlePools::new());
    let (endpoint, finish) = keep_alive_server();
    let credentials = anonymous();
    let get = |client: &RestClient| {
        runtime
            .block_on(send(
                None,
                &credentials,
                client,
                Request::get(&format!("{endpoint}/agent"), "describe it"),
            ))
            .unwrap();
    };

    let first = pooled_rest_client("test", "first-agent", Some(&pools)).unwrap();
    get(&first);
    let clone = first.clone();
    drop(first);
    // A clone keeps the pool in use, so a database opened now gets a pool of its own.
    let concurrent = pooled_rest_client("test", "concurrent-agent", Some(&pools)).unwrap();
    get(&concurrent);
    get(&clone);
    drop(clone);
    let next = pooled_rest_client("test", "next-agent", Some(&pools)).unwrap();
    get(&next);
    let elsewhere = pooled_rest_client("test", "elsewhere-agent", Some(&other_driver)).unwrap();
    get(&elsewhere);
    drop((concurrent, next, elsewhere));

    let requests = finish();
    let agent = |agent: &str| Some(agent.to_owned());
    assert_eq!(
        requests,
        [
            (0, agent("first-agent")),
            (1, agent("concurrent-agent")),
            (0, agent("first-agent")),
            (0, agent("next-agent")),
            (2, agent("elsewhere-agent")),
        ]
    );
}

/// Pools a `fork` child inherited are neither taken nor refilled: their connections belong to the
/// parent, and their lock may be held by a thread the child lacks. At most four wait idle.
#[test]
fn idle_pools_are_bounded_and_not_inherited() {
    use super::{IDLE_POOLS, IdlePools, pooled_rest_client};

    // No runtime does it here.
    crate::runtime::install_crypto_provider();
    let built = || {
        pooled_rest_client("test", "agent", None)
            .unwrap()
            .transport
            .http
            .clone()
    };
    let inherited = Arc::new(IdlePools {
        pools: std::sync::Mutex::new(vec![built()]),
        process: 0,
    });
    assert!(inherited.pools().is_none());
    drop(pooled_rest_client("test", "agent", Some(&inherited)).unwrap());
    assert_eq!(inherited.pools.lock().unwrap().len(), 1);

    let pools = IdlePools::new();
    let clients: Vec<_> = (0..=IDLE_POOLS)
        .map(|_| pooled_rest_client("test", "agent", Some(&pools)).unwrap())
        .collect();
    drop(clients);
    assert_eq!(pools.pools.lock().unwrap().len(), IDLE_POOLS);
}
