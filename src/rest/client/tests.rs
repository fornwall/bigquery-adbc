//! Tests for the shared client's connection pool and per-request timeout budgets.

use std::sync::Arc;
use std::time::Duration;

use adbc_core::error::{Result, Status};
use bytes::Bytes;
use serde_json::json;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};

use super::{
    CONNECT_TIMEOUT, IdlePools, MEDIA_RESPONSE_BODY_TIMEOUT, MEDIA_RESPONSE_LIMIT, REQUEST_RESPONSE_LIMIT, RestClient,
    TimeoutBudget, Transport, build_http, http_builder,
};
use crate::cancellation::UNCANCELLABLE;
use crate::rest::request::{Body, Request};
use crate::test_support::UNREACHABLE_ENDPOINT;
use crate::test_support::errors::{assert_failure, assert_message};
use crate::test_support::http::{capture_requests, ok};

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
            http: build_http(builder.no_proxy()).unwrap(),
            idle: None,
        }),
        ..RestClient::for_test(UNREACHABLE_ENDPOINT)
    }
}

/// `client`, with BigQuery at `endpoint`.
fn at(client: RestClient, endpoint: &str) -> RestClient {
    RestClient {
        transport: client.transport,
        ..RestClient::for_test(endpoint)
    }
}

/// An anonymous client that shares `pools`.
fn pooled(user_agent: &str, pools: &Arc<IdlePools>) -> RestClient {
    let RestClient {
        credentials, timing, ..
    } = RestClient::for_test(UNREACHABLE_ENDPOINT);
    RestClient::new(credentials, UNREACHABLE_ENDPOINT, user_agent, Some(pools), timing).unwrap()
}

/// An empty media upload.
fn upload(url: &str) -> Request<'_> {
    Request::post_media(url, "application/octet-stream", Body::Bytes(Bytes::new()))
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
async fn close_after_last_stream(mut connection: h2::server::Connection<TcpStream, Bytes>) {
    connection.graceful_shutdown();
    if let Some(Ok((request, _))) = connection.accept().await {
        panic!("unexpected HTTP/2 stream to {}", request.uri());
    }
}

#[test]
fn redirects_are_not_followed() {
    let runtime = crate::runtime::new_runtime().unwrap();
    let client = http1_client();
    for status in [301, 302, 303, 307, 308] {
        let (target, redirected) = capture_requests(vec![ok(json!({}))]);
        let (endpoint, server) = capture_requests(vec![(status, format!("{target}/untrusted").into())]);
        let result = runtime.block_on(client.send_once(
            &UNCANCELLABLE,
            Request::post_json(&endpoint, r#"{"query":"SELECT 'private data'"}"#),
        ));
        assert!(redirected.stop().is_empty(), "HTTP {status} followed a redirect");
        assert_eq!(server.served(1)[0].sql(), "SELECT 'private data'");
        assert_eq!(result.unwrap().0.as_u16(), status);
    }
}

/// HTTP/2 prior knowledge matches production's ALPN without test certificates. The server holds both
/// responses until it has seen both streams, which HTTP/1.1 could not carry on one socket.
#[test]
fn json_and_media_requests_share_one_http2_connection() {
    let runtime = crate::runtime::new_runtime().unwrap();
    runtime.block_on(async {
        let (listener, endpoint) = listen().await;
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut connection = h2::server::handshake(socket).await.unwrap();
            // The first request opens the connection that the other two find in the pool.
            let (_, mut response) = connection.accept().await.unwrap().unwrap();
            response.send_response(http::Response::new(()), true).unwrap();
            let mut held = Vec::new();
            while held.len() < 2 {
                let stream = tokio::time::timeout(Duration::from_secs(10), connection.accept())
                    .await
                    .expect("a request opened another connection instead of a stream");
                held.push(stream.unwrap().unwrap());
            }
            for (request, mut response) in held {
                let path = Bytes::copy_from_slice(request.uri().path().as_bytes());
                let mut stream = response.send_response(http::Response::new(()), false).unwrap();
                stream.send_data(path, true).unwrap();
            }
            close_after_last_stream(connection).await;
        });

        let [opening, json, media] = ["opening", "json", "media"].map(|path| format!("{endpoint}/{path}"));
        let client = http2_client();
        let media_client = client.clone();
        client.send_once(&UNCANCELLABLE, Request::get(&opening)).await.unwrap();
        let (json, media) = tokio::join!(
            client.send_once(&UNCANCELLABLE, Request::get(&json)),
            media_client.send_once(&UNCANCELLABLE, upload(&media)),
        );
        assert_eq!(json.unwrap().1, "/json");
        assert_eq!(media.unwrap().1, "/media");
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

        let client = at(impatient_http2_client(), &endpoint);
        let job = crate::rest::jobs::JobReference::new("p", None, "job".to_owned());
        client.poll_job(&UNCANCELLABLE, &job, "copy").await.unwrap();

        tokio::time::timeout(Duration::from_secs(30), client.poll_job(&UNCANCELLABLE, &job, "copy"))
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
        let failure = async |request| {
            let client = impatient_http2_client();
            client.send_once(&UNCANCELLABLE, request).await.unwrap_err()
        };
        let upload = upload(&endpoint);
        let (plain, query, upload) = tokio::join!(
            failure(Request::get(&endpoint)),
            failure(Request::get(&endpoint).with_query_result()),
            failure(upload),
        );
        for failure in [plain, query, upload] {
            assert_eq!(failure.status, Status::Timeout);
            assert_eq!(failure.message, "the connection stopped responding");
        }
    });
}

/// The endpoint takes the connection and never answers the TLS handshake.
#[test]
fn a_stalled_handshake_names_the_connect_timeout() {
    crate::test_support::block_on_paused_clock(async {
        let (_listener, endpoint) = listen().await;
        let url = endpoint.replace("http:", "https:");
        let client = http1_client();
        let (result, ()) = tokio::join!(
            client.send_once(&UNCANCELLABLE, Request::get(&url)),
            tokio::time::advance(CONNECT_TIMEOUT)
        );
        assert_failure(
            &result.unwrap_err(),
            Status::Timeout,
            &["the driver's fixed 30 s HTTP connect timeout elapsed"],
        );
    });
}

/// Only a plain request has a whole-request deadline on the shared client. An upload's answer is one
/// small resource document, so it has the lower size limit.
#[test]
fn each_budget_sets_its_own_deadline() {
    // Building any reqwest client needs the rustls provider the driver runtime installs.
    let _runtime = crate::runtime::new_runtime().unwrap();
    let client = RestClient::for_test(UNREACHABLE_ENDPOINT);
    for (budget, timeout, limit) in [
        (
            TimeoutBudget::Request,
            Some(&client.timing.request),
            REQUEST_RESPONSE_LIMIT,
        ),
        (TimeoutBudget::QueryResult, None, REQUEST_RESPONSE_LIMIT),
        (TimeoutBudget::MediaUpload, None, MEDIA_RESPONSE_LIMIT),
    ] {
        let request = client
            .request(reqwest::Method::POST, "http://127.0.0.1:1/", budget)
            .build()
            .unwrap();
        assert_eq!(request.timeout(), timeout, "{budget:?}");
        assert_eq!(budget.response_limit(), limit, "{budget:?}");
    }

    assert!(
        CONNECT_TIMEOUT < client.timing.request && client.timing.request < client.timing.upload_progress,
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
        for (path, expected) in [
            (
                "/announced",
                format!("the service announced a {over}-byte response body"),
            ),
            ("/streamed", "the response body kept arriving".to_owned()),
        ] {
            let url = format!("{endpoint}{path}");
            let failure = client.send_once(&UNCANCELLABLE, upload(&url)).await.unwrap_err();
            let limit = format!("{MEDIA_RESPONSE_LIMIT}-byte limit");
            assert_failure(
                &failure,
                Status::InvalidData,
                &["failed to read the response: ", &expected, &limit],
            );
        }
        server.await.unwrap();
    });
}

/// The request ceiling clears BigQuery's largest result page: one row at its 20 MiB limit, every
/// byte of which JSON may spell in six, with room for the rest of the response.
#[test]
fn the_largest_result_page_fits_the_response_limit() {
    const BIGQUERY_MAXIMUM_ROW: usize = 20 << 20;
    const JSON_ESCAPE_GROWTH: usize = "\\u0001".len();
    const { assert!(MEDIA_RESPONSE_LIMIT < BIGQUERY_MAXIMUM_ROW) };
    const { assert!(REQUEST_RESPONSE_LIMIT - BIGQUERY_MAXIMUM_ROW * JSON_ESCAPE_GROWTH > 4 << 20) };
}

/// Both the initial response and later result pages may take longer than the header budget to
/// download. The long poll also spends part of that budget before it sends its first body byte.
#[test]
fn arriving_results_outlast_the_request_timeout() {
    use crate::rest::jobs::{JobReference, QueryAnswer, QueryResultsRead};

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
                    socket.read_exact(&mut [0; b"{}".len()]).await.unwrap();
                }
                tokio::time::sleep(window / 2).await;
                let head = b"HTTP/1.1 200 OK\r\nContent-Length: 8\r\nConnection: close\r\n\r\n";
                socket.write_all(head).await.unwrap();
                for byte in body {
                    tokio::time::sleep(window / 4).await;
                    // A client that wrongly applies a whole-response timeout closes the socket;
                    // leave the failure to its assertion rather than panicking in the server.
                    if socket.write_all(&[*byte]).await.is_err() {
                        return;
                    }
                }
            }
        });

        let mut client = at(http1_client(), &endpoint);
        client.timing.request = window;
        let began = tokio::time::Instant::now();
        let answer = client.query(&UNCANCELLABLE, "p", Bytes::from_static(b"{}")).await;
        let QueryAnswer::Response(first) = answer.unwrap() else {
            panic!("unexpected replay of the initial query");
        };
        let first_took = began.elapsed();
        let job = JobReference::new("p", None, "job".to_owned());
        let page = client.get_query_results(&UNCANCELLABLE, &job, Some("next"), 10, QueryResultsRead::Page);
        let page = page.await.unwrap();
        assert_eq!([&first[..], &page[..]], [body, body]);
        assert!(first_took > window * 2 && began.elapsed() - first_took > window * 2);
        server.await.unwrap();
    });
}

/// Removing the whole-request deadline must leave both a silent endpoint and a partially sent
/// result bounded, and cancellation must still interrupt a body whose progress budget remains.
#[test]
fn a_stalled_query_response_times_out_or_is_cancelled() {
    use adbc_core::CancelHandle as _;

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
            let mut client = http1_client();
            client.timing.request = Duration::from_secs(1);
            let (cancellation, operation) =
                crate::test_support::cancellation::operation(&runtime, crate::clients::ClientState::for_test());
            let request = Request::get(&url).with_query_result();
            let sending = client.send_once(&operation, request);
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
        (false, Duration::from_secs(60), "fixed 60 s HTTP request timeout"),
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
            let request = if media { upload(&url) } else { Request::get(&url) };
            let started = tokio::time::Instant::now();
            let mut sending = std::pin::pin!(client.send_once(&UNCANCELLABLE, request));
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
            assert_eq!(failure.status, Status::Timeout, "{}", failure.message);
            assert_message(&failure, &[expected]);
        });
    }
}

/// Sends a `size`-byte media upload, under a shortened upload progress timeout, to an endpoint that
/// treats the body as `serve` does and then holds the connection open.
fn upload_through(
    size: usize,
    progress_timeout: Duration,
    serve: impl AsyncFnOnce(&mut TcpStream),
) -> Result<reqwest::StatusCode> {
    let runtime = crate::runtime::new_runtime().unwrap();
    runtime.block_on(async {
        let (listener, url) = listen().await;
        let server = async {
            let (mut socket, _) = accept_head(&listener).await;
            serve(&mut socket).await;
            std::future::pending::<()>().await;
        };
        let mut client = http1_client();
        client.timing.upload_progress = progress_timeout;
        let body = Body::Bytes(Bytes::from(vec![b'x'; size]));
        let request = Request::post_media(&url, "application/octet-stream", body);
        tokio::select! {
            answer = client.send_once(&UNCANCELLABLE, request) => answer.map(|(status, _)| status),
            () = server => unreachable!("the endpoint never closes the connection"),
        }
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
    const SIZE: usize = 128 << 20;
    let progress_timeout = Duration::from_secs(1);
    let started = std::time::Instant::now();
    let status = upload_through(SIZE, progress_timeout, async |socket| {
        let mut buffer = vec![0; 256 * 1024];
        let mut seen = 0;
        while seen < SIZE {
            // A client that timed out closes or resets; the test reports its error.
            let Ok(read @ 1..) = socket.read(&mut buffer).await else {
                return;
            };
            seen += read;
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let answer = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}";
        socket.write_all(answer).await.unwrap();
    });
    assert_eq!(status.unwrap(), reqwest::StatusCode::OK);
    let took = started.elapsed();
    assert!(took > progress_timeout * 2, "{took:?} is too fast to show anything");
}

/// An upload the endpoint stops taking, and one it takes whole but never answers, are both
/// timed out, naming the budget that fired.
#[test]
fn an_upload_that_stops_moving_is_timed_out() {
    for (size, taken) in [(32 << 20, 0), (1024, 1024)] {
        let failure = upload_through(size, Duration::from_millis(300), async |socket| {
            socket.read_exact(&mut vec![0; taken]).await.unwrap();
        })
        .unwrap_err();
        assert_failure(&failure, Status::Timeout, &["HTTP upload progress timeout"]);
    }
}

/// Every request names the driver and its version, as the Go driver's requests name it, and asks
/// for compact JSON whether or not its URL already has a query.
#[test]
fn requests_name_the_driver_and_ask_for_compact_json() {
    let runtime = crate::runtime::new_runtime().unwrap();
    let (endpoint, captured) = capture_requests(vec![ok(json!({})); 2]);
    let client = RestClient::for_test(UNREACHABLE_ENDPOINT);
    let targets = ["/agent", "/agent?fields=etag"];
    for target in targets {
        let url = format!("{endpoint}{target}");
        runtime
            .block_on(client.send_once(&UNCANCELLABLE, Request::get(&url)))
            .unwrap();
    }
    let agent = concat!("bigquery-adbc/", env!("CARGO_PKG_VERSION"));
    for (request, target) in captured.served(2).iter().zip(targets) {
        assert_eq!(request.path(), target);
        assert!(request.compact, "{target}");
        assert_eq!(request.header("user-agent"), Some(agent));
    }
}

/// A pool dropped by the last client of one database's generation serves the driver's next
/// database, connection included, with that database's own user agent. A pool still in use is not
/// shared, and another driver never takes it.
#[test]
fn a_closed_databases_pool_serves_the_next_one() {
    use crate::test_support::http::{SerialRuntime, keep_alive_server};

    // On a driver's multi-thread runtime, which connection serves each request is a race.
    let runtime = SerialRuntime::new();
    let (pools, other_driver) = (IdlePools::new(), IdlePools::new());
    let (endpoint, finish) = keep_alive_server();
    let get = |client: &RestClient| {
        runtime
            .block_on(client.send_once(&UNCANCELLABLE, Request::get(&format!("{endpoint}/agent"))))
            .unwrap();
    };

    let first = pooled("first-agent", &pools);
    get(&first);
    let clone = first.clone();
    drop(first);
    // A clone keeps the pool in use, so a database opened now gets a pool of its own.
    let concurrent = pooled("concurrent-agent", &pools);
    get(&concurrent);
    get(&clone);
    drop(clone);
    let next = pooled("next-agent", &pools);
    get(&next);
    let elsewhere = pooled("elsewhere-agent", &other_driver);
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
    use super::IDLE_POOLS;

    // No runtime does it here.
    crate::runtime::install_crypto_provider();
    let built = || RestClient::for_test(UNREACHABLE_ENDPOINT).transport.http.clone();
    let inherited = Arc::new(IdlePools {
        pools: std::sync::Mutex::new(vec![built()]),
        process: 0,
    });
    assert!(inherited.pools().is_none());
    drop(pooled("agent", &inherited));
    assert_eq!(inherited.pools.lock().unwrap().len(), 1);

    let pools = IdlePools::new();
    let clients: Vec<_> = (0..=IDLE_POOLS).map(|_| pooled("agent", &pools)).collect();
    drop(clients);
    assert_eq!(pools.pools.lock().unwrap().len(), IDLE_POOLS);
}
