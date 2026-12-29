//! Scripted HTTP responses and request capture on a loopback socket.

use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, OnceLock, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use rustls::pki_types::pem::PemObject as _;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use serde_json::{Value as JsonValue, json};

use super::credentials::{TEST_CERTIFICATE, TEST_PRIVATE_KEY};

/// A `jobReference` in the driver fixtures' `EU` location.
pub(crate) fn job_reference(project_id: &str, job_id: &str) -> JsonValue {
    json!({"projectId": project_id, "jobId": job_id, "location": "EU"})
}

/// A BigQuery REST error with one reason and message.
pub(crate) fn error_body(reason: &str, message: &str) -> JsonValue {
    json!({"error": {"errors": [{"reason": reason, "message": message}]}})
}

/// A staged 200 answer. Unlike the bare tuple, rustfmt keeps a multi-line `json!` body on its line.
pub(crate) fn ok(body: JsonValue) -> (u16, JsonValue) {
    (200, body)
}

/// A staged 200 answer for finished job `job_id` of `fixture-project`: `fields`, usually `json!({})`
/// or a `statementType`, `schema` and `rows`, plus its `jobReference` and `jobComplete`.
pub(crate) fn completed_job(job_id: &str, mut fields: JsonValue) -> (u16, JsonValue) {
    fields["jobReference"] = job_reference("fixture-project", job_id);
    fields["jobComplete"] = json!(true);
    ok(fields)
}

/// One captured HTTP request: its request line, headers, raw body, and that body parsed as JSON, or
/// the fields of a form as an object (`Null` when the body is neither, as for a multipart upload).
pub(crate) struct CapturedRequest {
    /// Request line with the driver's trailing `prettyPrint=false` parameter removed.
    pub(crate) line: String,
    /// Whether the target ended with `prettyPrint=false`.
    pub(crate) compact: bool,
    headers: String,
    pub(crate) body: JsonValue,
    pub(crate) raw_body: Vec<u8>,
}

impl CapturedRequest {
    /// The request target from the request line, e.g. `/bigquery/v2/projects/p/jobs?...`.
    pub(crate) fn path(&self) -> &str {
        self.line.split_ascii_whitespace().nth(1).unwrap_or_default()
    }

    /// The SQL a `jobs.query` or `jobs.insert` request carries.
    pub(crate) fn sql(&self) -> &str {
        self.body["query"]
            .as_str()
            .or_else(|| self.body["configuration"]["query"]["query"].as_str())
            .unwrap_or_else(|| panic!("no SQL in the captured request {}", self.line))
    }

    /// The `connectionProperties` a `jobs.query` or `jobs.insert` request carries.
    pub(crate) fn connection_properties(&self) -> &JsonValue {
        match &self.body["connectionProperties"] {
            JsonValue::Null => &self.body["configuration"]["query"]["connectionProperties"],
            properties => properties,
        }
    }

    /// The trimmed value of a request header, matched case-insensitively.
    pub(crate) fn header(&self, name: &str) -> Option<&str> {
        header(&self.headers, name)
    }
}

fn header<'a>(headers: &'a str, name: &str) -> Option<&'a str> {
    headers.lines().find_map(|line| {
        let (header, value) = line.split_once(':')?;
        header.eq_ignore_ascii_case(name).then(|| value.trim())
    })
}

/// Reads one request with a `Content-Length` body. Chunked requests are unsupported.
///
/// Returns `None` for a connection closed before any bytes arrive: reqwest's pool can open
/// unused connections. A partial request panics.
pub(crate) fn read_captured_request(stream: &mut TcpStream) -> Option<CapturedRequest> {
    stream.set_read_timeout(Some(REQUEST_READ_TIMEOUT)).unwrap();
    let mut reader = BufReader::new(stream);
    let mut headers = String::new();
    while !headers.ends_with("\r\n\r\n") {
        if reader.read_line(&mut headers).unwrap() == 0 {
            assert_eq!(headers, "", "HTTP request ended before its headers");
            return None;
        }
    }
    // A gRPC client of another program can still call a port that belonged to its server before.
    if headers.starts_with("PRI ") {
        return None;
    }
    let mut raw_body = vec![0; header(&headers, "content-length").map_or(0, |length| length.parse().unwrap())];
    reader
        .read_exact(&mut raw_body)
        .expect("HTTP request ended before its body");
    let sent = headers.lines().next().unwrap();
    // The parameter's trailing space ends the target, and stays.
    let line = sent
        .replace("?prettyPrint=false ", " ")
        .replace("&prettyPrint=false ", " ");
    let body = if header(&headers, "content-type") == Some("application/x-www-form-urlencoded") {
        let fields = format!("http://form/?{}", str::from_utf8(&raw_body).unwrap());
        let fields = reqwest::Url::parse(&fields).unwrap();
        fields.query_pairs().into_owned().collect()
    } else {
        serde_json::from_slice(&raw_body).unwrap_or(JsonValue::Null)
    };
    Some(CapturedRequest {
        compact: line != sent,
        line,
        headers,
        body,
        raw_body,
    })
}

// Deadlock guards with room for CPU contention during concurrent builds and tests.
const ACCEPT_TIMEOUT: Duration = Duration::from_secs(60);
const REQUEST_READ_TIMEOUT: Duration = Duration::from_secs(60);

/// Accepts a connection, or returns `None` once `stop` is sent to or dropped. Panics after
/// [`ACCEPT_TIMEOUT`].
///
/// The stream is blocking whatever the listener is: on Windows it inherits the listener's
/// non-blocking mode, and [`read_captured_request`] needs its reads to wait.
pub(crate) fn accept(listener: &TcpListener, stop: Option<&mpsc::Receiver<()>>) -> Option<TcpStream> {
    let deadline = Instant::now() + ACCEPT_TIMEOUT;
    loop {
        match listener.accept() {
            Ok((stream, _)) => {
                stream.set_nonblocking(false).unwrap();
                break Some(stream);
            }
            Err(source) if source.kind() == std::io::ErrorKind::WouldBlock => {
                if let Some(stop) = stop
                    && !matches!(stop.try_recv(), Err(mpsc::TryRecvError::Empty))
                {
                    break None;
                }
                assert!(
                    Instant::now() < deadline,
                    "timed out waiting for captured BigQuery request"
                );
                thread::sleep(Duration::from_millis(1));
            }
            Err(source) => panic!("accepting captured BigQuery request failed: {source}"),
        }
    }
}

/// Writes a JSON response, ignoring write errors because cancellation tests close the client. The
/// body of a redirect is the URL it leads to. Only an answer with the `Metadata-Flavor` header counts
/// as one of a metadata server.
pub(crate) fn write_response(stream: &mut TcpStream, status: u16, response: &JsonValue) {
    let code = reqwest::StatusCode::from_u16(status).unwrap();
    // HTTP/1.1 permits an empty reason phrase for codes without a canonical one.
    let reason = code.canonical_reason().unwrap_or_default();
    let location = if code.is_redirection() {
        format!("Location: {}\r\n", response.as_str().unwrap())
    } else {
        String::new()
    };
    let response = response.to_string();
    let _ = write!(
        stream,
        "HTTP/1.1 {status} {reason}\r\n{location}Metadata-Flavor: Google\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{response}",
        response.len()
    );
}

/// A mock that ends once it has served every request it was staged for, or is stopped or dropped.
pub(crate) struct CapturedServer {
    server: thread::JoinHandle<Vec<CapturedRequest>>,
    stop: mpsc::Sender<()>,
}

impl CapturedServer {
    /// Waits for the server to end, yielding what it captured or the panic that ended it.
    pub(crate) fn join(self) -> thread::Result<Vec<CapturedRequest>> {
        self.server.join()
    }

    /// Waits for the server to end and asserts that it captured exactly `count` requests.
    #[track_caller]
    pub(crate) fn served(self, count: usize) -> Vec<CapturedRequest> {
        let requests = self.join().unwrap();
        assert_eq!(requests.len(), count);
        requests
    }

    /// Ends the server, yielding what it captured so far. For loops whose request count depends on
    /// jittered backoff, and for requests that must not arrive.
    pub(crate) fn stop(self) -> Vec<CapturedRequest> {
        drop(self.stop);
        self.server.join().unwrap()
    }
}

/// Serves the given `(status, JSON body)` responses in order, capturing each request.
///
/// Returns the endpoint to point a client at and the handle that yields the captured
/// requests once every response has been served.
pub(crate) fn capture_requests(responses: Vec<(u16, JsonValue)>) -> (String, CapturedServer) {
    capture_requests_gated(responses, || true)
}

/// Like [`capture_requests`], but calls `respond` after the first request has been read; returning
/// `false` closes the connection without answering.
pub(crate) fn capture_requests_gated(
    responses: Vec<(u16, JsonValue)>,
    respond: impl FnOnce() -> bool + Send + 'static,
) -> (String, CapturedServer) {
    serve(responses.len(), false, gated(responses, respond))
}

fn gated(
    responses: Vec<(u16, JsonValue)>,
    respond: impl FnOnce() -> bool,
) -> impl FnMut(&CapturedRequest) -> Option<(u16, JsonValue)> {
    let mut responses = responses.into_iter();
    let mut respond = Some(respond);
    move |_| {
        let response = responses.next();
        respond
            .take()
            .is_none_or(|respond| respond())
            .then(|| response.unwrap())
    }
}

/// Like [`capture_requests`], for a connection's statements, whose session control runs as jobs.
///
/// Each statement takes the next staged answer whichever route it arrives on: [`job_answer`] turns
/// one for a `jobs.insert` into the job BigQuery would name.
pub(crate) fn capture_statements(responses: Vec<(u16, JsonValue)>) -> (String, CapturedServer) {
    capture_statements_gated(responses, || true)
}

/// [`capture_requests_gated`] for [`capture_statements`].
pub(crate) fn capture_statements_gated(
    responses: Vec<(u16, JsonValue)>,
    respond: impl FnOnce() -> bool + Send + 'static,
) -> (String, CapturedServer) {
    serve(responses.len(), true, gated(responses, respond))
}

/// [`capture_requests_responding`] for [`capture_statements`].
pub(crate) fn capture_statements_responding(
    count: usize,
    respond: impl FnMut(&CapturedRequest) -> Option<(u16, JsonValue)> + Send + 'static,
) -> (String, CapturedServer) {
    serve(count, true, respond)
}

/// What BigQuery answers a real `jobs.insert` with, given the answer staged for its statement: a
/// 200 is the finished job, unless a `status` is staged, naming the session a staged `sessionInfo`
/// names as a job that creates one does. A statement it refuses is a finished job with an
/// `errorResult`. A 409, a 5xx, a dry run and any other request keep the staged answer.
fn job_answer(request: &CapturedRequest, status: u16, answer: JsonValue) -> (u16, JsonValue) {
    let mut reference = request.body["jobReference"].clone();
    if reference.is_null() || request.body["configuration"]["dryRun"] == true || status == 409 || status >= 500 {
        return (status, answer);
    }
    if reference["location"].is_null() {
        reference["location"] = json!("EU");
    }
    let state = answer["status"]["state"].as_str().unwrap_or("DONE");
    let mut job = json!({"jobReference": reference, "status": {"state": state}});
    if !answer["sessionInfo"].is_null() {
        job["statistics"] = json!({"sessionInfo": answer["sessionInfo"]});
    }
    if status != 200 {
        let error = &answer["error"];
        job["status"]["errorResult"] = error["errors"]
            .get(0)
            .cloned()
            .unwrap_or_else(|| json!({"reason": "invalid", "message": error["message"]}));
    }
    (200, job)
}

/// Derives each of `count` responses from its request, for example to echo a generated job ID.
/// Returning `None` closes that connection without answering, simulating a lost response.
pub(crate) fn capture_requests_responding(
    count: usize,
    respond: impl FnMut(&CapturedRequest) -> Option<(u16, JsonValue)> + Send + 'static,
) -> (String, CapturedServer) {
    serve(count, false, respond)
}

/// A staged 200 `jobs.get` answer for done job `job_id` of `fixture-project`: `fields`, usually
/// `json!({})` or `statistics`, plus its `jobReference` and `status.state`.
pub(crate) fn done_job(job_id: &str, mut fields: JsonValue) -> (u16, JsonValue) {
    fields["jobReference"] = job_reference("fixture-project", job_id);
    fields["status"]["state"] = json!("DONE");
    ok(fields)
}

/// A staged Google API rejection with HTTP status `code`, for a test whose document needs more
/// than [`error_body`]. An empty `status` or `reason` leaves that part out, as some APIs do.
pub(crate) fn google_rejection(code: u16, status: &str, reason: &str, message: &str) -> (u16, JsonValue) {
    let mut error = json!({"code": code, "message": message});
    if !status.is_empty() {
        error["status"] = json!(status);
    }
    if !reason.is_empty() {
        error["errors"] = json!([{"message": message, "domain": "global", "reason": reason}]);
    }
    (code, json!({ "error": error }))
}

/// An `https` endpoint whose first connection stalls in its TLS handshake until the test releases
/// it, then fails, so a request there has started but fails to connect: reqwest reports a
/// connection it could not establish, which proves no byte of the request was sent.
///
/// The receiver yields once the client's first handshake bytes arrive. Sending on the sender, or
/// dropping it, closes that connection unanswered; later connections are closed at once.
pub(crate) fn stalled_tls_handshake() -> (String, mpsc::Receiver<()>, mpsc::Sender<()>) {
    let (listener, endpoint) = mock_listener();
    let endpoint = endpoint.replacen("http://", "https://", 1);
    let (connecting, connected) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    thread::spawn(move || {
        if let Some(mut stream) = accept(&listener, None) {
            let _ = stream.read(&mut [0; 1]);
            let _ = connecting.send(());
            let _ = released.recv();
        }
        retire(listener);
    });
    (endpoint, connected, release)
}

/// A [`loopback_listener`] in the non-blocking mode [`accept`] polls, with its endpoint.
pub(crate) fn mock_listener() -> (TcpListener, String) {
    let listener = loopback_listener();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    (listener, endpoint)
}

/// A listener on a fresh loopback port. Retries for a second, because concurrent suites can fill the
/// ephemeral port range with TIME_WAIT sockets.
pub(crate) fn loopback_listener() -> TcpListener {
    (0..10)
        .find_map(|_| {
            let bound = TcpListener::bind("127.0.0.1:0");
            bound.inspect_err(|_| thread::sleep(Duration::from_millis(100))).ok()
        })
        .expect("no free loopback port; `ss -s` counts the TIME_WAIT sockets that may hold them")
}

/// Serves up to `count` requests on a fresh loopback listener, capturing each one.
///
/// `respond` answers a request, or closes its connection with `None`. `jobs` selects
/// [`capture_statements`]. The server panics if [`ACCEPT_TIMEOUT`] passes with requests still owed.
fn serve(
    count: usize,
    jobs: bool,
    mut respond: impl FnMut(&CapturedRequest) -> Option<(u16, JsonValue)> + Send + 'static,
) -> (String, CapturedServer) {
    let (listener, endpoint) = mock_listener();
    let (stop, stopped) = mpsc::channel();
    let server = thread::spawn(move || {
        // Retire the port even after a panic, so stray requests cannot reach another test.
        let listener = std::mem::DropGuard::new(listener, retire);
        let mut requests = Vec::with_capacity(count);
        while requests.len() < count {
            let Some(mut stream) = accept(&listener, Some(&stopped)) else {
                break;
            };
            // Unused connections from reqwest's pool must not consume staged responses.
            let Some(request) = read_captured_request(&mut stream) else {
                continue;
            };
            if let Some((mut status, mut response)) = respond(&request) {
                if jobs {
                    (status, response) = job_answer(&request, status, response);
                }
                write_response(&mut stream, status, &response);
            }
            requests.push(request);
        }
        requests
    });
    (endpoint, CapturedServer { server, stop })
}

/// The server's side of a TLS connection, with [`TEST_CERTIFICATE`]. A client was built before, which
/// needs the crypto provider that this takes.
pub(crate) fn tls_server() -> rustls::ServerConnection {
    let certificate = CertificateDer::from_pem_slice(TEST_CERTIFICATE.as_bytes()).unwrap();
    let key = PrivateKeyDer::from_pem_slice(TEST_PRIVATE_KEY.as_bytes()).unwrap();
    let provider = rustls::crypto::CryptoProvider::get_default().unwrap();
    let config = rustls::ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![certificate], key)
        .unwrap();
    rustls::ServerConnection::new(Arc::new(config)).unwrap()
}

/// Bounds how long each retired port holds a file descriptor.
const RETIREMENT: Duration = Duration::from_secs(10);

/// Keeps a finished mock's port bound for [`RETIREMENT`], closing late connections.
///
/// Background cancellation and retries can outlive a test. Reusing its port immediately could
/// send those requests to an unrelated mock and consume its staged responses. Tests that bind
/// their own listeners must retire them too.
pub(crate) fn retire(listener: TcpListener) {
    static RETIRED: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    let runtime = RETIRED.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("retired-mock-ports")
            .enable_all()
            .build()
            .unwrap()
    });
    listener.set_nonblocking(true).unwrap();
    runtime.spawn(async move {
        let listener = tokio::net::TcpListener::from_std(listener).unwrap();
        let hang_up = async { while listener.accept().await.is_ok() {} };
        let _ = tokio::time::timeout(RETIREMENT, hang_up).await;
    });
}

/// A keep-alive HTTP/1.1 server answering `{}` to every request, which records each request's
/// connection and `User-Agent`. Stopped and joined by the returned closure.
pub(crate) fn keep_alive_server() -> (String, impl FnOnce() -> Vec<(usize, Option<String>)>) {
    let (listener, endpoint) = mock_listener();
    let (stop, stopped) = mpsc::channel::<()>();
    let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
    let recorded = requests.clone();
    let server = thread::spawn(move || {
        let mut connections = Vec::new();
        while let Some(mut stream) = accept(&listener, Some(&stopped)) {
            let connection = connections.len();
            let requests = recorded.clone();
            connections.push(thread::spawn(move || {
                while let Some(request) = read_captured_request(&mut stream) {
                    let agent = request.header("user-agent").map(str::to_owned);
                    requests.lock().unwrap().push((connection, agent));
                    let answer = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\
                                  Content-Length: 2\r\n\r\n{}";
                    if stream.write_all(answer.as_bytes()).is_err() {
                        break;
                    }
                }
            }));
        }
        connections
    });
    let finish = move || {
        stop.send(()).unwrap();
        // The handlers end as the clients holding their connections go.
        drop(server.join().unwrap());
        std::mem::take(&mut *requests.lock().unwrap())
    };
    (endpoint, finish)
}

/// A runtime on the test's thread for requests whose [`keep_alive_server`] connections a test
/// asserts.
///
/// Hyper returns an HTTP/1 connection to its pool from a task it spawns, which the poll that ends
/// the response body wakes. On a multi-thread runtime that task may still wait for a worker when
/// the next request checks the pool out. Hyper then dials another connection, which either serves
/// that request or joins the pool unused and shifts the server's connection numbers. Here every
/// task runs on this thread, and [`Self::block_on`] runs the woken ones before it returns.
pub(crate) struct SerialRuntime(tokio::runtime::Runtime);

impl SerialRuntime {
    pub(crate) fn new() -> Self {
        crate::runtime::install_crypto_provider();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        Self(runtime)
    }

    /// Runs `future`, then the tasks it left woken, which a yield lets run before it resumes.
    pub(crate) fn block_on<F: Future>(&self, future: F) -> F::Output {
        self.0.block_on(async {
            let output = future.await;
            tokio::task::yield_now().await;
            output
        })
    }
}
