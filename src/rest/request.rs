//! One authenticated request, sent once. [`RestClient::call`] sends it for as often as it takes.

use std::error::Error as StdError;
use std::pin::Pin;
use std::sync::OnceLock;
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime};

use adbc_core::error::{Result, Status};
use http_body::Body as _;
use tokio::time::Instant;

use crate::cancellation::{Operation, UNCANCELLABLE};
use crate::error::{credentials_error, driver_defect, error};
use crate::rest::client::{
    MEDIA_RESPONSE_BODY_TIMEOUT, RestClient, TimeoutBudget, oversized_response_error, timeout_error,
    upload_stalled_error,
};
use crate::rest::upload::UploadProgress;

/// One authenticated request. Its failures do not name it: the caller does, with
/// [`RequestFailure::into_error`](crate::rest::retry::RequestFailure::into_error).
pub(crate) struct Request<'a> {
    method: reqwest::Method,
    pub(super) url: &'a str,
    /// The `Content-Type` and body, or `None` to send neither.
    body: Option<(&'a str, Body<'a>)>,
    /// An `If-Match` precondition, or the empty string to send none.
    etag: &'a str,
    timeout: TimeoutBudget,
    /// See [`Self::run_to_answer`].
    pub(crate) run_to_answer: bool,
    /// See [`Self::replayable`].
    pub(crate) replayable: bool,
    /// See [`Self::replayable_within`].
    replay_window: Option<Duration>,
    /// When the first attempt set out that may have reached the service.
    pub(super) first_sent: OnceLock<SystemTime>,
    /// See [`Self::of_existing_job`].
    pub(super) existing_job: bool,
    /// See [`Self::until`].
    pub(super) deadline: Option<Instant>,
}

/// What a request carries. Every attempt sends it from the start.
pub(crate) enum Body<'a> {
    Bytes(bytes::Bytes),
    /// A stream can be read only once, so each attempt opens one.
    Stream(&'a (dyn Fn() -> Result<reqwest::Body> + Sync)),
}

impl<'a> Request<'a> {
    /// A bodyless `GET` on the [`TimeoutBudget::Request`] budget, which the other constructors
    /// start from.
    pub(crate) fn get(url: &'a str) -> Self {
        Self {
            method: reqwest::Method::GET,
            url,
            body: None,
            etag: "",
            timeout: TimeoutBudget::Request,
            run_to_answer: false,
            replayable: true,
            replay_window: None,
            first_sent: OnceLock::new(),
            existing_job: false,
            deadline: None,
        }
    }

    /// A `PATCH` of a JSON document, guarded by `etag` when the caller has one.
    pub(crate) fn patch(url: &'a str, etag: &'a str, body: impl Into<bytes::Bytes>) -> Self {
        Self {
            method: reqwest::Method::PATCH,
            etag,
            // A replay of a guarded patch that took effect unseen would be refused with 412.
            replayable: etag.is_empty(),
            ..Self::post_json(url, body)
        }
    }

    /// A `POST` of a JSON document.
    pub(crate) fn post_json(url: &'a str, body: impl Into<bytes::Bytes>) -> Self {
        Self {
            method: reqwest::Method::POST,
            body: Some(("application/json", Body::Bytes(body.into()))),
            replayable: false,
            ..Self::get(url)
        }
    }

    /// A buffered or streamed media `POST`, without the normal whole-request deadline.
    pub(crate) fn post_media(url: &'a str, content_type: &'a str, body: Body<'a>) -> Self {
        Self {
            method: reqwest::Method::POST,
            body: Some((content_type, body)),
            timeout: TimeoutBudget::MediaUpload,
            replayable: false,
            ..Self::get(url)
        }
    }

    /// Lets a cancel stop the request only until it is sent. Afterwards its answer is all that
    /// names what it started, so it is awaited.
    pub(crate) fn run_to_answer(mut self) -> Self {
        self.run_to_answer = true;
        self
    }

    /// Says that sending this `POST` twice does no more than sending it once, as every `GET` and
    /// every `PATCH` without a precondition does.
    pub(crate) fn replayable(mut self) -> Self {
        self.replayable = true;
        self
    }

    /// Says that the service recognizes another attempt only for the time `window` after the first.
    pub(super) fn replayable_within(mut self, window: Duration) -> Self {
        self.replay_window = Some(window);
        self.replayable()
    }

    /// When the service may forget the request, if it may have received it. This is a wall-clock
    /// time, since the monotonic clock stands still while the machine is suspended.
    fn expiry(&self) -> Option<SystemTime> {
        Some(*self.first_sent.get()? + self.replay_window?)
    }

    pub(super) fn has_expired(&self) -> bool {
        self.expiry().is_some_and(is_past)
    }

    /// Says that the request is about a job BigQuery accepted: a 404 means that the job is not yet
    /// visible, and a 400 is the job's own failure.
    pub(super) fn of_existing_job(mut self) -> Self {
        self.existing_job = true;
        self
    }

    /// Starts no attempt after `deadline`. One in flight then still runs to its end.
    pub(crate) fn until(mut self, deadline: Option<Instant>) -> Self {
        self.deadline = deadline;
        self
    }

    /// A potentially large query result body may outlast the header deadline while bytes arrive.
    pub(super) fn with_query_result(mut self) -> Self {
        self.timeout = TimeoutBudget::QueryResult;
        self
    }
}

impl RestClient {
    /// Sends one authenticated request and returns the response status and body uninterpreted. A
    /// rejection body may reach an error only through
    /// [`service_error`](crate::rest::rejection::service_error), which never echoes it.
    ///
    /// `operation` gates every await, up to the limit [`Request::run_to_answer`] sets. `sent` tells
    /// when the request set out, unless certainly none of it reached the service.
    pub(crate) async fn send(
        &self,
        operation: &Operation,
        request: &Request<'_>,
        sent: &mut Option<SystemTime>,
    ) -> Result<(reqwest::StatusCode, bytes::Bytes)> {
        let timeout = request.timeout;
        let body = match &request.body {
            Some((content_type, Body::Bytes(bytes))) => Some((*content_type, reqwest::Body::from(bytes.clone()))),
            Some((content_type, Body::Stream(open))) => Some((*content_type, open()?)),
            None => None,
        };
        let expiry = request.expiry();
        let headers = operation
            .wait(self.credentials.headers())
            .await?
            .map_err(|source| credentials_error("failed to authenticate", &source))?;
        // A media upload has no whole-request deadline, so it is bounded by its progress instead.
        let progress = (timeout == TimeoutBudget::MediaUpload).then(UploadProgress::start);
        let mut builder = self
            .request(request.method.clone(), request.url, timeout)
            .headers(headers);
        if let Some((content_type, body)) = body {
            // Stated even if it is zero, which hyper would leave out.
            let length = body.size_hint().exact();
            let length = length.ok_or_else(|| driver_defect(format_args!("a request body has no known length")))?;
            let body = match (&progress, expiry) {
                (Some(progress), _) => progress.watch(body),
                (None, Some(expiry)) => reqwest::Body::wrap(Expiring { body, expiry }),
                (None, None) => body,
            };
            builder = builder
                .header(reqwest::header::CONTENT_TYPE, content_type)
                .header(reqwest::header::CONTENT_LENGTH, length)
                .body(body);
        }
        if !request.etag.is_empty() {
            builder = builder.header(reqwest::header::IF_MATCH, request.etag);
        }
        operation.check()?;
        let operation = if request.run_to_answer {
            &UNCANCELLABLE
        } else {
            operation
        };
        let started = Instant::now();
        let network_send = async {
            *sent = Some(SystemTime::now());
            builder.send().await.map_err(|source| {
                // reqwest reports a connect error only for a connection it could not establish
                // (DNS, TCP, TLS or a proxy tunnel), before any byte of the request was written.
                if source.is_connect() {
                    *sent = None;
                }
                if expiry.is_some_and(is_past) {
                    return error(
                        "it was interrupted for too long to be sent again safely",
                        Status::Timeout,
                    );
                }
                self.transport_error(&source, timeout, started)
            })
        };
        let response = operation
            .wait(async {
                if timeout == TimeoutBudget::QueryResult {
                    let window = self.timing.request;
                    return tokio::time::timeout(window, network_send)
                        .await
                        .map_err(|_| timeout_error(window, "query response-header"))?;
                }
                let Some(progress) = progress else {
                    return network_send.await;
                };
                let window = self.timing.upload_progress;
                tokio::select! {
                    biased;
                    response = network_send => response,
                    () = progress.stalled(window) => Err(upload_stalled_error(window)),
                }
            })
            .await??;
        let status = response.status();
        let body = operation
            .wait(read_body(response, timeout, self, started))
            .await?
            .map_err(|mut failure| {
                failure.message.insert_str(0, "failed to read the response: ");
                failure
            })?;
        Ok((status, body))
    }
}

fn is_past(time: SystemTime) -> bool {
    SystemTime::now() >= time
}

/// The body of another attempt at a request that expires. The connection takes it only once the
/// attempt has its token and its connection, and the machine may sleep while it waits for them. A
/// request without its body does nothing.
struct Expiring {
    body: reqwest::Body,
    expiry: SystemTime,
}

impl http_body::Body for Expiring {
    type Data = bytes::Bytes;
    type Error = Box<dyn StdError + Send + Sync>;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<std::result::Result<http_body::Frame<Self::Data>, Self::Error>>> {
        if is_past(self.expiry) {
            return Poll::Ready(Some(Err("the request has expired".into())));
        }
        Pin::new(&mut self.body)
            .poll_frame(context)
            .map(|frame| frame.map(|frame| frame.map_err(Into::into)))
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }
}

/// Buffers one response body, refusing to hold more than the request's budget allows.
///
/// Reads chunk by chunk against a running total, because `Response::bytes` is bounded only by the
/// request deadline. An announced `Content-Length` over the limit is refused before reading; a
/// body without one (common over HTTP/2) is stopped as it streams.
async fn read_body(
    mut response: reqwest::Response,
    budget: TimeoutBudget,
    client: &RestClient,
    started: Instant,
) -> Result<bytes::Bytes> {
    let limit = budget.response_limit();
    let declared = response.content_length();
    if let Some(declared) = declared
        && declared > limit as u64
    {
        return Err(oversized_response_error(Some(declared), budget));
    }

    // One chunk is handed on untouched; only a body that arrives in pieces is joined.
    let mut first = bytes::Bytes::new();
    let mut joined = bytes::BytesMut::new();
    // A whole-request deadline already bounds a `Request` body. A small media-upload reply has one
    // fixed deadline; a query result page a window that only nonempty data renews, independent of
    // the time spent waiting for its headers.
    let mut deadline = match budget {
        TimeoutBudget::Request => None,
        TimeoutBudget::QueryResult => Some((client.timing.request, "query response-body progress")),
        TimeoutBudget::MediaUpload => Some((MEDIA_RESPONSE_BODY_TIMEOUT, "response-body")),
    }
    .map(|(window, what)| (Instant::now() + window, window, what));
    loop {
        let chunk = match deadline {
            Some((at, window, what)) => tokio::time::timeout_at(at, response.chunk())
                .await
                .map_err(|_| timeout_error(window, what))?,
            None => response.chunk().await,
        }
        .map_err(|source| client.transport_error(&source, budget, started))?;
        let Some(chunk) = chunk else { break };
        if chunk.is_empty() {
            continue;
        }
        if budget == TimeoutBudget::QueryResult
            && let Some((at, window, _)) = &mut deadline
        {
            *at = Instant::now() + *window;
        }

        if first.len().max(joined.len()) + chunk.len() > limit {
            // Not `declared`: it was under the limit, so it does not describe what arrived.
            return Err(oversized_response_error(None, budget));
        }
        if first.is_empty() {
            first = chunk;
            continue;
        }
        if joined.is_empty() {
            let declared = declared.and_then(|length| usize::try_from(length).ok());
            joined.reserve(declared.unwrap_or_default());
            joined.extend_from_slice(&first);
        }
        joined.extend_from_slice(&chunk);
    }
    Ok(if joined.is_empty() { first } else { joined.freeze() })
}

#[cfg(test)]
mod tests {
    use adbc_core::error::Status;

    use super::{Request, UNCANCELLABLE};
    use crate::rest::client::RestClient;

    /// Credentials that never mint a token get no token diagnosis, so a 401 carries the client's
    /// remedy.
    #[test]
    fn a_401_carries_the_clients_remedy() {
        let runtime = crate::runtime::new_runtime().unwrap();
        let (endpoint, captured) = crate::test_support::http::capture_requests(vec![(
            401,
            serde_json::json!({"error": {"code": 401, "errors": [{"reason": "required",
                "message": "Login Required.", "location": "Authorization"}]}}),
        )]);
        let client =
            RestClient::for_test(&endpoint).with_unauthenticated_remedy(Some("send some credentials".to_owned()));
        let url = format!("{endpoint}/unused");
        let failure = runtime
            .block_on(client.call(&UNCANCELLABLE, &Request::get(&url), client.timing.service))
            .unwrap_err();
        captured.served(1);
        assert!(failure.answered(reqwest::StatusCode::UNAUTHORIZED).is_some() && !failure.unsettled);
        assert_eq!(failure.error.status, Status::Unauthenticated);
        assert_eq!(
            failure.error.message,
            "BigQuery refused the credentials: required: Login Required. (field: Authorization) \
             (HTTP 401); send some credentials"
        );
    }
}
