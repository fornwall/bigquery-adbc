//! One authenticated request, sent once. [`RestClient::call`] sends it for as often as it takes.

use adbc_core::error::Result;
use google_cloud_auth::credentials::CacheableResource;
use tokio::time::Instant;

use crate::cancellation::{Operation, UNCANCELLABLE};
use crate::error::{credentials_error, driver_defect};
use crate::rest::client::{
    MEDIA_RESPONSE_BODY_TIMEOUT, RestClient, TimeoutBudget, oversized_response_error, timeout_error,
    upload_stalled_error,
};
use crate::rest::upload::{RequestBody, UploadProgress};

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
    /// See [`Self::of_existing_job`].
    pub(super) existing_job: bool,
    /// See [`Self::until`].
    pub(super) deadline: Option<Instant>,
}

/// What a request carries. Every attempt sends it from the start.
pub(crate) enum Body<'a> {
    Bytes(bytes::Bytes),
    /// A stream can be read only once, so each attempt opens one.
    Stream(&'a (dyn Fn() -> Result<RequestBody> + Sync)),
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

/// Whether `status` says the service did nothing with a request that creates something.
pub(super) fn refused(status: reqwest::StatusCode) -> bool {
    status.is_client_error()
        && status != reqwest::StatusCode::CONFLICT
        && status != reqwest::StatusCode::REQUEST_TIMEOUT
}

impl RestClient {
    /// Sends one authenticated request and returns the response status and body uninterpreted. A
    /// rejection body may reach an error only through
    /// [`service_error`](crate::rest::rejection::service_error), which never echoes it.
    ///
    /// `operation` gates every await, up to the limit [`Request::run_to_answer`] sets. `sent` tells
    /// whether any of the request may have reached the service.
    pub(crate) async fn send(
        &self,
        operation: &Operation,
        request: &Request<'_>,
        sent: &mut bool,
    ) -> Result<(reqwest::StatusCode, bytes::Bytes)> {
        let timeout = request.timeout;
        let body = match &request.body {
            Some((content_type, Body::Bytes(bytes))) => Some((*content_type, RequestBody::from(bytes.clone()))),
            Some((content_type, Body::Stream(open))) => Some((*content_type, open()?)),
            None => None,
        };
        let headers = operation
            .wait(self.credentials.headers(http::Extensions::new()))
            .await?
            .map_err(|source| credentials_error("failed to authenticate", &source))?;
        let CacheableResource::New { data: headers, .. } = headers else {
            return Err(driver_defect(format_args!(
                "BigQuery credentials returned no headers for a fresh request"
            )));
        };
        // A media upload has no whole-request deadline, so it is bounded by its progress instead.
        let progress = (timeout == TimeoutBudget::MediaUpload).then(UploadProgress::start);
        let mut builder = self
            .request(request.method.clone(), request.url, timeout)
            .headers(headers);
        if let Some((content_type, body)) = body {
            let RequestBody { body, content_length } = body;
            let body = match &progress {
                Some(progress) => progress.watch(body),
                None => body,
            };
            builder = builder
                .header(reqwest::header::CONTENT_TYPE, content_type)
                .header(reqwest::header::CONTENT_LENGTH, content_length)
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
            *sent = true;
            builder.send().await.map_err(|source| {
                // reqwest reports a connect error only for a connection it could not establish
                // (DNS, TCP, TLS or a proxy tunnel), before any byte of the request was written.
                if source.is_connect() {
                    *sent = false;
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

    // One chunk is handed on untouched; only a body that arrives in pieces is concatenated.
    let mut first: Option<bytes::Bytes> = None;
    let mut collected: Option<bytes::BytesMut> = None;
    let mut total = 0_usize;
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

        total = total.saturating_add(chunk.len());
        if total > limit {
            // Not `declared`: it was under the limit, so it does not describe what arrived.
            return Err(oversized_response_error(None, budget));
        }
        if let Some(collected) = collected.as_mut() {
            collected.extend_from_slice(&chunk);
        } else if let Some(earlier) = first.take() {
            let mut buffer = bytes::BytesMut::with_capacity(
                usize::try_from(declared.unwrap_or_default())
                    .unwrap_or(usize::MAX)
                    .clamp(earlier.len() + chunk.len(), limit),
            );
            buffer.extend_from_slice(&earlier);
            buffer.extend_from_slice(&chunk);
            collected = Some(buffer);
        } else {
            first = Some(chunk);
        }
    }
    Ok(collected.map_or_else(|| first.unwrap_or_default(), bytes::BytesMut::freeze))
}

#[cfg(test)]
mod tests {
    use adbc_core::error::Status;

    use super::{Request, UNCANCELLABLE};
    use crate::rest::client::RestClient;
    use crate::test_support::UNREACHABLE_ENDPOINT;

    /// A request whose connection was never established reached nothing. One that was read whole
    /// and never answered may have been acted on.
    #[test]
    fn only_a_request_that_may_have_left_counts_as_sent() {
        let runtime = crate::runtime::new_runtime().unwrap();
        let client = RestClient::for_test(UNREACHABLE_ENDPOINT);
        let (endpoint, server) = crate::test_support::http::capture_requests_responding(1, |_| None);
        for (endpoint, expected) in [(UNREACHABLE_ENDPOINT, false), (&endpoint, true)] {
            let url = format!("{endpoint}/submitted");
            let request = Request::post_json(&url, "{}");
            let mut sent = false;
            let failure = runtime
                .block_on(client.send(&UNCANCELLABLE, &request, &mut sent))
                .unwrap_err();
            assert_eq!(sent, expected, "{endpoint}");
            assert_eq!(failure.status, Status::IO, "{endpoint}");
        }
        server.served(1);
    }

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
