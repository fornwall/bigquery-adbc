//! One authenticated request: credential, cancellation, and the raw response.
//!
//! [`RestClient::send`] answers with the response alone. [`RestClient::submit`] also tells whether a
//! request that creates something may have done so.

use adbc_core::error::Result;
use google_cloud_auth::credentials::CacheableResource;

use crate::cancellation::{Operation, UNCANCELLABLE};
use crate::error::{credentials_error, driver_defect, with_remedy};
use crate::rest::client::{
    MEDIA_RESPONSE_BODY_TIMEOUT, RestClient, TimeoutBudget, oversized_response_error, timeout_error,
    upload_stalled_error,
};
use crate::rest::rejection::service_error;
use crate::rest::upload::{RequestBody, UploadProgress};

/// One directly issued authenticated request.
///
/// `context` is the verb phrase that names the request in its failures ("authorize view v"), or
/// empty when the caller names them itself (see [`crate::error::named`]); it never carries the
/// body.
pub(crate) struct Request<'a> {
    method: reqwest::Method,
    pub(crate) url: &'a str,
    /// The `Content-Type` and body, or `None` to send neither.
    body: Option<(&'a str, RequestBody)>,
    /// An `If-Match` precondition, or the empty string to send none.
    etag: &'a str,
    pub(crate) context: &'a str,
    timeout: TimeoutBudget,
    /// See [`Self::run_to_answer`].
    run_to_answer: bool,
    /// See [`Self::replayable`].
    pub(super) replayable: bool,
    /// See [`Self::of_existing_job`].
    pub(super) existing_job: bool,
}

impl<'a> Request<'a> {
    /// A bodyless `GET` on the [`TimeoutBudget::Request`] budget, which the other constructors
    /// start from.
    pub(crate) fn get(url: &'a str, context: &'a str) -> Self {
        Self {
            method: reqwest::Method::GET,
            url,
            body: None,
            etag: "",
            context,
            timeout: TimeoutBudget::Request,
            run_to_answer: false,
            replayable: true,
            existing_job: false,
        }
    }

    /// A `PATCH` of a JSON document, guarded by `etag` when the caller has one.
    pub(crate) fn patch(url: &'a str, etag: &'a str, body: impl Into<bytes::Bytes>, context: &'a str) -> Self {
        Self {
            method: reqwest::Method::PATCH,
            etag,
            // A replay of a guarded patch that took effect unseen would be refused with 412.
            replayable: etag.is_empty(),
            ..Self::post_json(url, body, context)
        }
    }

    /// A `POST` of a JSON document.
    pub(crate) fn post_json(url: &'a str, body: impl Into<bytes::Bytes>, context: &'a str) -> Self {
        Self {
            method: reqwest::Method::POST,
            body: Some(("application/json", RequestBody::from(body))),
            replayable: false,
            ..Self::get(url, context)
        }
    }

    /// A buffered or streamed media `POST`, without the normal whole-request deadline.
    pub(crate) fn post_media(
        url: &'a str,
        content_type: &'a str,
        body: impl Into<RequestBody>,
        context: &'a str,
    ) -> Self {
        Self {
            method: reqwest::Method::POST,
            body: Some((content_type, body.into())),
            timeout: TimeoutBudget::MediaUpload,
            replayable: false,
            ..Self::get(url, context)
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
    pub(super) fn replayable(mut self) -> Self {
        self.replayable = true;
        self
    }

    /// Says that the request is about a job BigQuery accepted: a 404 means that the job is not yet
    /// visible, and a 400 is the job's own failure.
    pub(super) fn of_existing_job(mut self) -> Self {
        self.existing_job = true;
        self
    }

    /// A potentially large query result body may outlast the header deadline while bytes arrive.
    pub(super) fn with_query_result(mut self) -> Self {
        self.timeout = TimeoutBudget::QueryResult;
        self
    }
}

/// The outcome of a request that creates something.
pub(crate) struct Submission {
    pub(crate) answer: Result<(reqwest::StatusCode, bytes::Bytes)>,
    /// Whether any of the request may have reached the service. One whose token could not be
    /// minted or whose connection could not be established sent nothing.
    pub(crate) sent: bool,
}

impl Submission {
    /// Whether the request may have created what it asked for. It did not if it was never sent, or
    /// if the service refused it: a 4xx other than 409 (the resource exists) and 408 (the request
    /// may have been read whole). A 5xx or a lost answer settles nothing.
    pub(crate) fn may_have_created(&self) -> bool {
        self.sent
            && match &self.answer {
                Ok((status, _)) => !refused(*status),
                // `exchange` turns a 401 into an error, to add its remedy.
                Err(failure) => failure.vendor_code != 401,
            }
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
    /// rejection body may reach an error only through [`service_error`], which never echoes it.
    ///
    /// `operation` gates every await, up to the limit [`Request::run_to_answer`] sets.
    pub(crate) async fn send(
        &self,
        operation: &Operation,
        request: Request<'_>,
    ) -> Result<(reqwest::StatusCode, bytes::Bytes)> {
        self.submit(operation, request).await.answer
    }

    /// [`Self::send`], also telling whether the request may have reached the service.
    pub(crate) async fn submit(&self, operation: &Operation, request: Request<'_>) -> Submission {
        let mut sent = false;
        let answer = self.exchange(operation, request, &mut sent).await;
        Submission { answer, sent }
    }

    async fn exchange(
        &self,
        operation: &Operation,
        request: Request<'_>,
        sent: &mut bool,
    ) -> Result<(reqwest::StatusCode, bytes::Bytes)> {
        let Request {
            method,
            url,
            body,
            etag,
            context,
            timeout,
            run_to_answer,
            ..
        } = request;
        let headers = operation
            .wait(self.credentials.headers(http::Extensions::new()))
            .await?
            .map_err(|source| credentials_error(&naming("failed to authenticate", context), &source))?;
        let CacheableResource::New { data: headers, .. } = headers else {
            return Err(driver_defect(format_args!(
                "{}",
                naming("BigQuery credentials returned no headers for a fresh request", context)
            )));
        };
        // A media upload has no whole-request deadline, so it is bounded by its progress instead.
        let progress = (timeout == TimeoutBudget::MediaUpload).then(UploadProgress::start);
        let mut builder = self.request(method, url, timeout).headers(headers);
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
        if !etag.is_empty() {
            builder = builder.header(reqwest::header::IF_MATCH, etag);
        }
        operation.check()?;
        let operation = if run_to_answer { &UNCANCELLABLE } else { operation };
        let started = tokio::time::Instant::now();
        let network_send = async {
            *sent = true;
            builder.send().await.map_err(|source| {
                // reqwest reports a connect error only for a connection it could not establish
                // (DNS, TCP, TLS or a proxy tunnel), before any byte of the request was written.
                if source.is_connect() {
                    *sent = false;
                }
                self.transport_error(context, &source, timeout, started)
            })
        };
        let response = operation
            .wait(async {
                if timeout == TimeoutBudget::QueryResult {
                    let window = self.timing.request;
                    return tokio::time::timeout(window, network_send)
                        .await
                        .map_err(|_| timeout_error(context, window, "query response-header"))?;
                }
                let Some(progress) = progress else {
                    return network_send.await;
                };
                let window = self.timing.upload_progress;
                tokio::select! {
                    biased;
                    response = network_send => response,
                    () = progress.stalled(window) => Err(upload_stalled_error(context, window)),
                }
            })
            .await??;
        let status = response.status();
        let body = operation
            .wait(read_body(context, response, timeout, self, started))
            .await??;
        if status == reqwest::StatusCode::UNAUTHORIZED
            && let Some(remedy) = self.unauthenticated_remedy.as_deref()
        {
            let failure = service_error(&naming("BigQuery refused the credentials", context), status, &body);
            return Err(with_remedy(failure, remedy));
        }
        Ok((status, body))
    }
}

/// `lead` naming the request as `{lead} to {context}`, or alone for an unnamed request.
fn naming(lead: &str, context: &str) -> String {
    if context.is_empty() {
        lead.to_owned()
    } else {
        format!("{lead} to {context}")
    }
}

/// Buffers one response body, refusing to hold more than the request's budget allows.
///
/// Reads chunk by chunk against a running total, because `Response::bytes` is bounded only by the
/// request deadline. An announced `Content-Length` over the limit is refused before reading; a
/// body without one (common over HTTP/2) is stopped as it streams.
async fn read_body(
    context: &str,
    mut response: reqwest::Response,
    budget: TimeoutBudget,
    client: &RestClient,
    started: tokio::time::Instant,
) -> Result<bytes::Bytes> {
    let limit = budget.response_limit();
    let declared = response.content_length();
    if let Some(declared) = declared
        && declared > limit as u64
    {
        return Err(oversized_response_error(context, Some(declared), budget));
    }

    // One chunk is handed on untouched; only a body that arrives in pieces is concatenated.
    let mut first: Option<bytes::Bytes> = None;
    let mut collected: Option<bytes::BytesMut> = None;
    let mut total = 0_usize;
    // Formatted lazily; only a failed read uses it.
    let read_context = || naming("read the response", context);
    // A whole-request deadline already bounds a `Request` body. A small media-upload reply has one
    // fixed deadline; a query result page a window that only nonempty data renews, independent of
    // the time spent waiting for its headers.
    let mut deadline = match budget {
        TimeoutBudget::Request => None,
        TimeoutBudget::QueryResult => Some((client.timing.request, "query response-body progress")),
        TimeoutBudget::MediaUpload => Some((MEDIA_RESPONSE_BODY_TIMEOUT, "response-body")),
    }
    .map(|(window, what)| (tokio::time::Instant::now() + window, window, what));
    loop {
        let chunk = match deadline {
            Some((at, window, what)) => tokio::time::timeout_at(at, response.chunk())
                .await
                .map_err(|_| timeout_error(&read_context(), window, what))?,
            None => response.chunk().await,
        }
        .map_err(|source| client.transport_error(&read_context(), &source, budget, started))?;
        let Some(chunk) = chunk else { break };
        if chunk.is_empty() {
            continue;
        }
        if budget == TimeoutBudget::QueryResult
            && let Some((at, window, _)) = &mut deadline
        {
            *at = tokio::time::Instant::now() + *window;
        }

        total = total.saturating_add(chunk.len());
        if total > limit {
            // Not `declared`: it was under the limit, so it does not describe what arrived.
            return Err(oversized_response_error(context, None, budget));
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
    use google_cloud_auth::credentials::{CacheableResource, Credentials, CredentialsProvider};
    use google_cloud_gax::error::CredentialsError;
    use http::Extensions;
    use http::header::HeaderMap;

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
        for (endpoint, sent) in [(UNREACHABLE_ENDPOINT, false), (&endpoint, true)] {
            let url = format!("{endpoint}/submitted");
            let request = Request::post_json(&url, "{}", "submit it");
            let submission = runtime.block_on(client.submit(&UNCANCELLABLE, request));
            assert_eq!(submission.sent, sent, "{endpoint}");
            assert_eq!(submission.may_have_created(), sent, "{endpoint}");
            assert_eq!(submission.answer.unwrap_err().status, Status::IO, "{endpoint}");
        }
        server.served(1);
    }

    /// Stands in for an environment with no usable Application Default Credentials: the token
    /// fetch fails before any request leaves the process.
    #[derive(Debug)]
    struct UnusableCredentials;

    impl CredentialsProvider for UnusableCredentials {
        async fn headers(&self, _extensions: Extensions) -> Result<CacheableResource<HeaderMap>, CredentialsError> {
            Err(CredentialsError::new(
                true,
                "Fetching the token resulted in transient errors.",
                std::io::Error::other("failed to lookup address information"),
            ))
        }

        async fn universe_domain(&self) -> Option<String> {
            Some("googleapis.com".to_owned())
        }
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
        let failure = runtime
            .block_on(client.send(
                &UNCANCELLABLE,
                Request::get(&format!("{endpoint}/unused"), "describe it"),
            ))
            .unwrap_err();
        assert_eq!(captured.join().unwrap().len(), 1);
        assert_eq!(failure.status, Status::Unauthenticated);
        assert_eq!(
            failure.message,
            "BigQuery refused the credentials to describe it: required: Login Required. (field: \
             Authorization) (HTTP 401); send some credentials"
        );
    }

    /// An unmintable credential is `Unauthenticated` with the gRPC path's remedy, not a
    /// retryable `IO`.
    #[test]
    fn unusable_credentials_fail_with_their_remedy() {
        let runtime = crate::runtime::new_runtime().unwrap();
        let client = RestClient::for_test_with(Credentials::from(UnusableCredentials), UNREACHABLE_ENDPOINT);
        let failure = runtime
            .block_on(client.send(
                &UNCANCELLABLE,
                Request::get("https://bigquery.googleapis.com/unused", "describe it"),
            ))
            .unwrap_err();

        assert_eq!(failure.status, Status::Unauthenticated);
        assert!(
            failure.message.starts_with(
                "failed to authenticate to describe it: no usable Google Cloud \
                 Application Default Credentials, which are read from "
            ),
            "{}",
            failure.message
        );
        assert!(failure.message.contains("bigquery.auth_type"), "{}", failure.message);
    }
}
