//! gRPC calls over the HTTP/2 client REST already uses.
//!
//! A gRPC message is a compression flag, a four-byte length and the message. A call ends with
//! trailers that carry its status. One without messages may put the status in its headers instead,
//! which then end the response. See the [protocol](https://github.com/grpc/grpc/blob/master/doc/PROTOCOL-HTTP2.md).

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime};

use adbc_core::error::Result as AdbcResult;
use bytes::{Buf as _, Bytes, BytesMut};
use http_body::{Body as _, Frame};
use prost::Message;
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use reqwest::header::{CONTENT_TYPE, HeaderValue, TE, USER_AGENT};
use reqwest::{StatusCode, Url};
use tokio::sync::mpsc;

use super::messages::Fields;
use super::status::{Code, Status};
use crate::config::{Credentials, ServiceEndpoints};
use crate::error::{CredentialFailure, driver_defect, is_proxy_refusal};
use crate::rest::client::http_builder;

/// How many unread bytes one call may have in flight, and all the calls on a connection together.
/// A call receives at most its window per round trip, and its unread bytes stay in memory. One
/// `ReadRows` stream delivers some 35 MB/s, which this sustains at round trips of 200 ms.
const CALL_WINDOW: u32 = 8 << 20;
const CONNECTION_WINDOW: u32 = 32 << 20;

/// How long a call waits for an answer on a connection that was idle. BigQuery answers within a
/// second, while the pings take 55 s to find out that a connection is dead.
pub(super) const REUSE_TIMEOUT: Duration = Duration::from_secs(5);

/// The largest message a call accepts. `ReadRows` sends up to 128 MB of rows in one.
pub(super) const MESSAGE_LIMIT: usize = 256 << 20;

/// A call that did not succeed.
#[derive(Debug)]
pub(crate) enum RpcError {
    /// No access token could be obtained, so nothing was sent.
    Credentials(CredentialFailure),
    /// The connection or the call broke before the service reached a verdict.
    Transport(reqwest::Error),
    /// The call ended without a status.
    Truncated,
    /// The service sent nothing for this long.
    Timeout(Duration),
    /// The service sent something other than the message expected.
    Malformed,
    /// The service's verdict, or what gRPC prescribes for an HTTP answer that is not gRPC.
    Status(Status),
}

impl RpcError {
    pub(crate) fn code(&self) -> Option<Code> {
        match self {
            Self::Status(status) => Some(status.code()),
            _ => None,
        }
    }

    /// Whether the call may be sent again: it ended without a verdict, or with a status the
    /// Storage APIs document as retryable.
    ///
    /// `INTERNAL` is among those, although it is reported as a defect once retries are spent. A
    /// `CANCELLED` is the service's own, as the driver drops the calls that it cancels.
    pub(crate) fn is_transient(&self) -> bool {
        match self {
            Self::Credentials(source) => source.is_transient(),
            Self::Transport(source) => !is_proxy_refusal(source),
            Self::Truncated | Self::Timeout(_) => true,
            Self::Malformed => false,
            Self::Status(status) => matches!(
                status.code(),
                Code::Aborted
                    | Code::Cancelled
                    | Code::DeadlineExceeded
                    | Code::Internal
                    | Code::ResourceExhausted
                    | Code::Unavailable
            ),
        }
    }
}

impl From<prost::DecodeError> for RpcError {
    fn from(_: prost::DecodeError) -> Self {
        Self::Malformed
    }
}

/// An endpoint and the credentials its calls carry. Clones share one HTTP/2 connection.
#[derive(Clone, Debug)]
pub(crate) struct StorageClient {
    http: reqwest::Client,
    pub(super) endpoint: String,
    /// The host to connect to, if it is not the one that `endpoint` names.
    private_host: Option<String>,
    credentials: Credentials,
    user_agent: HeaderValue,
    /// Since when an earlier result or ingest has left the connection idle. See [`Self::unary`].
    pub(crate) idle_since: Option<SystemTime>,
}

impl StorageClient {
    /// Takes its endpoint from the configuration, which has checked that it may receive the
    /// credentials.
    pub(crate) fn new(endpoints: &ServiceEndpoints, credentials: Credentials, user_agent: &str) -> AdbcResult<Self> {
        let endpoint = endpoints
            .storage
            .as_deref()
            .unwrap_or("https://bigquerystorage.googleapis.com");
        let (endpoint, private_host) = destination(endpoint)
            .ok_or_else(|| driver_defect(format_args!("the BigQuery Storage endpoint is not a URL")))?;
        Self::connecting_to(private_host, endpoint, credentials, user_agent)
    }

    /// A client whose requests name `endpoint`. Given a private host, it connects there instead.
    pub(super) fn connecting_to(
        private_host: Option<String>,
        endpoint: String,
        credentials: Credentials,
        user_agent: &str,
    ) -> AdbcResult<Self> {
        let http = http_client(&endpoint, private_host.clone()).map_err(|source| {
            driver_defect(format_args!(
                "failed to initialize the BigQuery Storage HTTP client: {source}"
            ))
        })?;
        Ok(Self {
            http,
            endpoint,
            private_host,
            credentials,
            user_agent: HeaderValue::from_str(user_agent)
                .map_err(|_| driver_defect(format_args!("the BigQuery Storage user agent is not a header value")))?,
            idle_since: None,
        })
    }

    /// Starts a call that sends `body` to `method`, named as `Service/Method`. The routing pair is
    /// the request field, and its value, by which the front end picks a backend. The call fails once
    /// it has waited for `silence` without receiving a byte.
    pub(super) async fn call(
        &self,
        method: &str,
        (field, value): (&str, &str),
        body: reqwest::Body,
        silence: Duration,
    ) -> Result<Responses, RpcError> {
        let credentials = self.credentials.headers().await.map_err(RpcError::Credentials)?;
        let routing = format!("{field}={}", crate::rest::escape_url_component(value));
        let request = self
            .http
            .post(format!("{}/google.cloud.bigquery.storage.v1.{method}", self.endpoint))
            .headers(credentials)
            .header(USER_AGENT, self.user_agent.clone())
            .header(CONTENT_TYPE, "application/grpc")
            .header(TE, "trailers")
            .header("x-goog-request-params", routing)
            .body(body);
        let response = tokio::time::timeout(silence, request.send())
            .await
            .map_err(|_| RpcError::Timeout(silence))?
            .map_err(RpcError::Transport)?;
        let status = Status::from_metadata(response.headers());
        let succeeded = status.as_ref().is_some_and(|status| status.code() == Code::Ok);
        if let Some(status) = status
            && !succeeded
        {
            return Err(RpcError::Status(status));
        }
        let is_grpc = response
            .headers()
            .get(CONTENT_TYPE)
            .is_some_and(|content_type| content_type.as_bytes().starts_with(b"application/grpc"));
        if response.status() != StatusCode::OK || !is_grpc {
            return Err(RpcError::Status(http_status(response.status())));
        }
        let body = http::Response::from(response).into_body();
        // A body that follows may hold messages, and then says itself how the call ended.
        let ended = succeeded && body.is_end_stream();
        Ok(Responses {
            ended,
            ..Responses::new(body, silence)
        })
    }

    /// Makes a call with one request and one response, which the caller decodes, so that all share
    /// this code. It has no time limit: see [`super::retrying`].
    ///
    /// A connection that was idle can have died unnoticed. If it brings no answer soon, the call is
    /// made again on a new one. That does no harm, since a result or an ingest first creates a session
    /// or a stream.
    pub(super) async fn unary(
        &mut self,
        method: &str,
        routing: (&str, &str),
        request: &Fields,
    ) -> Result<Bytes, RpcError> {
        let request = framed(request, 0);
        loop {
            let was_idle = self.idle_since.take().is_some();
            let silence = if was_idle { REUSE_TIMEOUT } else { Duration::MAX };
            let answer = async {
                let mut responses = self.call(method, routing, request.clone().into(), silence).await?;
                let response = responses.message().await?.ok_or(RpcError::Malformed)?;
                match responses.message().await? {
                    None => Ok(response),
                    Some(_) => Err(RpcError::Malformed),
                }
            };
            match answer.await {
                Err(RpcError::Timeout(_)) => {
                    // This cannot fail, as it did not the first time.
                    if let Ok(http) = http_client(&self.endpoint, self.private_host.clone()) {
                        self.http = http;
                    }
                }
                answer => return answer,
            }
        }
    }
}

fn http_client(endpoint: &str, private_host: Option<String>) -> reqwest::Result<reqwest::Client> {
    let mut http = http_builder()
        .http2_prior_knowledge()
        .http2_initial_stream_window_size(CALL_WINDOW)
        .http2_initial_connection_window_size(CONNECTION_WINDOW);
    if endpoint.starts_with("http://") {
        // A forwarding proxy speaks HTTP/1.1 and cannot carry cleartext gRPC.
        http = http.no_proxy();
    }
    if let Some(host) = private_host {
        // A proxy would resolve the name in the request itself, and miss the private host.
        http = http.no_proxy().dns_resolver(Arc::new(AddressesOf(host)));
    }
    http.build()
}

/// The URL that requests to `endpoint` name, and the host to connect to if it is another one.
///
/// Networks without internet access reach every Google API through one host:
/// `private.googleapis.com`, `restricted.googleapis.com` or a Private Service Connect name under
/// `p.googleapis.com`. It picks the API by the host in the request, so that has to be one of the
/// Storage API's own.
pub(super) fn destination(endpoint: &str) -> Option<(String, Option<String>)> {
    const SERVICE: &str = "bigquerystorage";

    let mut url = Url::parse(endpoint).ok()?;
    let host = url.host_str()?.trim_end_matches('.').to_owned();
    let is_label = |name: &str| !name.is_empty() && !name.contains('.');
    let private_host = host.strip_suffix(".googleapis.com").is_some_and(|name| {
        let locational = name.strip_suffix(SERVICE).and_then(|name| name.strip_suffix('-'));
        let regional = name
            .strip_prefix(SERVICE)
            .and_then(|name| name.strip_prefix('.')?.strip_suffix(".rep"));
        name != SERVICE && !locational.is_some_and(is_label) && !regional.is_some_and(is_label)
    });
    if private_host {
        url.set_host(Some(&format!("{SERVICE}.googleapis.com"))).ok()?;
    }
    let url = url.as_str().trim_end_matches('/').to_owned();
    Some((url, private_host.then_some(host)))
}

/// Resolves every name to the addresses of this host.
struct AddressesOf(String);

impl Resolve for AddressesOf {
    fn resolve(&self, _: Name) -> Resolving {
        let host = self.0.clone();
        Box::pin(async move {
            // The client replaces port zero by the one in the URL.
            let addresses = tokio::net::lookup_host((host, 0)).await?;
            Ok(Box::new(addresses) as Addrs)
        })
    }
}

/// What gRPC [prescribes](https://github.com/grpc/grpc/blob/master/doc/http-grpc-status-mapping.md)
/// for an HTTP answer without a gRPC status, such as a proxy's error page.
pub(super) fn http_status(status: StatusCode) -> Status {
    let code = match status.as_u16() {
        400 => Code::Internal,
        401 => Code::Unauthenticated,
        403 => Code::PermissionDenied,
        404 => Code::Unimplemented,
        429 | 502..=504 => Code::Unavailable,
        _ => Code::Unknown,
    };
    Status::new(code, format!("the endpoint answered HTTP {status} rather than gRPC"))
}

/// Prefixes a message, which `payload_length` further bytes complete, with its gRPC frame header.
pub(super) fn framed(message: &Fields, payload_length: usize) -> Bytes {
    let message = message.as_ref();
    let length = u32::try_from(message.len() + payload_length).expect("requests are far smaller than 4 GiB");
    let mut frame = Vec::with_capacity(message.len() + 5);
    frame.push(0);
    frame.extend_from_slice(&length.to_be_bytes());
    frame.extend_from_slice(message);
    frame.into()
}

/// The messages a call answers with.
#[derive(Debug)]
pub(crate) struct Responses {
    body: reqwest::Body,
    /// What has arrived of the messages not yet returned.
    received: BytesMut,
    silence: Duration,
    ended: bool,
}

impl Responses {
    pub(crate) fn new(body: reqwest::Body, silence: Duration) -> Self {
        Self {
            body,
            received: BytesMut::new(),
            silence,
            ended: false,
        }
    }

    /// The next response, or `None` once the call has succeeded. Dropping the future, or a timeout,
    /// loses nothing that has arrived, so this may be called again.
    pub(crate) async fn next<T: Message + Default>(&mut self) -> Result<Option<T>, RpcError> {
        let message = self.message().await?;
        Ok(message.map(T::decode).transpose()?)
    }

    /// Likewise, but without decoding it.
    pub(super) async fn message(&mut self) -> Result<Option<Bytes>, RpcError> {
        loop {
            if self.ended {
                return Ok(None);
            }
            if let Some(message) = self.received_message()? {
                return Ok(Some(message));
            }
            let frame = std::future::poll_fn(|context| Pin::new(&mut self.body).poll_frame(context));
            let frame = tokio::time::timeout(self.silence, frame)
                .await
                .map_err(|_| RpcError::Timeout(self.silence))?
                .ok_or(RpcError::Truncated)?
                .map_err(RpcError::Transport)?;
            let frame = match frame.into_data() {
                Ok(data) => {
                    self.received.extend_from_slice(&data);
                    continue;
                }
                Err(frame) => frame,
            };
            if let Ok(trailers) = frame.into_trailers() {
                let status = Status::from_metadata(&trailers).ok_or(RpcError::Truncated)?;
                if status.code() != Code::Ok {
                    return Err(RpcError::Status(status));
                }
                if !self.received.is_empty() {
                    return Err(RpcError::Truncated);
                }
                self.ended = true;
            }
        }
    }

    /// Takes the next message if all of it has arrived, or else makes room for the rest of it.
    fn received_message(&mut self) -> Result<Option<Bytes>, RpcError> {
        let Some((&[compressed, length @ ..], body)) = self.received.split_first_chunk::<5>() else {
            return Ok(None);
        };
        let length = usize::try_from(u32::from_be_bytes(length)).map_err(|_| RpcError::Malformed)?;
        // No compression was offered, so a compressed message breaks the protocol.
        if compressed != 0 || length > MESSAGE_LIMIT {
            return Err(RpcError::Malformed);
        }
        if let Some(missing) = length.checked_sub(body.len()).filter(|missing| *missing != 0) {
            self.received.reserve(missing);
            return Ok(None);
        }
        self.received.advance(5);
        Ok(Some(self.received.split_to(length).freeze()))
    }
}

/// A request body that stays open for more messages until its sender is dropped.
pub(super) struct Requests(mpsc::UnboundedReceiver<Bytes>);

impl Requests {
    /// The caller bounds what it sends: nothing here waits for the network.
    pub(super) fn channel() -> (mpsc::UnboundedSender<Bytes>, reqwest::Body) {
        let (sender, receiver) = mpsc::unbounded_channel();
        (sender, reqwest::Body::wrap(Self(receiver)))
    }
}

impl http_body::Body for Requests {
    type Data = Bytes;
    type Error = std::convert::Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        self.0
            .poll_recv(context)
            .map(|data| data.map(|data| Ok(Frame::data(data))))
    }
}
