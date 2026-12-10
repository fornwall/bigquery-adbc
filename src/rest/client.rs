//! Shared HTTP connection pool with per-request deadlines and transfer progress timeouts.

use std::borrow::Cow;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use adbc_core::error::{Error, Result, Status};
use reqwest::header::{HeaderValue, USER_AGENT as USER_AGENT_HEADER};

use crate::error::{driver_defect, error, failed_to, invalid_data, request_error};

#[cfg(test)]
mod tests;

/// Bounds TCP/TLS setup, including a blackholed endpoint or hung proxy.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// Covers connection setup through the last response byte for control-plane requests. For query
/// results, bounds the wait for response headers and each gap between response-body bytes instead.
/// Must exceed the 45 s server wait (`QUERY_COMPLETION_WAIT_MS`).
pub(super) const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

/// How long an HTTP/2 connection with an open request may stay silent before it is pinged, and how
/// long the answer may take before every request on it fails. Together they stay below the minute
/// that a REST request, or a Storage call with its retries, may take, so another attempt can leave a
/// peer whose socket lives on but whose HTTP/2 layer stalled, such as a wedged proxy. Idle
/// connections are not pinged. With pings every 20 s, BigQuery closes the connection after some
/// minutes. On a slow link, a ping first waits for the data that is already on its way: up to 1 MiB,
/// which is the window of the service, so an upload needs about 35 KB/s.
const PING_INTERVAL: Duration = Duration::from_secs(30);
const PING_TIMEOUT: Duration = Duration::from_secs(25);

/// Bounds gaps between upload frames and the wait for response headers after the last frame.
/// Gigabyte CSV seeds need no whole-request deadline; reqwest's read timeout ignores body progress.
const UPLOAD_PROGRESS_TIMEOUT: Duration = Duration::from_secs(120);

/// Bounds the complete upload response body: one small `Job` or Cloud Storage `Object` document.
pub(super) const MEDIA_RESPONSE_BODY_TIMEOUT: Duration = Duration::from_secs(120);

/// Raw-response limits, separate from the pipeline's decoded-batch budget. Media uploads return one
/// resource document. A query page holds about 10 MiB of row data, or one row of up to 20 MiB, but
/// BigQuery counts a string's own bytes and its JSON spells a control character, `<` or `>` as six
/// (`\u003c`): one row of 20,000,000 U+0001 characters arrives as 120,000,768 bytes.
const REQUEST_RESPONSE_LIMIT: usize = 128 << 20;
const MEDIA_RESPONSE_LIMIT: usize = 8 << 20;

/// The deadline policy carried by an individual request over the shared pool.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum TimeoutBudget {
    /// A deadline from connection start through the final response byte.
    Request,
    /// A query result's headers are bounded, then its body is bounded by download progress.
    QueryResult,
    /// No whole-request deadline; the connect timeout and [`UPLOAD_PROGRESS_TIMEOUT`] apply.
    MediaUpload,
}

impl TimeoutBudget {
    pub(super) fn response_limit(self) -> usize {
        match self {
            Self::Request | Self::QueryResult => REQUEST_RESPONSE_LIMIT,
            Self::MediaUpload => MEDIA_RESPONSE_LIMIT,
        }
    }
}

/// Clones share one connection pool for all direct REST operations.
#[derive(Clone)]
pub(crate) struct RestClient {
    transport: Arc<Transport>,
    /// Sent with each request rather than set on the pool, so a pool can serve any database.
    user_agent: HeaderValue,
    /// HTTP 401 remedy for credentials without token-minting diagnostics.
    pub(super) unauthenticated_remedy: Option<Arc<str>>,
    /// [`UPLOAD_PROGRESS_TIMEOUT`], which tests shorten.
    pub(super) upload_progress_timeout: Duration,
    /// [`REQUEST_TIMEOUT`], shortened by tests for both whole-request and query progress bounds.
    pub(super) request_timeout: Duration,
}

/// A connection pool, which the databases of one driver reuse one after another.
///
/// When the last client of a database's client generation drops it, the pool and its open
/// connections join the driver's [`IdlePools`], and the next database the driver opens takes one
/// instead of building its own: a process that opens a database per connection, as the Python
/// DB-API does, then skips the TCP and TLS handshakes and reloading the system's root
/// certificates. A pool serves one generation at a time, so databases open together still get
/// connections of their own, as they did with a pool each: an HTTP/2 connection carries at most
/// the server's stream limit. A pool holds nothing that differs between databases, not even a
/// credential, which each request carries; its proxy settings are read when it is built, as Go
/// reads them once per process. Hyper closes a connection idle for 90 seconds.
struct Transport {
    http: reqwest::Client,
    /// Where the pool goes when no client uses it; `None` for a pool nothing reuses.
    idle: Option<Arc<IdlePools>>,
}

/// The idle connection pools of one driver runtime's databases, which only they may reuse: the
/// runtime's tasks drive the connections.
///
/// A `fork` child gives each database a new runtime and a new set, so it never writes to its
/// parent's sockets nor waits on this lock, which a thread the child lacks may have held.
pub(crate) struct IdlePools {
    pools: Mutex<Vec<reqwest::Client>>,
    /// The process that may use them, compared as `DriverRuntime::orphaned` compares its own.
    process: u32,
}

/// Enough for a few workers that each open and close databases in turn.
const IDLE_POOLS: usize = 4;

impl IdlePools {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            pools: Mutex::new(Vec::new()),
            process: std::process::id(),
        })
    }

    /// The pools, unless a `fork` child inherited them. A poisoned lock is recovered: it is held
    /// only to move one entry.
    fn pools(&self) -> Option<MutexGuard<'_, Vec<reqwest::Client>>> {
        (self.process == std::process::id()).then(|| crate::lock(&self.pools))
    }
}

impl std::fmt::Debug for IdlePools {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("IdlePools")
    }
}

impl Drop for Transport {
    fn drop(&mut self) {
        if let Some(mut pools) = self.idle.as_deref().and_then(IdlePools::pools)
            && pools.len() < IDLE_POOLS
        {
            pools.push(self.http.clone());
        }
    }
}

impl RestClient {
    pub(crate) fn with_unauthenticated_remedy(mut self, remedy: Option<String>) -> Self {
        self.unauthenticated_remedy = remedy.map(Arc::from);
        self
    }

    /// Applies the request's deadline and disables Google APIs' default JSON indentation.
    pub(super) fn request(&self, method: reqwest::Method, url: &str, budget: TimeoutBudget) -> reqwest::RequestBuilder {
        let separator = if url.contains('?') { '&' } else { '?' };
        let request = self
            .transport
            .http
            .request(method, format!("{url}{separator}prettyPrint=false"))
            .header(USER_AGENT_HEADER, self.user_agent.clone());
        match self.deadline(budget) {
            Some(deadline) => request.timeout(deadline),
            None => request,
        }
    }

    /// The time a whole request may take, if its budget limits that.
    fn deadline(&self, budget: TimeoutBudget) -> Option<Duration> {
        match budget {
            TimeoutBudget::Request => Some(self.request_timeout),
            TimeoutBudget::QueryResult | TimeoutBudget::MediaUpload => None,
        }
    }

    /// Classifies a transport failure of a request sent at `started`.
    ///
    /// What reqwest calls a timeout is one of its own limits, or a connection that the operating
    /// system or an unanswered ping gave up. It does not tell them apart, so a limit is named only
    /// once it has passed.
    #[cold]
    pub(super) fn transport_error(
        &self,
        context: &str,
        source: &reqwest::Error,
        budget: TimeoutBudget,
        started: tokio::time::Instant,
    ) -> Error {
        if !source.is_timeout() {
            return request_error(context, source);
        }
        let (limit, what) = if source.is_connect() {
            (Some(CONNECT_TIMEOUT), "connect")
        } else {
            (self.deadline(budget), "request")
        };
        match limit {
            Some(limit) if started.elapsed() >= limit => timeout_error(context, limit, what),
            _ if source.is_connect() => request_error(context, source),
            _ => error(failed_to(context, "the connection stopped responding"), Status::Timeout),
        }
    }
}

#[cold]
pub(super) fn upload_stalled_error(context: &str, timeout: Duration) -> Error {
    let detail = format_args!(
        "the driver's fixed {} s HTTP upload progress timeout elapsed; the upload sent \
         nothing, or got no answer, for that long",
        timeout.as_secs()
    );
    error(failed_to(context, detail), Status::Timeout)
}

/// `declared` is an oversized `Content-Length`, or `None` if the body exceeded the limit while read.
#[cold]
pub(super) fn oversized_response_error(context: &str, declared: Option<u64>, budget: TimeoutBudget) -> Error {
    let detail = match declared {
        Some(declared) => format!("the service announced a {declared}-byte response body"),
        None => "the response body kept arriving".to_owned(),
    };
    invalid_data(failed_to(
        context,
        format_args!(
            "{detail}, over the driver's fixed {}-byte limit on a buffered response body",
            budget.response_limit()
        ),
    ))
}

/// The driver's fixed `timeout` for `what` ("response-body", "query response-header", ...) elapsed.
#[cold]
pub(super) fn timeout_error(context: &str, timeout: Duration, what: &str) -> Error {
    error(
        failed_to(
            context,
            format_args!("the driver's fixed {} s HTTP {what} timeout elapsed", timeout.as_secs()),
        ),
        Status::Timeout,
    )
}

/// A client on a pool of its own, which no other client reuses.
#[cfg(test)]
pub(crate) fn rest_client(what: &str) -> Result<RestClient> {
    pooled_rest_client(what, USER_AGENT, None)
}

/// A client sending `user_agent`. With `idle`, it takes one of those pools, or builds one that
/// joins them once the client and its clones are dropped.
pub(crate) fn pooled_rest_client(what: &str, user_agent: &str, idle: Option<&Arc<IdlePools>>) -> Result<RestClient> {
    let user_agent = HeaderValue::from_str(user_agent).map_err(|_| {
        driver_defect(format_args!(
            "the BigQuery {what} user agent is not an HTTP header value"
        ))
    })?;
    let http = match idle.and_then(|idle| idle.pools()?.pop()) {
        Some(http) => http,
        None => build_http(what, http_builder())?,
    };
    Ok(RestClient {
        transport: Arc::new(Transport {
            http,
            idle: idle.cloned(),
        }),
        user_agent,
        unauthenticated_remedy: None,
        upload_progress_timeout: UPLOAD_PROGRESS_TIMEOUT,
        request_timeout: REQUEST_TIMEOUT,
    })
}

/// The driver and its version, which Cloud Audit Logs record as `callerSuppliedUserAgent`.
const USER_AGENT: &str = concat!("bigquery-adbc/", env!("CARGO_PKG_VERSION"));

/// The `User-Agent` of a request: the driver's own, then the caller's `bigquery.user_agent` text.
pub(crate) fn user_agent(caller: Option<&str>) -> Cow<'static, str> {
    match caller {
        Some(caller) => Cow::Owned(format!("{USER_AGENT} {caller}")),
        None => Cow::Borrowed(USER_AGENT),
    }
}

/// The settings that the REST and Storage clients share.
pub(crate) fn http_builder() -> reqwest::ClientBuilder {
    let builder = reqwest::Client::builder()
        // A redirect would take credentials, SQL and uploads to a host that was not checked.
        .redirect(reqwest::redirect::Policy::none())
        .http2_keep_alive_interval(PING_INTERVAL)
        .http2_keep_alive_timeout(PING_TIMEOUT)
        .connect_timeout(CONNECT_TIMEOUT);
    // reqwest's default of 30 s also ends a working upload through a proxy that takes the data
    // slowly, or pauses. The pings find a dead HTTP/2 connection, and the timeouts of its request a
    // dead HTTP/1.1 connection.
    #[cfg(any(target_os = "android", target_os = "fuchsia", target_os = "linux"))]
    let builder = builder.tcp_user_timeout(None);
    builder
}

/// Responses are not gzip-encoded: reqwest's `gzip` feature is off. Enabling it would add about
/// 52 KB to the release library.
fn build_http(what: &str, builder: reqwest::ClientBuilder) -> Result<reqwest::Client> {
    builder
        // Google API hosts negotiate HTTP/2 via ALPN. An adaptive receive window lets a large
        // result page use the available bandwidth without reserving a large window for every
        // small control-plane response on the shared connection.
        .http2_adaptive_window(true)
        .build()
        .map_err(|source| {
            driver_defect(format_args!(
                "failed to initialize the BigQuery {what} HTTP client: {source}"
            ))
        })
}
