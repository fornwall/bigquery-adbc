//! What token requests are sent with.

use std::io;
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::future::BoxFuture;
use serde_json::Value;
use tokio::time::Instant;

use super::cache::Times;
use crate::config::document::read_file;
use crate::error::CredentialFailure;
use crate::lock;
use crate::rest::client::{build_http, http_builder};
use crate::rest::escape_url_component;
use crate::rest::retry::Schedule;

/// Bounds one request, from connecting to the last byte of its answer, and the reading of a file,
/// which can be on a network mount.
pub(in crate::config) const REQUEST_LIMIT: Duration = Duration::from_secs(30);
/// Bounds connecting to a metadata server, which is on the same machine or next to it. Where there is
/// none, nothing may answer at all.
const NEARBY_LIMIT: Duration = Duration::from_secs(10);

/// Between the attempts of [`retried`].
const BACKOFF: Schedule = if cfg!(test) {
    Schedule::new(Duration::from_millis(1), Duration::from_millis(1), 1)
} else {
    Schedule::new(Duration::from_secs(1), Duration::from_secs(60), 2)
};

/// The body of a successful answer, or why there is none.
pub(super) type Answer = Result<Vec<u8>, CredentialFailure>;

#[derive(Default)]
pub(in crate::config) struct Exchange {
    http: Mutex<Option<reqwest::Client>>,
    /// Held while a file is read. A read that hangs keeps it, even once nothing waits for that, so that
    /// never more than one hangs.
    reading: Arc<tokio::sync::Mutex<()>>,
    /// Whether the metadata server has answered, so that there is one.
    pub(super) metadata_server_found: AtomicBool,
    /// What a command answered, and when, until a refresh has succeeded with it or was refused. After an
    /// outage the next refresh uses it if it is recent, since the command could ask somebody for a password
    /// each time.
    pub(super) unsettled: Mutex<Option<(Value, Times)>>,
}

impl Exchange {
    /// Sends token requests over `http`, the pool of the database's REST requests. Without it, they
    /// would need one of their own, and most of the work of building one is to load the system's root
    /// certificates.
    pub(super) fn share_pool(&self, http: &reqwest::Client) {
        lock(&self.http).get_or_insert_with(|| http.clone());
    }

    /// The client for services on the internet, by way of the proxies that the environment names.
    pub(super) fn http(&self) -> Result<reqwest::Client, CredentialFailure> {
        let mut pool = lock(&self.http);
        let http = match pool.take() {
            Some(http) => http,
            None => build_http(http_builder())?,
        };
        Ok(pool.insert(http).clone())
    }

    /// Makes [`Self::http`] build a client. HTTP/2 sends every request over the one connection that a
    /// pool has to a host, and one that went silent, for example while the machine slept, can stay
    /// there for a minute.
    pub(super) fn leave_pool(&self) {
        *lock(&self.http) = None;
    }

    /// [`read_file`], within the time of a request.
    pub(in crate::config) async fn read_file(&self, path: &Path, regular_only: bool) -> io::Result<String> {
        let path = path.to_owned();
        let read = async {
            let turn = self.reading.clone().lock_owned().await;
            let read = tokio::task::spawn_blocking(move || {
                let _turn = turn;
                read_file(&path, regular_only)
            });
            read.await
                .unwrap_or_else(|_| Err(io::Error::other("the driver failed to read it")))
        };
        let read = tokio::time::timeout(REQUEST_LIMIT, read).await;
        read.unwrap_or_else(|_| Err(io::ErrorKind::TimedOut.into()))
    }
}

/// A client for a metadata server, to which no proxy leads. A URL without TLS needs no root
/// certificates.
pub(super) fn direct_client(url: &str) -> Result<reqwest::Client, CredentialFailure> {
    let builder = http_builder().no_proxy().connect_timeout(NEARBY_LIMIT);
    let builder = if url.starts_with("http://") {
        builder.tls_certs_only([])
    } else {
        builder
    };
    Ok(build_http(builder)?)
}

/// Makes `attempt` until it succeeds or is refused, at most `limit` times and for `time`.
pub(super) async fn retried<'a>(
    limit: u32,
    time: Duration,
    attempt: &(dyn Fn() -> BoxFuture<'a, Answer> + Sync),
) -> Answer {
    let end = Instant::now() + time;
    let mut failures = 0;
    loop {
        let answer = attempt().await;
        failures += 1;
        let delay = BACKOFF.delay(failures);
        let again = failures < limit && Instant::now() + delay < end;
        if !again || !answer.as_ref().is_err_and(CredentialFailure::is_transient) {
            return answer;
        }
        tokio::time::sleep(delay).await;
    }
}

/// The type of what [`form`] returns.
pub(super) const FORM: &str = "application/x-www-form-urlencoded";

pub(super) fn form(fields: &[(&str, &str)]) -> String {
    let fields = fields
        .iter()
        .map(|(name, value)| format!("{name}={}", escape_url_component(value)));
    fields.collect::<Vec<_>>().join("&")
}

#[cfg(all(test, unix))]
mod tests;
