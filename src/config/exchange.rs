//! The wrapper around every credential that requests tokens from a remote service.
//!
//! It supplies three things `google-cloud-auth` does not:
//!
//! - A deadline. The library's OAuth, STS and metadata clients set no timeout.
//! - Recovery. The library's token cache answers with a permanent failure, such as an IAM refusal,
//!   for the rest of the credential's life, so a refused credential is built anew and asked again.
//! - Errors that are safe to report, by [`redacted`].

use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use adbc_core::error::Result;
use google_cloud_auth::credentials::{CacheableResource, Credentials as LibraryCredentials, CredentialsProvider};
use google_cloud_gax::error::CredentialsError;
use http::{Extensions, HeaderMap};

use super::{Credentials, DatabaseConfig};
use crate::diag::diag;
use crate::error::{TokenSource, redacted, token_service_outage};
use crate::lock;

/// Bounds one token request. It exceeds the library's own retry budgets, so an exchange that keeps
/// failing still reports its cause.
const TIMEOUT: Duration = Duration::from_secs(120);
/// Bounds the wait for a rebuilt credential, whose file can be on a network mount that never answers.
/// Every refused request waits this long while a build hangs.
const REBUILD_TIMEOUT: Duration = Duration::from_secs(30);

/// The credential that `build` makes from `settings`, now and again whenever it is refused.
///
/// Later calls of `build` are on a blocking thread of the runtime.
pub(super) fn token_exchange(
    settings: &DatabaseConfig,
    source: TokenSource,
    mut build: impl FnMut(&DatabaseConfig) -> Result<LibraryCredentials> + Send + 'static,
) -> Result<Credentials> {
    let credentials = build(settings)?;
    let rebuilt = settings.clone();
    Ok(Credentials(LibraryCredentials::from(TokenExchange {
        current: Arc::new(Mutex::new((0, credentials))),
        build: Arc::new(tokio::sync::Mutex::new(move || build(&rebuilt))),
        source,
        scopes: settings.configured_scopes().into(),
        stalled: AtomicBool::new(false),
    })))
}

struct TokenExchange {
    /// The credential and how many came before it, so that requests refused together build one
    /// replacement between them. Locked only to read or replace it.
    current: Arc<Mutex<(u64, LibraryCredentials)>>,
    /// Locked until a build is done, even if the request that wanted it has given up, so that one
    /// that hangs never has a second one hanging beside it.
    build: Arc<tokio::sync::Mutex<dyn FnMut() -> Result<LibraryCredentials> + Send>>,
    source: TokenSource,
    scopes: Box<[Arc<str>]>,
    /// Whether the last request timed out. Until one succeeds, the next ones only look for a token
    /// that has arrived: waiting again would rejoin the same blocked refresh.
    stalled: AtomicBool,
}

impl fmt::Debug for TokenExchange {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "TokenExchange({:?})", self.source)
    }
}

impl TokenExchange {
    /// What to ask after credential number `refused` failed permanently, or `None` if it cannot be
    /// built again. The next request then tries that once more.
    async fn replace(&self, refused: u64) -> Option<LibraryCredentials> {
        let mut build = self.build.clone().lock_owned().await;
        let (number, credentials) = lock(&self.current).clone();
        if number != refused {
            return Some(credentials);
        }
        let current = self.current.clone();
        let built = tokio::task::spawn_blocking(move || {
            let credentials = build()?;
            *lock(&current) = (refused + 1, credentials.clone());
            Result::Ok(credentials)
        });
        built
            .await
            .ok()?
            .inspect_err(|error| diag!(Warn, "could not rebuild a refused credential: {}", error.message))
            .ok()
    }

    async fn request(
        &self,
        credentials: &LibraryCredentials,
        extensions: Extensions,
    ) -> std::result::Result<CacheableResource<HeaderMap>, CredentialsError> {
        let limit = if self.stalled.load(Ordering::Relaxed) {
            Duration::ZERO
        } else {
            TIMEOUT
        };
        let answer = tokio::time::timeout(limit, credentials.headers(extensions)).await;
        self.stalled.store(answer.is_err(), Ordering::Relaxed);
        answer.unwrap_or_else(|_| Err(token_service_outage("the token request timed out").into()))
    }
}

impl CredentialsProvider for TokenExchange {
    async fn headers(
        &self,
        extensions: Extensions,
    ) -> std::result::Result<CacheableResource<HeaderMap>, CredentialsError> {
        let (number, credentials) = lock(&self.current).clone();
        let mut answer = self.request(&credentials, extensions.clone()).await;
        if answer.as_ref().is_err_and(|failure| !failure.is_transient())
            && let Ok(Some(replacement)) = tokio::time::timeout(REBUILD_TIMEOUT, self.replace(number)).await
        {
            answer = self.request(&replacement, extensions).await;
        }
        answer.map_err(|failure| redacted(&failure, self.source, &self.scopes).into())
    }

    /// Only a metadata-server credential asks the network here. A failed or stalled lookup reports no
    /// universe, which clients read as the default.
    async fn try_universe_domain(&self) -> std::result::Result<Option<String>, CredentialsError> {
        let (_, credentials) = lock(&self.current).clone();
        let universe = tokio::time::timeout(TIMEOUT, credentials.try_universe_domain()).await;
        Ok(universe.ok().and_then(std::result::Result::ok).flatten())
    }
}

#[cfg(test)]
mod tests;
