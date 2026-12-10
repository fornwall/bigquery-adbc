//! The wrapper around every credential that requests tokens from a remote service.
//!
//! It supplies three things `google-cloud-auth` does not:
//!
//! - A deadline. The library's OAuth, STS and metadata clients set no timeout.
//! - Recovery. The library's token cache answers with a permanent failure, such as an IAM refusal,
//!   for the rest of the credential's life, so a refused credential is built anew and asked again.
//! - Errors that are safe to report. The library puts response bodies into its messages, and any of
//!   them can hold a credential.

use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use adbc_core::error::Result;
use google_cloud_auth::credentials::{CacheableResource, Credentials, CredentialsProvider};
use google_cloud_gax::error::CredentialsError;
use http::{Extensions, HeaderMap};
use serde_json::Value;

use super::external_account::IdentityProviderError;
use crate::diag::diag;
use crate::error::{CredentialFailure, CredentialLayer, TokenFailure, chain};

/// Bounds one token request. It exceeds the library's own retry budgets, so an exchange that keeps
/// failing still reports its cause.
const TOKEN_TIMEOUT: Duration = Duration::from_secs(120);

/// Bounds the wait for a rebuilt credential. Building one is local work, but it can read a file, and
/// a network mount may never answer.
const REBUILD_TIMEOUT: Duration = Duration::from_secs(30);

/// Wraps `credentials`, which `build` can build again.
///
/// `layer` selects the advice a failure carries. `scopes` are the ones to name if the token service
/// refuses them. `build` runs on a blocking thread of the runtime.
pub(super) fn token_exchange(
    credentials: Credentials,
    layer: CredentialLayer,
    scopes: &[Arc<str>],
    build: impl Fn() -> Result<Credentials> + Send + 'static,
) -> Credentials {
    Credentials::from(TokenExchange {
        current: Mutex::new(Current {
            generation: 0,
            credentials,
        }),
        replacing: tokio::sync::Mutex::new(()),
        build: Arc::new(tokio::sync::Mutex::new(build)),
        layer,
        scopes: scopes.into(),
        stalled: AtomicBool::new(false),
    })
}

struct TokenExchange {
    /// Held only to read or replace the credential, never while one is built or asked.
    current: Mutex<Current>,
    /// Held by the request that has a replacement built. Others refused with it wait here.
    replacing: tokio::sync::Mutex<()>,
    /// Held by the thread that builds until it is done, even if the request has given up, so that a
    /// build that hangs never has a second one hanging beside it.
    build: Arc<tokio::sync::Mutex<dyn Fn() -> Result<Credentials> + Send>>,
    layer: CredentialLayer,
    scopes: Box<[Arc<str>]>,
    /// Whether the last request timed out. Until one succeeds, the next ones only look for a token
    /// that has arrived: waiting again would rejoin the same blocked refresh.
    stalled: AtomicBool,
}

struct Current {
    /// Counts the replacements, so that requests refused together build one between them.
    generation: u64,
    credentials: Credentials,
}

impl fmt::Debug for TokenExchange {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TokenExchange")
            .field("layer", &self.layer)
            .finish_non_exhaustive()
    }
}

impl TokenExchange {
    fn current(&self) -> (u64, Credentials) {
        let current = crate::lock(&self.current);
        (current.generation, current.credentials.clone())
    }

    /// What to ask after generation `refused` failed permanently, or `None` if no replacement could
    /// be built in time. The next request then tries again, unless that build is still running.
    async fn replace(&self, refused: u64) -> Option<Credentials> {
        let _replacing = tokio::time::timeout(REBUILD_TIMEOUT, self.replacing.lock())
            .await
            .ok()?;
        let (generation, credentials) = self.current();
        if generation != refused {
            return Some(credentials);
        }
        let build = self.build.clone().try_lock_owned().ok()?;
        let built = tokio::task::spawn_blocking(move || build().map_err(|error| error.message));
        let failure = match tokio::time::timeout(REBUILD_TIMEOUT, built).await {
            Ok(Ok(Ok(credentials))) => {
                *crate::lock(&self.current) = Current {
                    generation: refused + 1,
                    credentials: credentials.clone(),
                };
                return Some(credentials);
            }
            Ok(Ok(Err(message))) => message,
            Ok(Err(_)) => "the rebuild panicked".to_owned(),
            Err(_) => "the rebuild timed out".to_owned(),
        };
        diag!(Warn, "could not rebuild a refused credential: {failure}");
        None
    }

    async fn request(
        &self,
        credentials: &Credentials,
        extensions: Extensions,
    ) -> std::result::Result<CacheableResource<HeaderMap>, CredentialsError> {
        let limit = if self.stalled.load(Ordering::Relaxed) {
            Duration::ZERO
        } else {
            TOKEN_TIMEOUT
        };
        let answer = tokio::time::timeout(limit, credentials.headers(extensions)).await;
        self.stalled.store(answer.is_err(), Ordering::Relaxed);
        answer.unwrap_or_else(|_| {
            Err(CredentialsError::from_source(
                true,
                CredentialFailure {
                    layer: self.layer,
                    failure: TokenFailure::Unavailable(None),
                    detail: Some("the token request timed out".to_owned()),
                },
            ))
        })
    }
}

impl CredentialsProvider for TokenExchange {
    async fn headers(
        &self,
        extensions: Extensions,
    ) -> std::result::Result<CacheableResource<HeaderMap>, CredentialsError> {
        let (generation, credentials) = self.current();
        let mut answer = self.request(&credentials, extensions.clone()).await;
        if answer.as_ref().is_err_and(|failure| !failure.is_transient())
            && let Some(replacement) = self.replace(generation).await
        {
            answer = self.request(&replacement, extensions).await;
        }
        answer.map_err(|source| redact(source, self.layer, &self.scopes))
    }

    /// Only a metadata-server credential asks the network here. Like the library's own failed
    /// lookup, a stalled one reports no universe, which clients read as the default.
    async fn universe_domain(&self) -> Option<String> {
        let (_, credentials) = self.current();
        tokio::time::timeout(TOKEN_TIMEOUT, credentials.universe_domain())
            .await
            .ok()
            .flatten()
    }
}

/// Reduces a failed token request to a [`CredentialFailure`] of `layer`.
///
/// One that already is a [`CredentialFailure`] comes from the credential beneath an impersonation,
/// or from a timeout, and keeps its own layer.
fn redact(source: CredentialsError, layer: CredentialLayer, scopes: &[Arc<str>]) -> CredentialsError {
    if chain(&source).any(|cause| cause.is::<CredentialFailure>()) {
        return source;
    }
    let transient = source.is_transient();
    let http_status = answered_status(&source);
    let application_default = matches!(layer, CredentialLayer::Authentication(kind) if kind.is_application_default());
    let mentions = |code: &str| chain(&source).any(|cause| cause.to_string().contains(code));
    // Without any Application Default Credentials the library asks the metadata server, so off
    // Google Cloud a connection failure there means that none were found.
    let failure = if transient && (http_status.is_some() || !application_default) {
        TokenFailure::Unavailable(http_status)
    } else if mentions("invalid_rapt") {
        TokenFailure::Reauthentication
    } else if !scopes.is_empty() && mentions("invalid_scope") {
        TokenFailure::Scopes(scopes.join(", "))
    } else {
        TokenFailure::Refused
    };
    let detail = match layer {
        CredentialLayer::Impersonation => iam_refusal(&source),
        CredentialLayer::Authentication(_) => chain(&source)
            .find_map(|cause| cause.downcast_ref::<IdentityProviderError>())
            .map(ToString::to_string),
    };
    CredentialsError::from_source(transient, CredentialFailure { layer, failure, detail })
}

/// The HTTP status the token service or identity provider answered with, if it answered.
fn answered_status(source: &CredentialsError) -> Option<u16> {
    chain(source).find_map(|cause| {
        if let Some(error) = cause.downcast_ref::<google_cloud_gax::error::Error>() {
            error.http_status_code()
        } else if let Some(error) = cause.downcast_ref::<reqwest::Error>() {
            error.status().map(|status| status.as_u16())
        } else {
            cause.downcast_ref::<IdentityProviderError>()?.status()
        }
    })
}

/// IAM's reason for refusing `generateAccessToken`.
///
/// Only a successful answer carries a token, so a refusal is safe to quote, and it alone tells a
/// missing grant from an IAM Credentials API that is disabled (`SERVICE_DISABLED`).
fn iam_refusal(source: &CredentialsError) -> Option<String> {
    let (code, payload) = chain(source).find_map(|cause| {
        let error = cause.downcast_ref::<google_cloud_gax::error::Error>()?;
        Some((error.http_status_code()?, error.http_payload()?))
    })?;
    // A `google.rpc.Status`, whose `ErrorInfo` detail names the reason.
    let body: Value = serde_json::from_slice(payload).ok()?;
    let status = body.get("error")?;
    let message = status.get("message")?.as_str()?;
    let reason = status
        .get("details")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .find_map(|detail| detail.get("reason")?.as_str())
        .map_or_default(|reason| format!(" ({reason})"));
    Some(format!(
        "IAM refused generateAccessToken with HTTP {code}{reason}: {message}"
    ))
}

#[cfg(test)]
mod tests;
