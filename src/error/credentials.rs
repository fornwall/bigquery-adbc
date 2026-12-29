//! Why a Google Cloud credential could not supply an access token, and what to change about it.

use std::sync::Arc;

use adbc_core::error::{Error, Status};
use serde_json::Value;

use super::error;
use super::status::PROXY_REMEDY;

/// What a token is requested with, which decides the advice when that fails.
#[derive(Clone, Copy, Debug)]
pub(crate) enum TokenSource {
    /// Asked if nothing else supplies Application Default Credentials. Off Google Cloud it cannot be
    /// reached, which means that there are none.
    MetadataServer,
    /// Application Default Credentials in the file that this describes.
    AmbientFile(&'static str),
    JsonDocument,
    RefreshToken,
    ExternalAccount,
    /// The exchange of another credential's token for one of `bigquery.impersonate.target_principal`.
    Impersonation,
}

impl TokenSource {
    /// What to check if the credential is refused, naming the options that configure it.
    fn advice(self) -> String {
        match self {
            Self::MetadataServer => format!(
                "no usable Google Cloud Application Default Credentials: GOOGLE_APPLICATION_CREDENTIALS is not set, \
                 `gcloud auth application-default login` has written no file, and the metadata server supplied no \
                 token; {ADC_REMEDY}"
            ),
            Self::AmbientFile(file) => {
                format!("the Application Default Credentials in {file} could not mint an access token; {ADC_REMEDY}")
            }
            Self::JsonDocument => "the JSON credentials in bigquery.auth.credentials could not mint an access token; \
                                   check that the identity still exists, that its key or refresh token is not disabled \
                                   or revoked, and that the document is as Google issued it"
                .to_owned(),
            Self::RefreshToken => {
                "the refresh token in bigquery.auth.refresh_token could not be redeemed at the OAuth \
                                   token endpoint (bigquery.auth.access_token_endpoint, or Google's when unset); it \
                                   may be revoked or expired, or issued to a different bigquery.auth.client_id"
                    .to_owned()
            }
            Self::ExternalAccount => "the external-account token exchange could not mint an access token; check \
                                      bigquery.auth.external_account.audience, \
                                      bigquery.auth.external_account.request_url and \
                                      bigquery.auth.external_account.subject_token_type, and that the workload \
                                      identity pool provider accepts the token the request_url returns"
                .to_owned(),
            Self::Impersonation => "the impersonation exchange for bigquery.impersonate.target_principal could not \
                                    mint an access token; check that the source credentials have \
                                    roles/iam.serviceAccountTokenCreator on it and on each \
                                    bigquery.impersonate.delegates entry, and that bigquery.impersonate.lifetime is \
                                    at most 1h unless constraints/iam.allowServiceAccountCredentialLifetimeExtension \
                                    allows more"
                .to_owned(),
        }
    }
}

/// Who is asked for a token, or for a part of one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Service {
    /// Google's OAuth or Security Token Service.
    Token,
    MetadataServer,
    /// `generateAccessToken` of the IAM Credentials API.
    Iam,
    /// Whoever supplies the token that an external account exchanges at the Security Token Service.
    IdentityProvider,
}

impl std::fmt::Display for Service {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Token | Self::Iam => "the token service",
            Self::MetadataServer => "the metadata server",
            Self::IdentityProvider => "the external-account identity provider",
        })
    }
}

/// How to replace Application Default Credentials that do not work.
pub(crate) const ADC_REMEDY: &str = "point GOOGLE_APPLICATION_CREDENTIALS at a Google Cloud JSON credential file, or \
                                     unset it and run `gcloud auth application-default login`, or set \
                                     bigquery.auth_type to \"json_credential_file\", \"json_credential_string\" or \
                                     \"temporary_access_token\"";

/// Why there is no access token, in words that hold no credential.
#[derive(Clone, Debug)]
pub(crate) struct CredentialFailure {
    status: Status,
    message: String,
    transient: bool,
}

impl CredentialFailure {
    /// For an error that says nothing safe to report.
    pub(crate) fn unexplained() -> Self {
        refused(false, "the credentials supplied no access token".to_owned())
    }

    /// Whether the credential may work in a moment.
    pub(crate) fn is_transient(&self) -> bool {
        self.transient
    }
}

impl std::fmt::Display for CredentialFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for CredentialFailure {}

/// A failure of the driver itself, on the way to the request.
impl From<Error> for CredentialFailure {
    fn from(error: Error) -> Self {
        Self {
            status: error.status,
            message: error.message,
            transient: false,
        }
    }
}

fn refused(transient: bool, message: String) -> CredentialFailure {
    CredentialFailure {
        status: Status::Unauthenticated,
        message,
        transient,
    }
}

/// The refusal of the credential from `source`. The `reason` must not hold it.
pub(crate) fn credential_refused(source: TokenSource, reason: &str) -> CredentialFailure {
    refused(false, format!("{} (underlying failure: {reason})", source.advice()))
}

/// A failure that says nothing about the credential, described by `what`.
pub(crate) fn token_service_outage(what: &str) -> CredentialFailure {
    CredentialFailure {
        // adbc.h gives IO to an unavailable remote service, and the REST retry loops retry it.
        status: Status::IO,
        message: format!("{what}, a temporary failure rather than a rejected credential; retry later"),
        transient: true,
    }
}

/// The report that `service` did not answer.
pub(crate) fn no_answer(service: Service) -> CredentialFailure {
    let mut failure = token_service_outage(&format!("{service} did not answer"));
    if service == Service::MetadataServer {
        // It is asked for lack of other credentials, and a firewall can refuse connections to it.
        failure.message = format!("{}, or outside Google Cloud, {ADC_REMEDY}", failure.message);
    }
    failure
}

/// The report that a proxy on the way to `service` refused the request, which says nothing about the
/// credential.
pub(crate) fn proxy_refusal(service: Service) -> CredentialFailure {
    refused(false, format!("{service} could not be reached: {PROXY_REMEDY}"))
}

/// The report that there is no metadata server, and so no credentials. On Google Cloud it may answer
/// the next request, so this stays transient.
pub(crate) fn no_metadata_server() -> CredentialFailure {
    refused(true, TokenSource::MetadataServer.advice())
}

/// The report of an answer other than a success. The `body` can hold a credential, so only what is
/// known to be safe reaches the report. `scopes` are the requested ones.
pub(crate) fn rejected(
    service: Service,
    source: TokenSource,
    scopes: &[Arc<str>],
    status: u16,
    body: &[u8],
) -> CredentialFailure {
    let answered = format!("{service} answered HTTP {status}");
    if matches!(status, 408 | 429 | 500..) {
        return token_service_outage(&answered);
    }
    if service == Service::Iam {
        return credential_refused(source, &iam_refusal(status, body).unwrap_or(answered));
    }
    let body = String::from_utf8_lossy(body);
    let mentions = |code: &str| service != Service::IdentityProvider && body.contains(code);
    if mentions("invalid_rapt") {
        return refused(
            false,
            "Google Workspace requires the credentials' user to sign in again (invalid_rapt); obtain fresh user \
             credentials, such as with `gcloud auth application-default login`, or use a service account, which \
             reauthentication policies do not cover (https://support.google.com/a/answer/9368756)"
                .to_owned(),
        );
    }
    if !scopes.is_empty() && mentions("invalid_scope") {
        let message = format!(
            "the token service refused the requested OAuth scopes (invalid_scope): {}; set bigquery.auth.scopes, or \
             bigquery.impersonate.scopes when that is unset, to scopes the credentials were granted, or sign in again \
             granting these",
            scopes.join(", ")
        );
        return refused(false, message);
    }
    credential_refused(source, &answered)
}

/// IAM's reason for refusing `generateAccessToken`, which alone tells a missing grant from an IAM
/// Credentials API that is disabled (`SERVICE_DISABLED`).
///
/// It is safe to quote, as only a successful answer carries a token. Refusals of the OAuth and
/// Security Token Services can echo one.
fn iam_refusal(code: u16, body: &[u8]) -> Option<String> {
    // A `google.rpc.Status`, whose `ErrorInfo` detail names the reason.
    let body: Value = serde_json::from_slice(body).ok()?;
    let status = body.get("error")?;
    let message = status.get("message")?.as_str()?;
    let mut details = status.get("details").and_then(Value::as_array).into_iter().flatten();
    let reason = details
        .find_map(|detail| detail.get("reason")?.as_str())
        .map_or_default(|reason| format!(" ({reason})"));
    Some(format!(
        "IAM refused generateAccessToken with HTTP {code}{reason}: {message}"
    ))
}

/// Reports a failure to obtain an access token with what to do about it.
pub(crate) fn credentials_error(context: &str, failure: &CredentialFailure) -> Error {
    error(format!("{context}: {}", failure.message), failure.status)
}

#[cfg(test)]
mod tests;
