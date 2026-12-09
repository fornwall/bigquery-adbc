//! Why a Google Cloud credential could not supply an access token, and what to change about it.

use std::borrow::Cow;

use adbc_core::error::{Error, Status};
use google_cloud_gax::error::CredentialsError;
use google_cloud_gax::error::Error as GoogleError;

use super::error;
use crate::config::ADC_SOURCES;
use crate::options::AuthenticationType;

/// The configured credential a token was requested from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CredentialLayer {
    /// The credential `bigquery.auth_type` selects.
    Authentication(AuthenticationType),
    /// The exchange of that credential's token for one of `bigquery.impersonate.target_principal`.
    Impersonation,
}

/// Why a token request failed.
#[derive(Debug)]
pub(crate) enum TokenFailure {
    /// The credential was refused, or Application Default Credentials found none.
    Refused,
    /// Google Workspace requires the user to sign in again (`invalid_rapt`).
    Reauthentication,
    /// The credential was not granted all of these requested scopes (`invalid_scope`).
    Scopes(String),
    /// The token service did not complete the exchange, which says nothing about the credential.
    /// Holds the HTTP status if it answered.
    Unavailable(Option<u16>),
}

/// The part of a failed token request that is safe to report.
///
/// `crate::config::exchange` puts it in the source chain of the `CredentialsError` that the client
/// libraries return from a request.
#[derive(Debug)]
pub(crate) struct CredentialFailure {
    pub(crate) layer: CredentialLayer,
    pub(crate) failure: TokenFailure,
    /// A diagnostic that holds no credential.
    pub(crate) detail: Option<String>,
}

impl std::fmt::Display for CredentialFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("the configured Google Cloud credentials could not mint an access token")
    }
}

impl std::error::Error for CredentialFailure {}

/// Reports a failure to obtain an access token with what to do about it, or returns `None` for
/// any other failure.
pub(super) fn credentials_failure(context: &str, source: &GoogleError) -> Option<Error> {
    if !chain(source).any(|cause| cause.is::<CredentialsError>()) {
        return None;
    }
    let unattributed = CredentialFailure {
        layer: CredentialLayer::Authentication(AuthenticationType::Default),
        failure: TokenFailure::Refused,
        detail: None,
    };
    // Every credential that requests tokens reports a `CredentialFailure`. The text of any other
    // error could hold a credential, so it is dropped.
    let CredentialFailure { layer, failure, detail } = chain(source)
        .find_map(|cause| cause.downcast_ref())
        .unwrap_or(&unattributed);
    let (explanation, status): (Cow<'_, str>, _) = match failure {
        TokenFailure::Refused => (refusal(*layer), Status::Unauthenticated),
        TokenFailure::Reauthentication => (
            "Google Workspace requires the credentials' user to sign in again (invalid_rapt); obtain \
             fresh user credentials, such as with `gcloud auth application-default login`, or use a \
             service account, which reauthentication policies do not cover \
             (https://support.google.com/a/answer/9368756)"
                .into(),
            Status::Unauthenticated,
        ),
        TokenFailure::Scopes(scopes) => (
            format!(
                "the token service refused the requested OAuth scopes (invalid_scope): {scopes}; set \
                 bigquery.auth.scopes, or bigquery.impersonate.scopes when that is unset, to scopes the \
                 credentials were granted, or sign in again granting these"
            )
            .into(),
            Status::Unauthenticated,
        ),
        // adbc.h gives IO to an unavailable remote service, and the REST retry loops retry it.
        TokenFailure::Unavailable(http_status) => {
            let cause: Cow<'_, str> = match http_status {
                Some(code) => format!("the credentials' token service answered HTTP {code}").into(),
                None => "the configured credentials could not complete a token exchange".into(),
            };
            (
                format!("{cause}, a temporary failure rather than a rejected credential; retry later").into(),
                Status::IO,
            )
        }
    };
    let detail = detail
        .as_deref()
        .map_or_default(|detail| format!(" (underlying failure: {detail})"));
    Some(error(format!("{context}: {explanation}{detail}"), status))
}

/// What to check about a refused credential, naming the options that configure it.
fn refusal(layer: CredentialLayer) -> Cow<'static, str> {
    use AuthenticationType as A;

    let authentication_type = match layer {
        CredentialLayer::Authentication(authentication_type) => authentication_type,
        CredentialLayer::Impersonation => {
            return "the impersonation exchange for bigquery.impersonate.target_principal could not mint an \
                    access token; check that the source credentials have \
                    roles/iam.serviceAccountTokenCreator on it and on each bigquery.impersonate.delegates \
                    entry, and that bigquery.impersonate.lifetime is at most 1h unless \
                    constraints/iam.allowServiceAccountCredentialLifetimeExtension allows more"
                .into();
        }
    };
    match authentication_type {
        A::JsonCredentialFile | A::JsonCredentialString => {
            "the JSON credentials in bigquery.auth.credentials could not mint an access token; check that \
             the identity still exists, that its key or refresh token is not disabled or revoked, and that \
             the document is as Google issued it"
                .into()
        }
        A::UserAuthentication => {
            "the refresh token in bigquery.auth.refresh_token could not be redeemed at the OAuth token \
             endpoint (bigquery.auth.access_token_endpoint, or Google's when unset); it may be revoked or \
             expired, or issued to a different bigquery.auth.client_id"
                .into()
        }
        A::ExternalAccount => "the external-account token exchange could not mint an access token; check \
             bigquery.auth.external_account.audience, bigquery.auth.external_account.request_url and \
             bigquery.auth.external_account.subject_token_type, and that the workload identity pool \
             provider accepts the token the request_url returns"
            .into(),
        // The last two request no token, so only the first two get here.
        A::Default | A::ApplicationDefault | A::TemporaryAccessToken | A::Anonymous => format!(
            "no usable Google Cloud Application Default Credentials, which are read from {ADC_SOURCES}; \
             run `gcloud auth application-default login`, or set bigquery.auth_type to {CREDENTIAL_TYPES}"
        )
        .into(),
    }
}

/// The authentication types to suggest in place of Application Default Credentials.
pub(crate) const CREDENTIAL_TYPES: &str =
    "\"json_credential_file\", \"json_credential_string\" or \"temporary_access_token\"";

/// An error and everything it wraps, outermost first.
pub(crate) fn chain<'a>(
    source: &'a (dyn std::error::Error + 'static),
) -> impl Iterator<Item = &'a (dyn std::error::Error + 'static)> {
    std::iter::successors(Some(source), |error| error.source())
}

#[cfg(test)]
mod tests;
