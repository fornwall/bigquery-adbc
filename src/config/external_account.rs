//! Workload identity federation with an identity provider that takes a form POST.
//!
//! The `credential_source` of a Google credential document cannot describe such a request, so the
//! driver sends it. The auth library does the rest: the exchange at the Security Token Service,
//! impersonation, refreshing and caching.

use std::borrow::Cow;
use std::sync::Arc;
use std::time::Duration;

use adbc_core::error::Result;
use google_cloud_auth::credentials::external_account::ProgrammaticBuilder as Builder;
use google_cloud_auth::credentials::subject_token::{
    Builder as SubjectTokenBuilder, SubjectToken, SubjectTokenProvider,
};
use google_cloud_gax::error::CredentialsError;
use google_cloud_gax::retry_policy::{AlwaysRetry, RetryPolicyExt};
use reqwest::StatusCode;
use reqwest::header::{ACCEPT, CONTENT_TYPE};
use serde_json::Value;

use super::credentials::{scope_list, with};
use super::exchange::token_exchange;
use super::{Credentials, DatabaseConfig, Secret};
use crate::error::{TokenSource, credential_refused, invalid_argument, token_service_outage};
use crate::options::BigQueryDatabaseOption as O;

/// The two subject-token types the form-POST supplier can produce, the first being the default:
/// a JWT, or the opaque access token an identity provider such as Okta returns for a
/// client-credentials grant. STS documents more (AIP-4117), which belong to credential sources
/// this option family does not describe.
pub(crate) const SUBJECT_TOKEN_TYPES: [&str; 2] = [
    "urn:ietf:params:oauth:token-type:jwt",
    "urn:ietf:params:oauth:token-type:access_token",
];

#[derive(Clone, Debug, Default)]
pub(crate) struct ExternalAccountConfig {
    pub(crate) audience: Option<Arc<str>>,
    pub(crate) request_url: Option<Secret>,
    pub(crate) request_data: Option<Secret>,
    pub(crate) impersonation_url: Option<Arc<str>>,
    /// How STS interprets the subject token; `None` is [`SUBJECT_TOKEN_TYPES`]`[0]`.
    pub(crate) subject_token_type: Option<Arc<str>>,
    /// The STS endpoint; `None` is `https://sts.googleapis.com/v1/token`.
    pub(crate) token_url: Option<Arc<str>>,
}

/// Refuses a workforce-pool audience: STS requires the workforce pool user project, and no
/// `bigquery.auth.external_account.*` option carries it.
pub(crate) fn reject_workforce_pool_audience(key: &str, audience: &str) -> Result<()> {
    if !names_workforce_pool(audience) {
        return Ok(());
    }
    Err(invalid_argument(format!(
        "BigQuery option {key} names a workforce pool, whose token exchange needs a workforce_pool_user_project that \
         no bigquery.auth.external_account option sets; supply the complete external-account credential document as \
         bigquery.auth.credentials with bigquery.auth_type \"json_credential_string\""
    )))
}

pub(super) fn names_workforce_pool(audience: &str) -> bool {
    audience.split('/').any(|segment| segment == "workforcePools")
}

/// The credentials of `bigquery.auth.external_account.*`, and the service account they act as, if
/// any.
pub(super) fn external_account_credentials(settings: &DatabaseConfig) -> Result<(Credentials, Option<Arc<str>>)> {
    let credentials = token_exchange(settings, TokenSource::ExternalAccount, |settings| {
        external_account_builder(settings)?
            .build()
            .map_err(|_| invalid_argument("the Google auth library refused the bigquery.auth.external_account options"))
    })?;
    Ok((credentials, target_principal(settings).map(Arc::from)))
}

/// The service account that `bigquery.auth.external_account.impersonation_url` names.
fn target_principal(settings: &DatabaseConfig) -> Option<Cow<'_, str>> {
    let url = settings.external_account.impersonation_url.as_deref()?;
    Some(impersonation_principal(url).expect("the option only takes a URL that names a principal"))
}

fn external_account_builder(settings: &DatabaseConfig) -> Result<Builder> {
    let config = &settings.external_account;
    let audience = settings.required(O::AuthenticationExternalAccountAudience)?;
    let provider = IdentityProvider {
        url: settings.required(O::AuthenticationExternalAccountRequestUrl)?.into(),
        data: settings.required(O::AuthenticationExternalAccountRequestData)?.into(),
    };
    let builder = Builder::new(Arc::new(provider))
        .with_audience(audience)
        .with_subject_token_type(config.subject_token_type.as_deref().unwrap_or(SUBJECT_TOKEN_TYPES[0]))
        // The library's default is a single attempt. It does not repeat a permanent failure.
        .with_retry_policy(
            AlwaysRetry
                .with_attempt_limit(3)
                .with_time_limit(Duration::from_secs(30)),
        );
    let builder = with(builder, config.token_url.as_deref(), Builder::with_token_url);
    let builder = with(builder, target_principal(settings), Builder::with_target_principal);
    let builder = with(builder, scope_list(settings.configured_scopes()), Builder::with_scopes);
    let quota_project = settings.quota_project.as_deref();
    Ok(with(builder, quota_project, Builder::with_quota_project_id))
}

/// The service account an impersonation URL names. `None` unless the URL is the standard IAM
/// Credentials `generateAccessToken` URL of a valid principal.
pub(crate) fn impersonation_principal(url: &str) -> Option<Cow<'_, str>> {
    let principal = url
        .strip_prefix("https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/")?
        .strip_suffix(":generateAccessToken")?;
    let principal = percent_encoding::percent_decode_str(principal).decode_utf8().ok()?;
    super::valid_service_account_principal(&principal).then_some(principal)
}

/// Where to ask for a subject token, and the form to send there.
#[derive(Debug)]
struct IdentityProvider {
    url: Secret,
    data: Secret,
}

impl SubjectTokenProvider for IdentityProvider {
    type Error = CredentialsError;

    /// No error quotes the request, the response or an error of the HTTP client: all can hold a
    /// credential.
    async fn subject_token(&self) -> std::result::Result<SubjectToken, CredentialsError> {
        const RESPONSE_LIMIT: usize = 1 << 20;

        let refused = |reason: &str| CredentialsError::from(credential_refused(TokenSource::ExternalAccount, reason));
        let no_answer = |_| {
            CredentialsError::from(token_service_outage(
                "the external-account identity provider did not answer",
            ))
        };
        let client = reqwest::Client::builder()
            // A redirect would take the credentials in the form to a host that was not checked.
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(no_answer)?;
        let request = client
            .post(&*self.url)
            .header(ACCEPT, "application/json")
            .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(self.data.to_string());
        let mut response = request.send().await.map_err(no_answer)?;
        let status = response.status();
        if !status.is_success() {
            let answer = format!(
                "the external-account identity provider answered HTTP {}",
                status.as_u16()
            );
            let transient = status.is_server_error()
                || matches!(status, StatusCode::TOO_MANY_REQUESTS | StatusCode::REQUEST_TIMEOUT);
            return Err(if transient {
                token_service_outage(&answer).into()
            } else {
                refused(&answer)
            });
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(no_answer)? {
            body.extend_from_slice(&chunk);
            if body.len() > RESPONSE_LIMIT {
                return Err(refused(
                    "the external-account identity provider's response exceeds 1 MiB",
                ));
            }
        }
        let response: Value = serde_json::from_slice(&body).unwrap_or_default();
        let token = response.get("access_token").and_then(Value::as_str).unwrap_or_default();
        if token.trim().is_empty() {
            return Err(refused(
                "the external-account identity provider's response must be JSON with an access_token string",
            ));
        }
        Ok(SubjectTokenBuilder::new(token.to_owned()).build())
    }
}

#[cfg(test)]
mod tests;
