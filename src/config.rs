//! Database settings and validated Google Cloud client configuration.
//!
//! [`DatabaseConfig`] holds the caller's options; [`ClientConfiguration`] validates them and
//! pairs credentials with trusted endpoints.

use std::sync::Arc;
use std::time::Duration;

use adbc_core::error::Result;
use google_cloud_auth::credentials::Credentials;

pub(crate) use crate::config::document::ADC_SOURCES;
pub(crate) use crate::config::endpoints::{ServiceEndpointKind, ServiceEndpoints};
use crate::config::external_account::ExternalAccountConfig;
use crate::config::secret::Secret;
use crate::error::invalid_argument;
use crate::identifiers::ProjectIdentifier;
use crate::options::{AuthenticationType, BigQueryDatabaseOption, CredentialsType, or_list};

#[derive(Clone, Debug, Default)]
pub(crate) struct UserAuthenticationConfig {
    pub(crate) client_id: Option<Arc<str>>,
    pub(crate) client_secret: Option<Secret>,
    pub(crate) refresh_token: Option<Secret>,
    /// OAuth token endpoint used to redeem the refresh token; `None` uses Google's default.
    pub(crate) access_token_endpoint: Option<Arc<str>>,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct ImpersonationConfig {
    pub(crate) target_principal: Option<Arc<str>>,
    pub(crate) delegates: Vec<Arc<str>>,
    pub(crate) scopes: Vec<Arc<str>>,
    pub(crate) lifetime: Option<Duration>,
}

impl ImpersonationConfig {
    /// Whether any option asks for impersonation.
    ///
    /// Scopes alone do not: dbt 2.0 sets `bigquery.impersonate.scopes` on every connection.
    pub(crate) fn is_configured(&self) -> bool {
        self.target_principal.is_some() || !self.delegates.is_empty() || self.lifetime.is_some()
    }
}

/// Values inherited by every connection opened from a BigQuery database.
///
/// Secret-bearing fields must be stored as [`Secret`], which keeps the derived `Debug` output free
/// of credential material. No field holds an empty string: the option setters store an empty
/// value as `None`.
#[derive(Clone, Debug, Default)]
pub(crate) struct DatabaseConfig {
    pub(crate) project_id: Option<ProjectIdentifier>,
    pub(crate) dataset_id: Option<Arc<str>>,
    pub(crate) authentication_type: AuthenticationType,
    pub(crate) credentials: Option<Secret>,
    /// Whether `credentials` comes from a `bigquery://` URI. An application may assemble a URI from
    /// input it does not control, so such a document cannot make the driver run a command or read
    /// an unbounded file.
    pub(crate) credentials_from_uri: bool,
    pub(crate) credentials_type: Option<CredentialsType>,
    pub(crate) user_authentication: UserAuthenticationConfig,
    pub(crate) external_account: ExternalAccountConfig,
    /// Static OAuth access token for [`AuthenticationType::TemporaryAccessToken`].
    pub(crate) access_token: Option<Secret>,
    pub(crate) quota_project: Option<ProjectIdentifier>,
    /// `bigquery.auth.scopes`; see [`Self::configured_scopes`].
    pub(crate) scopes: Vec<Arc<str>>,
    pub(crate) impersonation: ImpersonationConfig,
    pub(crate) location: Option<Arc<str>>,
    pub(crate) endpoints: ServiceEndpoints,
    /// Whether the BigQuery REST endpoint is the host of a `bigquery://` URI, which is not trusted
    /// as the `bigquery.endpoint` option is.
    pub(crate) endpoint_from_uri: bool,
    /// Permits credential destinations that the rule in [`endpoints`] does not.
    pub(crate) allow_untrusted_endpoint: bool,
    /// Caller text appended to the driver's own user agent; only printable ASCII.
    pub(crate) user_agent: Option<Arc<str>>,
    /// Each new connection's default for the hidden objects metadata listings leave out.
    pub(crate) hidden_objects: crate::connection::HiddenObjects,
}

/// One cloneable credential value and the endpoints paired with it.
///
/// `Credentials::clone` shares the provider and token cache, so every client built from this
/// value shares one credential state instead of loading ADC again.
#[derive(Clone)]
pub(crate) struct ClientConfiguration {
    pub(crate) credentials: Credentials,
    /// The service account the credentials act as, if known. Not a secret.
    pub(crate) execution_principal: Option<Arc<str>>,
    pub(crate) endpoints: ServiceEndpoints,
}

impl DatabaseConfig {
    /// The scopes of the credential `bigquery.auth_type` selects; if empty, its default ones.
    ///
    /// dbt's `bigquery.impersonate.scopes` stands in for `bigquery.auth.scopes`, unless there is a
    /// service account to impersonate: the scopes are then that account's, and must not restrict
    /// the token that impersonates it.
    fn configured_scopes(&self) -> &[Arc<str>] {
        if self.scopes.is_empty() && !self.impersonation.is_configured() {
            &self.impersonation.scopes
        } else {
            &self.scopes
        }
    }

    /// The value of an option that the selected `bigquery.auth_type` cannot do without.
    fn required<'a>(&self, value: Option<&'a str>, option: BigQueryDatabaseOption) -> Result<&'a str> {
        value.ok_or_else(|| {
            invalid_argument(format!(
                "BigQuery option {} is required for bigquery.auth_type {:?}",
                name_in_options_and_uri(option),
                self.authentication_type.as_str()
            ))
        })
    }

    /// Refuses an option that the selected `bigquery.auth_type` would ignore: the caller meant to
    /// use that credential, not the machine's own, which may be allowed more.
    fn validate_authentication(&self) -> Result<()> {
        use AuthenticationType as A;
        use BigQueryDatabaseOption as O;
        const JSON: &[A] = &[A::JsonCredentialFile, A::JsonCredentialString];
        const USER: &[A] = &[A::UserAuthentication];
        const EXTERNAL: &[A] = &[A::ExternalAccount];
        const TOKEN: &[A] = &[A::TemporaryAccessToken];
        const EXCHANGES: &[A] = &[
            A::ApplicationDefault,
            A::Default,
            A::JsonCredentialFile,
            A::JsonCredentialString,
            A::UserAuthentication,
            A::ExternalAccount,
        ];
        const ANY: &[A] = &[
            A::ApplicationDefault,
            A::Default,
            A::JsonCredentialFile,
            A::JsonCredentialString,
            A::UserAuthentication,
            A::ExternalAccount,
            A::TemporaryAccessToken,
        ];

        let user = &self.user_authentication;
        let external = &self.external_account;
        let impersonation = &self.impersonation;
        for (set, option, readers) in [
            (self.credentials.is_some(), O::AuthenticationCredentials, JSON),
            (self.credentials_type.is_some(), O::AuthenticationCredentialsType, JSON),
            (user.client_id.is_some(), O::AuthenticationClientId, USER),
            (user.client_secret.is_some(), O::AuthenticationClientSecret, USER),
            (user.refresh_token.is_some(), O::AuthenticationRefreshToken, USER),
            (
                user.access_token_endpoint.is_some(),
                O::AuthenticationAccessTokenEndpoint,
                USER,
            ),
            (
                external.audience.is_some(),
                O::AuthenticationExternalAccountAudience,
                EXTERNAL,
            ),
            (
                external.request_url.is_some(),
                O::AuthenticationExternalAccountRequestUrl,
                EXTERNAL,
            ),
            (
                external.request_data.is_some(),
                O::AuthenticationExternalAccountRequestData,
                EXTERNAL,
            ),
            (
                external.impersonation_url.is_some(),
                O::AuthenticationExternalAccountImpersonationUrl,
                EXTERNAL,
            ),
            (
                external.subject_token_type.is_some(),
                O::AuthenticationExternalAccountSubjectTokenType,
                EXTERNAL,
            ),
            (
                external.token_url.is_some(),
                O::AuthenticationExternalAccountTokenUrl,
                EXTERNAL,
            ),
            (self.access_token.is_some(), O::AuthenticationAccessToken, TOKEN),
            (!self.scopes.is_empty(), O::AuthenticationScopes, EXCHANGES),
            (self.quota_project.is_some(), O::AuthenticationQuotaProject, ANY),
            (
                impersonation.target_principal.is_some(),
                O::ImpersonationTargetPrincipal,
                ANY,
            ),
            (!impersonation.delegates.is_empty(), O::ImpersonationDelegates, ANY),
            (!impersonation.scopes.is_empty(), O::ImpersonationScopes, ANY),
            (impersonation.lifetime.is_some(), O::ImpersonationLifetime, ANY),
        ] {
            if set && !readers.contains(&self.authentication_type) {
                let readers: Vec<String> = readers.iter().map(|value| format!("{:?}", value.as_str())).collect();
                return Err(invalid_argument(format!(
                    "BigQuery option {} is set but has no effect with bigquery.auth_type {:?}; unset it, or set {} to {}",
                    name_in_options_and_uri(option),
                    self.authentication_type.as_str(),
                    name_in_options_and_uri(O::AuthenticationType),
                    or_list(&readers),
                )));
            }
        }
        if impersonation.target_principal.is_none() && impersonation.is_configured() {
            return Err(invalid_argument(format!(
                "BigQuery options bigquery.impersonate.delegates and bigquery.impersonate.lifetime require {}, the \
                 service account to impersonate",
                name_in_options_and_uri(O::ImpersonationTargetPrincipal)
            )));
        }
        Ok(())
    }
}

/// An option's key, and the parameter that a caller who only set a URI knows it by.
fn name_in_options_and_uri(option: BigQueryDatabaseOption) -> String {
    match crate::driver::uri_parameter(option) {
        Some(parameter) => format!("{} ({parameter} in a URI)", option.as_str()),
        None => option.as_str().to_owned(),
    }
}

/// Whether the auth library can put a service-account principal in an IAM Credentials URL. It does
/// not escape the principal, so a `/`, `?`, `#` or `%` would address another method or path.
pub(crate) fn valid_service_account_principal(principal: &str) -> bool {
    !principal.is_empty()
        && principal
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'@' | b'.' | b'-' | b'_'))
}

impl std::fmt::Debug for ClientConfiguration {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ClientConfiguration")
            .field("credentials", &"<redacted>")
            .field("execution_principal", &self.execution_principal)
            .field("endpoints", &self.endpoints)
            .finish()
    }
}

mod credentials;
mod document;
pub(crate) mod endpoints;
mod exchange;
pub(crate) mod external_account;
pub(crate) mod secret;

#[cfg(test)]
mod tests;
