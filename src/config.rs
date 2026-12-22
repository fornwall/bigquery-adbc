//! Database settings and validated Google Cloud client configuration.
//!
//! [`DatabaseConfig`] holds the caller's options; [`ClientConfiguration`] validates them and
//! pairs credentials with trusted endpoints.

use std::borrow::Cow;
use std::sync::Arc;
use std::time::Duration;

use adbc_core::error::Result;
use google_cloud_auth::credentials::Credentials;

pub(crate) use crate::config::document::ADC_SOURCES;
pub(crate) use crate::config::endpoints::{ServiceEndpointKind, ServiceEndpoints};
use crate::config::external_account::ExternalAccountConfig;
use crate::error::invalid_argument;
use crate::identifiers::ProjectIdentifier;
use crate::options::{AuthenticationType, BigQueryDatabaseOption, CredentialsType, StringEnum as _, quoted_list};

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
#[derive(Clone, Debug)]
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
    fn required(&self, option: BigQueryDatabaseOption) -> Result<Cow<'_, str>> {
        self.value(option).ok_or_else(|| {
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
        use BigQueryDatabaseOption as O;

        let selected = self.authentication_type;
        let ignored = |option: &O| !uses(selected, *option) && self.value(*option).is_some();
        if let Some(option) = O::ALL.iter().copied().find(ignored) {
            let users = AuthenticationType::ALL.iter().filter(|kind| uses(**kind, option));
            return Err(invalid_argument(format!(
                "BigQuery option {} is set but has no effect with bigquery.auth_type {:?}; unset it, or set {} to {}",
                name_in_options_and_uri(option),
                selected.as_str(),
                name_in_options_and_uri(O::AuthenticationType),
                quoted_list(users.map(|kind| kind.as_str())),
            )));
        }
        if self.impersonation.target_principal.is_none() && self.impersonation.is_configured() {
            return Err(invalid_argument(format!(
                "BigQuery options bigquery.impersonate.delegates and bigquery.impersonate.lifetime require {}, the \
                 service account to impersonate",
                name_in_options_and_uri(O::ImpersonationTargetPrincipal)
            )));
        }
        Ok(())
    }
}

/// Whether credentials of type `kind` use `option`.
fn uses(kind: AuthenticationType, option: BigQueryDatabaseOption) -> bool {
    use AuthenticationType as A;
    use BigQueryDatabaseOption as O;

    match option {
        O::AuthenticationCredentials | O::AuthenticationCredentialsType => {
            matches!(kind, A::JsonCredentialFile | A::JsonCredentialString)
        }
        O::AuthenticationClientId
        | O::AuthenticationClientSecret
        | O::AuthenticationRefreshToken
        | O::AuthenticationAccessTokenEndpoint => kind == A::UserAuthentication,
        O::AuthenticationExternalAccountAudience
        | O::AuthenticationExternalAccountRequestUrl
        | O::AuthenticationExternalAccountRequestData
        | O::AuthenticationExternalAccountImpersonationUrl
        | O::AuthenticationExternalAccountSubjectTokenType
        | O::AuthenticationExternalAccountTokenUrl => kind == A::ExternalAccount,
        O::AuthenticationAccessToken => kind == A::TemporaryAccessToken,
        O::AuthenticationScopes => !matches!(kind, A::TemporaryAccessToken | A::Anonymous),
        O::AuthenticationQuotaProject
        | O::ImpersonationTargetPrincipal
        | O::ImpersonationDelegates
        | O::ImpersonationScopes
        | O::ImpersonationLifetime => kind != A::Anonymous,
        _ => true,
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

/// A configuration value that `Debug` hides, so that structures holding one can derive it.
///
/// It is not zeroized: `serde_json` and the auth library copy the value, so wiping one buffer would
/// promise a protection the driver does not provide.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Secret(Arc<str>);

impl std::fmt::Debug for Secret {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("<redacted>")
    }
}

impl std::ops::Deref for Secret {
    type Target = str;

    fn deref(&self) -> &str {
        &self.0
    }
}

impl<T: Into<Arc<str>>> From<T> for Secret {
    fn from(value: T) -> Self {
        Self(value.into())
    }
}

mod credentials;
mod document;
pub(crate) mod endpoints;
mod exchange;
pub(crate) mod external_account;

#[cfg(test)]
mod tests;
