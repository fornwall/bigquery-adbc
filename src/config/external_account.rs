//! The `bigquery.auth.external_account` options: an identity provider that takes a form POST, a
//! request that the `credential_source` of a Google credential document cannot describe.

use std::borrow::Cow;
use std::sync::Arc;

use adbc_core::error::Result;

use super::credentials::quota_project;
use super::token::external_account::{ACCESS_TOKEN, ExternalAccount, JWT, Provider, impersonating};
use super::token::grant::{Grant, HOUR, Kind, Supplier, or_cloud_platform};
use super::{DatabaseConfig, Secret};
use crate::error::{TokenSource, invalid_argument};
use crate::options::BigQueryDatabaseOption as O;

/// The two subject-token types the form-POST supplier can produce, the first being the default:
/// a JWT, or the opaque access token an identity provider such as Okta returns for a
/// client-credentials grant. STS documents more (AIP-4117), which belong to credential sources
/// this option family does not describe.
pub(crate) const SUBJECT_TOKEN_TYPES: [&str; 2] = [JWT, ACCESS_TOKEN];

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
pub(super) fn external_account_credentials(settings: &DatabaseConfig) -> Result<(Supplier, Option<Arc<str>>)> {
    let config = &settings.external_account;
    let impersonation_url = config.impersonation_url.as_deref();
    let principal = impersonation_url
        .map(|url| impersonation_principal(url).expect("the option only takes a URL that names a principal"));
    let token_url = config.token_url.as_deref();
    let account = ExternalAccount {
        audience: settings
            .required(O::AuthenticationExternalAccountAudience)?
            .into_owned(),
        subject_token_type: config.subject_token_type.as_deref().unwrap_or(JWT).to_owned(),
        token_url: token_url.unwrap_or("https://sts.googleapis.com/v1/token").to_owned(),
        client: None,
        user_project: None,
        provider: Provider::Form {
            url: settings.required(O::AuthenticationExternalAccountRequestUrl)?.into(),
            data: settings.required(O::AuthenticationExternalAccountRequestData)?.into(),
        },
    };
    let grant = Grant {
        kind: Kind::ExternalAccount(account),
        source: TokenSource::ExternalAccount,
        scopes: or_cloud_platform(settings.configured_scopes()),
        quota_project: quota_project(settings)?,
        universe: None,
    };
    let grant = impersonating(grant, impersonation_url.map(str::to_owned), HOUR);
    Ok((Supplier::Grant(grant), principal.map(Arc::from)))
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

#[cfg(test)]
mod tests;
