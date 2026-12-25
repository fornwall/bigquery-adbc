//! Selecting the credentials that the database options name.

use std::sync::Arc;

use adbc_core::error::Result;
use http::header::{AUTHORIZATION, HeaderMap, HeaderValue};

use super::document::{application_default_credentials, json_credentials};
use super::external_account::external_account_credentials;
use super::token::grant::{Grant, HOUR, Kind, OAUTH_TOKEN_URL, Supplier, Target, or_cloud_platform};
use super::{ClientConfiguration, Credentials, DatabaseConfig};
use crate::error::{TokenSource, invalid_argument};
use crate::options::{AuthenticationType, BigQueryDatabaseOption as O};

impl ClientConfiguration {
    pub(crate) fn build(settings: &DatabaseConfig) -> Result<Self> {
        settings.validate_authentication()?;
        settings.validate_destinations()?;
        let (mut supplier, mut execution_principal) = base_credentials(settings)?;
        if let Some(principal) = &settings.impersonation.target_principal {
            execution_principal = Some(principal.clone());
            supplier = impersonation(settings, supplier, Target::Principal(principal.clone()))?;
        }
        Ok(Self {
            credentials: Credentials::new(supplier),
            execution_principal,
            endpoints: settings.endpoints.clone(),
        })
    }
}

/// The credentials `bigquery.auth_type` selects, and the service account they act as, if known.
pub(super) fn base_credentials(settings: &DatabaseConfig) -> Result<(Supplier, Option<Arc<str>>)> {
    match settings.authentication_type {
        AuthenticationType::Default | AuthenticationType::ApplicationDefault => {
            application_default_credentials(settings)
        }
        AuthenticationType::JsonCredentialFile | AuthenticationType::JsonCredentialString => json_credentials(settings),
        AuthenticationType::UserAuthentication => Ok((user_credentials(settings)?, None)),
        AuthenticationType::ExternalAccount => external_account_credentials(settings),
        AuthenticationType::TemporaryAccessToken => Ok((static_token(settings)?, None)),
        AuthenticationType::Anonymous => Ok((Supplier::Fixed(HeaderMap::new()), None)),
    }
}

/// A user's credentials from discrete options.
fn user_credentials(settings: &DatabaseConfig) -> Result<Supplier> {
    let url = settings.user_authentication.access_token_endpoint.as_deref();
    Ok(Supplier::Grant(Grant {
        kind: Kind::User {
            client_id: settings.required(O::AuthenticationClientId)?.into_owned(),
            client_secret: settings.required(O::AuthenticationClientSecret)?.into_owned(),
            refresh_token: settings.required(O::AuthenticationRefreshToken)?.into_owned(),
            url: url.unwrap_or(OAUTH_TOKEN_URL).to_owned(),
        },
        source: TokenSource::RefreshToken,
        scopes: settings.configured_scopes().to_vec(),
        quota_project: quota_project(settings)?,
        universe: None,
    }))
}

/// The credentials of `target`, for which `source` gets tokens as the impersonation options say.
pub(super) fn impersonation(settings: &DatabaseConfig, source: Supplier, target: Target) -> Result<Supplier> {
    let options = &settings.impersonation;
    // `generateAccessToken` takes the resource names of delegates, not their email addresses.
    let delegates = options.delegates.iter();
    let delegates = delegates.map(|delegate| format!("projects/-/serviceAccounts/{delegate}").into());
    Ok(Supplier::Grant(Grant {
        kind: Kind::Impersonation {
            source: Box::new(source),
            target,
            delegates: delegates.collect(),
            lifetime: options.lifetime.unwrap_or(HOUR),
        },
        source: TokenSource::Impersonation,
        scopes: or_cloud_platform(&options.scopes),
        quota_project: quota_project(settings)?,
        universe: None,
    }))
}

/// The headers of `bigquery.auth.access_token`, which is sent as it is and never refreshed.
fn static_token(settings: &DatabaseConfig) -> Result<Supplier> {
    let token = settings.required(O::AuthenticationAccessToken)?;
    let mut authorization = header(&format!("Bearer {token}"), O::AuthenticationAccessToken)?;
    authorization.set_sensitive(true);
    let mut headers = HeaderMap::from_iter([(AUTHORIZATION, authorization)]);
    if let Some(project) = quota_project(settings)? {
        headers.insert("x-goog-user-project", project);
    }
    Ok(Supplier::Fixed(headers))
}

/// The configured quota project, as the header that names it.
pub(super) fn quota_project(settings: &DatabaseConfig) -> Result<Option<HeaderValue>> {
    let project = settings.quota_project.as_deref();
    project
        .map(|project| header(project, O::AuthenticationQuotaProject))
        .transpose()
}

fn header(value: &str, option: O) -> Result<HeaderValue> {
    HeaderValue::from_str(value).map_err(|_| {
        invalid_argument(format!(
            "BigQuery option {} contains characters that cannot appear in an HTTP header (value not echoed)",
            option.as_str()
        ))
    })
}
