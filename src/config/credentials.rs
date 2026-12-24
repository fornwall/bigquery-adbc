//! Building the credentials that the database options select.

use std::sync::Arc;

use adbc_core::error::Result;
use google_cloud_auth::credentials::{
    CacheableResource, Credentials as LibraryCredentials, CredentialsProvider, EntityTag, impersonated,
};
use google_cloud_gax::error::CredentialsError;
use http::Extensions;
use http::header::{AUTHORIZATION, HeaderMap, HeaderValue};
use serde_json::json;

use super::document::{application_default_credentials, build, json_credentials};
use super::exchange::token_exchange;
use super::external_account::external_account_credentials;
use super::{ClientConfiguration, Credentials, DatabaseConfig};
use crate::error::{TokenSource, invalid_argument};
use crate::options::{AuthenticationType, BigQueryDatabaseOption as O};

impl ClientConfiguration {
    pub(crate) fn build(settings: &DatabaseConfig) -> Result<Self> {
        settings.validate_authentication()?;
        settings.validate_destinations()?;
        let (mut credentials, mut execution_principal) = base_credentials(settings)?;
        if let Some(target) = &settings.impersonation.target_principal {
            execution_principal = Some(target.clone());
            let (source, target) = (credentials, target.clone());
            credentials = token_exchange(settings, TokenSource::Impersonation, move |settings| {
                let builder = impersonated::Builder::from_source_credentials(source.0.clone());
                configure_impersonation(builder.with_target_principal(target.as_ref()), settings)
                    .build()
                    .map_err(|source| {
                        invalid_argument(format!("the bigquery.impersonate options cannot be used: {source}"))
                    })
            })?;
        }
        Ok(Self {
            credentials,
            execution_principal,
            endpoints: settings.endpoints.clone(),
        })
    }
}

/// The credentials `bigquery.auth_type` selects, and the service account they act as, if known.
pub(super) fn base_credentials(settings: &DatabaseConfig) -> Result<(Credentials, Option<Arc<str>>)> {
    match settings.authentication_type {
        AuthenticationType::Default | AuthenticationType::ApplicationDefault => {
            application_default_credentials(settings)
        }
        AuthenticationType::JsonCredentialFile | AuthenticationType::JsonCredentialString => json_credentials(settings),
        AuthenticationType::UserAuthentication => Ok((user_credentials(settings)?, None)),
        AuthenticationType::ExternalAccount => external_account_credentials(settings),
        AuthenticationType::TemporaryAccessToken => {
            let token = LibraryCredentials::from(static_token(settings)?);
            Ok((Credentials(token), None))
        }
        AuthenticationType::Anonymous => Ok((Credentials::anonymous(), None)),
    }
}

/// Passes `value` to a setter of one of the auth library's credential builders, if there is one.
pub(super) fn with<B, T>(builder: B, value: Option<T>, set: impl FnOnce(B, T) -> B) -> B {
    match value {
        Some(value) => set(builder, value),
        None => builder,
    }
}

/// The scopes to pass to a credential builder, or `None` to keep its default.
pub(super) fn scope_list(scopes: &[Arc<str>]) -> Option<Vec<&str>> {
    (!scopes.is_empty()).then(|| scopes.iter().map(AsRef::as_ref).collect())
}

/// A user's credentials from discrete options: the document `gcloud` would write for them.
fn user_credentials(settings: &DatabaseConfig) -> Result<Credentials> {
    let document = json!({
        "type": "authorized_user",
        "client_id": settings.required(O::AuthenticationClientId)?,
        "client_secret": settings.required(O::AuthenticationClientSecret)?,
        "refresh_token": settings.required(O::AuthenticationRefreshToken)?,
        "token_uri": settings.user_authentication.access_token_endpoint.as_deref(),
    });
    token_exchange(settings, TokenSource::RefreshToken, move |settings| {
        build(settings, &document)
            .map_err(|reason| invalid_argument(format!("the bigquery.auth user credentials cannot be used: {reason}")))
    })
}

/// Applies the impersonation options other than the target principal.
pub(super) fn configure_impersonation(
    builder: impersonated::Builder,
    settings: &DatabaseConfig,
) -> impersonated::Builder {
    use impersonated::Builder;

    let impersonation = &settings.impersonation;
    // `generateAccessToken` takes the resource names of delegates, not their email addresses.
    let delegates = impersonation
        .delegates
        .iter()
        .map(|delegate| format!("projects/-/serviceAccounts/{delegate}"));
    let delegates = Some(delegates.collect::<Vec<_>>()).filter(|delegates| !delegates.is_empty());
    let builder = with(builder, delegates, Builder::with_delegates);
    let builder = with(builder, impersonation.lifetime, Builder::with_lifetime);
    let builder = with(builder, scope_list(&impersonation.scopes), Builder::with_scopes);
    let quota_project = settings.quota_project.as_deref();
    with(builder, quota_project, Builder::with_quota_project_id)
}

/// The headers of `bigquery.auth.access_token`, which is sent as it is and never refreshed. The auth
/// library has no credential for this. `Debug` hides the token, as its header is marked sensitive.
#[derive(Debug)]
struct StaticToken(HeaderMap);

fn static_token(settings: &DatabaseConfig) -> Result<StaticToken> {
    let token = settings.required(O::AuthenticationAccessToken)?;
    let header = |value: &str, option: O| {
        HeaderValue::from_str(value).map_err(|_| {
            invalid_argument(format!(
                "BigQuery option {} contains characters that cannot appear in an HTTP header (value not echoed)",
                option.as_str()
            ))
        })
    };
    let mut authorization = header(&format!("Bearer {token}"), O::AuthenticationAccessToken)?;
    authorization.set_sensitive(true);
    let mut headers = HeaderMap::from_iter([(AUTHORIZATION, authorization)]);
    if let Some(project) = settings.quota_project.as_deref() {
        headers.insert("x-goog-user-project", header(project, O::AuthenticationQuotaProject)?);
    }
    Ok(StaticToken(headers))
}

impl CredentialsProvider for StaticToken {
    /// Always new, since no caller names a version that it has cached.
    async fn headers(&self, _: Extensions) -> std::result::Result<CacheableResource<HeaderMap>, CredentialsError> {
        Ok(CacheableResource::New {
            entity_tag: EntityTag::new(),
            data: self.0.clone(),
        })
    }
}
