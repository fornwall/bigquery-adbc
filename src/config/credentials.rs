//! Building the credentials that the database options select.

use std::sync::Arc;
use std::time::Duration;

use adbc_core::error::Result;
use google_cloud_auth::credentials::{
    CacheableResource, Credentials, CredentialsProvider, EntityTag, anonymous, impersonated,
};
use google_cloud_gax::error::CredentialsError;
use http::Extensions;
use http::header::{AUTHORIZATION, HeaderMap, HeaderValue};
use serde_json::json;

use super::document::{application_default_credentials, build, json_credentials};
use super::exchange::token_exchange;
use super::external_account::external_account_credentials;
use super::{ClientConfiguration, DatabaseConfig};
use crate::error::{CredentialLayer, invalid_argument};
use crate::options::{AuthenticationType, BigQueryDatabaseOption as O};

impl ClientConfiguration {
    pub(crate) fn build(settings: &DatabaseConfig) -> Result<Self> {
        settings.validate_authentication()?;
        settings.validate_endpoints()?;
        let (mut credentials, mut execution_principal) = base_credentials(settings)?;
        if let Some(target) = settings.impersonation.target_principal.clone() {
            let (source, rebuilt, principal) = (credentials, settings.clone(), target.clone());
            let build = move || {
                let builder = impersonated::Builder::from_source_credentials(source.clone())
                    .with_target_principal(principal.as_ref());
                // This error describes the impersonation options, not the source credentials.
                configure_impersonation(builder, &rebuilt).build().map_err(|source| {
                    invalid_argument(format!("the bigquery.impersonate options cannot be used: {source}"))
                })
            };
            credentials = token_exchange(build()?, CredentialLayer::Impersonation, &[], build);
            execution_principal = Some(target);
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
        AuthenticationType::TemporaryAccessToken => Ok((static_token_credentials(settings)?, None)),
        AuthenticationType::Anonymous => Ok((anonymous::Builder::new().build(), None)),
    }
}

/// Wraps the credential `bigquery.auth_type` selects, which `build` can build again.
pub(super) fn base_exchange(
    settings: &DatabaseConfig,
    credentials: Credentials,
    build: impl Fn() -> Result<Credentials> + Send + Sync + 'static,
) -> Credentials {
    let layer = CredentialLayer::Authentication(settings.authentication_type);
    token_exchange(credentials, layer, settings.configured_scopes(), build)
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
    let user = &settings.user_authentication;
    let document = json!({
        "type": "authorized_user",
        "client_id": settings.required(user.client_id.as_deref(), O::AuthenticationClientId)?,
        "client_secret": settings.required(user.client_secret.as_deref(), O::AuthenticationClientSecret)?,
        "refresh_token": settings.required(user.refresh_token.as_deref(), O::AuthenticationRefreshToken)?,
        "token_uri": user.access_token_endpoint.as_deref(),
    });
    let rebuilt = settings.clone();
    let build = move || {
        build(&rebuilt, &document)
            .map_err(|reason| invalid_argument(format!("the bigquery.auth user credentials cannot be used: {reason}")))
    };
    Ok(base_exchange(settings, build()?, build))
}

/// Applies the impersonation options other than the target principal.
pub(super) fn configure_impersonation(
    builder: impersonated::Builder,
    settings: &DatabaseConfig,
) -> impersonated::Builder {
    use impersonated::Builder;

    let impersonation = &settings.impersonation;
    // The lifetime of each token. The credential refreshes them for as long as it is used.
    let builder = builder.with_lifetime(impersonation.lifetime.unwrap_or(Duration::from_secs(3_600)));
    // `generateAccessToken` takes the resource names of delegates, not their email addresses.
    let delegates = impersonation
        .delegates
        .iter()
        .map(|delegate| format!("projects/-/serviceAccounts/{delegate}"));
    let delegates: Vec<String> = delegates.collect();
    let delegates = (!delegates.is_empty()).then_some(delegates);
    let builder = with(builder, delegates, Builder::with_delegates);
    let builder = with(builder, scope_list(&impersonation.scopes), Builder::with_scopes);
    with(
        builder,
        settings.quota_project.as_deref(),
        Builder::with_quota_project_id,
    )
}

/// `bigquery.auth.access_token`, sent as it is and never refreshed. The auth library has no
/// credential for this.
struct StaticToken {
    headers: HeaderMap,
    entity_tag: EntityTag,
}

fn static_token_credentials(settings: &DatabaseConfig) -> Result<Credentials> {
    let token = settings.required(settings.access_token.as_deref(), O::AuthenticationAccessToken)?;
    let header = |value: &str, key: &str| {
        HeaderValue::from_str(value).map_err(|_| {
            invalid_argument(format!(
                "BigQuery option {key} contains characters that cannot appear in an HTTP header (value not echoed)"
            ))
        })
    };
    let mut authorization = header(&format!("Bearer {token}"), "bigquery.auth.access_token")?;
    authorization.set_sensitive(true);
    let mut headers = HeaderMap::from_iter([(AUTHORIZATION, authorization)]);
    if let Some(project) = settings.quota_project.as_deref() {
        headers.insert("x-goog-user-project", header(project, "bigquery.auth.quota_project")?);
    }
    Ok(Credentials::from(StaticToken {
        headers,
        entity_tag: EntityTag::new(),
    }))
}

impl std::fmt::Debug for StaticToken {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("StaticToken").finish_non_exhaustive()
    }
}

impl CredentialsProvider for StaticToken {
    async fn headers(
        &self,
        extensions: Extensions,
    ) -> std::result::Result<CacheableResource<HeaderMap>, CredentialsError> {
        if extensions.get::<EntityTag>() == Some(&self.entity_tag) {
            return Ok(CacheableResource::NotModified);
        }
        Ok(CacheableResource::New {
            entity_tag: self.entity_tag.clone(),
            data: self.headers.clone(),
        })
    }

    async fn universe_domain(&self) -> Option<String> {
        Some("googleapis.com".to_owned())
    }
}
