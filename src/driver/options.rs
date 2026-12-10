//! The database option surface: setting one, reading one back, and the URI that sets many.

use std::sync::Arc;

use adbc_core::Optionable;
use adbc_core::error::Result;
use adbc_core::options::{OptionDatabase, OptionValue};

use super::BigQueryDatabase;
use crate::config::endpoints::{normalize_endpoint, parse_url};
use crate::config::external_account::{SUBJECT_TOKEN_TYPES, impersonation_principal, reject_workforce_pool_audience};
use crate::config::secret::Secret;
use crate::config::{DatabaseConfig, ServiceEndpointKind, valid_service_account_principal};
use crate::driver::uri::{parse_uri, redact_uri};
use crate::duration::{format_go_duration, parse_impersonation_lifetime};
use crate::error::{
    invalid_argument, not_found, option_get_refusal, option_not_set, option_set_refusal, unknown_or_wrong_type,
};
use crate::identifiers::{ProjectIdentifier, validate_dataset_id};
use crate::options::{
    BigQueryDatabaseOption, OptionKind, StringEnum as _, boolean_option, parse_boolean, parse_enum, string_value,
};

impl BigQueryDatabase {
    /// Validate URI options before replacing the configuration; a rejected URI changes nothing.
    fn set_uri(&mut self, uri: &str) -> Result<()> {
        let mut staged = DatabaseConfig::default();
        for (option, value) in parse_uri(uri)? {
            apply_option(&mut staged, option, option.as_str(), value)
                // The rejection names the option, which a caller who only set a URI never set.
                .map_err(|mut error| {
                    error.message.push_str("; the value came from the connection URI");
                    error
                })?;
        }
        staged.endpoint_from_uri = true;
        staged.credentials_from_uri = staged.credentials.is_some();
        // A value that its own option does not give back must not be in the URI either.
        let uri = redact_uri(uri, |option| read_option(&staged, option).is_ok());
        self.uri = Some(Secret::from(uri));
        self.config = staged;
        self.clients.take();
        Ok(())
    }
}

/// Whether clients built before `option` was set keep serving new connections.
fn keeps_clients(option: BigQueryDatabaseOption) -> bool {
    use BigQueryDatabaseOption as O;
    matches!(
        option,
        O::ProjectId | O::DatasetId | O::Location | O::SkipHiddenDatasets | O::SkipQueryResultTables
    )
}

/// Apply one BigQuery database option to `config`.
///
/// An option set to the empty string clears its value, so `config` never holds an empty string.
fn apply_option(config: &mut DatabaseConfig, option: BigQueryDatabaseOption, key: &str, value: String) -> Result<()> {
    use BigQueryDatabaseOption as O;
    use ServiceEndpointKind as Service;
    match option {
        O::Endpoint => {
            config.endpoints.set(Service::BigQuery, endpoint(key, &value)?);
            config.endpoint_from_uri = false;
        }
        O::StorageEndpoint => config.endpoints.set(Service::Storage, endpoint(key, &value)?),
        O::GcsEndpoint => config.endpoints.set(Service::Gcs, endpoint(key, &value)?),
        O::DataprocEndpoint => config.endpoints.set(Service::Dataproc, endpoint(key, &value)?),
        O::VertexEndpoint => config.endpoints.set(Service::Vertex, endpoint(key, &value)?),
        O::ProjectId => config.project_id = ProjectIdentifier::from_option(key, value)?,
        O::DatasetId => {
            validate_dataset_id(&format!("BigQuery option {key}"), &value)?;
            config.dataset_id = nonempty(value);
        }
        O::Location => {
            reject_whitespace(key, &value, "a location name such as US, EU, or us-central1")?;
            config.location = nonempty(value);
        }
        O::SkipHiddenDatasets => config.hidden_objects.skip_hidden_datasets = parse_boolean(key, &value)?,
        O::SkipQueryResultTables => config.hidden_objects.skip_query_result_tables = parse_boolean(key, &value)?,
        O::AllowUntrustedEndpoint => config.allow_untrusted_endpoint = parse_boolean(key, &value)?,
        O::AuthenticationType => config.authentication_type = parse_enum(key, &value)?,
        O::AuthenticationCredentials => {
            config.credentials = nonempty(value);
            config.credentials_from_uri = false;
        }
        O::AuthenticationCredentialsType => {
            config.credentials_type = (!value.is_empty()).then(|| parse_enum(key, &value)).transpose()?;
        }
        O::AuthenticationClientId => config.user_authentication.client_id = nonempty(value),
        O::AuthenticationClientSecret => config.user_authentication.client_secret = nonempty(value),
        O::AuthenticationRefreshToken => config.user_authentication.refresh_token = nonempty(value),
        O::AuthenticationAccessToken => config.access_token = nonempty(value),
        O::AuthenticationAccessTokenEndpoint => {
            reject_malformed_url(key, &value)?;
            config.user_authentication.access_token_endpoint = nonempty(value);
        }
        O::AuthenticationQuotaProject => config.quota_project = ProjectIdentifier::from_option(key, value)?,
        O::AuthenticationScopes => config.scopes = parse_comma_separated(key, &value, "OAuth scope URLs")?,
        O::AuthenticationExternalAccountAudience => {
            reject_whitespace(key, &value, "a workload identity pool provider resource")?;
            reject_workforce_pool_audience(key, &value)?;
            config.external_account.audience = nonempty(value);
        }
        O::AuthenticationExternalAccountRequestUrl => {
            reject_malformed_url(key, &value)?;
            config.external_account.request_url = nonempty(value);
        }
        O::AuthenticationExternalAccountRequestData => config.external_account.request_data = nonempty(value),
        O::AuthenticationExternalAccountImpersonationUrl => {
            if !value.is_empty() && impersonation_principal(&value).is_none() {
                return Err(invalid_argument(format!(
                    "BigQuery option {key} must be the standard HTTPS IAM Credentials generateAccessToken URL for a \
                     service account"
                )));
            }
            config.external_account.impersonation_url = nonempty(value);
        }
        O::AuthenticationExternalAccountSubjectTokenType => {
            if !value.is_empty() && !SUBJECT_TOKEN_TYPES.contains(&value.as_str()) {
                let [default, other] = SUBJECT_TOKEN_TYPES;
                return Err(invalid_argument(format!(
                    "BigQuery option {key} must be {default:?} or {other:?}; for another subject-token type, set a \
                     complete external-account credential document as bigquery.auth.credentials with \
                     bigquery.auth_type \"json_credential_string\""
                )));
            }
            config.external_account.subject_token_type = nonempty(value);
        }
        O::AuthenticationExternalAccountTokenUrl => {
            reject_malformed_url(key, &value)?;
            config.external_account.token_url = nonempty(value);
        }
        O::ImpersonationTargetPrincipal => {
            if !value.is_empty() && !valid_service_account_principal(&value) {
                return Err(invalid_service_account_principal(key, None));
            }
            config.impersonation.target_principal = nonempty(value);
        }
        O::ImpersonationDelegates => {
            let delegates = parse_comma_separated(key, &value, "service account email addresses")?;
            if let Some(index) = delegates
                .iter()
                .position(|delegate| !valid_service_account_principal(delegate))
            {
                return Err(invalid_service_account_principal(key, Some(index + 1)));
            }
            config.impersonation.delegates = delegates;
        }
        O::ImpersonationScopes => {
            config.impersonation.scopes = parse_comma_separated(key, &value, "OAuth scope URLs")?;
        }
        O::ImpersonationLifetime => {
            config.impersonation.lifetime = (!value.is_empty())
                .then(|| parse_impersonation_lifetime(key, &value))
                .transpose()?;
        }
        O::UserAgent => {
            // What an HTTP header value admits, short of tabs and non-ASCII bytes that some
            // proxies mangle.
            if !value.bytes().all(|byte| byte == b' ' || byte.is_ascii_graphic()) {
                return Err(invalid_argument(format!(
                    "BigQuery option {key} must be printable ASCII text, such as my-app/1.0"
                )));
            }
            config.user_agent = nonempty(value);
        }
    }
    Ok(())
}

/// Report one BigQuery database option. An unset option is reported by its key, which is all a
/// caller behind a driver manager has.
fn read_option(config: &DatabaseConfig, option: BigQueryDatabaseOption) -> Result<String> {
    use BigQueryDatabaseOption as O;
    use ServiceEndpointKind as Service;
    let user = &config.user_authentication;
    let external = &config.external_account;
    let impersonation = &config.impersonation;
    let value = match option {
        O::Endpoint => config.endpoints.get(Service::BigQuery),
        O::StorageEndpoint => config.endpoints.get(Service::Storage),
        O::GcsEndpoint => config.endpoints.get(Service::Gcs),
        O::DataprocEndpoint => config.endpoints.get(Service::Dataproc),
        O::VertexEndpoint => config.endpoints.get(Service::Vertex),
        O::AuthenticationCredentials
        | O::AuthenticationClientSecret
        | O::AuthenticationRefreshToken
        | O::AuthenticationAccessToken
        | O::AuthenticationExternalAccountRequestUrl
        | O::AuthenticationExternalAccountRequestData => {
            return Err(not_found(format!(
                "BigQuery option {} is write-only and cannot be read back",
                option.as_str()
            )));
        }
        O::ProjectId => config.project_id.as_deref(),
        O::DatasetId => config.dataset_id.as_deref(),
        O::Location => config.location.as_deref(),
        O::AllowUntrustedEndpoint => return Ok(boolean_option(config.allow_untrusted_endpoint)),
        O::SkipHiddenDatasets => return Ok(boolean_option(config.hidden_objects.skip_hidden_datasets)),
        O::SkipQueryResultTables => return Ok(boolean_option(config.hidden_objects.skip_query_result_tables)),
        O::AuthenticationType => Some(config.authentication_type.as_str()),
        O::AuthenticationCredentialsType => config.credentials_type.map(|value| value.as_str()),
        O::AuthenticationClientId => user.client_id.as_deref(),
        O::AuthenticationAccessTokenEndpoint => user.access_token_endpoint.as_deref(),
        O::AuthenticationQuotaProject => config.quota_project.as_deref(),
        O::AuthenticationScopes => return configured_list(option, &config.scopes),
        O::AuthenticationExternalAccountAudience => external.audience.as_deref(),
        O::AuthenticationExternalAccountImpersonationUrl => external.impersonation_url.as_deref(),
        O::AuthenticationExternalAccountSubjectTokenType => external.subject_token_type.as_deref(),
        O::AuthenticationExternalAccountTokenUrl => external.token_url.as_deref(),
        O::ImpersonationTargetPrincipal => impersonation.target_principal.as_deref(),
        O::ImpersonationDelegates => return configured_list(option, &impersonation.delegates),
        O::ImpersonationScopes => return configured_list(option, &impersonation.scopes),
        O::UserAgent => config.user_agent.as_deref(),
        // Go reports the one-hour default whenever impersonation is configured.
        O::ImpersonationLifetime => match impersonation.lifetime {
            Some(lifetime) => return Ok(format_go_duration(lifetime)),
            None => impersonation.is_configured().then_some("1h0m0s"),
        },
    };
    value.map(str::to_owned).ok_or_else(|| option_not_set(option.as_str()))
}

impl Optionable for BigQueryDatabase {
    type Option = OptionDatabase;

    fn set_option(&mut self, key: Self::Option, value: OptionValue) -> Result<()> {
        if key == OptionDatabase::Uri {
            return self.set_uri(&string_value(key.as_ref(), value)?);
        }
        match database_option_key(&key) {
            Some(option) => {
                let value = string_value(key.as_ref(), value)?;
                apply_option(&mut self.config, option, key.as_ref(), value)?;
                if !keeps_clients(option) {
                    self.clients.take();
                }
                Ok(())
            }
            None => Err(option_set_refusal("database", key.as_ref())),
        }
    }

    fn get_option_string(&self, key: Self::Option) -> Result<String> {
        if key == OptionDatabase::Uri {
            return self
                .uri
                .as_deref()
                .map(str::to_owned)
                .ok_or_else(|| option_not_set(key.as_ref()));
        }
        match database_option_key(&key) {
            Some(option) => read_option(&self.config, option),
            None => Err(option_get_refusal("database", key.as_ref())),
        }
    }

    fn get_option_bytes(&self, key: Self::Option) -> Result<Vec<u8>> {
        Err(not_a_string(&key, "bytes"))
    }

    fn get_option_int(&self, key: Self::Option) -> Result<i64> {
        Err(not_a_string(&key, "an integer"))
    }

    fn get_option_double(&self, key: Self::Option) -> Result<f64> {
        Err(not_a_string(&key, "a double"))
    }
}

/// Every readable database option is a string, so a typed read fails as unknown or mistyped.
fn not_a_string(key: &OptionDatabase, requested: &str) -> adbc_core::error::Error {
    unknown_or_wrong_type("database", key.as_ref(), database_option_kind(key), requested)
}

fn database_option_key(key: &OptionDatabase) -> Option<BigQueryDatabaseOption> {
    match key {
        OptionDatabase::Other(name) => BigQueryDatabaseOption::from_name(name),
        _ => None,
    }
}

/// Classifies known options so FFI calls can reject unknown keys before `Init`.
pub(crate) fn database_option_kind(key: &OptionDatabase) -> Option<OptionKind> {
    if key == &OptionDatabase::Uri {
        Some(OptionKind::String)
    } else {
        database_option_key(key).map(|_| OptionKind::String)
    }
}

fn endpoint(key: &str, value: &str) -> Result<Option<String>> {
    if value.is_empty() {
        return Ok(None);
    }
    let endpoint = normalize_endpoint(value).ok_or_else(|| {
        invalid_argument(format!(
            "BigQuery option {key} must be an HTTP or HTTPS endpoint with no path, such as \
             https://bigquery.googleapis.com or localhost:9050 (value not echoed)"
        ))
    })?;
    Ok(Some(endpoint))
}

/// Whether a URL may receive a credential depends on other options, and is checked when a
/// connection is opened.
fn reject_malformed_url(key: &str, value: &str) -> Result<()> {
    if value.is_empty() || parse_url(value).is_some() {
        return Ok(());
    }
    Err(invalid_argument(format!(
        "BigQuery option {key} must be an absolute HTTP or HTTPS URL with a valid ASCII host, without user \
         information, whitespace or a fragment (value not echoed)"
    )))
}

/// A comma-separated list option, which is unset when empty.
fn configured_list(option: BigQueryDatabaseOption, values: &[Arc<str>]) -> Result<String> {
    if values.is_empty() {
        return Err(option_not_set(option.as_str()));
    }
    Ok(values.join(","))
}

/// Rejects a value that cannot be a service-account principal, naming the option and, for the
/// delegate list, the entry's position, without echoing the value.
fn invalid_service_account_principal(key: &str, position: Option<usize>) -> adbc_core::error::Error {
    let entry = match position {
        Some(position) => format!(" entry {position}"),
        None => String::new(),
    };
    invalid_argument(format!(
        "BigQuery option {key}{entry} must be a service account email address made of ASCII \
         letters, digits, and the characters @ . - _, such as \
         my-sa@my-project.iam.gserviceaccount.com"
    ))
}

/// Rejects an option value carrying whitespace, saying what the option must be instead.
fn reject_whitespace(key: &str, value: &str, requirement: &str) -> Result<()> {
    if value.chars().any(char::is_whitespace) {
        return Err(invalid_argument(format!(
            "BigQuery option {key} must be {requirement}, without whitespace"
        )));
    }
    Ok(())
}

fn nonempty<T: From<String>>(value: String) -> Option<T> {
    (!value.is_empty()).then(|| T::from(value))
}

/// Splits a list option. An empty value clears the list; an empty entry is far more often a stray
/// comma than a request for a nameless entry, so it is reported.
fn parse_comma_separated(key: &str, value: &str, entries: &str) -> Result<Vec<Arc<str>>> {
    if value.is_empty() {
        return Ok(Vec::new());
    }
    value
        .split(',')
        .map(str::trim)
        .map(|entry| {
            if entry.is_empty() {
                Err(invalid_argument(format!(
                    "BigQuery option {key} must be a comma-separated list of {entries}, with no \
                     empty entry; set it to the empty string to clear it"
                )))
            } else {
                Ok(Arc::from(entry))
            }
        })
        .collect()
}
