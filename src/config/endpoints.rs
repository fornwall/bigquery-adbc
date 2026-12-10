//! Service endpoints, and which hosts may receive a credential.
//!
//! # Credential destinations
//!
//! A request to a service carries an access token, and obtaining one sends a refresh token or
//! another token to an exchange. Both go only to HTTPS on `googleapis.com` or one of its
//! subdomains, except that:
//!
//! - An OAuth token endpoint may also be on `accounts.google.com`, where older client secret files
//!   have it.
//! - `bigquery.endpoint` may name any host, over HTTP too, when set as an option. The host of a
//!   `bigquery://` URI may not: applications assemble URIs from input they do not control.
//! - `bigquery.auth.external_account.request_url` may name any host over HTTPS. It is the caller's
//!   own identity provider.
//! - Service endpoints are not restricted under anonymous authentication, which sends no token.
//! - The files behind Application Default Credentials are the machine owner's, and not checked.
//! - The option `bigquery.allow_untrusted_endpoint` permits any host, over HTTP too. A URI cannot
//!   set it, and it does not permit a URL that [`parse_url`] refuses.
//!
//! [`DatabaseConfig::check_destination`] applies the rule to service endpoints, to the exchanges
//! that options name, and to those that a credential document names.

use std::sync::Arc;

use adbc_core::error::Result;
use reqwest::Url;

use super::DatabaseConfig;
use crate::error::{invalid_argument, with_remedy};
use crate::options::{AuthenticationType, BigQueryDatabaseOption, BigQueryStatementOption};

/// What receives a credential, which decides the hosts it may be on.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Receiver {
    GoogleApi,
    OAuthTokenEndpoint,
}

impl Receiver {
    /// Whether `url` may receive a credential without `bigquery.allow_untrusted_endpoint`.
    fn trusts(self, url: &Url) -> bool {
        let host = url.host_str().unwrap_or_default().trim_end_matches('.');
        let google_api = host == "googleapis.com" || host.ends_with(".googleapis.com");
        let accounts = self == Self::OAuthTokenEndpoint && host == "accounts.google.com";
        url.scheme() == "https" && (google_api || accounts)
    }
}

impl DatabaseConfig {
    /// Checks the credential destinations that options and the URI name. Those in a credential
    /// document are checked when it is read.
    pub(super) fn validate_endpoints(&self) -> Result<()> {
        for kind in ServiceEndpointKind::ALL {
            let rest = kind == ServiceEndpointKind::BigQuery;
            let exempt = self.authentication_type == AuthenticationType::Anonymous || (rest && !self.endpoint_from_uri);
            let Some(endpoint) = self.endpoints.get(kind).filter(|_| !exempt) else {
                continue;
            };
            let (setting, remedy) = if rest {
                (
                    "the host of the BigQuery URI".to_owned(),
                    "to trust only this host, set bigquery.endpoint as a database option; for an emulator, set \
                     bigquery.auth_type to \"anonymous\"",
                )
            } else {
                (
                    format!("BigQuery option {}", kind.option().as_str()),
                    "for an emulator, set bigquery.auth_type to \"anonymous\"",
                )
            };
            self.check_destination(&setting, endpoint, Receiver::GoogleApi)
                .map_err(|error| with_remedy(error, remedy))?;
        }
        if let Some(url) = &self.user_authentication.access_token_endpoint {
            let setting = "BigQuery option bigquery.auth.access_token_endpoint";
            self.check_destination(setting, url, Receiver::OAuthTokenEndpoint)?;
        }
        if let Some(url) = &self.external_account.token_url {
            let setting = "BigQuery option bigquery.auth.external_account.token_url";
            self.check_destination(setting, url, Receiver::GoogleApi)?;
        }
        Ok(())
    }

    /// Refuses a URL that may not receive a credential, by the rule in the [module](self)
    /// documentation.
    ///
    /// `setting` is where the URL comes from. An error quotes the host, since a misspelled one is
    /// hard to find otherwise, but not the rest of the URL, which can hold a secret.
    pub(super) fn check_destination(&self, setting: &str, url: &str, receiver: Receiver) -> Result<()> {
        let url = parse_url(url).ok_or_else(|| {
            invalid_argument(format!(
                "{setting} must name an HTTP or HTTPS destination with a valid ASCII host, without user information, \
                 whitespace or a fragment (value not echoed)"
            ))
        })?;
        if self.allow_untrusted_endpoint || receiver.trusts(&url) {
            return Ok(());
        }
        let hosts = match receiver {
            Receiver::GoogleApi => "googleapis.com",
            Receiver::OAuthTokenEndpoint => "googleapis.com or accounts.google.com",
        };
        let cleartext = if url.scheme() == "https" { "" } else { " in cleartext" };
        Err(invalid_argument(format!(
            "{setting} would send a credential{cleartext} to host {:?} over {}, but credentials go only to HTTPS on \
             {hosts}; to permit any host, set bigquery.allow_untrusted_endpoint=true as a database option",
            url.host_str().unwrap_or_default(),
            url.scheme(),
        )))
    }
}

/// Parses an absolute HTTP or HTTPS URL as the HTTP client will, so that the host checked is the
/// host a request reaches.
pub(crate) fn parse_url(value: &str) -> Option<Url> {
    // The parser drops the `@` of empty user information.
    if !has_plain_authority(value) || authority(value).contains('@') || value.contains(char::is_whitespace) {
        return None;
    }
    let url = Url::parse(value).ok()?;
    let plain =
        matches!(url.scheme(), "http" | "https") && url.host_str().is_some_and(is_host) && url.fragment().is_none();
    plain.then_some(url)
}

/// Whether a host from the URL parser is an IP address or can be a name. The parser also accepts
/// hosts such as `{}` and `a,b`, which no name server knows.
fn is_host(host: &str) -> bool {
    let in_name = |byte: u8| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_');
    // Only an IPv6 address has brackets.
    host.starts_with('[') || host.bytes().all(in_name)
}

/// Whether a URL's authority is free of non-ASCII characters and percent-escapes.
///
/// The driver builds the `idna` crate without its Unicode tables. The URL parser then refuses a
/// host that needs them, but in a debug build panics on some, such as `https://Bü/`, so no URL from
/// a caller may reach it unchecked.
pub(super) fn has_plain_authority(url: &str) -> bool {
    let authority = authority(url);
    authority.is_ascii() && !authority.contains('%')
}

/// The authority of an HTTP or HTTPS URL as the URL parser finds it, which skips slashes,
/// backslashes, tabs and newlines after the scheme.
fn authority(url: &str) -> &str {
    let (_, rest) = url.split_once(':').unwrap_or_default();
    rest.trim_start_matches(['/', '\\', '\t', '\n', '\r'])
        .split(['/', '\\', '?', '#'])
        .next()
        .unwrap_or_default()
}

/// Normalizes `[scheme://]host[:port]` to a URL without a trailing slash, with HTTPS as the default
/// scheme. `None` if it is not of that form.
pub(crate) fn normalize_endpoint(value: &str) -> Option<String> {
    let url = if value.contains("://") {
        parse_url(value)
    } else {
        parse_url(&format!("https://{value}"))
    }?;
    let no_path = url.path().bytes().all(|byte| byte == b'/') && url.query().is_none();
    (no_path && url.port() != Some(0)).then(|| url.origin().ascii_serialization())
}

/// A Google service whose endpoint an option can replace.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ServiceEndpointKind {
    BigQuery,
    Storage,
    Gcs,
    Dataproc,
    Vertex,
}

impl ServiceEndpointKind {
    /// Every kind, in declaration order.
    pub(crate) const ALL: [Self; 5] = [Self::BigQuery, Self::Storage, Self::Gcs, Self::Dataproc, Self::Vertex];

    pub(crate) const fn option(self) -> BigQueryDatabaseOption {
        match self {
            Self::BigQuery => BigQueryDatabaseOption::Endpoint,
            Self::Storage => BigQueryDatabaseOption::StorageEndpoint,
            Self::Gcs => BigQueryDatabaseOption::GcsEndpoint,
            Self::Dataproc => BigQueryDatabaseOption::DataprocEndpoint,
            Self::Vertex => BigQueryDatabaseOption::VertexEndpoint,
        }
    }
}

/// The configured endpoints, as [`normalize_endpoint`] returns them, by [`ServiceEndpointKind`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct ServiceEndpoints([Option<Arc<str>>; ServiceEndpointKind::ALL.len()]);

/// The BigQuery REST endpoint, unless `bigquery.endpoint` is set.
pub(crate) const DEFAULT_ENDPOINT: &str = "https://bigquery.googleapis.com";

impl ServiceEndpoints {
    pub(crate) fn get(&self, kind: ServiceEndpointKind) -> Option<&str> {
        self.0
            .get(kind as usize)
            .expect("every service kind has an endpoint slot")
            .as_deref()
    }

    pub(crate) fn set(&mut self, kind: ServiceEndpointKind, value: Option<impl Into<Arc<str>>>) {
        *self
            .0
            .get_mut(kind as usize)
            .expect("every service kind has an endpoint slot") = value.map(Into::into);
    }

    pub(crate) fn bigquery(&self) -> &str {
        self.get(ServiceEndpointKind::BigQuery).unwrap_or(DEFAULT_ENDPOINT)
    }

    /// The Cloud Storage JSON API endpoint.
    pub(crate) fn gcs(&self) -> &str {
        self.get(ServiceEndpointKind::Gcs)
            .unwrap_or("https://storage.googleapis.com")
    }

    /// The Dataproc endpoint for `region`, the value of the option `key`.
    pub(crate) fn dataproc(&self, region: &str, key: BigQueryStatementOption) -> Result<String> {
        self.regional(ServiceEndpointKind::Dataproc, region, "dataproc", key)
    }

    /// The Vertex AI endpoint for `region`, the value of the option `key`.
    pub(crate) fn vertex(&self, region: &str, key: BigQueryStatementOption) -> Result<String> {
        self.regional(ServiceEndpointKind::Vertex, region, "aiplatform", key)
    }

    /// The configured endpoint, which serves every region, or the region's own host. A region such
    /// as `attacker.example\` would make that another host, so it is checked as well.
    fn regional(
        &self,
        kind: ServiceEndpointKind,
        region: &str,
        service: &str,
        key: BigQueryStatementOption,
    ) -> Result<String> {
        if let Some(configured) = self.get(kind) {
            return Ok(configured.to_owned());
        }
        let endpoint = format!("https://{region}-{service}.googleapis.com");
        if parse_url(&endpoint).is_some_and(|url| Receiver::GoogleApi.trusts(&url)) {
            return Ok(endpoint);
        }
        Err(invalid_argument(format!(
            "BigQuery option {} must be a Google Cloud region such as us-central1, since it names the googleapis.com \
             host that receives a credential (value not echoed)",
            key.as_str()
        )))
    }
}

#[cfg(test)]
mod tests;
