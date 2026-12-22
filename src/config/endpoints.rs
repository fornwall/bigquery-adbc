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
use crate::options::{AuthenticationType, BigQueryDatabaseOption as O, BigQueryStatementOption, or_list};

/// The hosts that may receive an access token, besides the subdomains of `googleapis.com`.
pub(super) const GOOGLE_APIS: &[&str] = &["googleapis.com"];
/// The hosts that may receive a refresh token, besides the subdomains of `googleapis.com`.
pub(super) const OAUTH: &[&str] = &["googleapis.com", "accounts.google.com"];
const ANY_HOST: &[&str] = &[];

/// Whether `url` may receive a credential without `bigquery.allow_untrusted_endpoint`.
fn trusted(url: &Url, hosts: &[&str]) -> bool {
    let host = url.host_str().unwrap_or_default().trim_end_matches('.');
    let listed = hosts.is_empty() || hosts.contains(&host) || host.ends_with(".googleapis.com");
    url.scheme() == "https" && listed
}

impl DatabaseConfig {
    /// Checks the credential destinations that options and the URI name. Those in a credential
    /// document are checked when it is read.
    pub(super) fn validate_destinations(&self) -> Result<()> {
        const EMULATOR: &str = "for an emulator, set bigquery.auth_type to \"anonymous\"";
        const URI_HOST: &str = "to trust only this host, set bigquery.endpoint as a database option";

        if self.authentication_type == AuthenticationType::Anonymous {
            return Ok(());
        }
        if self.endpoint_from_uri
            && let Some(url) = self.value(O::Endpoint)
        {
            self.check_destination("the host of the BigQuery URI", &url, GOOGLE_APIS)
                .map_err(|error| with_remedy(with_remedy(error, URI_HOST), EMULATOR))?;
        }
        for (option, hosts, remedy) in [
            (O::StorageEndpoint, GOOGLE_APIS, Some(EMULATOR)),
            (O::GcsEndpoint, GOOGLE_APIS, Some(EMULATOR)),
            (O::DataprocEndpoint, GOOGLE_APIS, Some(EMULATOR)),
            (O::VertexEndpoint, GOOGLE_APIS, Some(EMULATOR)),
            // An emulator needs none of these, and `anonymous` refuses them.
            (O::AuthenticationAccessTokenEndpoint, OAUTH, None),
            (O::AuthenticationExternalAccountTokenUrl, GOOGLE_APIS, None),
            (O::AuthenticationExternalAccountRequestUrl, ANY_HOST, None),
        ] {
            if let Some(url) = self.value(option) {
                let checked = self.check_destination(&format!("BigQuery option {}", option.as_str()), &url, hosts);
                checked.map_err(|error| match remedy {
                    Some(remedy) => with_remedy(error, remedy),
                    None => error,
                })?;
            }
        }
        Ok(())
    }

    /// Refuses a URL that may not receive a credential, by the rule in the [module](self)
    /// documentation.
    ///
    /// `setting` is where the URL comes from. An error quotes the host, since a misspelled one is
    /// hard to find otherwise, but not the rest of the URL, which can hold a secret.
    pub(super) fn check_destination(&self, setting: &str, url: &str, hosts: &[&str]) -> Result<()> {
        let url = parse_url(url).ok_or_else(|| {
            invalid_argument(format!(
                "{setting} must name an HTTP or HTTPS destination with a valid ASCII host, without user information, \
                 whitespace or a fragment (value not echoed)"
            ))
        })?;
        if self.allow_untrusted_endpoint || trusted(&url, hosts) {
            return Ok(());
        }
        let hosts = if hosts.is_empty() {
            "any host".to_owned()
        } else {
            or_list(hosts)
        };
        let cleartext = if url.scheme() == "https" { "" } else { " in cleartext" };
        Err(invalid_argument(format!(
            "{setting} would send a credential{cleartext} to host {:?} over {}, but credentials go only to HTTPS on \
             {hosts}; to lift this rule, set bigquery.allow_untrusted_endpoint=true as a database option",
            url.host_str().unwrap_or_default(),
            url.scheme(),
        )))
    }
}

/// Parses an absolute HTTP or HTTPS URL as the HTTP client will, so that the host checked is the
/// host a request reaches.
pub(crate) fn parse_url(value: &str) -> Option<Url> {
    // The URL parser drops the `@` of empty user information.
    if plain_authority(value)?.contains('@') || value.contains(char::is_whitespace) {
        return None;
    }
    let url = Url::parse(value).ok()?;
    // The parser also accepts hosts such as `{}` and `a,b`, which no name server knows. Only an IPv6
    // address has brackets.
    let in_name = |byte: u8| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_');
    let is_host = |host: &str| host.starts_with('[') || host.bytes().all(in_name);
    let plain =
        matches!(url.scheme(), "http" | "https") && url.host_str().is_some_and(is_host) && url.fragment().is_none();
    plain.then_some(url)
}

/// The authority of a URL, or `None` if it has non-ASCII characters or percent-escapes, which hide the
/// host that a request reaches.
///
/// The driver builds the `idna` crate without its Unicode tables. The URL parser then refuses a host
/// that needs them, but in a debug build panics on some, such as `https://Bü/`, so no URL that a caller
/// supplies may reach it unchecked.
pub(super) fn plain_authority(url: &str) -> Option<&str> {
    // As the URL parser finds it, which skips slashes, backslashes, tabs and newlines after the scheme.
    let (_, rest) = url.split_once(':').unwrap_or_default();
    let rest = rest.trim_start_matches(['/', '\\', '\t', '\n', '\r']);
    let authority = rest.split(['/', '\\', '?', '#']).next()?;
    (authority.is_ascii() && !authority.contains('%')).then_some(authority)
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

/// The configured endpoints, as [`normalize_endpoint`] returns them.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct ServiceEndpoints {
    pub(crate) bigquery: Option<Arc<str>>,
    pub(crate) storage: Option<Arc<str>>,
    pub(crate) gcs: Option<Arc<str>>,
    pub(crate) dataproc: Option<Arc<str>>,
    pub(crate) vertex: Option<Arc<str>>,
}

/// The BigQuery REST endpoint, unless `bigquery.endpoint` is set.
pub(crate) const DEFAULT_ENDPOINT: &str = "https://bigquery.googleapis.com";

impl ServiceEndpoints {
    pub(crate) fn bigquery(&self) -> &str {
        self.bigquery.as_deref().unwrap_or(DEFAULT_ENDPOINT)
    }

    /// The Cloud Storage JSON API endpoint.
    pub(crate) fn gcs(&self) -> &str {
        self.gcs.as_deref().unwrap_or("https://storage.googleapis.com")
    }

    /// The Dataproc endpoint for `region`, the value of the option `key`.
    pub(crate) fn dataproc(&self, region: &str, key: BigQueryStatementOption) -> Result<String> {
        regional(self.dataproc.as_deref(), "dataproc", region, key)
    }

    /// The Vertex AI endpoint for `region`, the value of the option `key`.
    pub(crate) fn vertex(&self, region: &str, key: BigQueryStatementOption) -> Result<String> {
        regional(self.vertex.as_deref(), "aiplatform", region, key)
    }
}

/// The configured endpoint, which serves every region, or the region's own host. A region such as
/// `attacker.example\` would make that another host, so it is checked as well.
fn regional(configured: Option<&str>, service: &str, region: &str, key: BigQueryStatementOption) -> Result<String> {
    if let Some(configured) = configured {
        return Ok(configured.to_owned());
    }
    let endpoint = format!("https://{region}-{service}.googleapis.com");
    if parse_url(&endpoint).is_some_and(|url| trusted(&url, GOOGLE_APIS)) {
        return Ok(endpoint);
    }
    Err(invalid_argument(format!(
        "BigQuery option {} must be a Google Cloud region such as us-central1, since it names the googleapis.com host \
         that receives a credential (value not echoed)",
        key.as_str()
    )))
}

#[cfg(test)]
mod tests;
