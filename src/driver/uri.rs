//! Connection URIs: `bigquery://[host[:port]]/project[?parameter=value&...]`.
//!
//! A URI is read as the database options it stands for, which are then set like any others. No
//! error quotes a host, or a parameter's name or value: a credential in the wrong place, or with an
//! unencoded `&` in it, could be any of them.

use adbc_core::error::Result;
use percent_encoding::percent_decode_str;

use crate::config::endpoints::{DEFAULT_ENDPOINT, normalize_endpoint};
use crate::error::invalid_argument;
use crate::options::{AuthenticationType, BigQueryDatabaseOption as O, or_list};

/// The query parameters, whose names are case-sensitive, and the options they set.
const PARAMETERS: [(&str, O); 12] = [
    ("OAuthType", O::AuthenticationType),
    ("AuthCredentials", O::AuthenticationCredentials),
    ("AuthClientId", O::AuthenticationClientId),
    ("AuthClientSecret", O::AuthenticationClientSecret),
    ("AuthRefreshToken", O::AuthenticationRefreshToken),
    ("DatasetId", O::DatasetId),
    ("Location", O::Location),
    ("QuotaProject", O::AuthenticationQuotaProject),
    ("ImpersonateTargetPrincipal", O::ImpersonationTargetPrincipal),
    ("ImpersonateDelegates", O::ImpersonationDelegates),
    ("ImpersonateScopes", O::ImpersonationScopes),
    ("ImpersonateLifetime", O::ImpersonationLifetime),
];

/// The query parameter that sets `option`, if one does.
pub(crate) fn uri_parameter(option: O) -> Option<&'static str> {
    let (name, _) = PARAMETERS.into_iter().find(|(_, candidate)| *candidate == option)?;
    Some(name)
}

/// The options a URI stands for. The project, endpoint and authentication type are always there.
pub(super) fn parse_uri(uri: &str) -> Result<Vec<(O, String)>> {
    const SCHEME: &str = "bigquery://";
    let (_, rest) = uri
        .split_at_checked(SCHEME.len())
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case(SCHEME))
        .ok_or_else(|| invalid_argument("BigQuery URI scheme must be bigquery://"))?;
    if rest.contains('#') {
        return Err(invalid_argument("BigQuery URI must not contain a fragment"));
    }
    let (location, query) = rest.split_once('?').unwrap_or((rest, ""));
    let (authority, project) = location.split_once('/').unwrap_or((location, ""));
    let project = project.trim_suffix('/');
    if project.is_empty() || project.contains('/') {
        return Err(invalid_argument(
            "BigQuery URI must contain exactly one project ID path segment, as in bigquery:///my-project or \
             bigquery://bigquery.googleapis.com/my-project",
        ));
    }

    let mut options = vec![
        (O::ProjectId, decode("project ID", project)?),
        (O::Endpoint, endpoint(authority)?),
    ];
    for (index, pair) in query.split('&').enumerate().filter(|(_, pair)| !pair.is_empty()) {
        let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
        let Some((name, option)) = parameter(name) else {
            return Err(unknown_parameter(index + 1, name));
        };
        let mut value = decode(name, &value.replace('+', " "))?;
        // An empty value is the same as none, as it is for an option.
        if value.is_empty() {
            continue;
        }
        if options.iter().any(|(set, _)| *set == option) {
            return Err(invalid_argument(format!("BigQuery URI {name} must not be repeated")));
        }
        if option == O::AuthenticationType {
            value = authentication_type(&value)?.as_str().to_owned();
        }
        options.push((option, value));
    }
    if options.iter().all(|(option, _)| *option != O::AuthenticationType) {
        let default = AuthenticationType::ApplicationDefault.as_str().to_owned();
        options.push((O::AuthenticationType, default));
    }
    Ok(options)
}

/// Replaces the value of each parameter whose option is not `readable`, in a URI that [`parse_uri`]
/// has accepted.
pub(super) fn redact_uri(uri: &str, readable: impl Fn(O) -> bool) -> String {
    let Some((location, query)) = uri.split_once('?') else {
        return uri.to_owned();
    };
    let pairs: Vec<String> = query
        .split('&')
        .map(|pair| match pair.split_once('=') {
            Some((name, value)) if !value.is_empty() && parameter(name).is_none_or(|(_, option)| !readable(option)) => {
                format!("{name}=<redacted>")
            }
            _ => pair.to_owned(),
        })
        .collect();
    format!("{location}?{}", pairs.join("&"))
}

/// The parameter an encoded name stands for.
fn parameter(encoded: &str) -> Option<(&'static str, O)> {
    let name = decode("parameter name", &encoded.replace('+', " ")).ok()?;
    PARAMETERS.into_iter().find(|(candidate, _)| *candidate == name)
}

/// Suggests the right spelling of a name in the wrong case, and all names for any other.
fn unknown_parameter(position: usize, name: &str) -> adbc_core::error::Error {
    let mut names: Vec<&str> = PARAMETERS.iter().map(|(name, _)| *name).collect();
    if let Some(index) = names.iter().position(|candidate| candidate.eq_ignore_ascii_case(name)) {
        names = vec![names.swap_remove(index)];
    }
    invalid_argument(format!(
        "BigQuery URI query parameter {position} must be named {} (name not echoed); an & in the value before it must \
         be written as %26",
        or_list(&names)
    ))
}

fn authentication_type(value: &str) -> Result<AuthenticationType> {
    match value {
        "0" => Ok(AuthenticationType::ApplicationDefault),
        "1" => Ok(AuthenticationType::JsonCredentialFile),
        "2" => Ok(AuthenticationType::JsonCredentialString),
        "3" => Ok(AuthenticationType::UserAuthentication),
        _ => Err(invalid_argument(
            "BigQuery URI OAuthType must be 0, 1, 2, or 3, which stand for bigquery.auth_type \"app_default_credentials\", \
             \"json_credential_file\", \"json_credential_string\", and \"user_authentication\"",
        )),
    }
}

/// The endpoint at an authority, which can leave out the host, the port or both.
fn endpoint(authority: &str) -> Result<String> {
    let endpoint = if authority.is_empty() || authority.starts_with(':') {
        normalize_endpoint(&format!("{DEFAULT_ENDPOINT}{authority}"))
    } else {
        normalize_endpoint(authority)
    };
    endpoint.ok_or_else(|| {
        invalid_argument(
            "BigQuery URI endpoint must be host[:port], without user information and with an IPv6 address in brackets \
             (value not echoed)",
        )
    })
}

/// Decodes the percent-escapes in `part` of a URI. A NUL is refused, since a C caller could not read
/// the option back.
fn decode(part: &str, encoded: &str) -> Result<String> {
    let well_formed = encoded.split('%').skip(1).all(|escape| {
        let digits = escape.as_bytes().get(..2);
        digits.is_some_and(|digits| digits.iter().all(u8::is_ascii_hexdigit))
    });
    percent_decode_str(encoded)
        .decode_utf8()
        .ok()
        .filter(|decoded| well_formed && !decoded.contains('\0'))
        .map(std::borrow::Cow::into_owned)
        .ok_or_else(|| {
            invalid_argument(format!(
                "BigQuery URI {part} must be percent-encoded UTF-8 text without NUL characters (value not echoed)"
            ))
        })
}
