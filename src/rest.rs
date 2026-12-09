//! Directly issued Google JSON API requests.
//!
//! * [`client`]: the shared `reqwest` client and its per-request timeout budgets.
//! * [`request`]: one authenticated request (credential, cancellation gate, response).
//! * [`upload`]: the bodies of media uploads.
//! * [`escape_url_component`], [`escape_resource_path`]: escaping every interpolated URL part.
//! * [`rejection`]: a service rejection as a driver error, never echoing the body.
//! * [`json`]: the shared JSON codec, including Google's string-encoded 64-bit integers.
//! * [`retry`]: which failures are retried, the backoff, and the attempt limits.
//! * [`jobs`], [`metadata`]: the BigQuery job and metadata operations.
//! * [`model`]: their request and response documents.
//!
//! Endpoints are resolved in `crate::config::endpoints`.
//!
//! These requests bypass `google-cloud-bigquery-v2`'s generated clients, which are `dyn` service
//! stubs: one call links every RPC of the service and every model it reaches (see
//! `docs/BINARY-SIZE.md`).
//!
//! Job insertion sends a caller-generated job ID, so an ambiguous insert is recovered by fetching
//! that job. Guarded metadata patches send `If-Match`, because BigQuery ignores an `etag` in the
//! request body and applies a stale patch (observed, not documented). The dbt python-model
//! operations reach Cloud Storage, Dataproc, and Vertex AI over the same transport and token.

use std::fmt::Write as _;
use std::sync::Arc;

use percent_encoding::{AsciiSet, CONTROLS, NON_ALPHANUMERIC, utf8_percent_encode};

use crate::config::endpoints::DEFAULT_ENDPOINT;

pub(crate) mod client;
pub(crate) mod jobs;
pub(crate) mod json;
pub(crate) mod metadata;
pub(crate) mod model;
pub(crate) mod rejection;
pub(crate) mod request;
pub(crate) mod retry;
pub(crate) mod upload;

/// `{endpoint}/bigquery/v2/projects` without a trailing slash, the prefix of every URL that
/// [`jobs::JobClient`] and [`metadata::MetadataClient`] build. `configured` has already passed the
/// untrusted-endpoint checks in `ClientConfiguration::build`.
fn projects_prefix(configured: Option<&str>) -> Arc<str> {
    Arc::from(format!(
        "{}/bigquery/v2/projects",
        configured.unwrap_or(DEFAULT_ENDPOINT)
    ))
}

/// Escape a resource path while preserving its segment separators.
const RESOURCE_PATH_ESCAPE: &AsciiSet = &CONTROLS
    .add(b' ')
    .add(b'"')
    .add(b'#')
    .add(b'%')
    .add(b'&')
    .add(b'+')
    .add(b'<')
    .add(b'>')
    .add(b'?')
    .add(b'[')
    .add(b'\\')
    .add(b']')
    .add(b'^')
    .add(b'`')
    .add(b'{')
    .add(b'|')
    .add(b'}');

/// Escape a multi-segment resource path such as `projects/p/locations/l`, keeping each `/`.
///
/// Dot segments pass through unchanged, so the caller must already have rejected them.
pub(crate) fn escape_resource_path(value: &str) -> impl std::fmt::Display + '_ {
    utf8_percent_encode(value, RESOURCE_PATH_ESCAPE)
}

/// Only RFC 3986 unreserved characters pass through unchanged.
const URL_COMPONENT_ESCAPE: &AsciiSet = &NON_ALPHANUMERIC.remove(b'-').remove(b'.').remove(b'_').remove(b'~');

/// Escape one path segment or query value, including any `/` it contains.
pub(crate) fn escape_url_component(value: &str) -> impl std::fmt::Display + '_ {
    utf8_percent_encode(value, URL_COMPONENT_ESCAPE)
}

/// Appends the query parameter `name` to `url`, unless `value` is empty.
fn append_parameter(url: &mut String, name: &str, value: &str) {
    if !value.is_empty() {
        let separator = if url.contains('?') { '&' } else { '?' };
        write!(url, "{separator}{name}={}", escape_url_component(value)).expect("writing to a String cannot fail");
    }
}

#[cfg(test)]
mod tests {
    use super::{escape_resource_path, escape_url_component};

    #[test]
    fn an_escaped_value_cannot_reshape_its_url() {
        for (value, as_path, as_component) in [
            // A resource name is a path of segments; a component is one opaque value.
            (
                "projects/p/locations/eu",
                "projects/p/locations/eu",
                "projects%2Fp%2Flocations%2Feu",
            ),
            // Everything that could start a new query, fragment or parameter, whichever it is in.
            ("a?b", "a%3Fb", "a%3Fb"),
            ("a#b", "a%23b", "a%23b"),
            ("a&b", "a%26b", "a%26b"),
            ("a=b", "a=b", "a%3Db"),
            ("100%", "100%25", "100%25"),
            // A space and a `+`, which a form-encoded reader would otherwise read as each other.
            ("a b", "a%20b", "a%20b"),
            ("a+b", "a%2Bb", "a%2Bb"),
            // A BigQuery job or dataset name is written with these, and only a component has to
            // escape them: `project:location.job` survives a path unchanged.
            ("p:EU.job_1", "p:EU.job_1", "p%3AEU.job_1"),
            ("a,b;c@d", "a,b;c@d", "a%2Cb%3Bc%40d"),
            ("!$'()*", "!$'()*", "%21%24%27%28%29%2A"),
            // Delimiters no URL syntax gives a meaning, escaped by both so neither can be read as
            // one by a lenient parser.
            (
                "\"<>[\\]^`{|}",
                "%22%3C%3E%5B%5C%5D%5E%60%7B%7C%7D",
                "%22%3C%3E%5B%5C%5D%5E%60%7B%7C%7D",
            ),
            // Controls and everything non-ASCII, which neither set spells out and both encode.
            ("a\nb\tc", "a%0Ab%09c", "a%0Ab%09c"),
            ("dataset_é", "dataset_%C3%A9", "dataset_%C3%A9"),
            // The unreserved characters, which never need escaping and never get it.
            ("abcXYZ019-._~", "abcXYZ019-._~", "abcXYZ019-._~"),
            // Escaping leaves dots unchanged; resource validation rejects dot segments separately.
            ("../secret", "../secret", "..%2Fsecret"),
        ] {
            assert_eq!(escape_resource_path(value).to_string(), as_path, "path: {value}");
            assert_eq!(
                escape_url_component(value).to_string(),
                as_component,
                "component: {value}"
            );
        }
    }
}
