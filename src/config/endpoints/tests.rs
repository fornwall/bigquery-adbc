use adbc_core::error::Status;

use super::{Receiver, ServiceEndpointKind, ServiceEndpoints, normalize_endpoint};
use crate::config::DatabaseConfig;
use crate::options::{AuthenticationType, BigQueryStatementOption};
use crate::test_support::errors::{assert_failure, assert_message_omits};

/// The whole rule, for one URL at a time: who may receive a credential there without
/// `bigquery.allow_untrusted_endpoint`, or else the host and scheme of the refusal.
#[test]
fn credentials_go_only_to_trusted_destinations() {
    let strict = DatabaseConfig::default();
    let permissive = DatabaseConfig {
        allow_untrusted_endpoint: true,
        ..Default::default()
    };
    let receivers = [Receiver::GoogleApi, Receiver::OAuthTokenEndpoint];
    for (url, trusted_by, host, scheme) in [
        ("https://googleapis.com", &receivers[..], "", ""),
        ("https://oauth2.googleapis.com/token", &receivers, "", ""),
        ("https://OAuth2.GoogleAPIs.COM/token", &receivers, "", ""),
        ("https://sts.eu.rep.googleapis.com:8443/v1/token", &receivers, "", ""),
        ("https://googleapis.com./token", &receivers, "", ""),
        // Only the host has to be ASCII.
        ("https://googleapis.com/t\u{f6}ken?x=%C3%A9", &receivers, "", ""),
        (
            "https://accounts.google.com/o/oauth2/token",
            &receivers[1..],
            "accounts.google.com",
            "https",
        ),
        (
            "https://accounts.google.com./o/oauth2/token",
            &receivers[1..],
            "accounts.google.com.",
            "https",
        ),
        ("http://accounts.google.com/token", &[], "accounts.google.com", "http"),
        (
            "https://myaccount.google.com/token",
            &[],
            "myaccount.google.com",
            "https",
        ),
        (
            "https://accounts.google.com.evil.example",
            &[],
            "accounts.google.com.evil.example",
            "https",
        ),
        (
            "http://oauth2.googleapis.com/token",
            &[],
            "oauth2.googleapis.com",
            "http",
        ),
        (
            "https://googleapis.com.evil.example/secret?key=secret",
            &[],
            "googleapis.com.evil.example",
            "https",
        ),
        ("https://notgoogleapis.com", &[], "notgoogleapis.com", "https"),
        // The HTTP client ends a host at a backslash.
        (
            "https://evil.example\\.googleapis.com/token",
            &[],
            "evil.example",
            "https",
        ),
        (
            "https://xn--bcher-kva.example/token",
            &[],
            "xn--bcher-kva.example",
            "https",
        ),
        ("http://127.0.0.1:9050/token", &[], "127.0.0.1", "http"),
    ] {
        for receiver in receivers {
            permissive.check_destination("setting", url, receiver).unwrap();
            let outcome = strict.check_destination("setting", url, receiver);
            if trusted_by.contains(&receiver) {
                outcome.unwrap_or_else(|error| panic!("{url}: {error}"));
                continue;
            }
            let error = outcome.unwrap_err();
            let destination = format!("to host {host:?} over {scheme}");
            let facts = [
                "setting would send a credential",
                &destination,
                "bigquery.allow_untrusted_endpoint=true",
            ];
            assert_failure(&error, Status::InvalidArguments, &facts);
            assert_message_omits(&error, &["secret"]);
            assert_eq!(error.message.contains("in cleartext"), scheme == "http", "{url}");
        }
    }
}

/// `bigquery.allow_untrusted_endpoint` is about hosts, so a URL without a clear one stays refused.
/// The non-ASCII hosts after an upper-case letter would panic a debug build's URL parser.
#[test]
fn a_destination_must_name_its_host_plainly() {
    for url in [
        "",
        "secret",
        "/secret",
        "ftp://oauth2.googleapis.com/secret",
        "https://user:secret@oauth2.googleapis.com/token",
        "https://secret@oauth2.googleapis.com/token",
        "https://@oauth2.googleapis.com/secret",
        "https://:@oauth2.googleapis.com/secret",
        "https:@oauth2.googleapis.com/secret",
        "https:\\\\@oauth2.googleapis.com/secret",
        "https://oauth2.googleapis.com/token#secret",
        "https://oauth2.googleapis.com/ secret",
        "https://\u{ff4f}\u{ff41}uth2.googleapis.com/secret",
        "https://B\u{fc}cher.example/secret",
        "HTTPS:B\u{fc}/secret",
        "https:\\\\B\u{fc}/secret",
        "https:/\t/B\u{fc}/secret",
        "https://B%C3%BC.example/secret",
        "https://%6Fauth2.googleapis.com/secret",
        "https://secret,oauth2.googleapis.com/token",
        "https://{secret}.googleapis.com/token",
    ] {
        for allow_untrusted_endpoint in [false, true] {
            let settings = DatabaseConfig {
                allow_untrusted_endpoint,
                ..Default::default()
            };
            let error = settings
                .check_destination("setting", url, Receiver::GoogleApi)
                .unwrap_err();
            assert_failure(&error, Status::InvalidArguments, &["setting must name", "not echoed"]);
            assert_message_omits(&error, &["secret"]);
        }
    }
}

/// Trusting a REST endpoint trusts no other service, and the host of a URI is not trusted at all.
#[test]
fn only_the_rest_endpoint_option_trusts_its_own_host() {
    for endpoint in ["https://private.example", "http://127.0.0.1:9050"] {
        for kind in ServiceEndpointKind::ALL {
            let mut settings = DatabaseConfig::default();
            settings
                .endpoints
                .set(ServiceEndpointKind::BigQuery, Some("http://proxy.example"));
            settings.endpoints.set(kind, Some(endpoint));
            if kind == ServiceEndpointKind::BigQuery {
                settings.validate_endpoints().unwrap();
                settings.endpoint_from_uri = true;
            }
            let error = settings.validate_endpoints().unwrap_err();
            let setting = if kind == ServiceEndpointKind::BigQuery {
                "the host of the BigQuery URI"
            } else {
                kind.option().as_str()
            };
            assert_failure(&error, Status::InvalidArguments, &[setting, "\"anonymous\""]);

            let anonymous = DatabaseConfig {
                authentication_type: AuthenticationType::Anonymous,
                ..settings.clone()
            };
            anonymous.validate_endpoints().unwrap();
            settings.allow_untrusted_endpoint = true;
            settings.validate_endpoints().unwrap();
        }
    }
}

#[test]
fn endpoints_are_normalized() {
    for (value, expected) in [
        ("bigquery.googleapis.com", "https://bigquery.googleapis.com"),
        (
            "HTTPS://BigQuery.googleapis.com:443/",
            "https://bigquery.googleapis.com",
        ),
        ("http://localhost:9050//", "http://localhost:9050"),
        ("localhost:9050", "https://localhost:9050"),
        ("my_host", "https://my_host"),
        ("xn--bcher-kva.example", "https://xn--bcher-kva.example"),
        ("127.0.0.1:9050", "https://127.0.0.1:9050"),
        ("[::1]:9050", "https://[::1]:9050"),
    ] {
        assert_eq!(normalize_endpoint(value).as_deref(), Some(expected), "{value}");
    }
    for value in [
        "",
        "/",
        "ftp://localhost",
        "https://",
        "https:localhost",
        ":9050",
        "localhost:0",
        "localhost:99999",
        "localhost:port",
        "user@localhost",
        "@localhost",
        "localhost/path",
        "localhost\\path",
        "localhost?query",
        "localhost#fragment",
        "local host",
        "B\u{fc}",
        "::1",
        "[1234]",
        "[::1",
        // The URL parser accepts these hosts.
        "{}",
        "\"x\"",
        "a,b",
        ";;",
        "+5",
        "x;y:80",
        "`ds`.`t`",
        "table$20260131",
        "http://{}",
        "https://a,b/",
    ] {
        assert_eq!(normalize_endpoint(value), None, "{value}");
    }
}

#[test]
fn a_region_cannot_select_a_host_outside_google() {
    let key = BigQueryStatementOption::DataprocComputeRegion;
    let mut endpoints = ServiceEndpoints::default();
    assert_eq!(
        endpoints.dataproc("us-central1", key).unwrap(),
        "https://us-central1-dataproc.googleapis.com"
    );
    assert_eq!(
        endpoints.vertex("europe-west4", key).unwrap(),
        "https://europe-west4-aiplatform.googleapis.com"
    );
    for region in [
        "attacker.example\\",
        "attacker.example\\?",
        "attacker.example/",
        "user@attacker.example\\",
        "B\u{fc}",
        "us,central1",
    ] {
        let error = endpoints.dataproc(region, key).unwrap_err();
        assert_failure(&error, Status::InvalidArguments, &[key.as_str()]);
    }
    endpoints.set(ServiceEndpointKind::Dataproc, Some("http://127.0.0.1:9"));
    assert_eq!(endpoints.dataproc("us-central1", key).unwrap(), "http://127.0.0.1:9");
}
