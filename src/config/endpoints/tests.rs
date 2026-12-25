use adbc_core::error::Status;

use super::*;
use crate::test_support::errors::{assert_failure, assert_message, assert_message_omits};

/// The whole rule, for one URL at a time: which lists of hosts allow it, or else the host and
/// scheme of the refusal.
#[test]
fn credentials_go_only_to_trusted_destinations() {
    let strict = DatabaseConfig::default();
    let permissive = DatabaseConfig {
        allow_untrusted_endpoint: true,
        ..Default::default()
    };
    let lists = [GOOGLE_APIS, OAUTH, ANY_HOST];
    let hosts = [
        "on googleapis.com;",
        "on googleapis.com or accounts.google.com;",
        "on any host;",
    ];
    for (url, trusted_by, host, scheme) in [
        ("https://googleapis.com", &lists[..], "", ""),
        ("https://oauth2.googleapis.com/token", &lists, "", ""),
        ("https://OAuth2.GoogleAPIs.COM/token", &lists, "", ""),
        ("https://sts.eu.rep.googleapis.com:8443/v1/token", &lists, "", ""),
        ("https://googleapis.com./token", &lists, "", ""),
        // Only the host has to be ASCII.
        ("https://googleapis.com/t\u{f6}ken?x=%C3%A9", &lists, "", ""),
        (
            "https://accounts.google.com/token",
            &lists[1..],
            "accounts.google.com",
            "https",
        ),
        (
            "https://accounts.google.com./token",
            &lists[1..],
            "accounts.google.com.",
            "https",
        ),
        (
            "https://evil.accounts.google.com",
            &lists[2..],
            "evil.accounts.google.com",
            "https",
        ),
        (
            "https://myaccount.google.com",
            &lists[2..],
            "myaccount.google.com",
            "https",
        ),
        (
            "https://accounts.google.com.evil.example",
            &lists[2..],
            "accounts.google.com.evil.example",
            "https",
        ),
        (
            "https://googleapis.com.evil.example/secret?key=secret",
            &lists[2..],
            "googleapis.com.evil.example",
            "https",
        ),
        ("https://notgoogleapis.com", &lists[2..], "notgoogleapis.com", "https"),
        // The HTTP client ends a host at a backslash.
        (
            "https://evil.example\\.googleapis.com/token",
            &lists[2..],
            "evil.example",
            "https",
        ),
        (
            "https://xn--bcher-kva.example/token",
            &lists[2..],
            "xn--bcher-kva.example",
            "https",
        ),
        ("http://accounts.google.com/token", &[], "accounts.google.com", "http"),
        (
            "http://oauth2.googleapis.com/token",
            &[],
            "oauth2.googleapis.com",
            "http",
        ),
        ("http://127.0.0.1:9050/token", &[], "127.0.0.1", "http"),
    ] {
        for (list, hosts) in lists.into_iter().zip(hosts) {
            permissive.check_destination("setting", url, list).unwrap();
            let outcome = strict.check_destination("setting", url, list);
            if trusted_by.contains(&list) {
                outcome.unwrap_or_else(|error| panic!("{url}: {error}"));
                continue;
            }
            let error = outcome.unwrap_err();
            let destination = format!("to host {host:?} over {scheme}");
            let facts = [
                "setting would send a credential",
                &destination,
                hosts,
                "bigquery.allow_untrusted_endpoint=true",
            ];
            assert_failure(&error, Status::InvalidArguments, &facts);
            assert_message_omits(&error, &["secret"]);
            assert_eq!(error.message.contains("in cleartext"), scheme == "http", "{url}");
        }
    }
}

/// Cloud Storage gives the owner of a bucket a name to choose below `googleapis.com`.
#[test]
fn an_exchange_goes_only_to_its_service() {
    let settings = DatabaseConfig::default();
    for (name, accepted) in [
        ("SERVICE", true),
        ("SERVICE.mtls", true),
        ("us-east1-SERVICE", true),
        ("us-east1.SERVICE", true),
        ("SERVICE.us-east1.rep", true),
        ("SERVICE-endpoint.p", true),
        ("storage", false),
        ("OTHER", false),
        ("SERVICE.storage", false),
        ("bucket-SERVICE.storage", false),
        ("SERVICE-bucket.storage", false),
        ("SERVICE.storage.us-east1.rep", false),
        ("SERVICE.OTHER.p", false),
        ("fakeSERVICE", false),
        ("SERVICEfake.p", false),
        ("", false),
    ] {
        for (hosts, service, other) in [
            (STS, "sts", "iamcredentials"),
            (IAM_CREDENTIALS, "iamcredentials", "sts"),
        ] {
            let name = name.replace("SERVICE", service).replace("OTHER", other);
            let url = format!("https://{name}.googleapis.com/v1/token");
            let outcome = settings.check_destination("setting", &url, hosts);
            assert_eq!(outcome.is_ok(), accepted, "{url}");
            if let Err(error) = outcome {
                assert_failure(
                    &error,
                    Status::InvalidArguments,
                    &[&format!("on {service}.googleapis.com;")],
                );
            }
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
            let error = settings.check_destination("setting", url, ANY_HOST).unwrap_err();
            assert_failure(&error, Status::InvalidArguments, &["setting must name", "not echoed"]);
            assert_message_omits(&error, &["secret"]);
        }
    }
}

/// Trusting a REST endpoint trusts no other service or exchange, and the host of a URI is not trusted
/// at all.
#[test]
fn only_the_rest_endpoint_option_trusts_its_own_host() {
    const TOKEN_URL: &str = "bigquery.auth.external_account.token_url";
    const REQUEST_URL: &str = "bigquery.auth.external_account.request_url";
    type Set = fn(&mut DatabaseConfig, &str);
    let settings: [(Set, &str); 8] = [
        (
            |config, _| config.endpoint_from_uri = true,
            "the host of the BigQuery URI",
        ),
        (
            |config, url| config.endpoints.storage = Some(url.into()),
            "bigquery.storage_endpoint",
        ),
        (
            |config, url| config.endpoints.gcs = Some(url.into()),
            "bigquery.gcs_endpoint",
        ),
        (
            |config, url| config.endpoints.dataproc = Some(url.into()),
            "bigquery.dataproc_endpoint",
        ),
        (
            |config, url| config.endpoints.vertex = Some(url.into()),
            "bigquery.vertex_endpoint",
        ),
        (
            |config, url| config.user_authentication.access_token_endpoint = Some(url.into()),
            "bigquery.auth.access_token_endpoint",
        ),
        (
            |config, url| config.external_account.token_url = Some(url.into()),
            TOKEN_URL,
        ),
        (
            |config, url| config.external_account.request_url = Some(url.into()),
            REQUEST_URL,
        ),
    ];
    for url in ["https://private.example", "http://127.0.0.1:9050"] {
        for (set, setting) in settings {
            let mut config = DatabaseConfig::default();
            config.endpoints.bigquery = Some(url.into());
            config.validate_destinations().unwrap();
            set(&mut config, url);
            if setting == REQUEST_URL && url.starts_with("https") {
                config.validate_destinations().unwrap();
                continue;
            }
            let error = config.validate_destinations().unwrap_err();
            assert_failure(&error, Status::InvalidArguments, &[setting]);
            // The options of an exchange are refused with it.
            let exchange = setting.starts_with("bigquery.auth.");
            assert_ne!(error.message.contains("\"anonymous\""), exchange, "{}", error.message);

            let mut anonymous = config.clone();
            anonymous.authentication_type = AuthenticationType::Anonymous;
            anonymous.validate_destinations().unwrap();
            config.allow_untrusted_endpoint = true;
            config.validate_destinations().unwrap();
        }
    }
    // An exchange that may be on `accounts.google.com`, and one that may not.
    let accounts = "https://accounts.google.com/o/oauth2/token";
    let mut config = DatabaseConfig::default();
    config.user_authentication.access_token_endpoint = Some(accounts.into());
    config.validate_destinations().unwrap();
    config.external_account.token_url = Some(accounts.into());
    assert_message(&config.validate_destinations().unwrap_err(), &[TOKEN_URL]);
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
    endpoints.dataproc = Some("http://127.0.0.1:9".into());
    assert_eq!(endpoints.dataproc("us-central1", key).unwrap(), "http://127.0.0.1:9");
}
