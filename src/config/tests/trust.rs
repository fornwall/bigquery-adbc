//! That every setting naming a credential destination is held to the rule in `config::endpoints`,
//! whose own tests cover the rule itself.

use futures_util::FutureExt as _;
use serde_json::{Value, json};

use super::*;
use crate::config::document::ambient_file_credentials;
use crate::test_support::credentials::authorized_user_json;
use crate::test_support::errors::{assert_failure, assert_message_omits};
use crate::test_support::http::capture_requests;

/// The auth library reads the principal from an impersonation URL, so this has the path it expects.
const EVIL_URL: &str = "https://evil.example/secret/serviceAccounts/sa:generateAccessToken?key=secret";
const IMPERSONATION: &str = "service_account_impersonation_url";

#[test]
fn exchange_urls_in_options_are_checked() {
    let user = |url: &str| user_authentication_via(url, false);
    let external = |url: &str| {
        settings(|config| {
            config.authentication_type = AuthenticationType::ExternalAccount;
            config.external_account.token_url = Some(Arc::from(url));
        })
    };
    let accounts = "https://accounts.google.com/o/oauth2/token";
    user(accounts).validate_endpoints().unwrap();
    for (mut settings, option) in [
        (user(EVIL_URL), "bigquery.auth.access_token_endpoint"),
        (external(EVIL_URL), "bigquery.auth.external_account.token_url"),
        (external(accounts), "bigquery.auth.external_account.token_url"),
    ] {
        // A trusted REST endpoint does not make another host trusted.
        settings
            .endpoints
            .set(ServiceEndpointKind::BigQuery, Some("https://evil.example"));
        let error = settings.validate_endpoints().unwrap_err();
        assert_failure(&error, Status::InvalidArguments, &[option, "would send a credential"]);
        assert_message_omits(&error, &["secret/", "key=", "client-secret", "refresh-token"]);
    }
}

fn service_account_document() -> Value {
    service_account_json("document@data-project.iam.gserviceaccount.com")
}

/// Accepted only as `source_credentials`.
fn workforce_user_document() -> Value {
    let mut document = authorized_user_json();
    document["type"] = "external_account_authorized_user".into();
    document["token_url"] = "https://sts.googleapis.com/v1/oauthtoken".into();
    document
}

/// Documents with each field that names a destination set to `url`, and how an error names it.
fn documents_sending_a_credential_to(url: &str) -> Vec<(String, Value)> {
    let mut documents = vec![(
        IMPERSONATION.to_owned(),
        with_field(impersonated_document(authorized_user_json()), IMPERSONATION, url),
    )];
    for (field, document) in [
        ("token_uri", authorized_user_json()),
        ("token_uri", service_account_document()),
        ("token_url", external_account_document()),
        (IMPERSONATION, external_account_document()),
    ] {
        documents.push((field.to_owned(), with_field(document, field, url)));
    }
    for (field, document) in [
        ("token_uri", authorized_user_json()),
        ("token_uri", service_account_document()),
        ("token_url", external_account_document()),
        ("token_url", workforce_user_document()),
        (IMPERSONATION, external_account_document()),
    ] {
        let document = impersonated_document(with_field(document, field, url));
        documents.push((format!("source_credentials.{field}"), document));
    }
    documents
}

#[test]
fn exchange_urls_in_a_document_are_checked() {
    let runtime = idle_runtime();
    let _guard = runtime.enter();
    for (field, document) in documents_sending_a_credential_to(EVIL_URL) {
        let (_file, modes) = in_both_credential_modes("document-destinations", &document);
        for mut settings in modes {
            settings
                .endpoints
                .set(ServiceEndpointKind::BigQuery, Some("https://evil.example"));
            let error = ClientConfiguration::build(&settings).unwrap_err();
            let named = format!("the {field} field");
            assert_failure(&error, Status::InvalidArguments, &[&named, "\"evil.example\""]);
            let secrets = ["secret/", "key=", "client-secret", "refresh-token", "PRIVATE KEY"];
            assert_message_omits(&error, &secrets);

            settings.allow_untrusted_endpoint = true;
            ClientConfiguration::build(&settings).unwrap_or_else(|error| panic!("{field}: {error}"));
        }
    }
    for (field, document) in documents_sending_a_credential_to("https://accounts.google.com/o/oauth2/token") {
        let outcome = ClientConfiguration::build(&json_credentials(&document));
        assert_eq!(outcome.is_ok(), field.ends_with("token_uri"), "{field}");
    }
    for (field, document) in documents_sending_a_credential_to("https://B\u{fc}/secret") {
        let mut settings = json_credentials(&document);
        settings.allow_untrusted_endpoint = true;
        let error = ClientConfiguration::build(&settings).unwrap_err();
        assert_failure(&error, Status::InvalidArguments, &[&format!("the {field} field")]);
        assert_message_omits(&error, &["secret"]);
    }
    let nested = with_field(authorized_user_json(), "token_uri", EVIL_URL);
    let nested = impersonated_document(impersonated_document(nested));
    let error = ClientConfiguration::build(&json_credentials(nested)).unwrap_err();
    let field = "source_credentials.source_credentials.token_uri";
    assert_failure(&error, Status::InvalidArguments, &[field]);
}

/// A `credential_source` is the identity provider, which supplies a token, so it can be anywhere.
#[test]
fn documents_as_google_issues_them_are_accepted() {
    let runtime = idle_runtime();
    let _guard = runtime.enter();
    let mut key = service_account_document();
    key["token_uri"] = "https://oauth2.googleapis.com/token".into();
    key["auth_uri"] = "https://accounts.google.com/o/oauth2/auth".into();
    key["client_x509_cert_url"] = "https://www.googleapis.com/robot/v1/metadata/x509/x".into();
    key["universe_domain"] = "googleapis.com".into();
    let mut documents = vec![
        key.clone(),
        authorized_user_json(),
        with_field(external_account_document(), IMPERSONATION, IMPERSONATION_URL),
        impersonated_document(key),
        impersonated_document(authorized_user_json()),
        impersonated_document(workforce_user_document()),
    ];
    for source in [
        json!({"file": "/var/run/secrets/token"}),
        json!({"url": "http://169.254.169.254/token?resource=x"}),
        json!({
            "url": "https://idp.corp.example/token",
            "headers": {"Metadata": "True"},
            "format": {"type": "json", "subject_token_field_name": "access_token"},
        }),
        json!({
            "environment_id": "aws1",
            "region_url": "http://169.254.169.254/latest/meta-data/placement/availability-zone",
            "url": "http://169.254.169.254/latest/meta-data/iam/security-credentials",
            "regional_cred_verification_url":
                "https://sts.{region}.amazonaws.com?Action=GetCallerIdentity&Version=2011-06-15",
            "imdsv2_session_token_url": "http://169.254.169.254/latest/api/token",
        }),
    ] {
        let document = with_field(external_account_document(), "credential_source", source);
        documents.extend([document.clone(), impersonated_document(document)]);
    }
    for document in documents {
        ClientConfiguration::build(&json_credentials(&document)).unwrap_or_else(|error| panic!("{document}: {error}"));
    }
}

/// The auth library would panic on such a host in a debug build.
#[test]
fn a_credential_source_url_needs_a_plain_host() {
    for field in [
        "url",
        "region_url",
        "regional_cred_verification_url",
        "imdsv2_session_token_url",
    ] {
        for url in ["https://B\u{fc}.example/secret", "https://B%C3%BC.example/secret"] {
            let mut source = json!({});
            source[field] = url.into();
            let document = with_field(external_account_document(), "credential_source", source);
            for (prefix, document) in [
                ("", document.clone()),
                ("source_credentials.", impersonated_document(document)),
            ] {
                let mut settings = json_credentials(&document);
                settings.allow_untrusted_endpoint = true;
                let error = ClientConfiguration::build(&settings).unwrap_err();
                let named = format!("the {prefix}credential_source.{field} field");
                assert_failure(&error, Status::InvalidArguments, &[&named, "Punycode"]);
                assert_message_omits(&error, &["secret"]);
            }
        }
    }
}

/// With `bigquery.impersonate.target_principal`, the auth library sends the source token to
/// `iamcredentials.{universe_domain}`. Without it, the field selects no destination.
#[test]
fn a_documents_universe_cannot_redirect_impersonation() {
    let runtime = idle_runtime();
    let _guard = runtime.enter();
    let universe = |domain: &str| with_field(service_account_document(), "universe_domain", domain);
    for (field, document, accepted) in [
        ("universe_domain", universe("googleapis.com"), true),
        ("universe_domain", universe("evil.example"), false),
        ("universe_domain", universe("evil.example/.googleapis.com"), false),
        ("universe_domain", universe("evil.example\\.googleapis.com"), false),
        ("universe_domain", universe("user@evil.example"), false),
        ("universe_domain", universe("evil.example#.googleapis.com"), false),
        (
            "source_credentials.universe_domain",
            impersonated_document(universe("evil.example")),
            false,
        ),
    ] {
        let mut settings = json_credentials(&document);
        // dbt sets the scopes on every connection, which does not ask for impersonation.
        settings.impersonation.scopes = vec![Arc::from("scope-one")];
        ClientConfiguration::build(&settings).unwrap_or_else(|error| panic!("{document}: {error}"));
        settings.impersonation.target_principal = Some(Arc::from("target@data-project.iam.gserviceaccount.com"));
        let outcome = ClientConfiguration::build(&settings);
        if accepted {
            outcome.unwrap();
        } else {
            let named = format!("the {field} field");
            assert_failure(&outcome.unwrap_err(), Status::InvalidArguments, &[&named]);
        }
    }
}

/// The default Storage endpoint is only for credentials of `googleapis.com`. An impersonation belongs
/// to another universe if its document or the source in it does.
#[test]
fn credentials_tell_their_universe() {
    const OTHER: &str = "apis.example";
    const DEFAULT: &str = "googleapis.com";

    let runtime = idle_runtime();
    let _guard = runtime.enter();
    let in_universe = |document: Value, universe: &str| with_field(document, "universe_domain", universe);
    let other_key = || in_universe(service_account_document(), OTHER);
    for (document, expected) in [
        (service_account_document(), DEFAULT),
        (impersonated_document(service_account_document()), DEFAULT),
        (other_key(), OTHER),
        (in_universe(external_account_document(), OTHER), OTHER),
        (impersonated_document(other_key()), OTHER),
        (
            impersonated_document(in_universe(external_account_document(), OTHER)),
            OTHER,
        ),
        (
            impersonated_document(in_universe(workforce_user_document(), OTHER)),
            OTHER,
        ),
        (in_universe(impersonated_document(other_key()), DEFAULT), OTHER),
        (
            in_universe(impersonated_document(service_account_document()), OTHER),
            OTHER,
        ),
    ] {
        let (file, modes) = in_both_credential_modes("universe", &document);
        let configured = modes.map(|settings| ClientConfiguration::build(&settings).unwrap().credentials);
        let (ambient, _) = ambient_file_credentials(&DatabaseConfig::default(), file.0.clone(), "the file").unwrap();
        for credentials in configured.into_iter().chain([ambient]) {
            let universe = credentials
                .universe_domain()
                .now_or_never()
                .expect("a universe needing no request");
            assert_eq!(universe.as_deref().unwrap_or(DEFAULT), expected, "{document}");
        }
    }
}

/// The machine's own credentials may name any destination; the same document is refused as an
/// option.
#[test]
fn ambient_documents_are_not_checked() {
    let runtime = idle_runtime();
    let _guard = runtime.enter();
    let document = with_field(authorized_user_json(), "token_uri", EVIL_URL).to_string();
    let file = TemporaryFile::new("ambient-document", &document);
    ambient_file_credentials(&DatabaseConfig::default(), file.0.clone(), "the file").unwrap();
    ClientConfiguration::build(&json_credentials(document)).unwrap_err();
}

#[test]
fn a_rest_endpoint_option_receives_the_credential() {
    let service_account = service_account_document().to_string();
    for endpoint_option in [
        "bigquery.endpoint",
        "adbc.bigquery.sql.endpoint",
        "adbc.bigquery.sql.api_endpoint",
    ] {
        for (authentication_type, credential_option, credential, expected) in [
            (
                "adbc.bigquery.sql.auth_type.temporary_access_token",
                "adbc.bigquery.sql.auth.access_token",
                "synthetic-token",
                "Bearer synthetic-token",
            ),
            (
                "adbc.bigquery.sql.auth_type.json_credential_string",
                "adbc.bigquery.sql.auth_credentials",
                service_account.as_str(),
                // A signed JWT.
                "Bearer ey",
            ),
        ] {
            let (endpoint, server) = capture_requests(vec![table_resource()]);
            read_table_schema(&[
                ("adbc.bigquery.sql.auth_type", authentication_type),
                (credential_option, credential),
                ("adbc.bigquery.sql.project_id", "data-project"),
                (endpoint_option, endpoint.as_str()),
            ]);
            let requests = server.served(1);
            assert_eq!(
                requests[0].path().split('?').next(),
                Some("/bigquery/v2/projects/data-project/datasets/dataset/tables/table")
            );
            assert!(requests[0].header("authorization").unwrap().starts_with(expected));
        }
    }
}
