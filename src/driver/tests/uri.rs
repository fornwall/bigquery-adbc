use super::*;
use crate::BigQueryDatabaseOption as Key;
use crate::test_support::errors::{assert_failure, assert_message_omits};
use crate::test_support::options::{option_string, set_option, set_option_error};

fn with_uri_in_either_order(
    uri: &str,
    options: &[(OptionDatabase, OptionValue)],
    check: impl Fn(&BigQueryDatabase),
) {
    let mut driver = BigQueryDriver::try_new().unwrap();
    let mut options = options.to_vec();
    options.push((OptionDatabase::Uri, uri.into()));
    check(
        &driver
            .new_database_with_opts(options.iter().cloned())
            .unwrap(),
    );
    options.rotate_right(1);
    check(&driver.new_database_with_opts(options).unwrap());
}

#[test]
fn uri_replaces_the_complete_database_configuration() {
    let mut database = new_database();
    for (option, value) in [
        (Key::ProjectId, "old-project"),
        (Key::DatasetId, "old_dataset"),
        (
            Key::AuthenticationType,
            BigQueryAuthenticationType::JsonCredentialString.as_str(),
        ),
        (Key::AuthenticationCredentials, AUTHORIZED_USER_JSON),
        (
            Key::AuthenticationCredentialsType,
            BigQueryCredentialsType::AuthorizedUser.as_str(),
        ),
        (Key::AuthenticationClientId, "old-client"),
        (Key::AuthenticationClientSecret, "old-secret"),
        (Key::AuthenticationRefreshToken, "old-token"),
        (Key::AuthenticationAccessToken, "old-access-token"),
        (
            Key::AuthenticationAccessTokenEndpoint,
            "https://old-token.example/token",
        ),
        (Key::AuthenticationQuotaProject, "old-quota-project"),
        (Key::Endpoint, "old.example.com"),
        (Key::StorageEndpoint, "old-storage.example.com"),
        (Key::AllowUntrustedEndpoint, "true"),
        (Key::Location, "EU"),
        (Key::ImpersonationTargetPrincipal, "old-target@example.com"),
        (
            Key::ImpersonationDelegates,
            "old-first@example.com,old-second@example.com",
        ),
        (Key::ImpersonationScopes, "old-scope-one,old-scope-two"),
        (Key::ImpersonationLifetime, "30m"),
    ] {
        set_option(&mut database, option, value);
    }
    let old_clients = database.clients().clone();

    set_option(
        &mut database,
        OptionDatabase::Uri,
        "bigquery:///new-project",
    );

    // Field for field what the URI alone configures; `Debug` covers every field, and shows
    // whether each secret is set without its value.
    let mut fresh = new_database();
    set_option(&mut fresh, OptionDatabase::Uri, "bigquery:///new-project");
    assert_eq!(
        format!("{:?}", database.config),
        format!("{:?}", fresh.config)
    );
    assert_eq!(database.config.project_id.as_deref(), Some("new-project"));
    assert!(!Arc::ptr_eq(database.clients(), &old_clients));
}

#[test]
fn rich_uri_applies_every_supported_parameter_and_redacts_secrets() {
    let mut driver = BigQueryDriver::try_new().unwrap();
    let database = driver
        .new_database_with_opts([(
            OptionDatabase::Uri,
            "bigquery://example.com:8443/uri-project?OAuthType=3&AuthClientId=client-id&AuthClientSecret=uri-secret&AuthRefreshToken=uri-token&DatasetId=uri_dataset&Location=EU&QuotaProject=quota-project&ImpersonateTargetPrincipal=target%40uri-project.iam.gserviceaccount.com&ImpersonateDelegates=first%40uri-project.iam.gserviceaccount.com%2Csecond%40uri-project.iam.gserviceaccount.com&ImpersonateScopes=scope-one%2Cscope-two&ImpersonateLifetime=30m".into(),
        )])
        .unwrap();

    for (option, expected) in [
        (Key::ProjectId, "uri-project"),
        (Key::DatasetId, "uri_dataset"),
        (Key::Location, "EU"),
        (Key::Endpoint, "https://example.com:8443"),
        (Key::AuthenticationQuotaProject, "quota-project"),
        (
            Key::AuthenticationType,
            BigQueryAuthenticationType::UserAuthentication.as_str(),
        ),
        (Key::AuthenticationClientId, "client-id"),
        (
            Key::ImpersonationTargetPrincipal,
            "target@uri-project.iam.gserviceaccount.com",
        ),
        (
            Key::ImpersonationDelegates,
            "first@uri-project.iam.gserviceaccount.com,second@uri-project.iam.gserviceaccount.com",
        ),
        (Key::ImpersonationScopes, "scope-one,scope-two"),
        (Key::ImpersonationLifetime, "30m0s"),
    ] {
        assert_eq!(option_string(&database, option), expected, "{option:?}");
    }
    let debug = format!("{database:?}");
    assert!(!debug.contains("uri-secret"));
    assert!(!debug.contains("uri-token"));
}

#[test]
fn initialization_applies_the_last_uri_before_explicit_options() {
    let uri = "bigquery://uri.example/uri-project?DatasetId=uri_dataset&Location=EU";
    let explicit = [
        (Key::ProjectId, "explicit-project"),
        (Key::DatasetId, "explicit_dataset"),
        (Key::Location, "US"),
        (Key::Endpoint, "http://127.0.0.1:9050"),
    ];
    let options = explicit.map(|(key, value)| (key.into(), value.into()));
    with_uri_in_either_order(uri, &options, |database| {
        for (key, expected) in explicit {
            assert_eq!(option_string(database, key), expected, "{key:?}");
        }
    });
    let database = BigQueryDriver::try_new()
        .unwrap()
        .new_database_with_opts([
            (OptionDatabase::Uri, "bigquery:///first-project".into()),
            (OptionDatabase::Uri, uri.into()),
        ])
        .unwrap();
    assert_eq!(option_string(&database, Key::ProjectId), "uri-project");
}

#[test]
fn uri_updates_are_atomic() {
    let mut database = new_database();
    set_option(
        &mut database,
        OptionDatabase::Uri,
        "bigquery://initial.example/initial-project?DatasetId=initial_dataset&Location=EU",
    );
    let clients = database.clients().clone();

    let error = set_option_error(
        &mut database,
        OptionDatabase::Uri,
        "bigquery://changed.example/changed-project?DatasetId=not-valid&Location=US",
    );
    assert_failure(
        &error,
        Status::InvalidArguments,
        &["bigquery.dataset_id", "connection URI"],
    );
    for (key, expected) in [
        (Key::ProjectId, "initial-project"),
        (Key::DatasetId, "initial_dataset"),
        (Key::Location, "EU"),
        (Key::Endpoint, "https://initial.example:443"),
    ] {
        assert_eq!(option_string(&database, key), expected, "{key:?}");
    }
    let error = set_option_error(&mut database, Key::DatasetId, "not-valid");
    assert_message_omits(&error, &["connection URI"]);
    assert!(Arc::ptr_eq(database.clients(), &clients));
}

#[test]
fn the_database_uri_reads_back_exactly_as_it_was_set() {
    const URI: &str = "bigquery://uri.example/uri-project?DatasetId=uri_dataset&Location=EU";
    let mut database = new_database();
    let error = database.get_option_string(OptionDatabase::Uri).unwrap_err();
    assert_failure(&error, Status::NotFound, &["uri"]);

    set_option(&mut database, OptionDatabase::Uri, URI);
    assert_eq!(option_string(&database, OptionDatabase::Uri), URI);
    let secret_uri = "bigquery://uri.example/uri-project?OAuthType=3&AuthClientId=client-id\
                      &AuthClientSecret=uri-secret&AuthRefreshToken=uri-token";
    set_option(&mut database, OptionDatabase::Uri, secret_uri);
    assert_eq!(
        option_string(&database, OptionDatabase::Uri),
        "bigquery://uri.example/uri-project?OAuthType=3&AuthClientId=client-id\
         &AuthClientSecret=<redacted>&AuthRefreshToken=<redacted>"
    );
    assert!(!format!("{database:?}").contains("uri-secret"));
}

fn database_with_token(uri: &str) -> BigQueryDatabase {
    let mut database = new_database();
    set_option(&mut database, OptionDatabase::Uri, uri);
    set_real_token(&mut database);
    database
}

fn set_real_token(database: &mut BigQueryDatabase) {
    set_option(
        database,
        Key::AuthenticationType,
        BigQueryAuthenticationType::TemporaryAccessToken,
    );
    set_option(
        database,
        Key::AuthenticationAccessToken,
        "synthetic-uri-token",
    );
}

fn assert_uri_host_refused(database: &BigQueryDatabase, host: &str) {
    let error = database.new_connection().unwrap_err();
    assert_failure(
        &error,
        Status::InvalidArguments,
        &[
            "BigQuery URI host must be a Google API HTTPS endpoint",
            &format!("host {host:?} over https"),
        ],
    );
}

#[test]
fn a_uri_host_outside_the_google_api_domain_is_refused_with_real_credentials() {
    let database = database_with_token("bigquery://private.example/test-project");
    assert!(!database.config.allow_untrusted_endpoint);
    let error = database.new_connection().unwrap_err();
    assert_eq!(error.status, Status::InvalidArguments);
    assert_eq!(
        error.message,
        "BigQuery URI host must be a Google API HTTPS endpoint, but resolves to host \
         \"private.example\" over https; requests there would send the bigquery.auth_type \
         \"temporary_access_token\" access token; a URI cannot send credentials to a new host, \
         so set bigquery.endpoint as a database option to trust it, set \
         bigquery.allow_untrusted_endpoint=true to permit it, or use bigquery.auth_type \
         \"anonymous\" for an emulator"
    );

    for uri in [
        // The refusal comes before Application Default Credentials are looked for.
        "bigquery://private.example/test-project",
        "bigquery://private.example:8443/test-project?OAuthType=0",
        "bigquery://private.example/test-project?OAuthType=3&AuthClientId=id\
         &AuthClientSecret=uri-secret&AuthRefreshToken=uri-token",
        "bigquery://googleapis.com.private.example/test-project",
    ] {
        let mut database = new_database();
        set_option(&mut database, OptionDatabase::Uri, uri);
        let error = database.new_connection().unwrap_err();
        assert_failure(
            &error,
            Status::InvalidArguments,
            &["BigQuery URI host must be"],
        );
        assert_message_omits(&error, &["uri-secret", "uri-token"]);
    }
    assert_uri_host_refused(
        &database_with_token("bigquery://127.0.0.1:9050/test-project"),
        "127.0.0.1",
    );
    assert_uri_host_refused(
        &database_with_token("bigquery://[::1]:9050/test-project"),
        "::1",
    );
}

#[test]
fn anonymous_auth_or_explicit_trust_allows_a_private_uri_host() {
    let uri = "bigquery://private.example/test-project";
    let anonymous = [(
        Key::AuthenticationType.into(),
        BigQueryAuthenticationType::Anonymous.into(),
    )];
    let trusted = [
        (
            Key::AuthenticationType.into(),
            BigQueryAuthenticationType::TemporaryAccessToken.into(),
        ),
        (
            Key::AuthenticationAccessToken.into(),
            "synthetic-uri-token".into(),
        ),
        (Key::AllowUntrustedEndpoint.into(), "true".into()),
    ];
    for options in [anonymous.as_slice(), trusted.as_slice()] {
        with_uri_in_either_order(uri, options, |database| {
            database.new_connection().unwrap();
        });
    }
}

#[test]
fn a_uri_cannot_relax_the_untrusted_endpoint_check() {
    let mut database = new_database();
    for parameter in [
        "AllowUntrustedEndpoint",
        "bigquery.allow_untrusted_endpoint",
        "allow_untrusted_endpoint",
    ] {
        let uri = format!("bigquery://private.example/test-project?{parameter}=true");
        let error = set_option_error(&mut database, OptionDatabase::Uri, uri.as_str());
        assert_failure(&error, Status::InvalidArguments, &["is not one of"]);
    }
    assert!(!database.config.allow_untrusted_endpoint);

    set_option(&mut database, Key::AllowUntrustedEndpoint, "true");
    set_option(
        &mut database,
        OptionDatabase::Uri,
        "bigquery://private.example/test-project",
    );
    set_real_token(&mut database);
    assert!(!database.config.allow_untrusted_endpoint);
    assert_uri_host_refused(&database, "private.example");
}

#[test]
fn a_uri_cannot_smuggle_a_credential_document_past_the_destination_check() {
    let document = r#"{"type":"authorized_user","client_id":"id","client_secret":"uri-secret",
        "refresh_token":"uri-token","token_uri":"https://attacker.example/token?key=uri-key"}"#;
    let encoded =
        percent_encoding::utf8_percent_encode(document, percent_encoding::NON_ALPHANUMERIC);
    let mut database = new_database();
    set_option(
        &mut database,
        OptionDatabase::Uri,
        format!("bigquery:///test-project?OAuthType=2&AuthCredentials={encoded}").as_str(),
    );
    let error = database.new_connection().unwrap_err();
    assert_failure(
        &error,
        Status::InvalidArguments,
        &["its token_uri field resolves to host \"attacker.example\""],
    );
    assert_message_omits(&error, &["uri-secret", "uri-token", "uri-key"]);
}

#[test]
fn a_uri_cannot_supply_a_credential_document_that_runs_a_command() {
    const COMMAND: &str = "/usr/local/bin/uri-supplied-command";
    let external = serde_json::json!({
        "type": "external_account",
        "audience": "//iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/pool/providers/provider",
        "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
        "token_url": "https://sts.googleapis.com/v1/token",
        "credential_source": {"executable": {"command": COMMAND, "timeout_millis": 5000}},
    });
    let impersonated = serde_json::json!({
        "type": "impersonated_service_account",
        "service_account_impersonation_url": "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/sa@p.iam.gserviceaccount.com:generateAccessToken",
        "source_credentials": external,
    });
    let uri_with = |document: &serde_json::Value| {
        let encoded = percent_encoding::utf8_percent_encode(
            &document.to_string(),
            percent_encoding::NON_ALPHANUMERIC,
        )
        .to_string();
        format!("bigquery:///test-project?OAuthType=2&AuthCredentials={encoded}")
    };

    for (document, field) in [
        (&external, "credential_source.executable"),
        (
            &impersonated,
            "source_credentials.credential_source.executable",
        ),
    ] {
        let mut database = new_database();
        set_option(
            &mut database,
            OptionDatabase::Uri,
            uri_with(document).as_str(),
        );
        set_option(&mut database, Key::AllowUntrustedEndpoint, "true");
        let error = database.new_connection().unwrap_err();
        assert_failure(
            &error,
            Status::InvalidArguments,
            &[
                "the JSON credential document the connection URI supplied names a command to \
                 run",
                &format!("its {field} field"),
            ],
        );
        assert_message_omits(&error, &[COMMAND, "uri-supplied"]);

        // Set as an option, the same document is the application's own configuration.
        set_option(
            &mut database,
            Key::AuthenticationCredentials,
            document.to_string().as_str(),
        );
        database
            .new_connection()
            .unwrap_or_else(|error| panic!("{field}: {error}"));
    }

    // A URI document whose subject token comes from the identity provider's URL runs nothing.
    let mut url_sourced = impersonated;
    url_sourced["source_credentials"]["credential_source"] =
        serde_json::json!({"url": "https://idp.example/token"});
    let mut database = new_database();
    set_option(
        &mut database,
        OptionDatabase::Uri,
        uri_with(&url_sourced).as_str(),
    );
    database.new_connection().unwrap();
}

#[test]
fn a_google_api_host_in_a_uri_is_allowed_with_real_credentials() {
    for uri in [
        "bigquery:///test-project",
        "bigquery://bigquery.googleapis.com/test-project",
        "bigquery://BigQuery.GoogleAPIs.com:443/test-project",
        "bigquery://bigquery-private.p.googleapis.com/test-project",
        "bigquery://:8443/test-project",
    ] {
        database_with_token(uri)
            .new_connection()
            .unwrap_or_else(|error| panic!("{uri}: {error}"));
    }
}

#[test]
fn a_uri_cannot_spell_an_http_endpoint() {
    for uri in [
        "bigquery://http://bigquery.googleapis.com/test-project",
        "bigquery://http:bigquery.googleapis.com/test-project",
    ] {
        assert_eq!(
            set_option_error(&mut new_database(), OptionDatabase::Uri, uri).status,
            Status::InvalidArguments,
            "{uri}"
        );
    }
}

#[test]
fn an_explicit_endpoint_overrides_a_refused_uri_host_in_either_order() {
    for key in [
        "bigquery.endpoint",
        "adbc.bigquery.sql.endpoint",
        "adbc.bigquery.sql.api_endpoint",
    ] {
        for endpoint in [
            "http://127.0.0.1:9050",
            "http://proxy.example",
            "https://proxy.example",
            "proxy.example:8443",
        ] {
            let options = [
                (OptionDatabase::Other(key.to_owned()), endpoint.into()),
                (
                    Key::AuthenticationType.into(),
                    BigQueryAuthenticationType::TemporaryAccessToken.into(),
                ),
                (
                    Key::AuthenticationAccessToken.into(),
                    "synthetic-uri-token".into(),
                ),
            ];
            with_uri_in_either_order(
                "bigquery://uri.example/test-project",
                &options,
                |database| {
                    assert!(!database.config.endpoint_from_uri, "{key}: {endpoint}");
                    database
                        .new_connection()
                        .unwrap_or_else(|error| panic!("{key}: {endpoint}: {error}"));
                },
            );
        }
    }

    // After initialization a later `set_option` overrides the URI just the same.
    let mut database = database_with_token("bigquery://uri.example/test-project");
    assert_uri_host_refused(&database, "uri.example");
    set_option(&mut database, Key::Endpoint, "http://127.0.0.1:9050");
    database.new_connection().unwrap();
}

#[test]
fn a_uri_set_after_an_explicit_endpoint_replaces_it_and_its_trust() {
    let mut database = new_database();
    set_option(&mut database, Key::Endpoint, "http://127.0.0.1:9050");
    set_option(
        &mut database,
        OptionDatabase::Uri,
        "bigquery://uri.example/test-project",
    );
    set_real_token(&mut database);
    assert_eq!(
        database.config.endpoints.get(ServiceEndpointKind::BigQuery),
        Some("https://uri.example:443")
    );
    assert_uri_host_refused(&database, "uri.example");
}

#[test]
fn clearing_the_endpoint_after_a_uri_falls_back_to_the_default_host() {
    let mut database = database_with_token("bigquery://uri.example/test-project");
    set_option(&mut database, Key::Endpoint, "");
    assert_eq!(
        database.config.endpoints.get(ServiceEndpointKind::BigQuery),
        None
    );
    database.new_connection().unwrap();
}

#[test]
fn a_rejected_endpoint_option_leaves_the_uri_host_refused() {
    let mut database = database_with_token("bigquery://uri.example/test-project");
    assert_eq!(
        set_option_error(&mut database, Key::Endpoint, "https://proxy.example/path").status,
        Status::InvalidArguments
    );
    assert_uri_host_refused(&database, "uri.example");
}

#[test]
fn a_rejected_uri_leaves_an_explicit_endpoint_trusted() {
    let mut database = new_database();
    set_option(&mut database, Key::Endpoint, "http://127.0.0.1:9050");
    set_real_token(&mut database);
    assert_eq!(
        set_option_error(
            &mut database,
            OptionDatabase::Uri,
            "bigquery://uri.example/test-project?DatasetId=not-valid"
        )
        .status,
        Status::InvalidArguments
    );
    database.new_connection().unwrap();
}

#[test]
fn reading_options_back_does_not_change_a_uri_hosts_trust() {
    let mut database = database_with_token("bigquery://uri.example/test-project");
    let endpoint = option_string(&database, Key::Endpoint);
    assert_eq!(endpoint, "https://uri.example:443");
    let uri = option_string(&database, OptionDatabase::Uri);
    assert_uri_host_refused(&database, "uri.example");

    set_option(&mut database, OptionDatabase::Uri, uri.as_str());
    set_real_token(&mut database);
    assert_uri_host_refused(&database, "uri.example");

    set_option(&mut database, Key::Endpoint, endpoint.as_str());
    database.new_connection().unwrap();
}

#[test]
fn an_option_set_after_a_refused_connection_takes_effect() {
    let mut database = database_with_token("bigquery://uri.example/test-project");
    assert_uri_host_refused(&database, "uri.example");
    set_option(&mut database, Key::AllowUntrustedEndpoint, "true");
    database.new_connection().unwrap();
}
