//! The scopes sent by credentials configured through the driver and dbt's option aliases.

use base64::Engine as _;
use google_cloud_auth::credentials::CacheableResource;
use serde_json::{Value, json};

use super::*;
use crate::test_support::credentials::{authorized_user_json, service_account_json, token_grant};
use crate::test_support::http::capture_requests;

const DBT_SCOPES: &str = "https://www.googleapis.com/auth/bigquery,\
                        https://www.googleapis.com/auth/cloud-platform,\
                        https://www.googleapis.com/auth/drive,\
                        https://www.googleapis.com/auth/userinfo.email";
const CLOUD_SCOPE: &str = "https://www.googleapis.com/auth/cloud-platform";
const DRIVE_SCOPE: &str = "https://www.googleapis.com/auth/drive";
const ADC_CHILD: &str = "BIGQUERY_ADBC_SCOPE_TEST_CHILD";

/// Google refuses a refresh that names an ungranted scope, and dbt sends its scopes unasked, so a
/// user's credential document gets only explicit ones. dbt's fork of the Go driver does send dbt's
/// scopes with a refresh token configured through options, and so does this driver.
#[test]
fn user_refresh_requests_send_the_configured_scope_subset() {
    let runtime = crate::runtime::new_runtime().unwrap();
    let _guard = runtime.enter();
    for authentication_type in [
        BigQueryAuthenticationType::UserAuthentication,
        BigQueryAuthenticationType::JsonCredentialString,
        BigQueryAuthenticationType::JsonCredentialFile,
    ] {
        let options = authentication_type == BigQueryAuthenticationType::UserAuthentication;
        for (fallback, explicit, expected) in [
            ("", "", None),
            (DBT_SCOPES, "", options.then_some(DBT_SCOPES)),
            (DBT_SCOPES, DRIVE_SCOPE, Some(DRIVE_SCOPE)),
        ] {
            let (endpoint, server) = capture_requests(vec![token_grant("user-token")]);
            let mut document = authorized_user_json();
            document["token_uri"] = json!(endpoint);
            let (_file, [string, file]) = in_both_credential_modes("user-refresh-scopes", &document);
            let mut config = match authentication_type {
                BigQueryAuthenticationType::UserAuthentication => user_authentication_via(&endpoint, true),
                BigQueryAuthenticationType::JsonCredentialString => string,
                _ => file,
            };
            config.allow_untrusted_endpoint = true;
            config.scopes = explicit.split(',').filter(|s| !s.is_empty()).map(Arc::from).collect();
            config.impersonation.scopes = fallback.split(',').filter(|s| !s.is_empty()).map(Arc::from).collect();
            let configuration = ClientConfiguration::build(&config).unwrap();
            runtime
                .block_on(configuration.credentials.headers(http::Extensions::new()))
                .unwrap();
            let requests = server.served(1);
            assert_eq!(
                requests[0].body.get("scope").and_then(Value::as_str),
                expected.map(|scopes| scopes.replace(',', " ")).as_deref(),
            );
            assert!(requests[0].body.get("scopes").is_none());
        }
    }
}

/// Both places the auth library looks for an ADC file, each in a child process because ADC is
/// process-wide.
#[test]
fn user_adc_refresh_requests_send_only_explicit_scopes() {
    if let Some(path) = std::env::var_os(ADC_CHILD) {
        for (explicit, expected) in [("", None), (DRIVE_SCOPE, Some(DRIVE_SCOPE))] {
            let (endpoint, server) = capture_requests(vec![token_grant("user-token"), table_resource()]);
            let mut document = authorized_user_json();
            document["token_uri"] = json!(format!("{endpoint}/token"));
            std::fs::write(&path, document.to_string()).unwrap();
            read_table_schema(&[
                (
                    "adbc.bigquery.sql.auth_type",
                    "adbc.bigquery.sql.auth_type.auth_bigquery",
                ),
                ("adbc.bigquery.sql.project_id", "data-project"),
                ("adbc.bigquery.sql.api_endpoint", endpoint.as_str()),
                ("bigquery.allow_untrusted_endpoint", "true"),
                ("adbc.bigquery.sql.impersonate.scopes", DBT_SCOPES),
                ("bigquery.auth.scopes", explicit),
            ]);
            let requests = server.served(2);
            assert_eq!(requests[0].body.get("scope").and_then(Value::as_str), expected);
            assert_eq!(requests[1].header("authorization"), Some("Bearer user-token"));
        }
        return;
    }
    let (root, directory) = if cfg!(windows) {
        ("APPDATA", "gcloud")
    } else {
        ("HOME", ".config/gcloud")
    };
    let home = std::env::temp_dir().join(format!("bigquery-adbc-scope-home-{}", std::process::id()));
    let path = home.join(directory).join("application_default_credentials.json");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let outputs = [false, true].map(|from_variable| {
        let mut child = std::process::Command::new(std::env::current_exe().unwrap());
        child
            .args([
                "--exact",
                "config::tests::scopes::user_adc_refresh_requests_send_only_explicit_scopes",
            ])
            .env(ADC_CHILD, &path)
            .env_remove("GOOGLE_APPLICATION_CREDENTIALS")
            .env_remove("GOOGLE_CLOUD_QUOTA_PROJECT");
        if from_variable {
            child.env("GOOGLE_APPLICATION_CREDENTIALS", &path);
        } else {
            child.env(root, &home);
        }
        child.output().unwrap()
    });
    let _ = std::fs::remove_dir_all(&home);
    for output in outputs {
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{stdout}{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

/// Google's answer to an ungranted scope names neither the scope nor the option it came from, and
/// its body is redacted, so the error lists what was requested instead of faulting the credential.
#[test]
fn refused_scopes_are_named_in_place_of_the_credential_remedy() {
    let runtime = crate::runtime::new_runtime().unwrap();
    let _guard = runtime.enter();
    let failure = |scopes: &str| {
        // The refused credential is rebuilt once, which is refused again.
        let refusal = json!({"error": "invalid_scope", "error_description": "sentinel"});
        let (endpoint, server) = capture_requests(vec![(400, refusal); 2]);
        let mut config = user_authentication_via(&endpoint, true);
        config.impersonation.scopes = scopes.split(',').filter(|s| !s.is_empty()).map(Arc::from).collect();
        let credentials = ClientConfiguration::build(&config).unwrap().credentials;
        let source = runtime
            .block_on(credentials.headers(http::Extensions::new()))
            .unwrap_err();
        server.served(2);
        crate::error::google_error("query failed", google_cloud_gax::error::Error::authentication(source))
    };

    let refused = failure(DBT_SCOPES);
    assert_eq!(refused.status, Status::Unauthenticated);
    assert_eq!(
        refused.message,
        format!(
            "query failed: the token service refused the requested OAuth scopes (invalid_scope): {}; \
             set bigquery.auth.scopes, or bigquery.impersonate.scopes when that is unset, to scopes \
             the credentials were granted, or sign in again granting these",
            DBT_SCOPES.replace(',', ", ")
        )
    );

    // Without configured scopes there are none to name, so the credential's own remedy stands.
    let unscoped = failure("").message;
    assert!(
        unscoped.contains("the refresh token in bigquery.auth.refresh_token"),
        "{unscoped}"
    );
    assert!(!unscoped.contains("sentinel"), "{unscoped}");
}

fn signing_key() -> String {
    service_account_json("scope-test@data-project.iam.gserviceaccount.com").to_string()
}

/// Inspect the actual signed token. Checking only configured options would miss a builder that
/// accepts dbt's scope list but still mints its default token.
fn assert_jwt_scopes(authorization: &str, expected: &str) {
    let token = authorization.strip_prefix("Bearer ").unwrap();
    let payload = token.split('.').nth(1).expect("a signed JWT has a payload");
    let claims: Value = serde_json::from_slice(
        &base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(payload)
            .unwrap(),
    )
    .unwrap();
    let mut actual: Vec<_> = claims["scope"].as_str().unwrap().split(' ').collect();
    let mut expected: Vec<_> = expected.split(',').collect();
    actual.sort_unstable();
    expected.sort_unstable();
    assert_eq!(actual, expected);
}

fn assert_database_scopes(authentication_type: &str, credential: Option<&str>) {
    for (dbt_scopes, explicit_scopes, expected) in [
        ("", "", CLOUD_SCOPE),
        (DBT_SCOPES, "", DBT_SCOPES),
        (DBT_SCOPES, DRIVE_SCOPE, DRIVE_SCOPE),
    ] {
        let (endpoint, server) = capture_requests(vec![table_resource()]);
        let mut options = vec![
            ("adbc.bigquery.sql.auth_type", authentication_type),
            ("adbc.bigquery.sql.project_id", "data-project"),
            ("adbc.bigquery.sql.api_endpoint", endpoint.as_str()),
            ("bigquery.allow_untrusted_endpoint", "true"),
            ("adbc.bigquery.sql.impersonate.scopes", dbt_scopes),
            ("bigquery.auth.scopes", explicit_scopes),
        ];
        options.extend(credential.map(|credential| ("adbc.bigquery.sql.auth_credentials", credential)));
        read_table_schema(&options);
        let requests = server.served(1);
        assert_jwt_scopes(requests[0].header("authorization").unwrap(), expected);
    }
}

#[test]
fn dbt_scopes_reach_service_account_file_and_string_tokens() {
    let document = signing_key();
    let file = TemporaryFile::new("dbt-service-account-scopes", &document);
    for (authentication_type, credential) in [
        ("adbc.bigquery.sql.auth_type.json_credential_string", document.as_str()),
        ("adbc.bigquery.sql.auth_type.json_credential_file", file.path()),
    ] {
        assert_database_scopes(authentication_type, Some(credential));
    }
}

/// ADC is process-wide, so only a child process receives the synthetic credential environment.
#[test]
fn dbt_scopes_reach_service_account_adc_tokens() {
    if std::env::var_os(ADC_CHILD).is_some() {
        assert_database_scopes("adbc.bigquery.sql.auth_type.auth_bigquery", None);
        return;
    }
    let file = TemporaryFile::new("dbt-adc-scopes", signing_key());
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "config::tests::scopes::dbt_scopes_reach_service_account_adc_tokens",
        ])
        .env(ADC_CHILD, "1")
        .env("GOOGLE_APPLICATION_CREDENTIALS", file.path())
        .env_remove("GOOGLE_CLOUD_QUOTA_PROJECT")
        .status()
        .unwrap();
    assert!(status.success());
}

/// The source credential needs IAM access, even when the impersonated target only needs Drive.
/// Explicit base scopes can override the source default independently of the target's scopes.
#[test]
fn impersonation_target_scopes_do_not_restrict_source_tokens() {
    let runtime = crate::runtime::new_runtime().unwrap();
    let _guard = runtime.enter();
    for explicit in [None, Some("https://www.googleapis.com/auth/iam")] {
        let mut settings = json_credentials(signing_key());
        settings.impersonation.target_principal = Some(Arc::from("target@example.com"));
        settings.impersonation.scopes = vec![Arc::from(DRIVE_SCOPE)];
        settings.scopes = explicit.into_iter().map(Arc::from).collect();
        let (source, _) =
            crate::config::credentials::build_json_credentials(&settings, settings.credentials.as_deref().unwrap())
                .unwrap();
        let CacheableResource::New { data, .. } = runtime.block_on(source.headers(http::Extensions::new())).unwrap()
        else {
            panic!("expected fresh source headers")
        };
        assert_jwt_scopes(
            data[http::header::AUTHORIZATION].to_str().unwrap(),
            explicit.unwrap_or(CLOUD_SCOPE),
        );
    }
}

#[test]
fn dbt_scopes_do_not_modify_a_temporary_access_token() {
    let runtime = crate::runtime::new_runtime().unwrap();
    let _guard = runtime.enter();
    let mut settings = temporary_access_token("already-scoped-token");
    settings.impersonation.scopes = vec![Arc::from(DRIVE_SCOPE)];
    let configuration = ClientConfiguration::build(&settings).unwrap();
    let CacheableResource::New { data, .. } = runtime
        .block_on(configuration.credentials.headers(http::Extensions::new()))
        .unwrap()
    else {
        panic!("expected fresh token headers")
    };
    assert_eq!(data[http::header::AUTHORIZATION], "Bearer already-scoped-token");
}
