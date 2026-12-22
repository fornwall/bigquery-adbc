//! The scopes that credentials configured through the driver and dbt's option aliases ask for.

use base64::Engine as _;
use serde_json::Value;

use super::*;
use crate::config::credentials::base_credentials;
use crate::config::document::ambient_file_credentials;
use crate::test_support::credentials::{authorized_user_json, headers, token_grant};
use crate::test_support::errors::assert_failure;
use crate::test_support::http::capture_requests;

const DBT_SCOPES: &str = "https://www.googleapis.com/auth/bigquery,\
                        https://www.googleapis.com/auth/cloud-platform,\
                        https://www.googleapis.com/auth/drive,\
                        https://www.googleapis.com/auth/userinfo.email";
const CLOUD_SCOPE: &str = "https://www.googleapis.com/auth/cloud-platform";
const DRIVE_SCOPE: &str = "https://www.googleapis.com/auth/drive";

fn list(scopes: &str) -> Vec<Arc<str>> {
    scopes
        .split(',')
        .filter(|scope| !scope.is_empty())
        .map(Arc::from)
        .collect()
}

/// Google refuses a refresh that names an ungranted scope, and dbt sends its scopes unasked, so a
/// user's credential document, the machine's own too, gets only explicit ones. With a refresh token
/// set through options they are sent, as dbt's own driver sends them.
#[test]
fn user_refreshes_send_the_configured_scopes() {
    let runtime = crate::runtime::new_runtime().unwrap();
    let _guard = runtime.enter();
    for mode in ["options", "document", "ambient"] {
        for (fallback, explicit, expected) in [
            ("", "", None),
            (DBT_SCOPES, "", (mode == "options").then_some(DBT_SCOPES)),
            (DBT_SCOPES, DRIVE_SCOPE, Some(DRIVE_SCOPE)),
        ] {
            let (endpoint, server) = capture_requests(vec![token_grant("user-token")]);
            let document = with_field(authorized_user_json(), "token_uri", endpoint.as_str());
            let mut config = match mode {
                "options" => user_authentication_via(&endpoint, true),
                "document" => json_credentials(&document),
                _ => DatabaseConfig::default(),
            };
            config.allow_untrusted_endpoint = true;
            config.scopes = list(explicit);
            config.impersonation.scopes = list(fallback);
            let credentials = if mode == "ambient" {
                let file = TemporaryFile::new("user-refresh-scopes", document.to_string());
                ambient_file_credentials(&config, file.0.clone(), "the file").unwrap().0
            } else {
                ClientConfiguration::build(&config).unwrap().credentials
            };
            runtime.block_on(headers(&credentials)).unwrap();
            assert_eq!(
                server.served(1)[0].body.get("scope").and_then(Value::as_str),
                expected.map(|scopes| scopes.replace(',', " ")).as_deref(),
                "{mode}"
            );
        }
    }
}

/// Google's answer to an ungranted scope names neither the scope nor the option it came from.
#[test]
fn refused_scopes_are_named() {
    let runtime = crate::runtime::new_runtime().unwrap();
    let _guard = runtime.enter();
    // The refused credential is rebuilt once, which is refused again.
    let refusal = serde_json::json!({"error": "invalid_scope"});
    let (endpoint, server) = capture_requests(vec![(400, refusal); 2]);
    let mut config = user_authentication_via(&endpoint, true);
    config.impersonation.scopes = list(DBT_SCOPES);
    let credentials = ClientConfiguration::build(&config).unwrap().credentials;
    let source = runtime.block_on(headers(&credentials)).unwrap_err();
    let error = crate::error::credentials_error("query failed", &source);
    assert_failure(&error, Status::Unauthenticated, &[&DBT_SCOPES.replace(',', ", ")]);
    server.served(2);
}

/// Inspect the actual signed token. Checking only configured options would miss a builder that
/// accepts dbt's scope list but still mints its default token.
fn assert_jwt_scopes(authorization: &str, expected: &str) {
    let token = authorization.strip_prefix("Bearer ").unwrap();
    let payload = token.split('.').nth(1).expect("a signed JWT has a payload");
    let claims = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload)
        .unwrap();
    let claims: Value = serde_json::from_slice(&claims).unwrap();
    assert_eq!(claims["scope"], expected.replace(',', " "));
}

#[test]
fn service_account_tokens_have_the_configured_scopes() {
    let document = service_account_json("scope-test@data-project.iam.gserviceaccount.com").to_string();
    for (dbt_scopes, explicit_scopes, expected) in [
        ("", "", CLOUD_SCOPE),
        (DBT_SCOPES, "", DBT_SCOPES),
        (DBT_SCOPES, DRIVE_SCOPE, DRIVE_SCOPE),
    ] {
        let (endpoint, server) = capture_requests(vec![table_resource()]);
        read_table_schema(&[
            (
                "adbc.bigquery.sql.auth_type",
                "adbc.bigquery.sql.auth_type.json_credential_string",
            ),
            ("adbc.bigquery.sql.auth_credentials", &document),
            ("adbc.bigquery.sql.project_id", "data-project"),
            ("adbc.bigquery.sql.api_endpoint", &endpoint),
            ("adbc.bigquery.sql.impersonate.scopes", dbt_scopes),
            ("bigquery.auth.scopes", explicit_scopes),
        ]);
        let requests = server.served(1);
        assert_jwt_scopes(requests[0].header("authorization").unwrap(), expected);
    }
}

/// The source credential needs IAM access, even when the impersonated target only needs Drive.
/// Explicit base scopes can override the source default independently of the target's scopes.
#[test]
fn target_scopes_do_not_restrict_the_source_token() {
    let runtime = crate::runtime::new_runtime().unwrap();
    let _guard = runtime.enter();
    for (explicit, expected) in [("", CLOUD_SCOPE), (DBT_SCOPES, DBT_SCOPES)] {
        let mut settings = json_credentials(service_account_json("scope-test@data-project.iam.gserviceaccount.com"));
        settings.impersonation.target_principal = Some("target@example.com".into());
        settings.impersonation.scopes = list(DRIVE_SCOPE);
        settings.scopes = list(explicit);
        let (source, _) = base_credentials(&settings).unwrap();
        let headers = runtime.block_on(headers(&source)).unwrap();
        assert_jwt_scopes(headers[http::header::AUTHORIZATION].to_str().unwrap(), expected);
    }
}
