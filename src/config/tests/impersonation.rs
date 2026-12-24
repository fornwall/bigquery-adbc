//! The impersonation layer over the configured credential.

use serde_json::{Value, json};

use super::*;
use crate::config::credentials::configure_impersonation;
use crate::test_support::credentials::{authorized_user_json, token_grant};
use crate::test_support::errors::{assert_failure, assert_message_omits};
use crate::test_support::http::{capture_requests, google_rejection, ok};

const DRIVE: &str = "https://www.googleapis.com/auth/drive";
const GENERATE: &str = "/v1/projects/-/serviceAccounts/target@example.com:generateAccessToken";

fn target_token() -> (u16, Value) {
    ok(json!({"accessToken": "target-token", "expireTime": "2099-01-01T00:00:00Z"}))
}

/// The selected source credential is used even when it is refused, and its own remedy is reported:
/// nothing falls back to Application Default Credentials. Each configuration refreshes three times:
/// as it is built, when the impersonation layer first asks for the source token, and for the request;
/// the last two from a rebuilt source.
#[test]
fn a_refused_source_does_not_fall_back_to_adc() {
    let refusal = json!({"error": "invalid_grant", "error_description": "source-secret-sentinel"});
    let (endpoint, server) = capture_requests(vec![(400, refusal); 6]);
    let token_uri = format!("{endpoint}/token");
    let document = with_field(authorized_user_json(), "token_uri", token_uri.as_str());
    let runtime = crate::runtime::new_runtime().unwrap();
    let _guard = runtime.enter();
    for (mut settings, remedy) in [
        (
            user_authentication_via(&token_uri, true),
            "the refresh token in bigquery.auth.refresh_token",
        ),
        (json_credentials(document), "the JSON credentials"),
    ] {
        settings.allow_untrusted_endpoint = true;
        settings.impersonation.target_principal = Some("target@example.com".into());
        let configuration = ClientConfiguration::build(&settings).unwrap();
        let failure = runtime.block_on(configuration.credentials.headers()).unwrap_err();
        let failure = crate::error::credentials_error("authenticate", &failure);
        assert_failure(&failure, Status::Unauthenticated, &[remedy]);
        let omitted = [
            "Application Default Credentials",
            "serviceAccountTokenCreator",
            "client-secret",
            "refresh-token",
            "source-secret-sentinel",
        ];
        assert_message_omits(&failure, &omitted);
    }
    for request in server.served(6) {
        assert_eq!(request.path(), "/token");
        assert_eq!(request.body["client_secret"], "client-secret");
        assert_eq!(request.body["refresh_token"], "refresh-token");
    }
}

/// An impersonated-service-account document whose source user credential and IAM Credentials
/// calls both go to the mock at `endpoint`, impersonating `target@example.com`.
fn document_at(endpoint: &str) -> Value {
    let source = with_field(authorized_user_json(), "token_uri", format!("{endpoint}/token"));
    let url = format!("{endpoint}{GENERATE}");
    with_field(impersonated_document(source), "service_account_impersonation_url", url)
}

/// IAM refuses `generateAccessToken` until a Token Creator grant propagates, a refusal the auth
/// library's token cache would serve for good. The credential is built, and asks for its first
/// token, as a connection opens: a grant that lands before the first request must let that request
/// through, with the source token minted again.
#[test]
fn impersonation_succeeds_once_it_is_granted() {
    let denied = "Permission 'iam.serviceAccounts.getAccessToken' denied";
    let (endpoint, server) = capture_requests(vec![
        token_grant("source-token"),
        google_rejection(403, "PERMISSION_DENIED", "forbidden", denied),
        token_grant("source-token"),
        target_token(),
    ]);
    let mut settings = json_credentials(document_at(&endpoint));
    settings.allow_untrusted_endpoint = true;
    settings.scopes = vec![DRIVE.into()];
    let runtime = crate::runtime::new_runtime().unwrap();
    let _guard = runtime.enter();
    let configuration = ClientConfiguration::build(&settings).unwrap();
    let headers = runtime.block_on(configuration.credentials.headers()).unwrap();
    assert_eq!(headers[http::header::AUTHORIZATION], "Bearer target-token");
    let requests = server.served(4);
    let paths: Vec<_> = requests.iter().map(|request| request.path()).collect();
    assert_eq!(paths, ["/token", GENERATE, "/token", GENERATE]);
    // The token is for the configured scopes.
    assert_eq!(requests[3].body["scope"], json!([DRIVE]));
}

/// `generateAccessToken` takes each delegate as `projects/-/serviceAccounts/{email}`: IAM refuses a
/// bare email, which is what the option carries, and upstream sends delegates verbatim. Requests with
/// the token name the quota project.
#[test]
fn impersonation_options_are_sent() {
    let runtime = crate::runtime::new_runtime().unwrap();
    let _guard = runtime.enter();
    for (lifetime, expected) in [(None, "3600s"), (Some(7_200), "7200s")] {
        let (endpoint, server) = capture_requests(vec![token_grant("source-token"), target_token()]);
        let settings = settings(|config| {
            config.impersonation.delegates = vec!["first@example.com".into(), "second@example.com".into()];
            config.impersonation.scopes = vec![DRIVE.into()];
            config.impersonation.lifetime = lifetime.map(Duration::from_secs);
            config.quota_project = ProjectIdentifier::try_new("quota-project");
        });
        let builder = google_cloud_auth::credentials::impersonated::Builder::new(document_at(&endpoint));
        let credentials = configure_impersonation(builder, &settings).build().unwrap();
        let credentials = crate::config::Credentials::from_library(credentials);
        let headers = runtime.block_on(credentials.headers()).unwrap();
        assert_eq!(headers["x-goog-user-project"], "quota-project");

        let request = &server.served(2)[1];
        assert_eq!(request.header("authorization"), Some("Bearer source-token"));
        let delegates = ["first", "second"].map(|name| format!("projects/-/serviceAccounts/{name}@example.com"));
        assert_eq!(request.body["delegates"], json!(delegates));
        assert_eq!(request.body["scope"], json!([DRIVE]));
        assert_eq!(request.body["lifetime"], expected);
    }
}
