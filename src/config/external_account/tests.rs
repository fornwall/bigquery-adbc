use super::*;
use adbc_core::error::Status;
use google_cloud_auth::credentials::{CacheableResource, EntityTag};
use google_cloud_gax::error::CredentialsError;
use google_cloud_gax::retry_policy::NeverRetry;
use http::Extensions;
use serde_json::json;

use crate::config::exchange::token_exchange;
use crate::error::CredentialLayer;
use crate::options::AuthenticationType;

use crate::test_support::errors::{assert_failure, assert_message_omits};
use crate::test_support::http::{
    CapturedRequest, capture_requests, capture_requests_responding, capture_requests_until_stopped, ok, redirect_once,
};

const AUDIENCE: &str =
    "//iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/pool/providers/provider";
const REQUEST_DATA: &str =
    "client_id=client&client_secret=s%2Becret+value&grant_type=client_credentials&scope=api%3A%2F%2Fsubject%2F.default";

fn settings(endpoint: &str) -> DatabaseConfig {
    DatabaseConfig {
        authentication_type: AuthenticationType::ExternalAccount,
        allow_untrusted_endpoint: true,
        external_account: ExternalAccountConfig {
            audience: Some(Arc::from(AUDIENCE)),
            request_url: Some(Secret::from(format!("{endpoint}/oauth?api_key=url-secret"))),
            request_data: Some(Secret::from(REQUEST_DATA)),
            token_url: Some(Arc::from(format!("{endpoint}/sts"))),
            ..Default::default()
        },
        ..Default::default()
    }
}

fn credentials(settings: &DatabaseConfig) -> Credentials {
    token_exchange(
        external_account_builder(settings)
            .unwrap()
            .0
            .with_retry_policy(NeverRetry)
            .build()
            .unwrap(),
        CredentialLayer::Authentication(AuthenticationType::ExternalAccount),
        &[],
        || Err(invalid_argument("not rebuilt")),
    )
}

/// The failed first token of a credential whose identity provider and STS are both `endpoint`.
async fn mint_failure(endpoint: &str) -> CredentialsError {
    credentials(&settings(endpoint))
        .headers(Extensions::new())
        .await
        .unwrap_err()
}

/// What a query reports for a failed token mint.
fn reported(source: &CredentialsError) -> adbc_core::error::Error {
    crate::error::credentials_error("failed to authenticate the request", source)
}

fn identity_provider(endpoint: &str) -> IdentityProvider {
    IdentityProvider {
        client: reqwest::Client::new(),
        request_url: reqwest::Url::parse(endpoint).unwrap(),
        request_data: Bytes::from_static(REQUEST_DATA.as_bytes()),
    }
}

/// A form-encoded request body's fields.
fn form_fields(request: &CapturedRequest) -> std::collections::BTreeMap<String, String> {
    let body = std::str::from_utf8(&request.raw_body).unwrap();
    reqwest::Url::parse(&format!("http://localhost/?{body}"))
        .unwrap()
        .query_pairs()
        .into_owned()
        .collect()
}

fn sts_response() -> serde_json::Value {
    json!({"access_token":"google-access-token", "token_type":"Bearer", "expires_in":3600,
        "issued_token_type":"urn:ietf:params:oauth:token-type:access_token"})
}

#[test]
fn the_form_is_posted_and_the_token_shared() {
    let (endpoint, server) = capture_requests(vec![
        ok(json!({"access_token":"idp.jwt-token", "id_token":"wrong-token"})),
        (200, sts_response()),
    ]);
    let runtime = crate::runtime::new_runtime().unwrap();
    runtime.block_on(async {
        let mut settings = settings(&endpoint);
        settings.quota_project =
            Some(crate::identifiers::ProjectIdentifier::try_new_from("test", "quota-project").unwrap());
        settings.impersonation.scopes = vec![
            Arc::from("https://www.googleapis.com/auth/bigquery"),
            Arc::from("https://www.googleapis.com/auth/drive"),
        ];
        let credentials = credentials(&settings);
        let CacheableResource::New { entity_tag, data } = credentials.headers(Extensions::new()).await.unwrap() else {
            panic!("first headers must be new")
        };
        assert_eq!(data[http::header::AUTHORIZATION], "Bearer google-access-token");
        assert_eq!(data["x-goog-user-project"], "quota-project");
        let mut extensions = Extensions::new();
        extensions.insert::<EntityTag>(entity_tag);
        assert!(matches!(
            credentials.clone().headers(extensions).await.unwrap(),
            CacheableResource::NotModified
        ));
        assert!(matches!(
            credentials.headers(Extensions::new()).await.unwrap(),
            CacheableResource::New { .. }
        ));
        assert!(!format!("{credentials:?}").contains("google-access-token"));
    });
    let requests = server.join().unwrap();
    let [idp, sts] = requests.as_slice() else {
        panic!("expected IdP and STS requests")
    };
    assert_eq!(idp.line, "POST /oauth?api_key=url-secret HTTP/1.1");
    assert_eq!(idp.header("accept"), Some("application/json"));
    assert_eq!(idp.header("content-type"), Some("application/x-www-form-urlencoded"));
    assert_eq!(idp.raw_body, REQUEST_DATA.as_bytes());
    assert_eq!(idp.header("authorization"), None);
    assert_eq!(sts.line, "POST /sts HTTP/1.1");
    let fields = form_fields(sts);
    assert_eq!(fields["audience"], AUDIENCE);
    assert_eq!(fields["subject_token"], "idp.jwt-token");
    assert_eq!(fields["subject_token_type"], "urn:ietf:params:oauth:token-type:jwt");
    assert_eq!(fields["grant_type"], "urn:ietf:params:oauth:grant-type:token-exchange");
    assert_eq!(
        fields["scope"],
        "https://www.googleapis.com/auth/bigquery https://www.googleapis.com/auth/drive"
    );
}

#[test]
fn malformed_urls_are_refused_but_not_echoed() {
    for value in [
        "not-a-url-secret",
        "http://idp.example/token",
        "https://user:password@idp.example/token",
        "https://idp.example/token#secret",
        "file:///tmp/secret",
        "https://idp.example/\nsecret",
    ] {
        let error = parse_request_url(value, false).unwrap_err();
        assert_eq!(error.status, Status::InvalidArguments);
        assert_message_omits(&error, &[value]);
    }
    assert!(parse_request_url("https://idp.example/token?secret=value", false).is_ok());
    assert!(parse_request_url("http://127.0.0.1/token", true).is_ok());
    // The principal has to decode to a plain name: a `/`, `?`, `#` or `%` would change an IAM URL.
    for (principal, accepted) in [
        ("test@example.iam.gserviceaccount.com", true),
        ("test%40example.iam.gserviceaccount.com", true),
        ("123456789", true),
        ("", false),
        ("a%2Fb", false),
        ("a%3Fb", false),
        ("a%23b", false),
        ("a%25b", false),
    ] {
        let url = format!(
            "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/{principal}:generateAccessToken"
        );
        let found = impersonation_principal(&url).map(|(found, _)| found);
        assert_eq!(found, accepted.then_some(principal));
    }
    for url in [
        "http://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/test:generateAccessToken",
        "https://evil.example/v1/projects/-/serviceAccounts/test:generateAccessToken",
        "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/test:generateAccessToken?secret",
        // An upper-case letter before a non-ASCII one would panic a debug build's parser.
        "https://IAMCREDENTIALS.GOOGLEAPI\u{ff33}.COM/v1/projects/-/serviceAccounts/test:generateAccessToken",
    ] {
        assert!(impersonation_principal(url).is_none());
    }
    assert!(parse_request_url("https://IDP\u{c9}.example/token", true).is_err());
}

#[test]
fn bad_responses_are_refused_but_not_echoed() {
    let runtime = crate::runtime::new_runtime().unwrap();
    for (status, response) in [
        (401, json!({"error_description":REQUEST_DATA})),
        ok(json!({"id_token":"secret-id-token"})),
        ok(json!({"access_token":7})),
        ok(json!({"access_token":"  "})),
        ok(json!("secret-nonobject-response")),
    ] {
        let (endpoint, server) = capture_requests(vec![(status, response)]);
        runtime.block_on(async {
            let credentials = credentials(&settings(&endpoint));
            let error = credentials.headers(Extensions::new()).await.unwrap_err();
            let rendered = format!("{error:?} {error}");
            for secret in [
                REQUEST_DATA,
                "url-secret",
                "secret-id-token",
                "secret-nonobject-response",
            ] {
                assert!(!rendered.contains(secret));
            }
            assert!(!error.is_transient());
        });
        server.served(1);
    }
}

/// STS can echo the subject token, so its failure is redacted. A redacted failure still says
/// which credential could not mint, so the remedy names this authentication type's options rather
/// than Application Default Credentials.
#[test]
fn a_refused_exchange_is_explained_but_not_echoed() {
    let (endpoint, server) = capture_requests(vec![
        ok(json!({"access_token":"secret-subject-token"})),
        (
            400,
            json!({"error":"invalid_grant", "error_description":"secret-subject-token"}),
        ),
    ]);
    crate::runtime::new_runtime().unwrap().block_on(async {
        let source = mint_failure(&endpoint).await;
        for cause in crate::error::chain(&source) {
            assert!(!format!("{cause:?} {cause}").contains("secret-subject-token"));
        }
        let failure = reported(&source);
        assert_failure(
            &failure,
            Status::Unauthenticated,
            &["the external-account token exchange could not mint an access token"],
        );
        assert_message_omits(&failure, &["gcloud auth application-default login"]);
    });
    server.served(2);
}

/// An identity provider answering with a retryable status is an outage, so the failure is `IO`
/// rather than a remedy for a credential that was never refused.
#[test]
fn an_unavailable_identity_provider_is_an_io_failure() {
    let (endpoint, server) = capture_requests(vec![(503, json!({}))]);
    crate::runtime::new_runtime().unwrap().block_on(async {
        assert_failure(
            &reported(&mint_failure(&endpoint).await),
            Status::IO,
            &[
                "answered HTTP 503",
                "external-account identity provider rejected the token request (HTTP 503)",
            ],
        );
    });
    server.served(1);
}

#[test]
fn an_unreachable_identity_provider_is_an_io_failure() {
    crate::runtime::new_runtime().unwrap().block_on(async {
        let source = mint_failure("http://127.0.0.1:1").await;
        assert!(source.is_transient());
        let failure = reported(&source);
        assert_failure(
            &failure,
            Status::IO,
            &[
                "could not complete a token exchange",
                "failed to communicate with the external-account identity provider",
            ],
        );
        assert_message_omits(&failure, &["127.0.0.1", "url-secret", REQUEST_DATA, "gcloud auth"]);
    });
}

/// A connection closed before the response (`None`) is reqwest's `is_request` kind, not
/// `is_connect`. A permanent verdict would end upstream's token cache refresh loop, so one dropped
/// connection would fail every later query in the process.
#[test]
fn outages_are_transient_and_refusals_permanent() {
    let runtime = crate::runtime::new_runtime().unwrap();
    for (status, transient) in [
        (Some(408), true),
        (Some(429), true),
        (Some(500), true),
        (Some(503), true),
        (Some(400), false),
        (Some(403), false),
        (None, true),
    ] {
        let (endpoint, server) = capture_requests_responding(1, move |_| status.map(|status| (status, json!({}))));
        runtime.block_on(async {
            let provider = identity_provider(&endpoint);
            let error = provider.subject_token().await.unwrap_err();
            assert_eq!(error.is_transient(), transient, "status {status:?}");
            if let Some(status) = status {
                assert!(error.to_string().contains(&status.to_string()));
            }
        });
        server.served(1);
    }
}

#[test]
fn a_transient_provider_failure_is_retried() {
    let (endpoint, server) = capture_requests(vec![
        (503, json!({"error_description": "temporary provider failure"})),
        ok(json!({"access_token": "recovered-subject-token"})),
        (200, sts_response()),
    ]);
    crate::runtime::new_runtime().unwrap().block_on(async {
        let backoff = google_cloud_gax::exponential_backoff::ExponentialBackoffBuilder::new()
            .with_initial_delay(Duration::from_millis(1))
            .with_maximum_delay(Duration::from_millis(1))
            .build()
            .unwrap();
        let credentials = external_account_builder(&settings(&endpoint))
            .unwrap()
            .0
            .with_backoff_policy(backoff)
            .build()
            .unwrap();
        let CacheableResource::New { data, .. } = credentials.headers(Extensions::new()).await.unwrap() else {
            panic!("expected headers")
        };
        assert_eq!(data[http::header::AUTHORIZATION], "Bearer google-access-token");
    });
    let requests = server.served(3);
    assert_eq!(requests[0].raw_body, requests[1].raw_body);
}

#[test]
fn an_oversized_provider_response_is_refused() {
    let (endpoint, server) = capture_requests(vec![ok(json!({"access_token":"x".repeat(1024 * 1024)}))]);
    crate::runtime::new_runtime().unwrap().block_on(async {
        let error = mint_failure(&endpoint).await;
        assert!(!error.is_transient());
        assert_failure(&reported(&error), Status::Unauthenticated, &["exceeds 1 MiB"]);
    });
    server.join().unwrap();
}

#[test]
fn provider_redirects_are_not_followed() {
    let (redirect, target) = capture_requests_until_stopped(vec![ok(json!({}))]);
    let (endpoint, server) = redirect_once(307, format!("{redirect}/capture-secret"));
    crate::runtime::new_runtime().unwrap().block_on(async {
        let error = reported(&mint_failure(&endpoint).await);
        assert_failure(&error, Status::Unauthenticated, &["HTTP 307"]);
    });
    assert_eq!(server.join().unwrap().raw_body, REQUEST_DATA.as_bytes());
    assert!(target.stop().is_empty());
}

/// Runs on a paused clock so the refresh upstream's token cache schedules ten seconds out is
/// reached by advancing time rather than waiting it out. The blocking task inhibits Tokio's
/// auto-advance, which would otherwise jump to the IdP client's connect and request timeouts
/// while a mock response is in flight; the clock therefore moves only when the test says so.
#[test]
fn a_refresh_requests_both_tokens_again() {
    let mut short_lived = sts_response();
    short_lived["expires_in"] = json!(5);
    let mut refreshed = sts_response();
    refreshed["access_token"] = json!("refreshed-google-token");
    let (endpoint, server) = capture_requests(vec![
        ok(json!({"access_token":"initial-subject"})),
        (200, short_lived),
        ok(json!({"access_token":"refreshed-subject"})),
        (200, refreshed),
    ]);
    crate::test_support::block_on_paused_clock(async {
        let credentials = credentials(&settings(&endpoint));
        let CacheableResource::New { entity_tag, data } = credentials.headers(Extensions::new()).await.unwrap() else {
            panic!("expected initial headers")
        };
        assert_eq!(data[http::header::AUTHORIZATION], "Bearer google-access-token");
        // Past the five-second expiry and the cache's ten-second refresh sleep: the expired
        // token makes this call wait for the refresh rather than return the cached headers.
        tokio::time::advance(Duration::from_secs(11)).await;
        let mut extensions = Extensions::new();
        extensions.insert(entity_tag);
        let CacheableResource::New { data, .. } = credentials.headers(extensions).await.unwrap() else {
            panic!("expected refreshed headers")
        };
        assert_eq!(data[http::header::AUTHORIZATION], "Bearer refreshed-google-token");
    });
    let requests = server.join().unwrap();
    assert_eq!(requests[0].raw_body, requests[2].raw_body);
    assert_eq!(form_fields(&requests[3])["subject_token"], "refreshed-subject");
}

/// Some identity providers return an opaque access token rather than a JWT. The scopes are those of
/// any other credential: with a service account to impersonate, `bigquery.impersonate.scopes` are that
/// account's, and would leave this token unable to impersonate it.
#[test]
fn the_token_exchange_names_the_token_type_and_scopes() {
    const DRIVE: &str = "https://www.googleapis.com/auth/drive";
    const BIGQUERY: &str = "https://www.googleapis.com/auth/bigquery";
    let runtime = crate::runtime::new_runtime().unwrap();
    for (scopes, target, expected) in [
        (None, None, BIGQUERY),
        (Some(DRIVE), None, DRIVE),
        (Some(DRIVE), Some("target@example.com"), DRIVE),
        (
            None,
            Some("target@example.com"),
            "https://www.googleapis.com/auth/cloud-platform",
        ),
    ] {
        let idp = ok(json!({"access_token": "idp.opaque-token"}));
        let (endpoint, server) = capture_requests(vec![idp, (200, sts_response())]);
        let mut settings = settings(&endpoint);
        settings.external_account.subject_token_type = Some(Arc::from(SUBJECT_TOKEN_TYPES[1]));
        settings.scopes = scopes.into_iter().map(Arc::from).collect();
        settings.impersonation.scopes = vec![Arc::from(BIGQUERY)];
        settings.impersonation.target_principal = target.map(Arc::from);
        runtime.block_on(async {
            let credentials = credentials(&settings);
            credentials.headers(Extensions::new()).await.unwrap();
        });
        let requests = server.served(2);
        let fields = form_fields(&requests[1]);
        assert_eq!(fields["subject_token"], "idp.opaque-token");
        assert_eq!(fields["subject_token_type"], SUBJECT_TOKEN_TYPES[1]);
        assert_eq!(fields["scope"], expected, "{scopes:?} {target:?}");
    }
}

/// With `bigquery.auth.external_account.impersonation_url`, the federated token only has to ask IAM
/// for the service account's, so STS is asked for the IAM scope instead of the configured ones.
/// IAM is Google's host, so STS refuses here before it would be reached.
#[test]
fn an_impersonating_exchange_asks_for_the_iam_scope() {
    let (endpoint, server) = capture_requests(vec![
        ok(json!({"access_token": "idp.jwt-token"})),
        (400, json!({"error": "invalid_grant"})),
    ]);
    let mut settings = settings(&endpoint);
    settings.scopes = vec![Arc::from("https://www.googleapis.com/auth/drive")];
    settings.external_account.impersonation_url = Some(Arc::from(crate::test_support::credentials::IMPERSONATION_URL));
    crate::runtime::new_runtime().unwrap().block_on(async {
        credentials(&settings).headers(Extensions::new()).await.unwrap_err();
    });
    let requests = server.served(2);
    assert_eq!(
        form_fields(&requests[1])["scope"],
        "https://www.googleapis.com/auth/iam"
    );
}
