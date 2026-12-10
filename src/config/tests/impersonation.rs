//! The impersonation layer over the configured credential.

use super::*;
use crate::test_support::credentials::{authorized_user_json, token_grant};
use crate::test_support::http::ok;

/// The driver must use the selected source credential even when it fails. A refused OAuth
/// refresh stops before IAM and retains the source's remedy without falling back to ADC. Each
/// configuration refreshes three times: as it is built, when the impersonation layer first asks
/// for the source token, and for the request; the last two from a rebuilt source.
#[test]
fn a_refused_source_does_not_fall_back_to_adc() {
    use crate::test_support::errors::{assert_failure, assert_message_omits};

    let (endpoint, server) = crate::test_support::http::capture_requests(vec![
        (
            400,
            serde_json::json!({
                "error": "invalid_grant", "error_description": "source-secret-sentinel"
            }),
        );
        9
    ]);
    let mut document = authorized_user_json();
    document["token_uri"] = serde_json::json!(format!("{endpoint}/token"));
    let (_file, [string, file]) = in_both_credential_modes("impersonation-source", &document);
    let runtime = crate::runtime::new_runtime().unwrap();
    let _guard = runtime.enter();
    for (mut settings, remedy) in [
        (
            user_authentication_via(&format!("{endpoint}/token"), true),
            "the refresh token in bigquery.auth.refresh_token",
        ),
        (string, "the JSON credentials"),
        (file, "the JSON credentials"),
    ] {
        settings.allow_untrusted_endpoint = true;
        settings.impersonation.target_principal = Some(Arc::from("target@example.com"));
        let configuration = ClientConfiguration::build(&settings).unwrap();
        let failure = runtime.block_on(async {
            tokio::time::timeout(
                Duration::from_secs(60),
                configuration.credentials.headers(http::Extensions::new()),
            )
            .await
            .expect("the source credential exchange did not finish")
            .unwrap_err()
        });
        let failure = crate::error::credentials_error("authenticate", &failure);
        assert_failure(&failure, Status::Unauthenticated, &[remedy]);
        assert_message_omits(
            &failure,
            &[
                "Application Default Credentials",
                "serviceAccountTokenCreator",
                "client-secret",
                "refresh-token",
                "source-secret-sentinel",
            ],
        );
    }
    let requests = server.served(9);
    for request in requests {
        assert_eq!(request.path(), "/token");
        for (field, expected) in [
            ("grant_type", "refresh_token"),
            ("client_id", "client-id"),
            ("client_secret", "client-secret"),
            ("refresh_token", "refresh-token"),
        ] {
            assert_eq!(request.body[field], expected);
        }
    }
}

/// An impersonated-service-account document whose source user credential and IAM Credentials
/// calls both go to the mock at `endpoint`, impersonating `target@example.com`.
fn impersonated_document(endpoint: &str) -> serde_json::Value {
    let mut source = authorized_user_json();
    source["token_uri"] = serde_json::json!(format!("{endpoint}/token"));
    serde_json::json!({
        "type": "impersonated_service_account",
        "service_account_impersonation_url": format!(
            "{endpoint}/v1/projects/-/serviceAccounts/target@example.com:generateAccessToken"
        ),
        "source_credentials": source,
    })
}

/// IAM refuses `generateAccessToken` until a Token Creator grant propagates, a refusal the auth
/// library classifies as permanent and its token cache would serve for good. The credential is
/// built, and asks for its first token, as a connection opens: a grant that lands before the
/// first request must let that request through, with the source token minted again.
#[test]
fn impersonation_succeeds_once_it_is_granted() {
    let (endpoint, server) = crate::test_support::http::capture_requests(vec![
        token_grant("source-token"),
        crate::test_support::http::google_rejection(
            403,
            "PERMISSION_DENIED",
            "forbidden",
            "Permission 'iam.serviceAccounts.getAccessToken' denied",
        ),
        token_grant("source-token"),
        ok(serde_json::json!({"accessToken": "target-token", "expireTime": "2099-01-01T00:00:00Z"})),
    ]);
    let mut settings = json_credentials(impersonated_document(&endpoint));
    settings.allow_untrusted_endpoint = true;
    settings.scopes = vec![Arc::from("https://www.googleapis.com/auth/drive")];
    let runtime = crate::runtime::new_runtime().unwrap();
    let configuration = {
        let _guard = runtime.enter();
        ClientConfiguration::build(&settings).unwrap()
    };
    let headers = runtime
        .block_on(configuration.credentials.headers(http::Extensions::new()))
        .unwrap();
    let google_cloud_auth::credentials::CacheableResource::New { data, .. } = headers else {
        panic!("expected new headers");
    };
    assert_eq!(data[http::header::AUTHORIZATION], "Bearer target-token");
    let requests = server.served(4);
    let paths: Vec<_> = requests.iter().map(|request| request.path()).collect();
    let iam = "/v1/projects/-/serviceAccounts/target@example.com:generateAccessToken";
    assert_eq!(paths, ["/token", iam, "/token", iam]);
    // The token is for the configured scopes.
    assert_eq!(
        requests[3].body["scope"],
        serde_json::json!(["https://www.googleapis.com/auth/drive"])
    );
}

/// `generateAccessToken` is asked for the scopes, and takes each delegate as
/// `projects/-/serviceAccounts/{email}`: IAM refuses a bare email, which is what the option
/// carries, and upstream sends delegates verbatim. Requests with the token name the quota project.
#[test]
fn impersonation_options_are_sent() {
    let (endpoint, server) = crate::test_support::http::capture_requests(vec![
        token_grant("source-token"),
        ok(serde_json::json!({"accessToken": "target-token", "expireTime": "2099-01-01T00:00:00Z"})),
    ]);
    let settings = settings(|config| {
        config.impersonation.delegates = vec![Arc::from("first@example.com"), Arc::from("second@example.com")];
        config.impersonation.scopes = vec![Arc::from("https://www.googleapis.com/auth/drive")];
        config.quota_project = ProjectIdentifier::try_new("quota-project");
    });
    let runtime = crate::runtime::new_runtime().unwrap();
    let _guard = runtime.enter();
    let credentials = crate::config::credentials::configure_impersonation(
        google_cloud_auth::credentials::impersonated::Builder::new(impersonated_document(&endpoint)),
        &settings,
    )
    .build()
    .unwrap();
    let headers = runtime.block_on(credentials.headers(http::Extensions::new())).unwrap();
    let google_cloud_auth::credentials::CacheableResource::New { data, .. } = headers else {
        panic!("expected new headers");
    };
    assert_eq!(data["x-goog-user-project"], "quota-project");

    let requests = server.join().unwrap();
    assert_eq!(
        requests[1].body["delegates"],
        serde_json::json!([
            "projects/-/serviceAccounts/first@example.com",
            "projects/-/serviceAccounts/second@example.com",
        ])
    );
    assert_eq!(
        requests[1].body["scope"],
        serde_json::json!(["https://www.googleapis.com/auth/drive"])
    );
}

/// The expiry that the server returns decides when to refresh, not the lifetime requested.
#[test]
fn impersonated_tokens_refresh_for_any_lifetime() {
    use google_cloud_auth::credentials::CacheableResource;
    use serde_json::json;

    for lifetime in [None, Some(3_600), Some(7_200)] {
        let mut index = 0;
        let (endpoint, server) = crate::test_support::http::capture_requests_responding(3, move |_request| {
            let response = match index {
                0 => token_grant("source-token"),
                _ => {
                    let expiry = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap()
                        .as_secs()
                        + 60;
                    let expiry =
                        arrow_array::temporal_conversions::timestamp_s_to_datetime(i64::try_from(expiry).unwrap())
                            .unwrap()
                            .and_utc()
                            .to_rfc3339();
                    ok(json!({
                        "accessToken": format!("target-token-{index}"), "expireTime": expiry
                    }))
                }
            };
            index += 1;
            Some(response)
        });
        let settings = settings(|config| {
            config.impersonation.target_principal = Some(Arc::from("target@example.com"));
            config.impersonation.lifetime = lifetime.map(Duration::from_secs);
        });
        crate::test_support::block_on_paused_clock(async {
            let credentials = crate::config::credentials::configure_impersonation(
                google_cloud_auth::credentials::impersonated::Builder::new(impersonated_document(&endpoint)),
                &settings,
            )
            .build()
            .unwrap();
            let CacheableResource::New { entity_tag, data } =
                credentials.headers(http::Extensions::new()).await.unwrap()
            else {
                panic!("expected initial headers")
            };
            assert_eq!(data[http::header::AUTHORIZATION], "Bearer target-token-1");
            tokio::time::advance(Duration::from_secs(61)).await;
            let mut extensions = http::Extensions::new();
            extensions.insert(entity_tag);
            let CacheableResource::New { data, .. } = credentials.headers(extensions).await.unwrap() else {
                panic!("expected refreshed headers for lifetime {lifetime:?}")
            };
            assert_eq!(data[http::header::AUTHORIZATION], "Bearer target-token-2");
        });
        let requests = server.join().unwrap();
        for request in &requests[1..] {
            assert_eq!(request.header("authorization"), Some("Bearer source-token"));
            assert_eq!(request.body["lifetime"], format!("{}s", lifetime.unwrap_or(3_600)));
            assert_eq!(
                request.path(),
                "/v1/projects/-/serviceAccounts/target@example.com:generateAccessToken"
            );
        }
    }
}
