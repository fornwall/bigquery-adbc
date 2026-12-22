use adbc_core::error::{Error, Status};
use google_cloud_gax::exponential_backoff::ExponentialBackoffBuilder;
use google_cloud_gax::retry_policy::NeverRetry;
use http::header::AUTHORIZATION;
use serde_json::json;

use super::*;
use crate::error::{chain, credentials_error};
use crate::identifiers::ProjectIdentifier;
use crate::options::AuthenticationType;
use crate::test_support::credentials::{IMPERSONATION_URL, headers};
use crate::test_support::errors::{assert_failure, assert_message, assert_message_omits};
use crate::test_support::http::{
    CapturedRequest, capture_requests, capture_requests_responding, capture_requests_until_stopped, ok,
};

const AUDIENCE: &str =
    "//iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/pool/providers/provider";
const REQUEST_DATA: &str =
    "client_id=client&client_secret=s%2Becret+value&grant_type=client_credentials&scope=api%3A%2F%2Fsubject%2F.default";
const BIGQUERY: &str = "https://www.googleapis.com/auth/bigquery";
const DRIVE: &str = "https://www.googleapis.com/auth/drive";

/// Uses `endpoint` both as the identity provider and as STS.
fn settings(endpoint: &str) -> DatabaseConfig {
    DatabaseConfig {
        authentication_type: AuthenticationType::ExternalAccount,
        allow_untrusted_endpoint: true,
        external_account: ExternalAccountConfig {
            audience: Some(AUDIENCE.into()),
            request_url: Some(format!("{endpoint}/oauth?api_key=url-secret").into()),
            request_data: Some(REQUEST_DATA.into()),
            token_url: Some(format!("{endpoint}/sts").into()),
            ..Default::default()
        },
        ..Default::default()
    }
}

/// Credentials that send each request once, and are not rebuilt when refused.
fn credentials(settings: &DatabaseConfig) -> Credentials {
    let mut builds = 0;
    let credentials = token_exchange(settings, TokenSource::ExternalAccount, move |settings| {
        builds += 1;
        if builds > 1 {
            return Err(invalid_argument("not rebuilt"));
        }
        let builder = external_account_builder(settings)?.with_retry_policy(NeverRetry);
        Ok(builder.build().unwrap())
    });
    credentials.unwrap()
}

/// What a query reports if `endpoint` supplies no token.
async fn failure(endpoint: &str) -> Error {
    let failure = headers(&credentials(&settings(endpoint))).await.unwrap_err();
    for cause in chain(&failure) {
        let rendered = format!("{cause:?} {cause}");
        for secret in ["secret", "127.0.0.1"] {
            assert!(!rendered.contains(secret), "{rendered}");
        }
    }
    let failure = credentials_error("query failed", &failure);
    assert_message_omits(&failure, &["gcloud auth"]);
    failure
}

/// A form-encoded request body's fields.
fn form_fields(request: &CapturedRequest) -> std::collections::BTreeMap<String, String> {
    let body = std::str::from_utf8(&request.raw_body).unwrap();
    let url = reqwest::Url::parse(&format!("http://localhost/?{body}")).unwrap();
    url.query_pairs().into_owned().collect()
}

fn sts_response() -> Value {
    json!({"access_token":"google-access-token", "token_type":"Bearer", "expires_in":3600,
        "issued_token_type":"urn:ietf:params:oauth:token-type:access_token"})
}

#[test]
fn the_form_is_posted_and_the_token_exchanged() {
    let (endpoint, server) = capture_requests(vec![
        ok(json!({"access_token":"idp.jwt-token", "id_token":"wrong-token"})),
        (200, sts_response()),
    ]);
    let mut settings = settings(&endpoint);
    settings.quota_project = ProjectIdentifier::try_new("quota-project");
    settings.impersonation.scopes = vec![BIGQUERY.into(), DRIVE.into()];
    crate::runtime::new_runtime().unwrap().block_on(async {
        let credentials = credentials(&settings);
        // The second request uses the token of the first.
        for _ in 0..2 {
            let headers = headers(&credentials).await.unwrap();
            assert_eq!(headers[AUTHORIZATION], "Bearer google-access-token");
            assert_eq!(headers["x-goog-user-project"], "quota-project");
        }
        assert!(!format!("{credentials:?}").contains("google-access-token"));
    });
    let requests = server.served(2);
    let (idp, sts) = (&requests[0], &requests[1]);
    assert_eq!(idp.line, "POST /oauth?api_key=url-secret HTTP/1.1");
    assert_eq!(idp.header("accept"), Some("application/json"));
    assert_eq!(idp.header("content-type"), Some("application/x-www-form-urlencoded"));
    assert_eq!(idp.raw_body, REQUEST_DATA.as_bytes());
    assert_eq!(idp.header("authorization"), None);
    assert_eq!(sts.line, "POST /sts HTTP/1.1");
    let fields = form_fields(sts);
    assert_eq!(fields["audience"], AUDIENCE);
    assert_eq!(fields["subject_token"], "idp.jwt-token");
    assert_eq!(fields["subject_token_type"], SUBJECT_TOKEN_TYPES[0]);
    assert_eq!(fields["scope"], format!("{BIGQUERY} {DRIVE}"));
}

/// The principal has to decode to a plain name: a `/`, `?`, `#` or `%` would change an IAM URL.
#[test]
fn an_impersonation_url_names_a_principal_at_iam() {
    const EMAIL: &str = "test@example.iam.gserviceaccount.com";
    let url = |principal: &str| {
        format!("https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/{principal}:generateAccessToken")
    };
    for (url, expected) in [
        (url(EMAIL), Some(EMAIL)),
        (url("test%40example.iam.gserviceaccount.com"), Some(EMAIL)),
        (url("123456789"), Some("123456789")),
        (url(""), None),
        (url("a%2Fb"), None),
        (url("a%3Fb"), None),
        (url("a%23b"), None),
        (url("a%25b"), None),
        (format!("{}?secret", url(EMAIL)), None),
        (url(EMAIL).replace("https", "http"), None),
        (url(EMAIL).replace("googleapis.com", "evil.example"), None),
    ] {
        assert_eq!(impersonation_principal(&url).as_deref(), expected, "{url}");
    }
}

/// The remedy names this authentication type's options, not Application Default Credentials. An
/// outage is `IO`, which a caller can retry.
#[test]
fn failures_are_explained_but_not_echoed() {
    const REFUSED: &str = "bigquery.auth.external_account.audience";
    const OUTAGE: &str = "a temporary failure";
    let idp = |status, body| vec![(status, body)];
    let sts = |status| {
        // STS can echo the subject token.
        let refusal = json!({"error": "invalid_grant", "error_description": "secret-subject-token"});
        vec![ok(json!({"access_token": "secret-subject-token"})), (status, refusal)]
    };
    let runtime = crate::runtime::new_runtime().unwrap();
    for (answers, expected, fact) in [
        (idp(400, json!({})), REFUSED, "answered HTTP 400"),
        (
            idp(401, json!({"error_description": REQUEST_DATA})),
            REFUSED,
            "answered HTTP 401",
        ),
        (idp(408, json!({})), OUTAGE, "identity provider answered HTTP 408"),
        (idp(429, json!({})), OUTAGE, "identity provider answered HTTP 429"),
        (idp(503, json!({})), OUTAGE, "identity provider answered HTTP 503"),
        (
            idp(200, json!({"id_token": "secret"})),
            REFUSED,
            "an access_token string",
        ),
        (idp(200, json!({"access_token": 7})), REFUSED, "an access_token string"),
        (
            idp(200, json!({"access_token": "  "})),
            REFUSED,
            "an access_token string",
        ),
        (idp(200, json!("secret")), REFUSED, "an access_token string"),
        (
            idp(200, json!({"access_token": "x".repeat(1024 * 1024)})),
            REFUSED,
            "exceeds 1 MiB",
        ),
        (sts(400), REFUSED, "could not mint an access token"),
        (sts(503), OUTAGE, "the token service answered HTTP 503"),
    ] {
        let requests = answers.len();
        let (endpoint, server) = capture_requests(answers);
        let failure = runtime.block_on(failure(&endpoint));
        let status = if expected == OUTAGE {
            Status::IO
        } else {
            Status::Unauthenticated
        };
        assert_failure(&failure, status, &[expected, fact]);
        server.served(requests);
    }

    // One dropped connection must not refuse the credential for good, so it is an outage as well.
    let (dropping, server) = capture_requests_responding(1, |_| None);
    for endpoint in [&dropping, "http://127.0.0.1:1"] {
        let failure = runtime.block_on(failure(endpoint));
        assert_failure(&failure, Status::IO, &["identity provider did not answer"]);
    }
    server.served(1);
}

#[test]
fn provider_redirects_are_not_followed() {
    let (redirect, target) = capture_requests_until_stopped(vec![ok(json!({}))]);
    let (endpoint, server) = capture_requests(vec![(307, format!("{redirect}/capture-secret").into())]);
    let failure = crate::runtime::new_runtime().unwrap().block_on(failure(&endpoint));
    assert_message(&failure, &["HTTP 307"]);
    assert_eq!(server.served(1)[0].raw_body, REQUEST_DATA.as_bytes());
    assert!(target.stop().is_empty());
}

#[test]
fn a_transient_provider_failure_is_retried() {
    let (endpoint, server) = capture_requests(vec![
        (503, json!({})),
        ok(json!({"access_token": "recovered-subject-token"})),
        (200, sts_response()),
    ]);
    crate::runtime::new_runtime().unwrap().block_on(async {
        let quick = ExponentialBackoffBuilder::new()
            .with_initial_delay(Duration::from_millis(1))
            .with_maximum_delay(Duration::from_millis(1));
        let builder = external_account_builder(&settings(&endpoint)).unwrap();
        let credentials = builder.with_backoff_policy(quick.build().unwrap()).build().unwrap();
        assert_eq!(
            headers(&credentials).await.unwrap()[AUTHORIZATION],
            "Bearer google-access-token"
        );
    });
    let requests = server.served(3);
    assert_eq!(requests[0].raw_body, requests[1].raw_body);
}

/// Some identity providers return an opaque access token rather than a JWT. The scopes are those of
/// any other credential: with a service account to impersonate, `bigquery.impersonate.scopes` are that
/// account's, and would leave this token unable to impersonate it. With an `impersonation_url`, the
/// auth library impersonates, so STS is only asked for the scope of IAM. That is Google's host, so
/// here STS refuses before it would be reached.
#[test]
fn the_token_exchange_names_the_token_type_and_scopes() {
    const PLATFORM: &str = "https://www.googleapis.com/auth/cloud-platform";
    const IAM: &str = "https://www.googleapis.com/auth/iam";
    let runtime = crate::runtime::new_runtime().unwrap();
    for (scopes, target, url, expected) in [
        (None, None, None, BIGQUERY),
        (Some(DRIVE), None, None, DRIVE),
        (Some(DRIVE), Some("target@example.com"), None, DRIVE),
        (None, Some("target@example.com"), None, PLATFORM),
        (Some(DRIVE), None, Some(IMPERSONATION_URL), IAM),
    ] {
        let idp = ok(json!({"access_token": "idp.opaque-token"}));
        let sts = if url.is_some() {
            (400, json!({}))
        } else {
            (200, sts_response())
        };
        let (endpoint, server) = capture_requests(vec![idp, sts]);
        let mut settings = settings(&endpoint);
        settings.external_account.subject_token_type = Some(SUBJECT_TOKEN_TYPES[1].into());
        settings.external_account.impersonation_url = url.map(Into::into);
        settings.scopes = scopes.into_iter().map(Into::into).collect();
        settings.impersonation.scopes = vec![BIGQUERY.into()];
        settings.impersonation.target_principal = target.map(Into::into);
        let answer = runtime.block_on(async { headers(&credentials(&settings)).await });
        assert_eq!(answer.is_ok(), url.is_none());
        let fields = form_fields(&server.served(2)[1]);
        assert_eq!(fields["subject_token"], "idp.opaque-token");
        assert_eq!(fields["subject_token_type"], SUBJECT_TOKEN_TYPES[1]);
        assert_eq!(fields["scope"], expected, "{scopes:?} {target:?}");
    }
}
