use std::io::Write as _;

use adbc_core::error::Status;

use super::super::cache::RenewedToken;
use super::*;
use crate::error::credentials_error;
use crate::rest::client::{build_http, http_builder};
use crate::test_support::credentials::{
    TEST_PRIVATE_KEY, authorized_user_json, external_account_document, impersonated_document, token_grant,
};
use crate::test_support::errors::{assert_failure, assert_message_omits};
use crate::test_support::http::{
    accept, capture_requests, capture_requests_responding, ok, read_captured_request, write_response,
};
use crate::test_support::proxy::behind_refusing_proxy;
use crate::types::temporal::format_epoch_millis;

/// The token of what `document` describes.
fn token_of(document: &Value) -> RenewedToken {
    let grant = Grant::from_document(document, TokenSource::JsonDocument, &[], None, None);
    RenewedToken::new(Supplier::Grant(grant.unwrap().unwrap()))
}

/// The expected signature is OpenSSL's.
#[test]
fn a_service_account_signs_its_token() {
    const EXPECTED: &str = "eyJhbGciOiJSUzI1NiIsImtpZCI6ImtleS1pZCIsInR5cCI6IkpXVCJ9.\
        eyJleHAiOjE5MDAwMDMzMDAsImlhdCI6MTg5OTk5OTcwMCwiaXNzIjoic2FAZXhhbXBsZS5jb20iLCJzY29wZSI6InNjb3BlLW9uZSBzY29w\
        ZS10d28iLCJzdWIiOiJzYUBleGFtcGxlLmNvbSJ9.\
        eHDvuTsKV2-58h2i3xjixNitNT9hGT6EabE_Er5c_i03Da72EC_VzPKEzWxuqTm-hPBUFZVUHP1nbfAOP51crdmXnnrD473cKCOksh8slhwD\
        fViAaLf0OmeVu6P4XnLC8MG65yphrs0a_6Ztjs4g4mZpK6nogniBC2yturdiulsyjGCJ8tpsQWKf6EPZSH1-1nS-fchx8-YYrXD3msiJFuPk\
        X0E73HfbVYZCPpfMcEF0A-mLW3j3EwnleK5unpvQo2q2uiAoBDHTb1fXeXiuB5-143AV-pVu02SDGBaTo4TJ8C_S64JsYYtV1Um3PwJEUS84\
        cZSIQtNgfFheXoW0-g";

    crate::runtime::install_crypto_provider();
    let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_900_000_000);
    let scopes = ["scope-one".into(), "scope-two".into()];
    let sign = |key: &str| signed_token("sa@example.com", "key-id", key, &scopes, now);
    assert_eq!(sign(TEST_PRIVATE_KEY).as_deref(), Some(EXPECTED));
    let truncated = TEST_PRIVATE_KEY.replacen("MIIE", "", 1);
    for key in ["", "secret", &truncated] {
        assert_eq!(sign(key), None);
    }
}

/// The options have priority over what a document says, and an empty field says nothing.
#[test]
fn a_document_can_name_its_scopes_and_quota_project() {
    let described = |document: &Value, scopes: &[Arc<str>]| {
        let grant = Grant::from_document(document, TokenSource::JsonDocument, scopes, None, None);
        grant.unwrap().unwrap()
    };
    for mut document in [
        external_account_document(),
        impersonated_document(external_account_document()),
    ] {
        document["scopes"] = json!(["own-scope"]);
        document["quota_project_id"] = "".into();
        document["universe_domain"] = "".into();
        let grant = described(&document, &[]);
        assert_eq!(grant.scopes, ["own-scope".into()]);
        assert_eq!((grant.quota_project, grant.universe), (None, None));
        assert_eq!(
            described(&document, &["configured".into()]).scopes,
            ["configured".into()]
        );
    }
}

/// What a user gets from a token endpoint that sends `answer`.
fn answered(answer: (u16, Value)) -> Result<HeaderMap, String> {
    let (endpoint, server) = capture_requests(vec![answer]);
    let mut document = authorized_user_json();
    document["token_uri"] = endpoint.into();
    let token = token_of(&document);
    let runtime = crate::runtime::new_runtime().unwrap();
    let headers = runtime.block_on(token.headers());
    server.served(1);
    headers.map_err(|failure| {
        let error = credentials_error("query failed", &failure);
        assert_message_omits(&error, &["secret"]);
        error.message
    })
}

#[test]
fn a_token_answer_is_checked() {
    let token = |token: Value| ok(json!({"access_token": token, "token_type": "Bearer"}));
    assert_eq!(answered(token("token".into())).unwrap()[AUTHORIZATION], "Bearer token");
    for (answer, fact) in [
        (token(7.into()), "an access_token string"),
        (token(" ".into()), "an access_token string"),
        (ok(json!("secret")), "an access_token string"),
        (ok(json!({"error": "secret"})), "an access_token string"),
        (token("line\nbreak-secret".into()), "not valid in an HTTP header"),
        (token("secret".repeat(ANSWER_LIMIT).into()), "exceeds 1 MiB"),
        // The error code in an answer that is too long to read is lost, its status is not.
        (
            (400, json!({"x": "secret".repeat(ANSWER_LIMIT), "z": "invalid_rapt"})),
            "HTTP 400",
        ),
    ] {
        let message = answered(answer).unwrap_err();
        assert!(message.contains(fact), "{fact}: {message}");
    }
}

/// A lifetime that makes no sense is taken for the usual hour, and one that has passed for none.
#[test]
fn the_lifetime_of_a_token_is_read() {
    let mut document = authorized_user_json();
    document["token_uri"] = "unused".into();
    let grant = Grant::from_document(&document, TokenSource::JsonDocument, &[], None, None);
    let grant = grant.unwrap().unwrap();
    for (expires_in, seconds) in [
        (json!(3599), 3_599.0),
        (json!("3599"), 3_599.0),
        (json!(59.5), 59.5),
        (json!(0), 0.0),
        (json!(-1), 0.0),
        (json!("NaN"), 0.0),
        (json!(1e300), 3_600.0),
        (json!("soon"), 3_600.0),
        (Value::Null, 3_600.0),
    ] {
        let answer = json!({"access_token": "token", "expires_in": expires_in}).to_string();
        let (_, lifetime) = grant.token_in(Service::Token, answer.as_bytes()).unwrap();
        assert_eq!(lifetime, Duration::from_secs_f64(seconds), "{expires_in}");
    }
    let answer = |expires_at: i64| json!({"expireTime": format_epoch_millis(expires_at, false)}).to_string();
    let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap();
    let now = i64::try_from(now.as_millis()).unwrap();
    let left = until_expiry(answer(now + 600_000).as_bytes()).unwrap();
    assert!(
        (Duration::from_secs(500)..=Duration::from_secs(600)).contains(&left),
        "{left:?}"
    );
    for unusable in [
        &answer(now - 1),
        &answer(now + 5_000),
        "{}",
        r#"{"expireTime": "soon"}"#,
    ] {
        assert_eq!(until_expiry(unusable.as_bytes()), None, "{unusable}");
    }
}

/// The Security Token Service may issue a new refresh token with an access token, and then the old
/// one is no longer good.
#[test]
fn a_workforce_user_adopts_a_new_refresh_token() {
    let grant = |refresh_token: Value| {
        let (status, mut answer) = token_grant("user-token");
        answer["expires_in"] = 0.into();
        answer["refresh_token"] = refresh_token;
        (status, answer)
    };
    let answers = ["second/token".into(), Value::Null, "".into(), 7.into(), Value::Null];
    let (endpoint, server) = capture_requests(answers.map(grant).to_vec());
    let mut document = authorized_user_json();
    document["type"] = "external_account_authorized_user".into();
    document["token_url"] = format!("{endpoint}/oauthtoken").into();
    let token = token_of(&document);
    let runtime = crate::runtime::new_runtime().unwrap();
    for _ in 0..5 {
        runtime.block_on(token.headers()).unwrap();
    }
    let mut expected = ["second/token"; 5];
    expected[0] = "refresh-token";
    for (request, refresh_token) in server.served(5).iter().zip(expected) {
        assert_eq!(request.line, "POST /oauthtoken HTTP/1.1");
        // "client-id:client-secret"
        let client = Some("Basic Y2xpZW50LWlkOmNsaWVudC1zZWNyZXQ=");
        assert_eq!(request.header("authorization"), client);
        assert_eq!(
            request.body,
            json!({"grant_type": "refresh_token", "refresh_token": refresh_token})
        );
    }
}

/// Only IAM is asked again, not whoever issued the token of the source.
#[test]
fn an_outage_of_iam_is_waited_out() {
    let target = ok(json!({"accessToken": "target-token", "expireTime": "2099-01-01T00:00:00Z"}));
    let answers = vec![token_grant("source-token"), (503, json!({})), (429, json!({})), target];
    let (endpoint, server) = capture_requests(answers);
    let mut source = authorized_user_json();
    source["token_uri"] = format!("{endpoint}/token").into();
    let token = token_of(&json!({
        "type": "impersonated_service_account",
        "service_account_impersonation_url": format!("{endpoint}/generate"),
        "source_credentials": source,
    }));
    let runtime = crate::runtime::new_runtime().unwrap();
    let headers = runtime.block_on(token.headers()).unwrap();
    assert_eq!(headers[AUTHORIZATION], "Bearer target-token");
    let requests = server.served(4);
    let paths: Vec<_> = requests.iter().map(|request| request.path()).collect();
    assert_eq!(paths, ["/token", "/generate", "/generate", "/generate"]);
}

/// Such as one from before the machine slept. HTTP/2 would send every request over it.
#[test]
fn a_silent_connection_is_not_used_again() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let mut document = authorized_user_json();
    document["token_uri"] = format!("http://{}/token", listener.local_addr().unwrap()).into();
    let server = std::thread::spawn(move || {
        let mut silent = Vec::new();
        loop {
            let mut stream = accept(&listener, None).unwrap();
            if read_captured_request(&mut stream).is_some() {
                let (status, answer) = token_grant("google-token");
                write_response(&mut stream, status, &answer);
                return silent;
            }
            // It speaks HTTP/2.
            silent.push(stream);
        }
    });

    crate::runtime::install_crypto_provider();
    let exchange = Exchange::default();
    exchange.share_pool(&build_http(http_builder().http2_prior_knowledge()).unwrap());
    let grant = Grant::from_document(&document, TokenSource::JsonDocument, &[], None, None);
    let grant = grant.unwrap().unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build();
    runtime.unwrap().block_on(async {
        // Its time limit passes at once.
        tokio::time::pause();
        let failure = grant.mint(&exchange).await.err().unwrap();
        assert!(failure.is_transient());
        tokio::time::resume();
        let minted = grant.mint(&exchange).await.unwrap();
        assert_eq!(minted.headers[AUTHORIZATION], "Bearer google-token");
    });
    server.join().unwrap();
}

fn metadata_server(host: &str) -> Supplier {
    Supplier::Grant(Grant {
        kind: Kind::MetadataServer {
            host: host.to_owned(),
            universe: OnceLock::new(),
        },
        source: TokenSource::MetadataServer,
        scopes: Vec::new(),
        quota_project: None,
        universe: None,
    })
}

/// A metadata server that failed to tell is asked again the next time.
#[test]
fn a_universe_is_remembered_once_it_is_known() {
    let mut answers = vec![(503, json!({})); 5];
    answers[0].0 = 403;
    answers[4] = ok(json!(7));
    let (endpoint, server) = capture_requests(answers);
    let supplier = metadata_server(endpoint.strip_prefix("http://").unwrap());
    let runtime = crate::runtime::new_runtime().unwrap();
    for expected in [None, None, Some("7"), Some("7")] {
        let universe = runtime.block_on(supplier.universe(&Exchange::default()));
        assert_eq!(universe.as_deref(), expected);
    }
    for request in server.served(5) {
        assert_eq!(request.path(), "/computeMetadata/v1/universe/universe-domain");
    }
}

/// Without a metadata server there are no credentials, but one that fails may work in a moment.
#[test]
fn a_metadata_server_that_fails_is_not_missing() {
    let runtime = crate::runtime::new_runtime().unwrap();
    let (dropping, server) = capture_requests_responding(1, |_| None);
    for (host, status) in [
        (dropping.strip_prefix("http://").unwrap(), Status::IO),
        // Refuses the connection.
        ("127.0.0.1:1", Status::IO),
        // The address of a broadcast, which nobody has.
        ("255.255.255.255", Status::Unauthenticated),
    ] {
        let token = RenewedToken::new(metadata_server(host));
        let failure = runtime.block_on(token.headers()).unwrap_err();
        assert!(failure.is_transient());
        assert_eq!(credentials_error("", &failure).status, status, "{host}: {failure}");
    }
    server.served(1);

    // One that has answered is there, even if nothing leads to it for a moment.
    let (answering, server) = capture_requests(vec![token_grant("token")]);
    let exchange = Exchange::default();
    let mint = |host| runtime.block_on(async { metadata_server(host).mint(&exchange).await.err() });
    assert!(mint(answering.strip_prefix("http://").unwrap()).is_none());
    let failure = mint("255.255.255.255").unwrap();
    assert_eq!(credentials_error("", &failure).status, Status::IO);
    server.served(1);
}

/// On another network, the name of the metadata server can lead anywhere.
#[test]
fn only_a_metadata_server_supplies_its_token() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let host = listener.local_addr().unwrap().to_string();
    let server = std::thread::spawn(move || {
        let mut stream = accept(&listener, None).unwrap();
        read_captured_request(&mut stream).unwrap();
        let body = json!({"access_token": "secret"}).to_string();
        let length = body.len();
        write!(
            stream,
            "HTTP/1.1 200 OK\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n{body}"
        )
        .unwrap();
    });
    let token = RenewedToken::new(metadata_server(&host));
    let runtime = crate::runtime::new_runtime().unwrap();
    let failure = runtime.block_on(token.headers()).unwrap_err();
    server.join().unwrap();
    assert!(
        failure.to_string().contains("lacks the header Metadata-Flavor"),
        "{failure}"
    );
}

/// The credential is not to blame, and asking again would not help.
#[test]
fn a_proxy_that_asks_for_a_password_refuses_no_credential() {
    let mut document = authorized_user_json();
    document["token_uri"] = "https://oauth.invalid/secret".into();
    let grant = Grant::from_document(&document, TokenSource::JsonDocument, &[], None, None);
    let grant = grant.unwrap().unwrap();
    let runtime = crate::runtime::new_runtime().unwrap();
    let (minted, asked) = behind_refusing_proxy(0, |http| {
        let exchange = Exchange::default();
        exchange.share_pool(&http);
        runtime.block_on(grant.mint(&exchange))
    });
    let failure = minted.err().unwrap();
    assert!(!failure.is_transient());
    let error = credentials_error("", &failure);
    let facts = ["the token service could not be reached: ", "HTTPS_PROXY"];
    assert_failure(&error, Status::Unauthenticated, &facts);
    assert_message_omits(&error, &["bigquery.auth.credentials", "secret"]);
    assert_eq!(asked, 1);
}
