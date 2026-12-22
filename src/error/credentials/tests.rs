use http::HeaderMap;

use super::*;
use crate::test_support::errors::{assert_failure, assert_message_omits};

const ADC_FILE: TokenSource = TokenSource::AmbientFile("the file");

/// What a query reports after the auth library's `failure`.
fn reported(failure: CredentialsError, source: TokenSource, scopes: &[Arc<str>]) -> Error {
    let redacted = redacted(failure, source, scopes);
    for cause in chain(&redacted) {
        assert!(!format!("{cause:?} {cause}").contains("secret"));
    }
    credentials_error("query failed", &redacted)
}

/// Advice names the options that configure the credential that failed, and only those: a caller
/// with a service-account key is not told to run `gcloud auth application-default login`.
#[test]
fn a_refused_credential_gets_its_own_advice() {
    const LOGIN: &str = "gcloud auth application-default login";
    for (source, expected) in [
        (TokenSource::MetadataServer, LOGIN),
        (ADC_FILE, LOGIN),
        (TokenSource::JsonDocument, "bigquery.auth.credentials"),
        (TokenSource::RefreshToken, "bigquery.auth.refresh_token"),
        (TokenSource::ExternalAccount, "bigquery.auth.external_account.audience"),
        (TokenSource::Impersonation, "roles/iam.serviceAccountTokenCreator"),
    ] {
        // From beneath an impersonation, the failure of the credential itself is reported.
        let refusal = credential_refused(source, "the cause");
        let failure = reported(refusal, TokenSource::Impersonation, &[]);
        let facts = ["query failed: ", expected, " (underlying failure: the cause)"];
        assert_failure(&failure, Status::Unauthenticated, &facts);
        assert_eq!(
            failure.message.contains(LOGIN),
            expected == LOGIN,
            "{}",
            failure.message
        );
    }
}

/// Without any Application Default Credentials the metadata server is asked, so off Google Cloud a
/// failure to connect to it means that there are none. On Google Cloud it may answer the next
/// request, so the failure stays transient. Any other credential exists.
#[test]
fn only_the_metadata_server_is_missing_if_it_does_not_answer() {
    for source in [
        TokenSource::MetadataServer,
        ADC_FILE,
        TokenSource::RefreshToken,
        TokenSource::Impersonation,
    ] {
        let unreachable = || CredentialsError::from_source(true, std::io::Error::other("secret-url"));
        assert!(redacted(unreachable(), source, &[]).is_transient());
        let failure = reported(unreachable(), source, &[]);
        if matches!(source, TokenSource::MetadataServer) {
            assert_failure(
                &failure,
                Status::Unauthenticated,
                &["no usable Google Cloud Application"],
            );
        } else {
            assert_failure(&failure, Status::IO, &["the token service did not answer"]);
        }
        let unavailable = ServiceError::http(503, HeaderMap::new(), "secret-body".into());
        let failure = reported(CredentialsError::from_source(true, unavailable), source, &[]);
        assert_failure(&failure, Status::IO, &["the token service answered HTTP 503"]);
    }
}

/// The token endpoint names these causes only in the body, which is dropped.
#[test]
fn oauth_error_codes_survive_redaction() {
    let scopes = [Arc::from("scope-one"), Arc::from("scope-two")];
    for (code, scopes, expected) in [
        ("invalid_rapt", &scopes[..], "sign in again (invalid_rapt)"),
        ("invalid_scope", &scopes, "(invalid_scope): scope-one, scope-two;"),
        ("invalid_scope", &[], "bigquery.auth.refresh_token"),
        ("invalid_grant", &scopes, "bigquery.auth.refresh_token"),
    ] {
        let body = format!("failed to refresh user access token, body=<{{\"error\": \"{code}\", \"x\": \"secret\"}}>");
        let failure = CredentialsError::new(false, body, std::io::Error::other("400 Bad Request"));
        let failure = reported(failure, TokenSource::RefreshToken, scopes);
        assert_failure(&failure, Status::Unauthenticated, &[expected]);
    }
}

#[test]
fn an_impersonation_refusal_keeps_the_reason_iam_gives() {
    let refused = |source, body: &'static str| {
        let answer = ServiceError::http(403, HeaderMap::new(), body.into());
        reported(
            CredentialsError::new(false, "failed to fetch token", answer),
            source,
            &[],
        )
    };
    let disabled = r#"{"error": {"code": 403, "status": "PERMISSION_DENIED", "message": "The API is disabled.",
        "details": [{"@type": "type.googleapis.com/google.rpc.Help", "links": []},
            {"@type": "type.googleapis.com/google.rpc.ErrorInfo", "reason": "SERVICE_DISABLED"}]}}"#;
    // A credential document can impersonate a service account too.
    for source in [TokenSource::Impersonation, TokenSource::JsonDocument] {
        let failure = refused(source, disabled);
        let reason = "IAM refused generateAccessToken with HTTP 403 (SERVICE_DISABLED): The API is disabled.";
        assert_failure(&failure, Status::Unauthenticated, &[reason]);
        // The status belongs to the token request, not to the request that needed the token.
        assert_eq!(failure.details, None);
    }
    let unexplained = refused(TokenSource::Impersonation, r#"{"error": {"message": "denied"}}"#);
    assert_failure(&unexplained, Status::Unauthenticated, &["with HTTP 403: denied"]);
    let odd = refused(TokenSource::Impersonation, r#"{"accessToken": "secret"}"#);
    assert_message_omits(&odd, &["IAM refused"]);
}

/// No credential reports such an error, and its text could hold anything.
#[test]
fn an_unattributed_credential_error_is_not_quoted() {
    let source = CredentialsError::new(false, "secret-message", std::io::Error::other("secret-cause"));
    let failure = credentials_error("query failed", &source);
    assert_failure(&failure, Status::Unauthenticated, &["supplied no access token"]);
    assert_message_omits(&failure, &["secret"]);
}
