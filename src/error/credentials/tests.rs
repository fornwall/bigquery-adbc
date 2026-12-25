use super::*;
use crate::test_support::errors::{assert_failure, assert_message_omits};

const ADC_FILE: TokenSource = TokenSource::AmbientFile("the file");

/// What a query reports after `failure`.
fn reported(failure: &CredentialFailure) -> Error {
    let failure = credentials_error("query failed", failure);
    assert_message_omits(&failure, &["secret"]);
    failure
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
        let failure = reported(&credential_refused(source, "the cause"));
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
fn only_a_metadata_server_can_be_missing() {
    let missing = no_metadata_server();
    assert!(missing.is_transient());
    let facts = ["no usable Google Cloud Application"];
    assert_failure(&reported(&missing), Status::Unauthenticated, &facts);
    for (service, source) in [
        (Service::MetadataServer, TokenSource::MetadataServer),
        (Service::Token, ADC_FILE),
        (Service::Token, TokenSource::RefreshToken),
        (Service::Iam, TokenSource::Impersonation),
    ] {
        let (name, advice) = match service {
            Service::MetadataServer => ("metadata server", ADC_REMEDY),
            _ => ("token service", "retry later"),
        };
        let unanswered = no_answer(service);
        assert!(unanswered.is_transient());
        let facts = [&format!("the {name} did not answer"), advice];
        assert_failure(&reported(&unanswered), Status::IO, &facts);
        for status in [408, 429, 500, 503] {
            let unavailable = rejected(service, source, &[], status, b"secret-body");
            assert!(unavailable.is_transient());
            let answer = format!("the {name} answered HTTP {status}");
            assert_failure(&reported(&unavailable), Status::IO, &[&answer]);
        }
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
        let body = format!("{{\"error\": \"{code}\", \"x\": \"secret\"}}");
        let failure = rejected(Service::Token, TokenSource::RefreshToken, scopes, 400, body.as_bytes());
        assert_failure(&reported(&failure), Status::Unauthenticated, &[expected]);
    }
}

#[test]
fn an_impersonation_refusal_keeps_the_reason_iam_gives() {
    let refused = |source, body: &str| reported(&rejected(Service::Iam, source, &[], 403, body.as_bytes()));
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
