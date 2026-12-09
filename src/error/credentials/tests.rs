use super::*;
use crate::test_support::errors::{assert_failure, assert_message_omits};

fn reported(source: CredentialsError) -> Error {
    crate::error::google_error(
        "query failed",
        GoogleError::exhausted(GoogleError::authentication(source)),
    )
}

/// Advice names the options that configure the credential that failed, and only those: a caller
/// with a service-account key is not told to run `gcloud auth application-default login`.
#[test]
fn a_refused_credential_gets_its_own_advice() {
    use AuthenticationType as A;

    const ADC: &str = "gcloud auth application-default login";
    for (layer, expected) in [
        (CredentialLayer::Authentication(A::Default), ADC),
        (CredentialLayer::Authentication(A::ApplicationDefault), ADC),
        (
            CredentialLayer::Authentication(A::JsonCredentialFile),
            "bigquery.auth.credentials",
        ),
        (
            CredentialLayer::Authentication(A::JsonCredentialString),
            "bigquery.auth.credentials",
        ),
        (
            CredentialLayer::Authentication(A::UserAuthentication),
            "bigquery.auth.refresh_token",
        ),
        (
            CredentialLayer::Authentication(A::ExternalAccount),
            "bigquery.auth.external_account.audience",
        ),
        (CredentialLayer::Impersonation, "roles/iam.serviceAccountTokenCreator"),
    ] {
        let failure = reported(CredentialsError::from_source(
            false,
            CredentialFailure {
                layer,
                failure: TokenFailure::Refused,
                detail: Some("the cause".to_owned()),
            },
        ));
        assert_failure(
            &failure,
            Status::Unauthenticated,
            &["query failed: ", expected, " (underlying failure: the cause)"],
        );
        assert_eq!(failure.message.contains(ADC), expected == ADC, "{}", failure.message);
    }
}

/// No credential reports such an error, and its text could hold anything.
#[test]
fn an_unattributed_credential_error_is_not_quoted() {
    let source = CredentialsError::new(true, "secret-message", std::io::Error::other("secret-cause"));
    let failure = reported(source);
    assert_failure(
        &failure,
        Status::Unauthenticated,
        &["no usable Google Cloud Application Default Credentials", ADC_SOURCES],
    );
    assert_message_omits(&failure, &["secret"]);
}
