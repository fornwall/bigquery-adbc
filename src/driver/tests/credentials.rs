//! The credential-carrying options (JSON, user authentication, impersonation, access tokens and
//! external accounts) and what they keep out of readable output.

use super::*;
use crate::options::StringEnum as _;
use crate::test_support::UNREACHABLE_ENDPOINT;
use crate::test_support::errors::{assert_failure, assert_message_omits};
use crate::test_support::options::{option_string, set_option, set_option_error};

/// A connection's derived `Debug` reaches the shared `ClientState` through `ExecutionContext` and
/// its `Cancellation`. The credential stays out of the output only because `DatabaseConfig` prints
/// `<redacted>` and `ClientState` prints which clients exist, not the clients; a field added to
/// either (a cached `ClientConfiguration`, a resolved token) would leak it from every
/// connection.
#[test]
fn a_connection_keeps_its_credential_out_of_debug_output() {
    let database = database_with(&[
        (Key::ProjectId, "fixture-project"),
        (Key::AuthenticationType, "json_credential_string"),
        (Key::AuthenticationCredentials, AUTHORIZED_USER_JSON),
        (Key::AllowUntrustedEndpoint, "true"),
    ]);
    // Build every client the connection can reach first: a credential that only materializes
    // once a client has been constructed would otherwise never be in the state under test.
    assert_all_clients_build(&database);
    let connection = database.new_connection().unwrap();

    let debug = format!("{connection:?}");
    assert!(debug.contains("<redacted>"));
    for secret in [
        AUTHORIZED_USER_JSON,
        "fixture-client-id",
        "fixture-client-secret",
        "fixture-refresh-token",
    ] {
        assert!(
            !debug.contains(secret),
            "a connection's Debug output disclosed a credential"
        );
    }
}

/// An empty credential option clears it, so it must not trip the unused-credential rejection or
/// authenticate as anybody.
#[test]
fn empty_credential_options_are_not_treated_as_configured() {
    let database = database_with(&[
        (Key::AuthenticationType, "anonymous"),
        (Key::AuthenticationCredentials, ""),
        (Key::AuthenticationClientId, ""),
        (Key::AuthenticationAccessToken, ""),
        (Key::AuthenticationExternalAccountAudience, ""),
        (Key::ImpersonationTargetPrincipal, ""),
    ]);
    let configuration = database.clients().configuration(&database.runtime).unwrap();
    let headers = database
        .runtime
        .block_on(configuration.credentials.headers(http::Extensions::new()))
        .unwrap();
    let google_cloud_auth::credentials::CacheableResource::New { data, .. } = headers else {
        panic!("expected new headers from a fresh request");
    };
    assert_eq!(data.get(http::header::AUTHORIZATION), None, "{data:?}");
    assert_eq!(configuration.execution_principal, None);
}

#[test]
fn user_authentication_builds_shared_clients_and_redacts_secrets() {
    let mut database = database_with(&[
        (Key::ProjectId, "oauth-project"),
        (Key::AuthenticationType, "user_authentication"),
    ]);
    for (option, value) in [
        (Key::AuthenticationClientId, "oauth-client-id"),
        (Key::AuthenticationClientSecret, "oauth-client-secret"),
        (Key::AuthenticationRefreshToken, "oauth-refresh-token"),
        (Key::AuthenticationQuotaProject, "oauth-quota-project"),
        (Key::Endpoint, "http://127.0.0.1:1"),
        (Key::StorageEndpoint, "http://127.0.0.1:2"),
        (Key::AllowUntrustedEndpoint, "true"),
        // A built client may mint a token in the background, which must not reach Google.
        (
            Key::AuthenticationAccessTokenEndpoint,
            &format!("{UNREACHABLE_ENDPOINT}/token"),
        ),
    ] {
        let previous_clients = database.clients().clone();
        let key = Key::ALIASES[option as usize].first().copied();
        set_option(&mut database, key.unwrap_or(option.as_str()), value);
        assert!(!Arc::ptr_eq(&previous_clients, database.clients()));
    }

    assert_eq!(option_string(&database, Key::AuthenticationClientId), "oauth-client-id");
    for option in [Key::AuthenticationClientSecret, Key::AuthenticationRefreshToken] {
        let error = database.get_option_string(option.into()).unwrap_err();
        assert_eq!(error.status, Status::NotFound);
        assert_message_omits(&error, &["oauth-client-secret", "oauth-refresh-token"]);
    }

    let debug = format!("{database:?}");
    assert!(debug.contains("oauth-client-id"));
    assert!(debug.contains("<redacted>"));
    assert!(!debug.contains("oauth-client-secret"));
    assert!(!debug.contains("oauth-refresh-token"));

    assert_all_clients_build(&database);
}

#[test]
fn impersonation_requires_a_target_and_valid_duration() {
    let mut database = database_with(&[
        (Key::AuthenticationType, "json_credential_string"),
        (Key::AuthenticationCredentials, AUTHORIZED_USER_JSON),
        (Key::AllowUntrustedEndpoint, "true"),
        // Scopes alone are a modifier, not a request to impersonate: dbt 2.0 sets them on
        // every connection, so they must not require a target.
        (Key::ImpersonationScopes, "scope-one"),
    ]);
    database.new_connection().unwrap();

    set_option(
        &mut database,
        Key::ImpersonationDelegates,
        "delegate@example.iam.gserviceaccount.com",
    );
    assert_eq!(database.new_connection().unwrap_err().status, Status::InvalidArguments);

    for invalid in ["", "0s", "-1s", "12h0m0.000000001s", "one hour"] {
        let result = database.set_option(Key::ImpersonationLifetime.into(), invalid.into());
        if invalid.is_empty() {
            result.unwrap();
        } else {
            assert_eq!(result.unwrap_err().status, Status::InvalidArguments);
        }
    }
    for (value, expected) in [
        ("500ms", "500ms"),
        ("1.25s", "1.25s"),
        ("2m3s", "2m3s"),
        ("12h", "12h0m0s"),
    ] {
        set_option(&mut database, Key::ImpersonationLifetime, value);
        assert_eq!(option_string(&database, Key::ImpersonationLifetime), expected);
    }
}

/// A static access token is a secret: settable through the dbt 2.0 alias, never readable, and
/// used exactly as configured, never replaced by the ambient identity.
#[test]
fn temporary_access_token_is_write_only_and_opens_connections() {
    const SECRET: &str = "temporary-access-token-secret-sentinel";

    let mut database = database_with(&[
        (
            "adbc.bigquery.sql.auth_type",
            "adbc.bigquery.sql.auth_type.temporary_access_token",
        ),
        ("adbc.bigquery.sql.auth.access_token", SECRET),
    ]);
    let unreadable = database
        .get_option_string(Key::AuthenticationAccessToken.into())
        .unwrap_err();
    assert_eq!(unreadable.status, Status::NotFound);
    assert_message_omits(&unreadable, &[SECRET]);
    assert!(!format!("{database:?}").contains(SECRET));

    database.new_connection().unwrap();

    // Without the token the same type reports the missing option instead.
    set_option(&mut database, Key::AuthenticationAccessToken, "");
    let missing = database.new_connection().unwrap_err();
    assert_failure(&missing, Status::InvalidArguments, &["bigquery.auth.access_token"]);
}

#[test]
fn external_account_accepts_dbt_profile_options_and_preserves_execution_principal() {
    let mut database = database_with(&[("adbc.bigquery.sql.project_id", "wif-project")]);
    let runtime = database.runtime.clone();
    let _guard = runtime.enter();
    for (option, value) in [
        (
            "adbc.bigquery.sql.auth_type",
            "adbc.bigquery.sql.auth_type.external_account",
        ),
        (
            "adbc.bigquery.sql.auth.external_account.audience",
            "//iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/pool/providers/provider",
        ),
        (
            "adbc.bigquery.sql.auth.external_account.request_url",
            "https://127.0.0.1:1/oauth?api_key=url-secret",
        ),
        (
            "adbc.bigquery.sql.auth.external_account.request_data",
            "client_secret=form-secret&grant_type=client_credentials",
        ),
        (
            "adbc.bigquery.sql.auth.external_account.impersonation_url",
            "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/test%40project.iam.gserviceaccount.com:generateAccessToken",
        ),
        (
            "adbc.bigquery.sql.impersonate.scopes",
            "https://www.googleapis.com/auth/bigquery,https://www.googleapis.com/auth/drive",
        ),
    ] {
        let previous = database.clients().clone();
        set_option(&mut database, option, value);
        assert!(!Arc::ptr_eq(&previous, database.clients()));
    }
    assert_eq!(option_string(&database, Key::AuthenticationType), "external_account");
    assert_eq!(
        option_string(&database, Key::AuthenticationExternalAccountAudience),
        database.config.external_account.audience.as_deref().unwrap()
    );
    for option in [
        Key::AuthenticationExternalAccountRequestUrl,
        Key::AuthenticationExternalAccountRequestData,
    ] {
        let error = database.get_option_string(option.into()).unwrap_err();
        assert_eq!(error.status, Status::NotFound);
    }
    for secret in ["url-secret", "form-secret"] {
        assert!(!format!("{database:?}").contains(secret));
    }
    assert_all_clients_build(&database);
    let configuration = crate::config::ClientConfiguration::build(&database.config).unwrap();
    assert_eq!(
        configuration.execution_principal.as_deref(),
        Some("test@project.iam.gserviceaccount.com")
    );
    set_option(&mut database, Key::AuthenticationExternalAccountImpersonationUrl, "");
    let configuration = crate::config::ClientConfiguration::build(&database.config).unwrap();
    assert_eq!(configuration.execution_principal, None);
    set_option(&mut database, Key::AuthenticationExternalAccountRequestData, "");
    let error = crate::config::ClientConfiguration::build(&database.config)
        .err()
        .unwrap();
    assert_failure(&error, Status::InvalidArguments, &["request_data"]);
}

/// Such values are refused when they are set. The last two need a setting that these options do not
/// have, but a complete external-account document does.
#[test]
fn external_account_option_values_are_checked_when_set() {
    let mut database = new_database();
    for (option, value, requirement) in [
        (
            Key::AuthenticationExternalAccountAudience,
            "//iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/my secret",
            "workload identity pool provider",
        ),
        (
            Key::AuthenticationExternalAccountRequestUrl,
            "idp.example/token?api_key=secret",
            "absolute HTTP or HTTPS URL",
        ),
        (
            Key::AuthenticationExternalAccountTokenUrl,
            "https://user:secret@sts.googleapis.com/v1/token",
            "absolute HTTP or HTTPS URL",
        ),
        (
            Key::AuthenticationExternalAccountImpersonationUrl,
            "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/secret@example.com:generateIdToken",
            "generateAccessToken URL",
        ),
        (
            Key::AuthenticationExternalAccountAudience,
            "//iam.googleapis.com/locations/global/workforcePools/secret/providers/provider",
            "bigquery.auth.credentials",
        ),
        (
            Key::AuthenticationExternalAccountSubjectTokenType,
            "urn:ietf:params:oauth:token-type:secret",
            "bigquery.auth.credentials",
        ),
    ] {
        for key in [option.as_str()].iter().chain(Key::ALIASES[option as usize]) {
            let error = set_option_error(&mut database, *key, value);
            assert_failure(&error, Status::InvalidArguments, &[key, requirement]);
            assert_message_omits(&error, &["secret"]);
        }
    }
}
