//! Database option read-back, client invalidation and credential redaction.

use super::*;
use crate::BigQueryDatabaseOption as Key;
use crate::test_support::errors::{assert_failure, assert_message_omits};
use crate::test_support::http::ok;
use crate::test_support::options::{
    assert_string_option, option_string, set_option, set_option_error,
};

#[test]
fn project_options_accept_opaque_identifiers_and_reject_unsafe_resource_segments() {
    let mut database = new_database();
    for option in [Key::ProjectId, Key::AuthenticationQuotaProject] {
        set_option(&mut database, option, "example.com:project");
        assert_eq!(option_string(&database, option), "example.com:project");
        let failure = set_option_error(&mut database, option, "SECRET/path");
        assert_failure(&failure, Status::InvalidArguments, &[option.as_str()]);
        assert_message_omits(&failure, &["SECRET"]);
        set_option(&mut database, option, "");
        assert_string_option(&database, option, None);
    }
}

#[test]
fn unreadable_database_options_are_reported_by_their_own_key() {
    let database = new_database();
    for &option in Key::ALL {
        let Err(error) = database.get_option_string(option.into()) else {
            continue;
        };
        assert_failure(&error, Status::NotFound, &[option.as_str()]);
    }
}

#[test]
fn database_options_round_trip_and_redact_credentials() {
    let mut database = new_database();

    set_option(
        &mut database,
        "adbc.bigquery.sql.auth_type",
        BigQueryAuthenticationType::Anonymous,
    );
    assert_eq!(
        option_string(&database, Key::AuthenticationType),
        "anonymous"
    );
    let original_clients = database.clients().clone();

    set_option(&mut database, Key::Location, "EU");
    for (option, alias, value) in [
        (
            Key::ProjectId,
            "adbc.bigquery.sql.project_id",
            "fixture-project",
        ),
        (
            Key::DatasetId,
            "adbc.bigquery.sql.dataset_id",
            "Sample_Dataset1",
        ),
    ] {
        set_option(&mut database, alias, value);
        assert_eq!(option_string(&database, alias), value);
        assert_eq!(option_string(&database, option), value);
    }
    assert!(Arc::ptr_eq(&original_clients, database.clients()));

    let rows = [
        (
            Key::AuthenticationType,
            "adbc.bigquery.sql.auth_type.json_credential_string",
            Some("json_credential_string"),
        ),
        (Key::AuthenticationCredentials, AUTHORIZED_USER_JSON, None),
        (
            Key::AuthenticationCredentialsType,
            BigQueryCredentialsType::AuthorizedUser.as_str(),
            Some(BigQueryCredentialsType::AuthorizedUser.as_str()),
        ),
        (
            Key::AuthenticationQuotaProject,
            "fixture-quota-project",
            Some("fixture-quota-project"),
        ),
        (Key::Endpoint, "127.0.0.1:1", Some("https://127.0.0.1:1")),
        (
            Key::StorageEndpoint,
            "127.0.0.1:2",
            Some("https://127.0.0.1:2"),
        ),
        (Key::AllowUntrustedEndpoint, "true", Some("true")),
        (
            Key::ImpersonationTargetPrincipal,
            "target@fixture-project.iam.gserviceaccount.com",
            Some("target@fixture-project.iam.gserviceaccount.com"),
        ),
        (
            Key::ImpersonationDelegates,
            "first@fixture-project.iam.gserviceaccount.com, second@fixture-project.iam.gserviceaccount.com",
            Some(
                "first@fixture-project.iam.gserviceaccount.com,second@fixture-project.iam.gserviceaccount.com",
            ),
        ),
        (
            Key::ImpersonationScopes,
            "scope-one, scope-two",
            Some("scope-one,scope-two"),
        ),
        (Key::ImpersonationLifetime, "1h30m0.5s", Some("1h30m0.5s")),
    ];

    for (option, value, _) in rows {
        let previous_clients = database.clients().clone();
        set_option(&mut database, option, value);
        assert!(
            !Arc::ptr_eq(&previous_clients, database.clients()),
            "{}",
            option.as_str()
        );
    }

    for (option, _, expected) in rows {
        assert_string_option(&database, option, expected);
    }
    assert_eq!(option_string(&database, Key::Location), "EU");

    let debug = format!("{database:?}");
    assert!(debug.contains("<redacted>"));
    for secret in [
        AUTHORIZED_USER_JSON,
        "fixture-client-secret",
        "fixture-refresh-token",
    ] {
        assert!(!debug.contains(secret));
    }
    database.new_connection().unwrap();

    set_option(&mut database, Key::AllowUntrustedEndpoint, "false");
    assert_eq!(
        option_string(&database, Key::AllowUntrustedEndpoint),
        "false"
    );
    let kind = Key::AuthenticationCredentialsType;
    set_option(&mut database, kind, "");
    assert_string_option(&database, kind, None);
}

#[test]
fn every_service_endpoint_option_round_trips_through_its_canonical_slot() {
    let mut database = new_database();
    let expected = ServiceEndpointKind::ALL.map(|kind| {
        format!(
            "https://{}.googleapis.com",
            kind.option().as_str().replace(['.', '_'], "-")
        )
    });

    for (kind, endpoint) in ServiceEndpointKind::ALL.into_iter().zip(&expected) {
        set_option(&mut database, kind.option(), endpoint.clone());
    }

    for (kind, endpoint) in ServiceEndpointKind::ALL.into_iter().zip(&expected) {
        assert_eq!(
            option_string(&database, kind.option()),
            *endpoint,
            "{}",
            kind.option().as_str()
        );
        assert_eq!(
            database.config.endpoints.get(kind),
            Some(endpoint.as_str()),
            "{kind:?} was not stored in its own endpoint slot"
        );
    }
}

#[test]
fn database_option_errors_do_not_disclose_payloads() {
    const SECRET: &str = "database-option-payload-secret-sentinel";

    let mut database = new_database();
    let bytes = || OptionValue::Bytes(SECRET.as_bytes().to_vec());
    for (key, value) in [
        (OptionDatabase::Uri, bytes()),
        (Key::AuthenticationCredentials.into(), bytes()),
        (Key::AuthenticationType.into(), SECRET.into()),
        (Key::AuthenticationType.into(), 1.into()),
        (Key::AuthenticationCredentialsType.into(), SECRET.into()),
        (Key::AllowUntrustedEndpoint.into(), SECRET.into()),
        (Key::AllowUntrustedEndpoint.into(), 1.into()),
    ] {
        let rendered = format!("{value:?}");
        let error = set_option_error(&mut database, key.clone(), value);
        assert_failure(&error, Status::InvalidArguments, &[key.as_ref()]);
        assert_message_omits(&error, &[SECRET, &rendered]);
    }
    assert!(!format!("{database:?}").contains(SECRET));
    assert_eq!(
        option_string(&database, Key::AllowUntrustedEndpoint),
        "false"
    );
    assert_eq!(
        option_string(&database, Key::AuthenticationType),
        BigQueryAuthenticationType::Default.as_str()
    );
}

#[test]
fn rejected_option_values_name_their_key_and_the_accepted_form() {
    const SECRET: &str = "option-payload-secret-sentinel";
    let mut database = new_database();
    for (option, value, accepted_form) in [
        (
            Key::Location,
            format!("{SECRET} US"),
            "a location name such as US, EU, or us-central1",
        ),
        (
            Key::ImpersonationTargetPrincipal,
            format!("{SECRET} @example.com"),
            "a service account email address",
        ),
        (
            Key::AuthenticationAccessTokenEndpoint,
            format!("https://example.com/ {SECRET}"),
            "a token endpoint URL",
        ),
        (
            Key::DatasetId,
            format!("{SECRET}-dataset"),
            "ASCII letters, digits, and underscores",
        ),
        (
            Key::ImpersonationLifetime,
            SECRET.to_owned(),
            "a Go duration such as 30m or 1h30m",
        ),
        (
            Key::ImpersonationLifetime,
            "13h".to_owned(),
            "at most 12 hours",
        ),
    ] {
        let error = set_option_error(&mut database, option, value);
        assert_failure(
            &error,
            Status::InvalidArguments,
            &[option.as_str(), accepted_form],
        );
        assert_message_omits(&error, &[SECRET]);
    }
}

#[test]
fn option_statuses_are_specific() {
    let mut database = new_database();
    assert_string_option(&database, Key::ProjectId, None);
    let unsupported = set_option_error(&mut database, OptionDatabase::Username, "user");
    assert_eq!(unsupported.status, Status::NotImplemented);

    let unknown = OptionDatabase::Other("this_option_does_not_exist".to_owned());
    for error in [
        database.get_option_string(unknown.clone()).unwrap_err(),
        database.get_option_int(unknown.clone()).unwrap_err(),
        database.get_option_double(unknown.clone()).unwrap_err(),
        database.get_option_bytes(unknown).unwrap_err(),
        database
            .get_option_int(Key::AuthenticationType.into())
            .unwrap_err(),
    ] {
        assert_eq!(error.status, Status::NotFound);
    }
}

/// `bigquery.user_agent` follows the driver's own user agent on every REST request of the
/// database's clients, and text a header cannot carry is refused without being echoed.
#[test]
fn the_user_agent_option_extends_the_drivers_own() {
    use crate::rest::request::{Request, send};

    const OPTION: Key = Key::UserAgent;

    let mut database = new_database();
    assert_string_option(&database, OPTION, None);
    for value in [
        "my-app/1.0\nsecret",
        "my-app/1.0\tsecret",
        "my-\u{e4}pp/secret",
    ] {
        let error = set_option_error(&mut database, OPTION, value);
        assert_eq!(error.status, Status::InvalidArguments, "{value:?}");
        assert_message_omits(&error, &["secret"]);
    }
    set_option(&mut database, OPTION, "my-app/1.0 (team data)");
    assert_string_option(&database, OPTION, Some("my-app/1.0 (team data)"));

    let (endpoint, captured) =
        crate::test_support::http::capture_requests(vec![ok(serde_json::json!({}))]);
    let credentials = google_cloud_auth::credentials::anonymous::Builder::new().build();
    let client = database.clients().rest_client().unwrap();
    database
        .runtime
        .block_on(send(
            None,
            &credentials,
            &client,
            Request::get(&format!("{endpoint}/agent"), "describe it"),
        ))
        .unwrap();
    assert_eq!(
        captured.join().unwrap()[0].header("user-agent"),
        Some(concat!(
            "bigquery-adbc/",
            env!("CARGO_PKG_VERSION"),
            " my-app/1.0 (team data)"
        ))
    );

    set_option(&mut database, OPTION, "");
    assert_string_option(&database, OPTION, None);
}
