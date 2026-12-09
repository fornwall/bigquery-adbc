//! Opening a database from a URI or a builder.

use super::*;
use crate::test_support::errors::assert_failure;
use crate::test_support::options::assert_string_option;

#[test]
fn builder_settings_override_the_uri_in_any_order() {
    let database = BigQueryDatabase::builder()
        .project("builder-project")
        .location("EU")
        .uri("bigquery:///uri-project?DatasetId=uri_dataset&Location=US")
        .option(Key::UserAgent, "my-app/1.0")
        .open()
        .unwrap();
    for (key, value) in [
        (Key::ProjectId, "builder-project"),
        (Key::DatasetId, "uri_dataset"),
        (Key::Location, "EU"),
        (Key::UserAgent, "my-app/1.0"),
    ] {
        assert_string_option(&database, key, Some(value));
    }

    let database = BigQueryDatabase::open("bigquery:///uri-project").unwrap();
    assert_string_option(&database, Key::ProjectId, Some("uri-project"));
}

#[test]
fn builder_credentials_select_their_authentication_type() {
    let builder = || BigQueryDatabase::builder().project("my-project").dataset("my_dataset");
    for (builder, authentication) in [
        (builder(), AuthenticationType::Default),
        (
            builder().credentials_file("key.json"),
            AuthenticationType::JsonCredentialFile,
        ),
        (
            builder().credentials_json("{}"),
            AuthenticationType::JsonCredentialString,
        ),
        (
            builder().access_token("token"),
            AuthenticationType::TemporaryAccessToken,
        ),
    ] {
        let database = builder.open().unwrap();
        assert_string_option(&database, Key::AuthenticationType, Some(authentication.as_str()));
        assert_string_option(&database, Key::DatasetId, Some("my_dataset"));
    }
}

/// Neither credential is silently left unused.
#[test]
fn builder_refuses_two_credentials() {
    let database = BigQueryDatabase::builder()
        .credentials_file("key.json")
        .access_token("token")
        .open()
        .unwrap();
    let error = database.connect().unwrap_err();
    assert_failure(&error, Status::InvalidArguments, &["bigquery.auth.credentials"]);
}

#[test]
fn builder_debug_output_omits_values() {
    let builder = BigQueryDatabase::builder().project("my-project").access_token("secret");
    let debug = format!("{builder:?}");
    assert!(debug.contains("bigquery.auth.access_token"), "{debug}");
    assert!(!debug.contains("secret"), "{debug}");
}
