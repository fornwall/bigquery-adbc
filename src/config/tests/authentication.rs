//! Which options each `bigquery.auth_type` requires, accepts and refuses.

use super::*;
use crate::options::StringEnum as _;
use crate::test_support::errors::{assert_failure, assert_message_omits};

fn connect(options: &[(&str, &str)]) -> adbc_core::error::Result<()> {
    let options = options
        .iter()
        .map(|&(key, value)| (OptionDatabase::from(key), value.into()));
    let database = crate::BigQueryDriver::try_new()
        .unwrap()
        .new_database_with_opts(options)
        .unwrap();
    database.new_connection().map(drop)
}

/// Ignoring a credential would connect as another identity than the caller configured.
#[test]
fn options_the_authentication_type_ignores_are_refused() {
    const JSON: &[&str] = &["json_credential_file", "json_credential_string"];
    const USER: &[&str] = &["user_authentication"];
    const EXTERNAL: &[&str] = &["external_account"];
    const TOKEN: &[&str] = &["temporary_access_token"];

    let every_type: Vec<&str> = AuthenticationType::ALL.iter().map(|value| value.as_str()).collect();
    let except = |refused: &[&str]| -> Vec<&str> {
        let accepting = every_type.iter().copied().filter(|name| !refused.contains(name));
        accepting.collect()
    };
    let exchanges = except(&["temporary_access_token", "anonymous"]);
    let credentials = except(&["anonymous"]);
    let account = "sa@project.iam.gserviceaccount.com";
    let impersonation_url = IMPERSONATION_URL;
    for (key, value, accepting) in [
        ("bigquery.auth.credentials", "hunter2", JSON),
        ("bigquery.auth.credentials_type", "service_account", JSON),
        ("bigquery.auth.client_id", "hunter2", USER),
        ("bigquery.auth.client_secret", "hunter2", USER),
        ("bigquery.auth.refresh_token", "hunter2", USER),
        ("bigquery.auth.access_token_endpoint", "https://hunter2.example", USER),
        ("bigquery.auth.external_account.audience", "hunter2", EXTERNAL),
        (
            "bigquery.auth.external_account.request_url",
            "https://hunter2.example",
            EXTERNAL,
        ),
        ("bigquery.auth.external_account.request_data", "hunter2", EXTERNAL),
        (
            "bigquery.auth.external_account.impersonation_url",
            impersonation_url,
            EXTERNAL,
        ),
        (
            "bigquery.auth.external_account.subject_token_type",
            "urn:ietf:params:oauth:token-type:jwt",
            EXTERNAL,
        ),
        (
            "bigquery.auth.external_account.token_url",
            "https://hunter2.example",
            EXTERNAL,
        ),
        ("bigquery.auth.access_token", "hunter2", TOKEN),
        ("bigquery.auth.scopes", "hunter2", &exchanges),
        ("bigquery.auth.quota_project", "hunter2", &credentials),
        ("bigquery.impersonate.target_principal", account, &credentials),
        ("bigquery.impersonate.delegates", account, &credentials),
        ("bigquery.impersonate.scopes", "hunter2", &credentials),
        ("bigquery.impersonate.lifetime", "30m", &credentials),
    ] {
        for authentication_type in except(accepting) {
            let error = connect(&[("bigquery.auth_type", authentication_type), (key, value)]).unwrap_err();
            let selected = format!("has no effect with bigquery.auth_type {authentication_type:?}");
            assert_failure(&error, Status::InvalidArguments, &[key, &selected]);
            for name in accepting {
                assert_failure(&error, Status::InvalidArguments, &[&format!("{name:?}")]);
            }
            assert_message_omits(&error, &["hunter2"]);
        }
    }
}

#[test]
fn a_missing_credential_option_is_named() {
    for (authentication_type, required) in [
        (
            "json_credential_file",
            &[("bigquery.auth.credentials", "/nonexistent")][..],
        ),
        ("json_credential_string", &[("bigquery.auth.credentials", "{}")]),
        (
            "user_authentication",
            &[
                ("bigquery.auth.client_id", "hunter2"),
                ("bigquery.auth.client_secret", "hunter2"),
                ("bigquery.auth.refresh_token", "hunter2"),
            ],
        ),
        (
            "external_account",
            &[
                ("bigquery.auth.external_account.audience", "hunter2"),
                ("bigquery.auth.external_account.request_url", "https://hunter2.example"),
                ("bigquery.auth.external_account.request_data", "hunter2"),
            ],
        ),
        ("temporary_access_token", &[("bigquery.auth.access_token", "hunter2")]),
    ] {
        for (missing, _) in required {
            let mut options = vec![("bigquery.auth_type", authentication_type)];
            options.extend(required.iter().filter(|(key, _)| key != missing));
            let error = connect(&options).unwrap_err();
            let required = format!("{missing} is required for bigquery.auth_type {authentication_type:?}");
            assert_failure(&error, Status::InvalidArguments, &[&required]);
            assert_message_omits(&error, &["hunter2"]);
        }
    }
}

#[test]
fn impersonation_options_require_a_target() {
    for (key, value) in [
        ("bigquery.impersonate.delegates", "sa@project.iam.gserviceaccount.com"),
        ("bigquery.impersonate.lifetime", "30m"),
    ] {
        let error = connect(&[
            ("bigquery.auth_type", "json_credential_file"),
            ("bigquery.auth.credentials", "/nonexistent"),
            (key, value),
        ])
        .unwrap_err();
        let facts = [key, "require bigquery.impersonate.target_principal"];
        assert_failure(&error, Status::InvalidArguments, &facts);
    }
}
