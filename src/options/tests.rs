use adbc_core::error::Status;

use super::*;
use crate::test_support::errors::assert_message_omits;

const KEY: &str = "test.option";
const SECRET: &str = "option-payload-secret-sentinel";

#[test]
fn alternatives_are_listed_in_order() {
    assert_eq!(or_list::<&str>(&[]), "");
    assert_eq!(or_list(&["a"]), "a");
    assert_eq!(enum_names::<QueryPriority>(), r#""INTERACTIVE" or "BATCH""#);
    assert_eq!(
        enum_names::<WriteDisposition>(),
        r#""WRITE_EMPTY", "WRITE_APPEND", or "WRITE_TRUNCATE""#
    );
}

#[test]
fn type_errors_name_both_types_but_not_the_value() {
    for (error, expected, received) in [
        (integer_value(KEY, 1.5.into()).unwrap_err(), "integer", "double"),
        (bytes_value(KEY, 42.into()).unwrap_err(), "bytes", "integer"),
        (bytes_value(KEY, SECRET.into()).unwrap_err(), "bytes", "string"),
        (
            string_value(KEY, SECRET.as_bytes().into()).unwrap_err(),
            "string",
            "bytes",
        ),
    ] {
        assert_eq!(
            error.message,
            format!("BigQuery option {KEY} takes a value of type {expected}, not {received}")
        );
    }
}

#[test]
fn integers_accept_strings_and_hide_rejected_ones() {
    assert_eq!(integer_value(KEY, (-7).into()).unwrap(), -7);
    assert_eq!(integer_value(KEY, " 42 ".into()).unwrap(), 42);
    for value in [SECRET, "1.5", "", "9223372036854775808"] {
        let error = integer_value(KEY, value.into()).unwrap_err();
        assert_eq!(error.status, Status::InvalidArguments);
        assert_message_omits(&error, &[SECRET]);
    }
}

#[test]
fn booleans_accept_true_and_false_in_any_case() {
    for (value, expected) in [("true", true), ("TrUe", true), ("false", false), ("FALSE", false)] {
        assert_eq!(boolean_value(KEY, value.into()).unwrap(), expected, "{value}");
    }
    for value in ["", "1", "yes", " true", SECRET] {
        let error = boolean_value(KEY, value.into()).unwrap_err();
        assert_eq!(
            error.message,
            r#"BigQuery option test.option must be "true" or "false""#
        );
    }
}

/// A name matches in any case, which is unambiguous only while no table has two that are equal
/// ignoring it.
#[test]
fn names_are_distinct_ignoring_case() {
    for definitions in [
        DATABASE.own,
        CONNECTION.own,
        STATEMENT.own,
        AuthenticationType::DEFINITIONS,
        CreateDisposition::DEFINITIONS,
        CredentialsType::DEFINITIONS,
        ParameterMode::DEFINITIONS,
        QueryPriority::DEFINITIONS,
        WriteDisposition::DEFINITIONS,
    ] {
        for (index, definition) in definitions.iter().enumerate() {
            for name in definition.names {
                for spelling in [name.to_lowercase(), name.to_uppercase()] {
                    assert_eq!(position(definitions, &spelling), Some(index), "{spelling}");
                }
                assert_eq!(position(definitions, &format!("{name} ")), None);
            }
        }
        assert_eq!(position(definitions, ""), None);
    }
}

/// The names that the active Go driver translates (`optionRemapping` in `go/driver.go`), except for
/// options this driver does not support, and those that dbt 2.0 sends besides.
#[test]
fn go_and_dbt_aliases_resolve() {
    for (definitions, alias, canonical, names) in [
        (
            DATABASE.own,
            "adbc.bigquery.sql.",
            "bigquery.",
            "auth.access_token auth.access_token_endpoint auth.client_id auth.client_secret \
             auth.external_account.audience auth.external_account.impersonation_url \
             auth.external_account.request_data auth.external_account.request_url auth.quota_project \
             auth.refresh_token auth_type dataset_id endpoint impersonate.delegates impersonate.lifetime \
             impersonate.scopes impersonate.target_principal location project_id storage_endpoint",
        ),
        (
            CONNECTION.own,
            "adbc.bigquery.sql.",
            "bigquery.",
            "query.prefetch_concurrency query.use_storage_api_disabled_client",
        ),
        (
            STATEMENT.own,
            "adbc.bigquery.sql.query.",
            "bigquery.query.",
            "create_disposition create_session default_dataset_id default_project_id destination_table \
             disable_query_cache dry_run job_creation_timeout job_timeout labels link_failed_job max_billing_tier \
             max_bytes_billed parameter_mode prefetch_concurrency priority use_storage_api_disabled_client write_disposition",
        ),
        (
            AuthenticationType::DEFINITIONS,
            "adbc.bigquery.sql.auth_type.",
            "",
            "anonymous app_default_credentials auth_bigquery external_account json_credential_file \
             json_credential_string temporary_access_token user_authentication",
        ),
        (
            ParameterMode::DEFINITIONS,
            "adbc.bigquery.sql.query.parameter_mode_",
            "",
            "named positional",
        ),
    ] {
        for name in names.split(' ') {
            let option = &definitions[position(definitions, &format!("{alias}{name}")).expect(name)];
            assert_eq!(option.name(), format!("{canonical}{name}"));
        }
    }
    for (alias, option) in [
        ("auth_credentials", BigQueryDatabaseOption::AuthenticationCredentials),
        ("api_endpoint", BigQueryDatabaseOption::Endpoint),
        ("storage_read_api_endpoint", BigQueryDatabaseOption::StorageEndpoint),
    ] {
        let name = format!("adbc.bigquery.sql.{alias}");
        assert_eq!(BigQueryDatabaseOption::from_name(&name), Some(option));
    }
}

/// serde's position for a well-formed document of the wrong shape is no help, so only a syntax error
/// is located.
#[test]
fn json_objects_tell_a_wrong_shape_from_a_syntax_error() {
    let decode = |value: &str| json_object_value::<String>(KEY, value, "an object of strings");
    for (value, problem) in [
        ("[1]", "well-formed JSON of another shape"),
        (r#"{"a": 1}"#, "well-formed JSON of another shape"),
        (
            r#"{"a" "secret"}"#,
            "not well-formed JSON: parsing stopped at line 1 column 6",
        ),
    ] {
        assert_eq!(
            decode(value).unwrap_err().message,
            format!("BigQuery option test.option must be an object of strings; it is {problem}")
        );
    }
    assert_eq!(decode("").unwrap(), None);
    assert_eq!(decode("{}").unwrap(), None);
}
