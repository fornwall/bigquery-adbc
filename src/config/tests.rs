use std::sync::Arc;
use std::time::Duration;

use adbc_core::error::Status;
use adbc_core::options::OptionDatabase;
use adbc_core::{Connection as _, Database as _, Driver as _, Optionable as _};

use super::{
    BigQueryAuthenticationType, BigQueryCredentialsType, ClientConfiguration, DatabaseConfig,
    Secret, ServiceEndpointKind,
};
use crate::identifiers::ProjectIdentifier;
use crate::test_support::credentials::service_account_json;

mod authentication;
mod credentials;
mod impersonation;
mod proxy;
mod quota_project;
mod scopes;
mod trust;

fn settings(configure: impl FnOnce(&mut DatabaseConfig)) -> DatabaseConfig {
    let mut config = DatabaseConfig::default();
    configure(&mut config);
    config
}

struct TemporaryFile(std::path::PathBuf);

impl TemporaryFile {
    fn new(label: &str, contents: impl AsRef<[u8]>) -> Self {
        let path =
            std::env::temp_dir().join(format!("bigquery-adbc-{label}-{}.json", std::process::id()));
        std::fs::write(&path, contents).unwrap_or_else(|source| {
            panic!("failed to write the test credential file {path:?}: {source}")
        });
        Self(path)
    }

    fn path(&self) -> &str {
        self.0
            .to_str()
            .expect("the temporary directory path is valid UTF-8")
    }
}

impl Drop for TemporaryFile {
    fn drop(&mut self) {
        // A cleanup failure must report itself rather than panic: dropping while a failed
        // assertion unwinds would abort the whole test binary and hide that assertion.
        if let Err(source) = std::fs::remove_file(&self.0) {
            eprintln!(
                "failed to remove the test credential file {:?}: {source}",
                self.0
            );
        }
    }
}

const IMPERSONATION_URL: &str = "https://iamcredentials.googleapis.com/v1/projects/-/\
                                 serviceAccounts/target@data-project.iam.gserviceaccount.com:\
                                 generateAccessToken";

/// A workload identity federation document whose subject token file is never read.
fn external_account_document() -> serde_json::Value {
    serde_json::json!({
        "type": "external_account",
        "audience": "//iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/pool/providers/provider",
        "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
        "token_url": "https://sts.googleapis.com/v1/token",
        "credential_source": {"file": "/unused/subject-token"},
    })
}

fn impersonated_document(source: serde_json::Value) -> serde_json::Value {
    let document = serde_json::json!({
        "type": "impersonated_service_account",
        "service_account_impersonation_url": IMPERSONATION_URL,
    });
    with_field(document, "source_credentials", source)
}

fn with_field(
    mut document: serde_json::Value,
    field: &str,
    value: impl Into<serde_json::Value>,
) -> serde_json::Value {
    document[field] = value.into();
    document
}

/// Settings passing `document` itself as the JSON credential.
fn json_credentials(document: impl std::fmt::Display) -> DatabaseConfig {
    settings(|config| {
        config.authentication_type = BigQueryAuthenticationType::JsonCredentialString;
        config.credentials = Some(Secret::from(document.to_string()));
    })
}

/// Settings reading the JSON credential file at `path`.
fn json_credential_file(path: &str) -> DatabaseConfig {
    let mut config = json_credentials(path);
    config.authentication_type = BigQueryAuthenticationType::JsonCredentialFile;
    config
}

/// Settings reading `document` as a string, and as a file while the returned guard lives. Lib
/// tests share one process, so `label` must be unique to the calling test.
fn in_both_credential_modes(
    label: &str,
    document: &serde_json::Value,
) -> (TemporaryFile, [DatabaseConfig; 2]) {
    let file = TemporaryFile::new(label, document.to_string());
    let from_file = json_credential_file(file.path());
    (file, [json_credentials(document), from_file])
}

fn user_authentication_via(token_endpoint: &str, opt_in: bool) -> DatabaseConfig {
    settings(|config| {
        config.authentication_type = BigQueryAuthenticationType::UserAuthentication;
        config.user_authentication.client_id = Some(Arc::from("client-id"));
        config.user_authentication.client_secret = Some(Secret::from("client-secret"));
        config.user_authentication.refresh_token = Some(Secret::from("refresh-token"));
        config.user_authentication.access_token_endpoint = Some(Arc::from(token_endpoint));
        config.allow_untrusted_endpoint = opt_in;
    })
}

fn temporary_access_token(token: &str) -> DatabaseConfig {
    settings(|config| {
        config.authentication_type = BigQueryAuthenticationType::TemporaryAccessToken;
        config.access_token = Some(Secret::from(token));
    })
}

fn table_resource() -> (u16, serde_json::Value) {
    crate::test_support::http::ok(serde_json::json!({
        "type": "TABLE", "schema": {"fields": [{"name": "id", "type": "INTEGER"}]}
    }))
}

/// Reads the schema of `data-project.dataset.table` through a database configured by raw option
/// keys, as a dbt profile configures one.
fn read_table_schema(options: &[(&str, &str)]) {
    let mut driver = crate::BigQueryDriver::try_new().unwrap();
    let mut database = driver.new_database().unwrap();
    for &(key, value) in options {
        database
            .set_option(OptionDatabase::Other(key.to_owned()), value.into())
            .unwrap();
    }
    let schema = database
        .new_connection()
        .unwrap()
        .get_table_schema(Some("data-project"), Some("dataset"), "table")
        .unwrap();
    assert_eq!(schema.fields().len(), 1);
}
