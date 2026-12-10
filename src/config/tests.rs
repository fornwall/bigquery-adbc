use std::sync::Arc;
use std::time::Duration;

use adbc_core::error::Status;
use adbc_core::options::OptionDatabase;
use adbc_core::{Connection as _, Database as _, Driver as _, Optionable as _};

use super::{AuthenticationType, ClientConfiguration, CredentialsType, DatabaseConfig, Secret, ServiceEndpointKind};
use crate::identifiers::ProjectIdentifier;
use crate::test_support::credentials::{
    IMPERSONATION_URL, external_account_document, impersonated_document, service_account_json,
};

mod authentication;
mod credentials;
mod discovery;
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

/// A runtime that is never driven, to build credentials on whose documents name real hosts: the
/// auth library starts to refresh a token as it builds a credential, and only a driven runtime runs
/// that refresh. A credential's HTTP client needs the crypto provider that a driver runtime installs.
fn idle_runtime() -> tokio::runtime::Runtime {
    crate::runtime::install_crypto_provider();
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap()
}

/// The environment variable that `gcloud`'s configuration directory is found by, and the directory
/// below it.
const GCLOUD_HOME: (&str, &str) = if cfg!(windows) {
    ("APPDATA", "gcloud")
} else {
    ("HOME", ".config/gcloud")
};

struct TemporaryFile(std::path::PathBuf);

impl TemporaryFile {
    fn new(label: &str, contents: impl AsRef<[u8]>) -> Self {
        let path = std::env::temp_dir().join(format!("bigquery-adbc-{label}-{}.json", std::process::id()));
        std::fs::write(&path, contents)
            .unwrap_or_else(|source| panic!("failed to write the test credential file {path:?}: {source}"));
        Self(path)
    }

    #[cfg(unix)]
    fn pipe(label: &str) -> Self {
        let path = std::env::temp_dir().join(format!("bigquery-adbc-{label}-{}", std::process::id()));
        let created = std::process::Command::new("mkfifo").arg(&path).status().unwrap();
        assert!(created.success());
        Self(path)
    }

    fn path(&self) -> &str {
        self.0.to_str().expect("the temporary directory path is valid UTF-8")
    }
}

impl Drop for TemporaryFile {
    fn drop(&mut self) {
        // A cleanup failure must report itself rather than panic: dropping while a failed
        // assertion unwinds would abort the whole test binary and hide that assertion.
        if let Err(source) = std::fs::remove_file(&self.0) {
            eprintln!("failed to remove the test credential file {:?}: {source}", self.0);
        }
    }
}

fn with_field(mut document: serde_json::Value, field: &str, value: impl Into<serde_json::Value>) -> serde_json::Value {
    document[field] = value.into();
    document
}

/// Settings passing `document` itself as the JSON credential.
fn json_credentials(document: impl std::fmt::Display) -> DatabaseConfig {
    settings(|config| {
        config.authentication_type = AuthenticationType::JsonCredentialString;
        config.credentials = Some(Secret::from(document.to_string()));
    })
}

/// Settings reading the JSON credential file at `path`.
fn json_credential_file(path: &str) -> DatabaseConfig {
    let mut config = json_credentials(path);
    config.authentication_type = AuthenticationType::JsonCredentialFile;
    config
}

/// Settings reading `document` as a string, and as a file while the returned guard lives. Lib
/// tests share one process, so `label` must be unique to the calling test.
fn in_both_credential_modes(label: &str, document: &serde_json::Value) -> (TemporaryFile, [DatabaseConfig; 2]) {
    let file = TemporaryFile::new(label, document.to_string());
    let from_file = json_credential_file(file.path());
    (file, [json_credentials(document), from_file])
}

fn user_authentication_via(token_endpoint: &str, opt_in: bool) -> DatabaseConfig {
    settings(|config| {
        config.authentication_type = AuthenticationType::UserAuthentication;
        config.user_authentication.client_id = Some(Arc::from("client-id"));
        config.user_authentication.client_secret = Some(Secret::from("client-secret"));
        config.user_authentication.refresh_token = Some(Secret::from("refresh-token"));
        config.user_authentication.access_token_endpoint = Some(Arc::from(token_endpoint));
        config.allow_untrusted_endpoint = opt_in;
    })
}

fn temporary_access_token(token: &str) -> DatabaseConfig {
    settings(|config| {
        config.authentication_type = AuthenticationType::TemporaryAccessToken;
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
