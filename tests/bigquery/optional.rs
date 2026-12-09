//! Tests that an ordinary live run skips. They need more setup than a project and credentials, can fail
//! because of a BigQuery defect, or only measure.

#![allow(
    clippy::indexing_slicing,
    reason = "indexing a serde_json::Value by key yields null for an absent key instead of panicking"
)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use adbc_core::constants::ADBC_OPTION_VALUE_DISABLED;
use adbc_core::options::{OptionDatabase, OptionStatement, OptionValue};
use adbc_core::{Connection, Database, Driver, Statement};
use adbc_driver_bigquery::options::{
    AuthenticationType, BigQueryConnectionOption, BigQueryDatabaseOption, BigQueryStatementOption, CredentialsType,
};
use adbc_driver_bigquery::{BigQueryDriver, metadata};
use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::DataType;

use crate::storage_read::{ascending, storage_read_row_sequence};
use crate::support::{
    SCRATCH_DATASET, TempFile, connect_with, db_option, execute_sql, int64_column, open_database, option_string,
    prepare_query, project, query_batch, query_i64, query_string, read_all, row_count, scratch_fixture, scratch_table,
    scratch_tables, set_option,
};

/// BigQuery resolves a numeric project to its assigned ID in returned job references. Both
/// query submission APIs and option-only jobs must keep working after that canonicalization.
#[test]
#[ignore = "requires Google Cloud ADC and BIGQUERY_ADBC_PROJECT_NUMBER"]
fn numeric_project() {
    crate::backend::require_real_bigquery();
    let project_number = std::env::var("BIGQUERY_ADBC_PROJECT_NUMBER")
        .expect("set BIGQUERY_ADBC_PROJECT_NUMBER to the number of the integration project");
    let mut connection = connect_with([
        db_option(BigQueryDatabaseOption::ProjectId, project_number.as_str()),
        db_option(BigQueryDatabaseOption::DatasetId, SCRATCH_DATASET),
    ]);
    assert_eq!(query_string(&mut connection, "SELECT @@project_id"), project());

    let ([table, copied], _drop_tables) = scratch_tables(["numeric_project", "numeric_project_copy"]);
    let mut destination = prepare_query(&mut connection, "SELECT 42 AS answer");
    set_option(
        &mut destination,
        BigQueryStatementOption::DestinationTable,
        format!("{project_number}.{SCRATCH_DATASET}.{table}"),
    );
    assert!(destination.execute().unwrap().next().is_none());

    for catalog in [None, Some(project_number.as_str())] {
        let schema = connection
            .get_table_schema(catalog, Some(SCRATCH_DATASET), &table)
            .unwrap();
        assert_eq!(schema.field(0).name(), "answer");
        assert_eq!(schema.field(0).data_type(), &DataType::Int64);
    }

    // Unqualified names use the numeric current catalog. With no configured location, the copy
    // also looks up that project's dataset location before submitting its job.
    let mut copy = connection.new_statement().unwrap();
    set_option(&mut copy, BigQueryStatementOption::CopyTableSource, table);
    set_option(&mut copy, BigQueryStatementOption::CopyTableDestination, copied.clone());
    copy.execute_update().unwrap();
    let sql = format!("SELECT answer FROM `{copied}`");
    assert_eq!(query_i64(&mut connection, &sql), 42);
}

/// `SESSION_USER()` on the integration project, authenticated by `authentication` and `options`.
#[track_caller]
fn session_user(
    what: &str,
    authentication: AuthenticationType,
    options: impl IntoIterator<Item = (OptionDatabase, OptionValue)>,
) -> String {
    let mut connection = open_database(
        [
            db_option(BigQueryDatabaseOption::ProjectId, project()),
            db_option(BigQueryDatabaseOption::AuthenticationType, authentication),
        ]
        .into_iter()
        .chain(options),
    )
    .new_connection()
    .unwrap_or_else(|error| panic!("{what}: {error}"));
    query_string(&mut connection, "SELECT SESSION_USER()")
}

/// The JSON file that `gcloud auth application-default login` writes, or its override.
fn application_default_credentials() -> serde_json::Value {
    let path = std::env::var_os("GOOGLE_APPLICATION_CREDENTIALS").map_or_else(
        || {
            std::env::home_dir()
                .unwrap()
                .join(".config/gcloud/application_default_credentials.json")
        },
        std::path::PathBuf::from,
    );
    let document = std::fs::read(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    serde_json::from_slice(&document).unwrap()
}

/// The user of `gcloud auth application-default login`, through each way to pass its credentials.
#[test]
#[ignore = "requires Google Cloud ADC of a user"]
fn user_oauth() {
    crate::backend::require_real_bigquery();
    let authorized_user = application_default_credentials();
    assert_eq!(
        authorized_user["type"], "authorized_user",
        "run `gcloud auth application-default login`, or point GOOGLE_APPLICATION_CREDENTIALS at a user's credentials"
    );
    let field = |name: &str| authorized_user[name].as_str().unwrap().to_owned();

    let expected_principal = session_user(
        "discrete OAuth credentials",
        AuthenticationType::UserAuthentication,
        [
            db_option(BigQueryDatabaseOption::AuthenticationClientId, field("client_id")),
            db_option(
                BigQueryDatabaseOption::AuthenticationClientSecret,
                field("client_secret"),
            ),
            db_option(
                BigQueryDatabaseOption::AuthenticationRefreshToken,
                field("refresh_token"),
            ),
        ],
    );
    assert!(!expected_principal.is_empty());

    let document = authorized_user.to_string();
    // The file holds a refresh token, so it is private and removed on unwind.
    let file = TempFile::new(&format!("{}.json", scratch_table("oauth")), document.as_bytes());
    for (credential_form, authentication_type, credentials) in [
        (
            "authorized-user JSON credential file",
            AuthenticationType::JsonCredentialFile,
            file.0.to_str().expect("temporary credential path is UTF-8"),
        ),
        (
            "authorized-user JSON credential string",
            AuthenticationType::JsonCredentialString,
            document.as_str(),
        ),
    ] {
        let principal = session_user(
            credential_form,
            authentication_type,
            [
                db_option(BigQueryDatabaseOption::AuthenticationCredentials, credentials),
                db_option(
                    BigQueryDatabaseOption::AuthenticationCredentialsType,
                    CredentialsType::AuthorizedUser,
                ),
            ],
        );
        assert_eq!(principal, expected_principal, "{credential_form}");
    }

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let access_token = runtime.block_on(async {
        let credentials = google_cloud_auth::credentials::user_account::Builder::new(authorized_user)
            .build_access_token_credentials()
            .unwrap_or_else(|_| panic!("could not build the OAuth token provider"));
        credentials
            .access_token()
            .await
            // Upstream failures may echo credential material.
            .unwrap_or_else(|_| panic!("could not refresh the OAuth access token"))
            .token
    });
    let principal = session_user(
        "temporary access token",
        AuthenticationType::TemporaryAccessToken,
        [db_option(
            BigQueryDatabaseOption::AuthenticationAccessToken,
            access_token,
        )],
    );
    assert_eq!(principal, expected_principal);
}

/// A key of a service account that can run jobs in the integration project, as a file and a string.
#[test]
#[ignore = "requires BIGQUERY_ADBC_SERVICE_ACCOUNT_KEY_FILE"]
fn service_account_key() {
    crate::backend::require_real_bigquery();
    let key_path = std::env::var("BIGQUERY_ADBC_SERVICE_ACCOUNT_KEY_FILE")
        .expect("set BIGQUERY_ADBC_SERVICE_ACCOUNT_KEY_FILE to the path of a service-account key");
    let key_json = std::fs::read_to_string(&key_path).unwrap();
    let key: serde_json::Value = serde_json::from_str(&key_json).unwrap();
    let expected_principal = key["client_email"].as_str().unwrap();

    for (credential_form, authentication_type, credentials) in [
        ("JSON credential file", AuthenticationType::JsonCredentialFile, key_path),
        (
            "JSON credential string",
            AuthenticationType::JsonCredentialString,
            key_json,
        ),
    ] {
        let principal = session_user(
            credential_form,
            authentication_type,
            [
                db_option(BigQueryDatabaseOption::AuthenticationCredentials, credentials),
                db_option(
                    BigQueryDatabaseOption::AuthenticationCredentialsType,
                    CredentialsType::ServiceAccount,
                ),
            ],
        );
        assert_eq!(principal, expected_principal, "{credential_form}");
    }
}

/// A missing Storage Read permission falls back to a complete REST read instead of failing, and
/// leaves the configured opt-out unchanged. The driver exchanges ADC for a keyless service
/// account's token, and BigQuery confirms that identity before the permission-sensitive read.
#[test]
#[ignore = "requires permission to impersonate an account without bigquery.readsessions.create"]
fn storage_read_denied() {
    crate::backend::require_real_bigquery();
    let service_account = std::env::var("BIGQUERY_ADBC_STORAGE_READ_DENIED_SERVICE_ACCOUNT")
        .unwrap_or_else(|_| format!("bigquery-adbc-no-readsession@{}.iam.gserviceaccount.com", project()));
    let mut connection = connect_with([
        db_option(BigQueryDatabaseOption::ProjectId, project()),
        db_option(
            BigQueryDatabaseOption::ImpersonationTargetPrincipal,
            service_account.as_str(),
        ),
    ]);
    assert_eq!(
        query_string(&mut connection, "SELECT SESSION_USER()"),
        service_account,
        "BigQuery must execute as the impersonated service account"
    );
    let opt_out = BigQueryConnectionOption::UseStorageApiDisabledClient;
    assert_eq!(option_string(&connection, opt_out), ADBC_OPTION_VALUE_DISABLED);

    let mut statement = prepare_query(&mut connection, &storage_read_row_sequence(" ORDER BY n"));
    let (schema, batches) = read_all(&mut statement);
    assert_eq!(
        schema.metadata().get(metadata::STATEMENT_TYPE),
        Some(&"SELECT".to_owned())
    );
    assert_eq!(int64_column(&batches), ascending());

    assert_eq!(
        option_string(&connection, opt_out),
        ADBC_OPTION_VALUE_DISABLED,
        "automatic fallback must not change the configured opt-out"
    );
}

/// Recreates one table 16 times, with no pause between the SQL `DROP` and the driver's create and
/// ingest. BigQuery can look up the dropped table (<https://issuetracker.google.com/issues/553199047>)
/// for longer than the driver retries.
#[test]
#[ignore = "BigQuery's stale table lookup can fail it; requires Google Cloud ADC and write access to the scratch dataset"]
fn rapid_table_recreation() {
    let (table, _drop_table, mut connection) = scratch_fixture("recreate_ingest");
    for generation in 0..16 {
        // The type alternates, so the rows do not fit the table before.
        let values: ArrayRef = if generation % 2 == 0 {
            Arc::new(Int64Array::from(vec![generation; 4]))
        } else {
            Arc::new(StringArray::from(vec![generation.to_string(); 4]))
        };
        let mut ingest = connection.new_statement().unwrap();
        set_option(&mut ingest, OptionStatement::TargetTable, table.clone());
        ingest
            .bind(RecordBatch::try_from_iter([("value", values.clone())]).unwrap())
            .unwrap();
        execute_sql(&mut connection, &format!("DROP TABLE IF EXISTS `{table}`"));
        let started = Instant::now();
        let rows = ingest
            .execute_update()
            .unwrap_or_else(|error| panic!("generation {generation} failed after {:?}: {error}", started.elapsed()));
        assert_eq!(rows, Some(4), "generation {generation}");
        let read = query_batch(&mut connection, &format!("SELECT value FROM `{table}`"));
        assert_eq!(read.column(0).to_data(), values.to_data(), "generation {generation}");
    }
}

/// A database opened after another on the same driver closed takes the REST connection pool it
/// left, so its first query skips the TCP and TLS handshakes; the rest of its first-query penalty
/// is its credential's first token. Prints the median penalty of the databases after the first,
/// which `docs/PERFORMANCE.md` (Sequential databases) records: run with `--nocapture`.
#[test]
#[ignore = "requires Google Cloud ADC and access to the integration project"]
fn sequential_databases_measurement() {
    let mut driver = BigQueryDriver::try_new().unwrap();
    let mut penalties = Vec::new();
    for round in 0..12 {
        let database = driver
            .new_database_with_opts(
                [db_option(BigQueryDatabaseOption::ProjectId, project())]
                    .into_iter()
                    .chain(crate::backend::database_options()),
            )
            .unwrap();
        let mut connection = database.new_connection().unwrap();
        let mut elapsed = [Duration::ZERO; 2];
        for query in &mut elapsed {
            let started = Instant::now();
            let mut statement = prepare_query(&mut connection, "SELECT 1 AS n");
            let (_, batches) = read_all(&mut statement);
            assert_eq!(row_count(&batches), 1);
            *query = started.elapsed();
        }
        if round > 0 {
            penalties.push(elapsed[0].saturating_sub(elapsed[1]));
        }
    }
    penalties.sort_unstable();
    eprintln!(
        "a later database's first SELECT 1 minus its second, median of {}: {:?}",
        penalties.len(),
        penalties[penalties.len() / 2]
    );
}
