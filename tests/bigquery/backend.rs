//! The BigQuery emulator named by the environment. Without one, the tests use real BigQuery.

use adbc_core::options::{OptionDatabase, OptionValue};
use adbc_driver_bigquery::options::{AuthenticationType, BigQueryDatabaseOption};

const REST_ENV: &str = "ADBC_BIGQUERY_EMULATOR_REST_ENDPOINT";
const STORAGE_ENV: &str = "ADBC_BIGQUERY_EMULATOR_STORAGE_ENDPOINT";

pub(crate) fn database_options() -> Vec<(OptionDatabase, OptionValue)> {
    let (rest, storage) = match (std::env::var(REST_ENV), std::env::var(STORAGE_ENV)) {
        (Err(_), Err(_)) => return Vec::new(),
        (Ok(rest), Ok(storage)) => (rest, storage),
        // With only one endpoint, the rest of the traffic would go to Google.
        _ => panic!("set both {REST_ENV} and {STORAGE_ENV}"),
    };
    let rest = rest.as_str();
    vec![
        (
            BigQueryDatabaseOption::AuthenticationType.into(),
            AuthenticationType::Anonymous.into(),
        ),
        (BigQueryDatabaseOption::Endpoint.into(), rest.into()),
        (BigQueryDatabaseOption::StorageEndpoint.into(), storage.as_str().into()),
        // Services the emulator lacks must not reach Google either.
        (BigQueryDatabaseOption::GcsEndpoint.into(), rest.into()),
        (BigQueryDatabaseOption::DataprocEndpoint.into(), rest.into()),
        (BigQueryDatabaseOption::VertexEndpoint.into(), rest.into()),
    ]
}

#[track_caller]
pub(crate) fn require_real_bigquery() {
    assert!(
        database_options().is_empty(),
        "this test requires real Google Cloud services; unset {REST_ENV} and {STORAGE_ENV}"
    );
}
