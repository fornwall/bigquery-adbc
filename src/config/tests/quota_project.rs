//! Which project the requests of Application Default Credentials name for quota.

use serde_json::json;

use super::*;
use crate::test_support::credentials::{authorized_user_json, token_grant};
use crate::test_support::http::{capture_requests, ok};

const CHILD: &str = "BIGQUERY_ADBC_QUOTA_TEST_CHILD";
const QUOTA_ENV: &str = "GOOGLE_CLOUD_QUOTA_PROJECT";

/// `bigquery.auth.quota_project` comes first, then the environment variable, then the document.
#[test]
fn a_configured_quota_project_overrides_adc() {
    if std::env::var_os(CHILD).is_none() {
        let file = TemporaryFile::new("quota-project-adc", "{}");
        for ambient in [None, Some("ambient-quota")] {
            run_in_child(
                "tests::quota_project::a_configured_quota_project_overrides_adc",
                |child| {
                    child
                        .env(CHILD, "1")
                        .env("GOOGLE_APPLICATION_CREDENTIALS", file.path())
                        .envs(ambient.map(|project| (QUOTA_ENV, project)));
                },
            );
        }
        return;
    }
    let path = std::env::var("GOOGLE_APPLICATION_CREDENTIALS").unwrap();
    let ambient = std::env::var(QUOTA_ENV).ok();
    let target_token = ok(json!({"accessToken": "target-token", "expireTime": "2099-01-01T00:00:00Z"}));
    for (kind, mut answers, authorization, in_document) in [
        ("service_account", vec![], "Bearer ey", None),
        (
            "authorized_user",
            vec![token_grant("user-token")],
            "Bearer user-token",
            Some("file-quota"),
        ),
        (
            "impersonated_service_account",
            vec![token_grant("user-token"), target_token],
            "Bearer target-token",
            Some("file-quota"),
        ),
    ] {
        answers.push(table_resource());
        for configured in [None, Some("profile-quota")] {
            let (endpoint, server) = capture_requests(answers.clone());
            let user = with_field(authorized_user_json(), "token_uri", format!("{endpoint}/token"));
            let user = with_field(user, "quota_project_id", "file-quota");
            let document = match kind {
                "service_account" => service_account_json("quota-test@data-project.iam.gserviceaccount.com"),
                "authorized_user" => user,
                _ => {
                    let url =
                        format!("{endpoint}/v1/projects/-/serviceAccounts/target@example.com:generateAccessToken");
                    let document = with_field(impersonated_document(user), "service_account_impersonation_url", url);
                    with_field(document, "quota_project_id", "file-quota")
                }
            };
            std::fs::write(&path, document.to_string()).unwrap();
            let mut options = vec![
                ("adbc.bigquery.sql.project_id", "data-project"),
                ("adbc.bigquery.sql.api_endpoint", endpoint.as_str()),
            ];
            if let Some(configured) = configured {
                // dbt names the default authentication type.
                let auth_bigquery = "adbc.bigquery.sql.auth_type.auth_bigquery";
                options.push(("adbc.bigquery.sql.auth_type", auth_bigquery));
                options.push(("adbc.bigquery.sql.auth.quota_project", configured));
            }
            read_table_schema(&options);
            let requests = server.served(answers.len());
            let request = requests.last().unwrap();
            assert!(request.header("authorization").unwrap().starts_with(authorization));
            let expected = configured.or(ambient.as_deref()).or(in_document);
            assert_eq!(
                request.header("x-goog-user-project"),
                expected,
                "{kind}, {configured:?}, {ambient:?}"
            );
        }
    }
}
