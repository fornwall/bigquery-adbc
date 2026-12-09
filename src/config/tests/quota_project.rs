//! Explicit quota-project precedence at the authenticated HTTP request boundary.

use serde_json::json;

use super::*;
use crate::test_support::credentials::{authorized_user_json, service_account_json, token_grant};
use crate::test_support::http::{capture_requests, ok};

const ADC_CHILD: &str = "BIGQUERY_ADBC_QUOTA_TEST_CHILD";
const QUOTA_ENV: &str = "GOOGLE_CLOUD_QUOTA_PROJECT";

fn assert_adc_quota_projects() {
    let path = std::env::var("GOOGLE_APPLICATION_CREDENTIALS").unwrap();
    let ambient = std::env::var(QUOTA_ENV).ok();
    for credential_type in ["service_account", "authorized_user", "impersonated_service_account"] {
        for configured in [None, Some("profile-quota")] {
            for authentication_type in [None, Some("adbc.bigquery.sql.auth_type.auth_bigquery")] {
                let mut responses = Vec::new();
                if credential_type != "service_account" {
                    responses.push(token_grant("user-token"));
                }
                if credential_type == "impersonated_service_account" {
                    responses.push(ok(
                        json!({"accessToken": "target-token", "expireTime": "2099-01-01T00:00:00Z"}),
                    ));
                }
                responses.push(table_resource());
                let (endpoint, server) = capture_requests(responses);
                let mut user = authorized_user_json();
                user["token_uri"] = json!(format!("{endpoint}/token"));
                user["quota_project_id"] = json!("file-quota");
                let document = match credential_type {
                    "service_account" => service_account_json("quota-test@data-project.iam.gserviceaccount.com"),
                    "authorized_user" => user,
                    _ => json!({
                        "type": "impersonated_service_account", "source_credentials": user,
                        "quota_project_id": "file-quota",
                        "service_account_impersonation_url": format!(
                            "{endpoint}/v1/projects/-/serviceAccounts/target@example.com:generateAccessToken"
                        ),
                    }),
                };
                // Only this isolated child uses the fixture ADC file, so each connection can
                // exercise discovery with a different credential type and mock endpoint.
                std::fs::write(&path, document.to_string()).unwrap();
                let mut options = vec![
                    ("adbc.bigquery.sql.project_id", "data-project"),
                    ("adbc.bigquery.sql.api_endpoint", endpoint.as_str()),
                    ("bigquery.allow_untrusted_endpoint", "true"),
                ];
                options.extend(authentication_type.map(|value| ("adbc.bigquery.sql.auth_type", value)));
                options.extend(configured.map(|value| ("adbc.bigquery.sql.auth.quota_project", value)));
                read_table_schema(&options);
                let requests = server.join().unwrap();
                let request = requests.last().unwrap();
                let expected = configured
                    .or(ambient.as_deref())
                    .or_else(|| (credential_type != "service_account").then_some("file-quota"));
                assert_eq!(
                    request.header("x-goog-user-project"),
                    expected,
                    "{credential_type}, configured={configured:?}, ambient={ambient:?}"
                );
                let authorization = request.header("authorization").unwrap();
                match credential_type {
                    "authorized_user" => assert_eq!(authorization, "Bearer user-token"),
                    "impersonated_service_account" => {
                        assert_eq!(authorization, "Bearer target-token");
                        assert_eq!(requests[1].header("authorization"), Some("Bearer user-token"));
                    }
                    _ => assert!(authorization.starts_with("Bearer ey")),
                }
            }
        }
    }
}

/// A subprocess isolates both ADC discovery and the environment variable from parallel tests.
#[test]
fn explicit_adc_quota_project_overrides_environment_on_requests() {
    if std::env::var_os(ADC_CHILD).is_some() {
        assert_adc_quota_projects();
        return;
    }
    let file = TemporaryFile::new("quota-project-adc", "{}");
    for ambient in [None, Some("ambient-quota"), Some("profile-quota")] {
        let mut child = std::process::Command::new(std::env::current_exe().unwrap());
        child
            .args([
                "--exact",
                "config::tests::quota_project::explicit_adc_quota_project_overrides_environment_on_requests",
            ])
            .env(ADC_CHILD, "1")
            .env("GOOGLE_APPLICATION_CREDENTIALS", file.path());
        match ambient {
            Some(project) => child.env(QUOTA_ENV, project),
            None => child.env_remove(QUOTA_ENV),
        };
        assert!(child.status().unwrap().success(), "ambient={ambient:?}");
    }
}
