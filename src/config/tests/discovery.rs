//! Where Application Default Credentials are looked for.

use serde_json::json;

use super::*;
use crate::config::document::application_default_credentials;
use crate::test_support::credentials::headers;
use crate::test_support::http::{capture_requests_until_stopped, ok};

/// Set in a child process, to what its case expects.
const EXPECTED: &str = "BIGQUERY_ADBC_DISCOVERY_TEST_EXPECTED";

/// The accounts of the file that the environment variable names and of the one `gcloud` writes.
const NAMED: &str = "named@data-project.iam.gserviceaccount.com";
const SIGNED_IN: &str = "signed-in@data-project.iam.gserviceaccount.com";

/// The service account, or the token and its universe, that was found, or why none was.
fn discover() -> String {
    let runtime = crate::runtime::new_runtime().unwrap();
    let _guard = runtime.enter();
    let settings = settings(|config| config.scopes = vec![Arc::from("scope-one"), Arc::from("scope-two")]);
    let credentials = match application_default_credentials(&settings) {
        Ok((_, Some(principal))) => return principal.to_string(),
        Ok((credentials, None)) => credentials,
        Err(error) => return error.message,
    };
    let headers = runtime.block_on(headers(&credentials)).unwrap();
    format!(
        "{:?} for {:?} in {}",
        headers[http::header::AUTHORIZATION].to_str().unwrap(),
        headers["x-goog-user-project"].to_str().unwrap(),
        runtime.block_on(credentials.universe_domain()).unwrap()
    )
}

/// A source that is there but cannot be used is an error, since the next one could be another
/// identity. Each case has a process of its own for its environment, in which a mock stands in for the
/// metadata server.
#[test]
fn adc_comes_from_the_first_source_there_is() {
    if let Ok(expected) = std::env::var(EXPECTED) {
        let found = discover();
        assert!(found.contains(&expected), "expected {expected:?}, found {found:?}");
        return;
    }
    let from_metadata_server = r#""Bearer metadata-token" for "quota-project" in "apis.example""#;
    let (home_variable, gcloud_directory) = if cfg!(windows) {
        ("APPDATA", "gcloud")
    } else {
        ("HOME", ".config/gcloud")
    };
    let root = std::env::temp_dir().join(format!("bigquery-adbc-discovery-{}", std::process::id()));
    let gcloud_file = |home: &str| {
        let directory = root.join(home).join(gcloud_directory);
        std::fs::create_dir_all(&directory).unwrap();
        directory.join("application_default_credentials.json")
    };
    let named = TemporaryFile::new("discovery-named", service_account_json(NAMED).to_string());
    std::fs::write(gcloud_file("signed-in"), service_account_json(SIGNED_IN).to_string()).unwrap();
    gcloud_file("empty");
    // A link to itself cannot be opened even by root, whom file permissions do not stop.
    #[cfg(unix)]
    {
        let path = gcloud_file("unreadable");
        std::os::unix::fs::symlink(&path, &path).unwrap();
    }

    let cases = [
        ("signed-in", Some(named.path()), NAMED),
        ("signed-in", None, SIGNED_IN),
        ("signed-in", Some(""), SIGNED_IN),
        (
            "signed-in",
            Some("/nonexistent/credentials.json"),
            "could not be read from the file the GOOGLE_APPLICATION_CREDENTIALS environment variable names",
        ),
        ("empty", None, from_metadata_server),
        ("empty", Some(""), from_metadata_server),
        #[cfg(unix)]
        (
            "unreadable",
            None,
            "could not be read from the file `gcloud auth application-default login` writes",
        ),
    ];

    let token = json!({"access_token": "metadata-token", "expires_in": 3600, "token_type": "Bearer"});
    let answers = vec![[ok(token), ok(json!("apis.example"))]; cases.len()];
    let (metadata_server, requests) = capture_requests_until_stopped(answers.concat());
    for (home, variable, expected) in cases {
        run_in_child("discovery::adc_comes_from_the_first_source_there_is", |child| {
            child
                .env(EXPECTED, expected)
                .env(home_variable, root.join(home))
                .env("GCE_METADATA_HOST", metadata_server.trim_start_matches("http://"))
                .env("GOOGLE_CLOUD_QUOTA_PROJECT", "quota-project")
                .envs(variable.map(|path| ("GOOGLE_APPLICATION_CREDENTIALS", path)));
        });
    }
    std::fs::remove_dir_all(&root).unwrap();
    let requests = requests.stop();
    let paths: Vec<_> = requests.iter().map(|request| request.path()).collect();
    let token = "/computeMetadata/v1/instance/service-accounts/default/token?scopes=scope-one%2Cscope-two";
    let universe = "/computeMetadata/v1/universe/universe-domain";
    assert_eq!(paths, [token, universe, token, universe]);
}
