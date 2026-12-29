//! Building each credential type, and what a rejected credential may say.

use serde_json::{Value, json};

use super::*;
use crate::cancellation::UNCANCELLABLE;
use crate::config::document::ambient_file_credentials;
use crate::rest::client::RestClient;
use crate::rest::request::Request;
use crate::test_support::UNREACHABLE_ENDPOINT;
use crate::test_support::credentials::authorized_user_json;
use crate::test_support::errors::{assert_failure, assert_message, assert_message_omits};
use crate::test_support::http::{capture_requests, ok};

const EMAIL: &str = "dbt-runner@data-project.iam.gserviceaccount.com";
/// The largest credential or subject-token file that is read.
const FILE_LIMIT: usize = 1024 * 1024;

#[test]
fn the_execution_principal_comes_from_the_credentials() {
    const IAM: &str = "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/";
    const TARGET: &str = "target@data-project.iam.gserviceaccount.com";
    const OUTER: &str = "outer@data-project.iam.gserviceaccount.com";

    let mut documents = vec![
        (service_account_json(EMAIL), Some(EMAIL)),
        (service_account_json(""), None),
        (authorized_user_json(), None),
        (external_account_document(), None),
    ];
    for document in [
        impersonated_document(service_account_json(EMAIL)),
        external_account_document(),
    ] {
        for (url, expected) in [
            (format!("{IAM}{TARGET}:generateAccessToken"), Some(TARGET)),
            (
                format!("{IAM}{}:generateAccessToken", TARGET.replace('@', "%40")),
                Some(TARGET),
            ),
            (format!("{IAM}target%2Fother:generateAccessToken"), None),
            // Whom another service issues tokens for is unknown.
            (
                format!("https://custom.example/v1/projects/-/serviceAccounts/{TARGET}:generateAccessToken"),
                None,
            ),
        ] {
            let document = with_field(document.clone(), "service_account_impersonation_url", url);
            documents.push((document, expected));
        }
    }
    for (document, expected) in documents {
        let mut settings = json_credentials(&document);
        settings.allow_untrusted_endpoint = true;
        let configuration = ClientConfiguration::build(&settings).unwrap();
        assert_eq!(configuration.execution_principal.as_deref(), expected, "{document}");

        settings.impersonation.target_principal = Some(Arc::from(OUTER));
        let configuration = ClientConfiguration::build(&settings).unwrap();
        assert_eq!(configuration.execution_principal.as_deref(), Some(OUTER), "{document}");

        let file = TemporaryFile::new("execution-principal", document.to_string());
        let (_, ambient) = ambient_file_credentials(&DatabaseConfig::default(), file.0.clone(), "the file").unwrap();
        assert_eq!(ambient.as_deref(), expected, "{document}");
    }
    for settings in [
        user_authentication_via("https://oauth2.googleapis.com/token", false),
        temporary_access_token("static-token-value"),
    ] {
        assert_eq!(ClientConfiguration::build(&settings).unwrap().execution_principal, None);
    }
}

/// A document given as a path, or a path as a document, is an easy mistake, so neither may reach an
/// error, which ends up in logs. Each refusal still says what is wrong.
#[test]
fn unusable_credentials_are_explained_but_not_echoed() {
    let key = service_account_json(EMAIL);
    let missing_fields = json!({"type": "service_account", "client_email": EMAIL, "private_key_id": "secret"});
    let file = |label: &str, contents: &[u8]| TemporaryFile::new(label, contents);
    let binary = file("credential-p12", b"\x30\x82\x09\xff\xfe");
    let not_json = file("credential-not-json", b"secret");
    let oversized = file(
        "credential-oversized",
        format!("{}{key}", " ".repeat(FILE_LIMIT)).as_bytes(),
    );
    let mut mismatched = json_credentials(&key);
    mismatched.credentials_type = Some(CredentialsType::AuthorizedUser);

    let unreadable = ["could not be read", "\"json_credential_string\""];
    // A key on one line, with and without a slash to make it look like a directory, and a token.
    let base64 = "eyJ0eXBlIjoic2VydmljZV9hY2NvdW50Iiwi+/secret".repeat(70);
    for (settings, facts) in [
        (json_credential_file("/nonexistent/secret.json"), &unreadable[..]),
        (json_credential_file(&key.to_string()), &unreadable),
        (
            json_credential_file(&serde_json::to_string_pretty(&key).unwrap()),
            &unreadable,
        ),
        (
            json_credential_file("-----BEGIN PRIVATE KEY-----\nsecret\n"),
            &unreadable,
        ),
        (json_credential_file(&base64), &unreadable),
        (json_credential_file(&base64.replace('/', "_")), &unreadable),
        (json_credential_file("ya29.a0AfH6SMsecret"), &unreadable),
        (json_credential_file("secret\0"), &unreadable),
        (json_credential_file(binary.path()), &["valid UTF-8"]),
        (json_credential_file(oversized.path()), &["larger than 1 MiB"]),
        (
            json_credential_file(not_json.path()),
            &["syntax error at line 1 column 1"],
        ),
        (
            json_credentials("/home/dbt/secret.json"),
            &["syntax error", "\"json_credential_file\""],
        ),
        (
            json_credentials(r#"{"private_key": secret"#),
            &["syntax error at line 1 column 17"],
        ),
        (
            json_credentials(r#"{"type":"secret"}"#),
            &["type field must be exactly \"service_account\""],
        ),
        // Google matches the type exactly, unlike an option value.
        (json_credentials(r#"{"type":"Service_Account"}"#), &["must be exactly"]),
        (
            mismatched,
            &["credentials_type is \"authorized_user\"", "type \"service_account\""],
        ),
        (
            json_credentials(missing_fields),
            &["as \"service_account\" credentials: missing field `private_key`"],
        ),
        (
            json_credentials(with_field(impersonated_document(key.clone()), "delegates", "secret")),
            &["check that it is as Google issued it"],
        ),
    ] {
        let error = ClientConfiguration::build(&settings).unwrap_err();
        assert_failure(&error, Status::InvalidArguments, &["bigquery.auth.credentials"]);
        assert_message(&error, facts);
        assert_message_omits(
            &error,
            &["secret", "PRIVATE KEY", "private_key\"", "eyJ0", "ya29", EMAIL],
        );
    }
}

#[test]
fn unusable_ambient_credentials_are_not_echoed() {
    let wrong_type = TemporaryFile::new("ambient-wrong-type", r#"{"type":"secret"}"#);
    let not_json = TemporaryFile::new("ambient-not-json", "secret");
    for (path, fact) in [
        ("/nonexistent/secret.json", "os error"),
        (r#"{"type":"service_account","private_key":"secret"}"#, "os error"),
        (wrong_type.path(), "names no supported credential"),
        (not_json.path(), "syntax error"),
    ] {
        let outcome = ambient_file_credentials(&DatabaseConfig::default(), path.into(), "the source");
        let error = outcome.err().unwrap();
        let facts = [
            "could not be read from the source",
            fact,
            "GOOGLE_APPLICATION_CREDENTIALS",
            "gcloud auth application-default login",
            "bigquery.auth_type",
        ];
        assert_failure(&error, Status::Unauthenticated, &facts);
        assert_message_omits(&error, &["secret"]);
    }
}

#[test]
fn a_configuration_hides_its_credential_in_debug() {
    let runtime = crate::runtime::new_runtime().unwrap();
    let _guard = runtime.enter();
    let configuration = ClientConfiguration::build(&json_credentials(service_account_json(EMAIL))).unwrap();
    let rendered = format!("{configuration:?}");
    assert!(
        rendered.contains(EMAIL) && !rendered.contains("PRIVATE KEY"),
        "{rendered}"
    );
}

/// Process substitution, `<(command)`, names a pipe that the command writes when it is ready. One that
/// nobody writes to must not hold up the connection for ever, nor the end of the database.
#[cfg(unix)]
#[test]
fn a_credential_pipe_is_read_unless_nobody_writes_to_it() {
    let connect = |path: &str| {
        let mut driver = crate::BigQueryDriver::try_new().unwrap();
        let options = [
            ("bigquery.auth_type".into(), "json_credential_file".into()),
            ("bigquery.auth.credentials".into(), path.into()),
        ];
        let database = driver.new_database_with_opts(options).unwrap();
        database.new_connection().map(drop)
    };
    let written = TemporaryFile::pipe("credential-pipe");
    let path = written.0.clone();
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(50));
        std::fs::write(path, service_account_json(EMAIL).to_string())
    });
    connect(written.path()).unwrap();

    let silent = TemporaryFile::pipe("silent-credential-pipe");
    let silent_ambient = TemporaryFile::pipe("silent-ambient-pipe");
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let error = connect(silent.path()).unwrap_err();
            let facts = [
                "bigquery.auth.credentials",
                "not read within",
                "a pipe",
                "json_credential_string",
            ];
            assert_failure(&error, Status::IO, &facts);
            assert_message_omits(&error, &[silent.path()]);
        });
        let ambient = ambient_file_credentials(&DatabaseConfig::default(), silent_ambient.0.clone(), "the pipe");
        let facts = [
            "read from the pipe",
            "not read within",
            "GOOGLE_APPLICATION_CREDENTIALS",
        ];
        assert_failure(&ambient.err().unwrap(), Status::Unauthenticated, &facts);
    });
    // Ends the threads that still wait.
    for pipe in [silent, silent_ambient] {
        std::fs::write(pipe.path(), "").unwrap();
    }
}

/// Whoever wrote a URI must not be able to hang the driver, so a file it names has to be a regular
/// one: opening a pipe waits for a writer. An application may name a pipe or a device itself.
#[cfg(unix)]
#[test]
fn a_uri_can_only_name_a_regular_credential_file() {
    let runtime = crate::runtime::new_runtime().unwrap();
    let _guard = runtime.enter();
    let from_uri = |path: &str, credentials_from_uri: bool| {
        let mut config = json_credential_file(path);
        config.credentials_from_uri = credentials_from_uri;
        ClientConfiguration::build(&config)
    };
    let pipe = TemporaryFile::pipe("uri-pipe");
    // Should an open below wait after all, this ends it, and the test fails instead of hanging.
    let patience = Duration::from_secs(5);
    let started = std::time::Instant::now();
    let path = pipe.0.clone();
    std::thread::spawn(move || {
        std::thread::sleep(patience);
        let _ = std::fs::OpenOptions::new().write(true).open(path);
    });

    for path in ["/dev/null", pipe.path(), std::env::temp_dir().to_str().unwrap()] {
        let error = from_uri(path, true).unwrap_err();
        assert_failure(&error, Status::InvalidArguments, &["not a regular file"]);
        assert_message_omits(&error, &[path]);
    }
    // The path can come to name a pipe after it was checked.
    let error = crate::config::document::open_regular_file(&pipe.0).unwrap_err();
    assert!(started.elapsed() < patience, "opening a pipe waited for a writer");
    assert_eq!(error.to_string(), "it is not a regular file");

    let key = TemporaryFile::new("uri-credential-file", service_account_json(EMAIL).to_string());
    from_uri(key.path(), true).unwrap();
    assert_message(&from_uri("/dev/null", false).unwrap_err(), &["syntax error"]);
}

/// The credentials of a URI remain the URI's whatever other options are set, and an option of its own
/// replaces them. A command is what a URI may not name, in a document or in a file it names.
#[test]
fn a_uri_cannot_supply_a_document_that_runs_a_command() {
    use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};

    let source = json!({"executable": {"command": "/usr/local/bin/secret", "timeout_millis": 5000}});
    let external = with_field(external_account_document(), "credential_source", source);
    let mut driver = crate::BigQueryDriver::try_new().unwrap();
    for (field, document) in [
        ("credential_source.executable", external.clone()),
        (
            "source_credentials.credential_source.executable",
            impersonated_document(external),
        ),
    ] {
        let file = TemporaryFile::new("uri-executable", document.to_string());
        for (oauth_type, credentials) in [(1, file.path().to_owned()), (2, document.to_string())] {
            let encoded = utf8_percent_encode(&credentials, NON_ALPHANUMERIC);
            let uri = format!("bigquery:///data-project?OAuthType={oauth_type}&AuthCredentials={encoded}");
            let uri = || (OptionDatabase::Uri, uri.as_str().into());
            let option = || ("bigquery.auth.credentials".into(), credentials.as_str().into());
            let refused = |database: &crate::BigQueryDatabase| {
                let error = database.new_connection().unwrap_err();
                assert_failure(&error, Status::InvalidArguments, &[field, "connection URI"]);
                assert_message_omits(&error, &["secret", file.path()]);
            };
            let mut database = driver
                .new_database_with_opts([
                    uri(),
                    (
                        "bigquery.auth.credentials_type".into(),
                        document["type"].as_str().unwrap().into(),
                    ),
                    ("bigquery.allow_untrusted_endpoint".into(), "true".into()),
                ])
                .unwrap();
            refused(&database);
            let (key, value) = option();
            database.set_option(key, value).unwrap();
            database.new_connection().unwrap();
            let (key, value) = uri();
            database.set_option(key, value).unwrap();
            refused(&database);

            for options in [[uri(), option()], [option(), uri()]] {
                let database = driver.new_database_with_opts(options).unwrap();
                database.new_connection().unwrap();
            }
        }
    }
}

/// The file is read for every token, so one that a URI names has to be small and regular.
#[test]
fn a_uri_document_reads_only_a_small_token_file() {
    let at_limit = TemporaryFile::new("subject-token-at-limit", "t".repeat(FILE_LIMIT));
    let oversized = TemporaryFile::new("subject-token-oversized", "t".repeat(FILE_LIMIT + 1));
    let directory = std::env::temp_dir();
    for (path, accepted) in [
        (at_limit.path(), true),
        (oversized.path(), false),
        (directory.to_str().unwrap(), false),
        ("/dev/null", false),
        ("/nonexistent/subject-token", false),
    ] {
        let external = with_field(external_account_document(), "credential_source", json!({"file": path}));
        for (field, document) in [
            ("the credential_source.file field", external.clone()),
            (
                "the source_credentials.credential_source.file field",
                impersonated_document(external),
            ),
        ] {
            let mut settings = json_credentials(&document);
            ClientConfiguration::build(&settings).unwrap();
            settings.credentials_from_uri = true;
            let outcome = ClientConfiguration::build(&settings);
            if accepted {
                outcome.unwrap();
            } else {
                let error = outcome.unwrap_err();
                assert_failure(&error, Status::InvalidArguments, &[field, "1 MiB"]);
                assert_message_omits(&error, &[path]);
            }
        }
    }
}

#[test]
fn a_temporary_access_token_is_sent_as_given() {
    let runtime = crate::runtime::new_runtime().unwrap();
    let mut settings = temporary_access_token("static-token-value");
    settings.quota_project = ProjectIdentifier::try_new("quota-project");
    // dbt sets these for every authentication type. The token has the scopes it was made with.
    settings.impersonation.scopes = vec![Arc::from("https://www.googleapis.com/auth/drive")];
    let credentials = ClientConfiguration::build(&settings).unwrap().credentials;
    assert!(!format!("{credentials:?}").contains("static-token-value"));
    let headers = runtime.block_on(credentials.headers()).unwrap();
    assert_eq!(headers[http::header::AUTHORIZATION], "Bearer static-token-value");
    assert_eq!(headers["x-goog-user-project"], "quota-project");

    let error = ClientConfiguration::build(&temporary_access_token("line\nbreak-secret")).unwrap_err();
    assert_failure(&error, Status::InvalidArguments, &["bigquery.auth.access_token"]);
    assert_message_omits(&error, &["secret"]);
}

/// An outage of the token service is `IO`, which a caller can retry. A refusal is not.
#[test]
fn a_token_service_outage_is_not_a_refused_credential() {
    let runtime = crate::runtime::new_runtime().unwrap();
    let _guard = runtime.enter();
    let failure = |token_endpoint: &str| {
        let settings = user_authentication_via(token_endpoint, true);
        let credentials = ClientConfiguration::build(&settings).unwrap().credentials;
        let client = RestClient::for_test_with(credentials, UNREACHABLE_ENDPOINT);
        let request = Request::get("http://127.0.0.1:1/unused");
        runtime.block_on(client.send_once(&UNCANCELLABLE, request)).unwrap_err()
    };
    for (status, code, expected, fact) in [
        (503, "backend_error", Status::IO, "HTTP 503"),
        (400, "invalid_grant", Status::Unauthenticated, "could not be redeemed"),
    ] {
        let (endpoint, captured) = capture_requests(vec![(status, json!({"error": code}))]);
        let error = failure(&format!("{endpoint}/token"));
        assert_failure(&error, expected, &["failed to authenticate: ", fact]);
        captured.served(1);
    }
    let error = failure("http://127.0.0.1:1/token");
    assert_failure(&error, Status::IO, &["the token service did not answer"]);
    assert_message_omits(&error, &["refresh token", "127.0.0.1"]);
}

/// A redirect could name a host that no check has seen, and a 307 would send it the refresh token.
#[test]
fn a_token_request_does_not_follow_a_redirect() {
    let runtime = crate::runtime::new_runtime().unwrap();
    let _guard = runtime.enter();
    let (target, redirected) = capture_requests(vec![ok(json!({}))]);
    let (endpoint, captured) = capture_requests(vec![(307, format!("{target}/token").into())]);
    let settings = user_authentication_via(&format!("{endpoint}/token"), true);
    let credentials = ClientConfiguration::build(&settings).unwrap().credentials;
    runtime.block_on(credentials.headers()).unwrap_err();
    captured.served(1);
    assert!(redirected.stop().is_empty());
}

/// A refused credential is read again from its file, so that signing in again takes effect. Without
/// the file the refusal stands: the metadata server would be another identity.
#[test]
fn a_refused_ambient_credential_is_read_again() {
    let runtime = crate::runtime::new_runtime().unwrap();
    let _guard = runtime.enter();
    let (endpoint, server) = capture_requests(vec![(400, json!({"error": "invalid_grant"})); 5]);
    let document = |refresh_token: &str| -> Value {
        let document = with_field(authorized_user_json(), "refresh_token", refresh_token);
        with_field(document, "token_uri", format!("{endpoint}/token"))
    };
    let file = TemporaryFile::new("ambient-refused", document("first").to_string());
    let (supplier, _) = ambient_file_credentials(&DatabaseConfig::default(), file.0.clone(), "the file").unwrap();
    let credentials = Credentials::new(supplier);
    let refused = || {
        let error = runtime.block_on(credentials.headers()).unwrap_err();
        assert!(!error.is_transient(), "{error}");
    };
    std::fs::write(&file.0, document("second").to_string()).unwrap();
    refused();
    std::fs::rename(&file.0, file.0.with_extension("moved")).unwrap();
    refused();
    std::fs::rename(file.0.with_extension("moved"), &file.0).unwrap();
    let sent: Vec<_> = server
        .stop()
        .iter()
        .map(|request| request.body["refresh_token"].clone())
        .collect();
    assert_eq!(sent, ["first", "second", "second"]);
}

/// A pipe has nothing more to read, and opening it again would wait for a writer.
#[cfg(unix)]
#[test]
fn a_refused_credential_is_not_read_from_a_pipe_again() {
    let runtime = crate::runtime::new_runtime().unwrap();
    let _guard = runtime.enter();
    let (endpoint, server) = capture_requests(vec![(400, json!({"error": "invalid_grant"}))]);
    let document = with_field(authorized_user_json(), "token_uri", format!("{endpoint}/token"));
    let pipe = TemporaryFile::pipe("ambient-pipe");
    let path = pipe.0.clone();
    let writer = std::thread::spawn(move || std::fs::write(path, document.to_string()).unwrap());
    let (supplier, _) = ambient_file_credentials(&DatabaseConfig::default(), pipe.0.clone(), "the pipe").unwrap();
    let credentials = Credentials::new(supplier);
    writer.join().unwrap();
    let answer = runtime.block_on(async { tokio::time::timeout(Duration::from_secs(10), credentials.headers()).await });
    let refusal = answer.expect("the pipe was opened again").unwrap_err();
    assert!(!refusal.is_transient(), "{refusal}");
    server.served(1);
}
