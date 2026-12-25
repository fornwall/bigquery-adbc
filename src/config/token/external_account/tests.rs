use adbc_core::error::{Error, Status};
use http::header::AUTHORIZATION;

use super::super::cache::RenewedToken;
use super::*;
use crate::config::tests::{TemporaryFile, run_in_child};
use crate::error::{TokenSource, credentials_error};
use crate::test_support::credentials::{external_account_document, token_grant};
use crate::test_support::errors::{assert_failure, assert_message_omits};
use crate::test_support::http::{CapturedRequest, capture_requests, ok};

/// Set in a child process, which has the environment of its case.
const CHILD: &str = "BIGQUERY_ADBC_EXTERNAL_ACCOUNT_TEST_CHILD";
const AUDIENCE: &str =
    "//iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/pool/providers/provider";

/// A document whose subject token comes from `source` and is exchanged at `endpoint`.
fn document(endpoint: &str, source: Value) -> Value {
    let mut document = external_account_document();
    document["credential_source"] = source;
    document["token_url"] = format!("{endpoint}/sts").into();
    document
}

fn grant(document: &Value) -> Result<Grant, String> {
    let scopes = ["scope-one".into(), "scope-two".into()];
    let grant = Grant::from_document(document, TokenSource::JsonDocument, &scopes, None, None);
    grant.map(Option::unwrap)
}

fn token(grant: Grant) -> Result<String, Error> {
    let runtime = crate::runtime::new_runtime().unwrap();
    let headers = runtime.block_on(RenewedToken::new(Supplier::Grant(grant)).headers());
    headers
        .map(|headers| headers[AUTHORIZATION].to_str().unwrap().to_owned())
        .map_err(|failure| credentials_error("query failed", &failure))
}

#[test]
fn subject_tokens_come_from_files_and_urls() {
    let file = TemporaryFile::new("subject-token", "from-file\n");
    let json_file = TemporaryFile::new("subject-token-json", r#"{"field": "from-json", "other": 1}"#);
    let format = json!({"type": "json", "subject_token_field_name": "field"});
    for (mut source, answer, expected) in [
        (json!({"file": file.path()}), None, "from-file"),
        // The file has priority.
        (
            json!({"file": file.path(), "url": "/unused", "format": {"type": "text"}}),
            None,
            "from-file",
        ),
        (json!({"file": json_file.path(), "format": format}), None, "from-json"),
        (json!({"url": "/token?x=y"}), Some(json!(7)), "7"),
        (
            json!({"url": "/token?x=y", "headers": {"Metadata": "True"}, "format": format}),
            Some(json!({"field": "from-url"})),
            "from-url",
        ),
    ] {
        let mut answers = vec![token_grant("google-token")];
        answers.splice(0..0, answer.map(ok));
        let requests = answers.len();
        let (endpoint, server) = capture_requests(answers);
        if let Some(path) = text(&source, "url") {
            source["url"] = format!("{endpoint}{path}").into();
        }
        let mut document = document(&endpoint, source.clone());
        document["client_id"] = "client-id".into();
        document["client_secret"] = "client-secret".into();
        assert_eq!(token(grant(&document).unwrap()).unwrap(), "Bearer google-token");

        let requests = server.served(requests);
        if let [request, _] = &*requests {
            assert_eq!(request.line, "GET /token?x=y HTTP/1.1");
            assert_eq!(request.header("metadata"), source["headers"]["Metadata"].as_str());
        }
        let sts = requests.last().unwrap();
        assert_eq!(sts.line, "POST /sts HTTP/1.1");
        // "client-id:client-secret"
        let client = Some("Basic Y2xpZW50LWlkOmNsaWVudC1zZWNyZXQ=");
        assert_eq!(sts.header("authorization"), client);
        let expected = json!({
            "grant_type": "urn:ietf:params:oauth:grant-type:token-exchange",
            "requested_token_type": ACCESS_TOKEN,
            "audience": AUDIENCE,
            "subject_token": expected,
            "subject_token_type": JWT,
            "scope": "scope-one scope-two",
        });
        assert_eq!(sts.body, expected);
    }
}

/// Neither the token nor where it was looked for is quoted.
#[test]
fn a_missing_subject_token_is_explained() {
    let empty = TemporaryFile::new("subject-token-empty", "\n");
    let format = json!({"type": "json", "subject_token_field_name": "secret"});
    for (source, fact) in [
        (json!({"file": "/nonexistent/secret"}), "could not be read"),
        (json!({"file": empty.path()}), "supplied no subject token"),
        (
            json!({"file": empty.path(), "format": format}),
            "supplied no subject token",
        ),
        (
            json!({"executable": {"command": "/nonexistent/secret"}}),
            "GOOGLE_EXTERNAL_ACCOUNT_ALLOW_EXECUTABLES is 1",
        ),
    ] {
        let grant = grant(&document("http://127.0.0.1:1", source)).unwrap();
        let error = token(grant).unwrap_err();
        assert_failure(&error, Status::Unauthenticated, &["bigquery.auth.credentials", fact]);
        assert_message_omits(&error, &["secret"]);
    }
}

/// A user of a workforce pool needs a project to charge. A service account is then impersonated with
/// a token that is only good for that, for as long as the document says.
#[test]
fn a_document_can_name_a_project_and_a_service_account() {
    let file = TemporaryFile::new("subject-token-workforce", "token");
    let target = ok(json!({"accessToken": "target-token", "expireTime": "2099-01-01T00:00:00Z"}));
    let (endpoint, server) = capture_requests(vec![token_grant("google-token"), target]);
    let mut document = document(&endpoint, json!({"file": file.path()}));
    document["workforce_pool_user_project"] = "charged-project".into();
    let reason = grant(&document).err().unwrap();
    assert!(reason.contains("its audience is not a workforce pool"), "{reason}");

    document["audience"] = "//iam.googleapis.com/locations/global/workforcePools/pool/providers/p".into();
    document["service_account_impersonation_url"] = format!("{endpoint}/generate").into();
    document["service_account_impersonation"] = json!({"token_lifetime_seconds": 1_800});
    assert_eq!(token(grant(&document).unwrap()).unwrap(), "Bearer target-token");
    let requests = server.served(2);
    let sts = &requests[0].body;
    assert_eq!(sts["options"], r#"{"userProject":"charged-project"}"#);
    assert_eq!(sts["scope"], "https://www.googleapis.com/auth/iam");
    assert_eq!(requests[1].path(), "/generate");
    assert_eq!(requests[1].header("authorization"), Some("Bearer google-token"));
    let scopes = ["scope-one", "scope-two"];
    assert_eq!(requests[1].body, json!({"scope": scopes, "lifetime": "1800s"}));
}

/// The expected signatures were computed with Python's `hmac` and `hashlib`.
#[test]
fn a_request_for_the_identity_of_an_aws_role_is_signed() {
    let url = Url::parse("https://sts.us-east-2.amazonaws.com?Version=2011-06-15&Action=GetCallerIdentity").unwrap();
    let mut keys = AwsKeys {
        id: "AKID".to_owned(),
        secret: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".to_owned(),
        session_token: Some("session-token".to_owned()),
    };
    let now = SystemTime::UNIX_EPOCH + Duration::from_millis(1_900_000_000_999);
    let signed = |keys: &AwsKeys| {
        let request = signed_identity_request(&url, "us-east-2", keys, AUDIENCE, now).unwrap();
        serde_json::from_str::<Value>(&request).unwrap()
    };
    let authorization = |headers: &str, signature: &str| {
        json!({
            "key": "Authorization",
            "value": format!(
                "AWS4-HMAC-SHA256 Credential=AKID/20300317/us-east-2/sts/aws4_request, SignedHeaders={headers}, \
                 Signature={signature}"
            ),
        })
    };
    assert_eq!(
        signed(&keys),
        json!({
            "url": "https://sts.us-east-2.amazonaws.com/?Version=2011-06-15&Action=GetCallerIdentity",
            "method": "POST",
            "headers": [
                {"key": "host", "value": "sts.us-east-2.amazonaws.com"},
                {"key": "x-amz-date", "value": "20300317T174640Z"},
                {"key": "x-amz-security-token", "value": "session-token"},
                {"key": "x-goog-cloud-target-resource", "value": AUDIENCE},
                authorization(
                    "host;x-amz-date;x-amz-security-token;x-goog-cloud-target-resource",
                    "0831489083f6474e44d9cc6b2ec184ad18926d2cd46b921c256df7bc94369d4c",
                ),
            ],
            "body": "",
        })
    );
    // The keys of a user have no session.
    keys.session_token = None;
    assert_eq!(
        signed(&keys)["headers"][3],
        authorization(
            "host;x-amz-date;x-goog-cloud-target-resource",
            "0bf4f525b13493b05c0ffdde9aa1ebc9bb2b8ce36b2a331bdb9e6e15ce3aebae",
        )
    );
}

/// The environment or the metadata server of AWS supplies the region and the keys.
#[test]
fn an_aws_role_is_found() {
    if let Ok(endpoint) = std::env::var(CHILD) {
        let source = json!({
            "environment_id": "aws1",
            "region_url": format!("{endpoint}/zone"),
            "url": format!("{endpoint}/roles/"),
            "imdsv2_session_token_url": format!("{endpoint}/session"),
        });
        let grant = grant(&document(&endpoint, source)).unwrap();
        assert_eq!(token(grant).unwrap(), "Bearer google-token");
        return;
    }
    // The mock sends a string with its quotes.
    let role = json!({"AccessKeyId": "role-key", "SecretAccessKey": "secret", "Token": "role-session"});
    let from_server = vec![ok(json!(11)), ok(json!(22)), ok(json!(33)), ok(role)];
    let in_environment = [
        ("AWS_REGION", ""),
        ("AWS_DEFAULT_REGION", "eu-north-1"),
        ("AWS_ACCESS_KEY_ID", "own-key"),
        ("AWS_SECRET_ACCESS_KEY", "secret"),
    ];
    for (mut answers, environment, credential) in [
        (from_server, &[][..], "role-key/22"),
        (vec![], &in_environment, "own-key/eu-north-1"),
    ] {
        answers.push(token_grant("google-token"));
        let requests = answers.len();
        let (endpoint, server) = capture_requests(answers);
        run_in_child("token::external_account::tests::an_aws_role_is_found", |child| {
            for name in [
                "AWS_REGION",
                "AWS_DEFAULT_REGION",
                "AWS_ACCESS_KEY_ID",
                "AWS_SESSION_TOKEN",
            ] {
                child.env_remove(name);
            }
            child.env(CHILD, endpoint).envs(environment.iter().copied());
        });
        let requests = server.served(requests);
        let (sts, metadata) = requests.split_last().unwrap();
        if let [session, others @ ..] = metadata {
            assert_eq!(session.line, "PUT /session HTTP/1.1");
            assert_eq!(session.header("x-aws-ec2-metadata-token-ttl-seconds"), Some("21600"));
            let paths: Vec<_> = others.iter().map(CapturedRequest::path).collect();
            assert_eq!(paths, ["/zone", "/roles/", "/roles/33"]);
            for request in others {
                assert_eq!(request.header("x-aws-ec2-metadata-token"), Some("11"));
            }
        }
        let request = percent_encoding::percent_decode_str(text(&sts.body, "subject_token").unwrap());
        let request: Value = serde_json::from_str(&request.decode_utf8().unwrap()).unwrap();
        let (key, region) = credential.split_once('/').unwrap();
        let url = format!("https://sts.{region}.amazonaws.com/?Action=GetCallerIdentity&Version=2011-06-15");
        assert_eq!(request["url"], url);
        let headers = request["headers"].as_array().unwrap();
        let session = headers.iter().find(|header| header["key"] == "x-amz-security-token");
        assert_eq!(session.is_some(), !metadata.is_empty());
        let authorization = headers.last().unwrap()["value"].as_str().unwrap();
        for part in [format!("Credential={key}/"), format!("/{region}/sts/")] {
            assert!(authorization.contains(&part), "{part}: {authorization}");
        }
    }
}

#[test]
fn a_region_is_told_from_its_zone() {
    for (zone, region) in [
        ("us-east-2b", "us-east-2"),
        ("us-gov-west-1a", "us-gov-west-1"),
        ("us-east-2", "us-east-2"),
        ("local", "local"),
        ("", ""),
    ] {
        assert_eq!(region_of(zone), region);
    }
}

#[test]
fn the_answer_of_an_executable_is_checked() {
    const EXPIRED: Result<&str, &str> = Err("expiration_time");
    const FAILED: Result<&str, &str> = Err("does not report success");
    let base = json!({"version": 1, "success": true, "token_type": JWT, "id_token": "jwt", "saml_response": "saml"});
    let with = |field: &str, value: Value| {
        let mut answer = base.clone();
        answer[field] = value;
        answer
    };
    for (answer, printed, kept) in [
        (base.clone(), Ok("jwt"), EXPIRED),
        (with("expiration_time", 1.into()), EXPIRED, EXPIRED),
        (with("expiration_time", u32::MAX.into()), Ok("jwt"), Ok("jwt")),
        (with("expiration_time", "soon".into()), EXPIRED, EXPIRED),
        (with("token_type", ID_TOKEN.into()), Ok("jwt"), EXPIRED),
        (with("token_type", SAML2.into()), Ok("saml"), EXPIRED),
        (with("token_type", "other".into()), Err("supported token_type"), EXPIRED),
        (with("id_token", "".into()), Err("lacks the token"), EXPIRED),
        (with("success", false.into()), FAILED, FAILED),
        (with("success", Value::Null), FAILED, FAILED),
        (with("version", 2.into()), Err("version 1"), Err("version 1")),
        (Value::Null, Err("version 1"), Err("version 1")),
    ] {
        for (expected, kept) in [(printed, false), (kept, true)] {
            match (executable_token(&answer, kept), expected) {
                (Ok(token), Ok(expected)) => assert_eq!(token, expected),
                (Err(reason), Err(expected)) => assert!(reason.contains(expected), "{answer}: {reason}"),
                (outcome, _) => panic!("{answer}: {outcome:?}"),
            }
        }
    }
}

/// The command learns from its environment what it is asked for. Its answer is used again from the file
/// that it left, or if there was an outage before it had served its purpose.
#[cfg(unix)]
#[test]
fn executables_supply_subject_tokens() {
    let Ok(endpoint) = std::env::var(CHILD) else {
        let mut answers = vec![token_grant("google-token"); 6];
        answers[3].0 = 503;
        answers[4].1["expires_in"] = 0.into();
        let (endpoint, server) = capture_requests(answers);
        run_in_child(
            "token::external_account::tests::executables_supply_subject_tokens",
            |child| {
                child
                    .env(CHILD, endpoint)
                    .env("GOOGLE_EXTERNAL_ACCOUNT_ALLOW_EXECUTABLES", "1");
            },
        );
        let requests = server.served(6);
        let tokens: Vec<_> = requests
            .iter()
            .map(|request| request.body["subject_token"].clone())
            .collect();
        let environment = format!("{AUDIENCE}|{JWT}|0||one two");
        let kept = "target@example.com";
        assert_eq!(tokens, [&environment, kept, kept, "counted", "counted", "counted"]);
        return;
    };
    let script = |label: &str, text: &str| TemporaryFile::new(label, text);
    // A shell expands the token and prints the answer.
    let answer = |token: &str| {
        let answer = json!({"version": 1, "success": true, "token_type": ID_TOKEN, "id_token": token,
            "expiration_time": u32::MAX});
        format!("echo \"{}\"", answer.to_string().replace('"', "\\\""))
    };
    let grant = |executable: Value| grant(&document(&endpoint, json!({"executable": executable}))).unwrap();

    let environment = "$GOOGLE_EXTERNAL_ACCOUNT_AUDIENCE|$GOOGLE_EXTERNAL_ACCOUNT_TOKEN_TYPE|\
                       $GOOGLE_EXTERNAL_ACCOUNT_INTERACTIVE|$GOOGLE_EXTERNAL_ACCOUNT_IMPERSONATED_EMAIL|$1 $2";
    let prints = script("executable-prints", &answer(environment));
    token(grant(json!({"command": format!("sh {}  one two", prints.path())}))).unwrap();

    // It fails if it is run again.
    let kept = script("executable-kept", "");
    let once = format!(
        "[ -s \"$GOOGLE_EXTERNAL_ACCOUNT_OUTPUT_FILE\" ] && exit 1\n{} | tee \"$GOOGLE_EXTERNAL_ACCOUNT_OUTPUT_FILE\"",
        answer("$GOOGLE_EXTERNAL_ACCOUNT_IMPERSONATED_EMAIL")
    );
    let once = script("executable-once", &once);
    for _ in 0..2 {
        let source = json!({"command": format!("sh {}", once.path()), "output_file": kept.path()});
        let mut document = document(&endpoint, json!({"executable": source}));
        document["service_account_impersonation_url"] = "https://iamcredentials.googleapis.com/v1/projects/-/\
                                                         serviceAccounts/target@example.com:generateAccessToken"
            .into();
        // The impersonation would go to Google.
        let grant = Grant::from_document(&document, TokenSource::JsonDocument, &[], None, None);
        let Kind::Impersonation { source, .. } = grant.unwrap().unwrap().kind else {
            panic!("no impersonation");
        };
        let Supplier::Grant(source) = *source else {
            panic!("no grant");
        };
        token(source).unwrap();
    }

    let runs = script("executable-runs", "");
    let counts = format!("echo run >> {}\n{}", runs.path(), answer("counted"));
    let counts = script("executable-counts", &counts);
    let counted = grant(json!({"command": format!("sh {}", counts.path())}));
    let counted = RenewedToken::new(Supplier::Grant(counted));
    let runtime = crate::runtime::new_runtime().unwrap();
    for (granted, expected) in [(false, 1), (true, 1), (true, 2)] {
        assert_eq!(runtime.block_on(counted.headers()).is_ok(), granted);
        assert_eq!(std::fs::read_to_string(runs.path()).unwrap().lines().count(), expected);
    }

    // None of these failures counts as temporary.
    for (text, limit, fact) in [
        ("echo secret\nexec sleep 100\n", 20, "no answer within 0.02 s"),
        ("echo secret\nexit 3\n", 60_000, "no answer: it failed"),
        // The driver blocks this signal on its own threads.
        ("kill -PIPE $$\necho secret\n", 60_000, "no answer: it failed"),
        ("echo secret\n", 60_000, "it printed no JSON"),
    ] {
        let fails = script("executable-fails", text);
        let source = json!({"command": format!("sh {}", fails.path()), "timeout_millis": limit});
        let error = token(grant(source)).unwrap_err();
        assert_failure(&error, Status::Unauthenticated, &[fact]);
        assert_message_omits(&error, &["secret"]);
    }
}

/// What `command` answers, unless it takes longer than `limit`.
#[cfg(unix)]
fn answer_of(command: &str, limit: Duration) -> Option<Value> {
    let executable = Executable::from_source(&json!({"command": command}), &[]).unwrap();
    let runtime = crate::runtime::new_runtime().unwrap();
    let answer = runtime.block_on(async { tokio::time::timeout(limit, executable.answer()).await });
    answer.ok().map(Result::unwrap)
}

/// It may leave a process behind that keeps its output open, such as an agent that it starts when it
/// runs for the first time.
#[cfg(unix)]
#[test]
fn a_command_is_only_waited_for_until_it_ends() {
    let processes = TemporaryFile::new("executable-processes", "");
    let script = "sleep 100 &\necho $! $$ > $1\n[ $2 = hang ] && exec sleep 100\necho 7\n";
    let script = TemporaryFile::new("executable-leaves", script);
    let run = |how: &str, limit: Duration| {
        let answer = answer_of(&format!("sh {} {} {how}", script.path(), processes.path()), limit);
        let processes = std::fs::read_to_string(processes.path()).unwrap();
        (
            answer,
            processes.split_whitespace().map(str::to_owned).collect::<Vec<_>>(),
        )
    };
    let kill = |signal: &str, process: &str| {
        let kill = Command::new("kill")
            .args([signal, process])
            .stderr(Stdio::null())
            .status();
        kill.unwrap().success()
    };
    let (answer, processes) = run("answer", Duration::from_secs(60));
    assert_eq!(answer, Some(json!(7)));
    assert!(kill("-9", &processes[0]), "the process that was left behind has ended");

    let (answer, processes) = run("hang", Duration::from_millis(500));
    assert_eq!(answer, None);
    let started = std::time::Instant::now();
    if let [left_behind, command] = &*processes {
        kill("-9", left_behind);
        while kill("-0", command) {
            assert!(started.elapsed() < Duration::from_secs(60), "the command still runs");
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

/// If the application ignores `SIGCHLD`, which a process inherits, nobody learns how a command ended.
#[cfg(unix)]
#[test]
fn a_command_whose_end_is_unknown_has_answered() {
    if std::env::var_os(CHILD).is_some() {
        assert_eq!(answer_of("echo 7", Duration::from_secs(60)), Some(json!(7)));
        return;
    }
    let test = "config::token::external_account::tests::a_command_whose_end_is_unknown_has_answered";
    // Unlike bash, some shells do not pass this on.
    let mut child = Command::new("bash");
    child.args(["-c", "trap '' CHLD; exec \"$@\"", "bash"]);
    child.arg(std::env::current_exe().unwrap()).args(["--exact", test]);
    let output = child.env(CHILD, "1").output().unwrap();
    assert!(
        String::from_utf8_lossy(&output.stdout).contains("1 passed"),
        "{output:?}"
    );
}
