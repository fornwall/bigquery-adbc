//! Workload and workforce identity federation (<https://google.aip.dev/auth/4117>): getting a token
//! from another identity provider, and exchanging it at Google's Security Token Service.

use std::io::{self, ErrorKind, Read as _};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use aws_lc_rs::{digest, hmac};
use http::header::{ACCEPT, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};
use reqwest::{RequestBuilder, Url};
use serde_json::{Value, json};
use tokio::sync::oneshot;

use super::cache::{REFRESH_LIMIT, Times};
use super::exchange::{Answer, Exchange, FORM, direct_client, form};
use super::grant::{ANSWER_LIMIT, Grant, Kind, MALFORMED, Supplier, Target, json_text, optional, required, text};
use crate::config::Secret;
use crate::config::external_account::{impersonation_principal, names_workforce_pool};
use crate::error::{CredentialFailure, Service, token_service_outage};
use crate::lock;
use crate::rest::escape_url_component;
use crate::runtime::unblock_sigpipe;
use crate::types::temporal::format_epoch_millis;

pub(in crate::config) const JWT: &str = "urn:ietf:params:oauth:token-type:jwt";
pub(in crate::config) const ACCESS_TOKEN: &str = "urn:ietf:params:oauth:token-type:access_token";
const ID_TOKEN: &str = "urn:ietf:params:oauth:token-type:id_token";
const SAML2: &str = "urn:ietf:params:oauth:token-type:saml2";

/// The longest that a command may run. The refresh that waits for it ends a little later, and as an
/// outage: the request would be repeated, and the command would run again.
const COMMAND_LIMIT: Duration = Duration::from_secs(110);
/// How often a command is checked on.
const POLL_INTERVAL: Duration = Duration::from_millis(10);

/// An account of another identity provider that Google trusts.
pub(in crate::config) struct ExternalAccount {
    pub(in crate::config) audience: String,
    pub(in crate::config) subject_token_type: String,
    /// Where the subject token is exchanged.
    pub(in crate::config) token_url: String,
    /// The ID and the secret of the OAuth client that makes the exchange, if there is one.
    pub(in crate::config) client: Option<(String, String)>,
    /// The project that a user of a workforce pool charges the exchange to. A client has its own.
    pub(in crate::config) user_project: Option<String>,
    pub(in crate::config) provider: Provider,
}

/// Where the subject token comes from: the one to exchange.
pub(in crate::config) enum Provider {
    /// An answer to a form, which has the token as its `access_token`.
    Form {
        url: Secret,
        data: Secret,
    },
    /// A file that holds the token, or JSON with the token in the `field`.
    File {
        path: PathBuf,
        field: Option<String>,
    },
    /// The same at a URL.
    Url {
        url: String,
        headers: HeaderMap,
        field: Option<String>,
    },
    Executable(Executable),
    Aws(Aws),
}

/// A command that prints a token, and may leave it in a file for the next time.
pub(in crate::config) struct Executable {
    command: String,
    environment: Vec<(&'static str, String)>,
    limit: Duration,
    output_file: Option<PathBuf>,
}

/// The URLs of the EC2 metadata server, which is only asked for what the environment does not tell,
/// and of `GetCallerIdentity`, in which `{region}` stands for the region.
pub(in crate::config) struct Aws {
    session_token_url: Option<String>,
    region_url: Option<String>,
    role_url: Option<String>,
    verification_url: String,
}

struct AwsKeys {
    id: String,
    secret: String,
    session_token: Option<String>,
}

/// What gets tokens for the service account whose `generateAccessToken` is at `url`, if there is one,
/// with the tokens of `grant`.
pub(in crate::config) fn impersonating(grant: Grant, url: Option<String>, lifetime: Duration) -> Grant {
    let Some(url) = url else {
        return grant;
    };
    let source = Grant {
        kind: grant.kind,
        source: grant.source,
        scopes: vec!["https://www.googleapis.com/auth/iam".into()],
        quota_project: None,
        universe: grant.universe.clone(),
    };
    Grant {
        kind: Kind::Impersonation {
            source: Box::new(Supplier::Grant(source)),
            target: Target::Url(url),
            delegates: Vec::new(),
            lifetime,
        },
        ..grant
    }
}

impl ExternalAccount {
    /// The account that an `external_account` document describes, or why it cannot be used.
    pub(super) fn from_document(document: &Value) -> Result<Self, String> {
        let audience = required(document, "audience")?;
        let subject_token_type = required(document, "subject_token_type")?;
        let client = optional(document, "client_id")?.zip(optional(document, "client_secret")?);
        let user_project = optional(document, "workforce_pool_user_project")?;
        if user_project.is_some() && !names_workforce_pool(&audience) {
            return Err("it has a workforce_pool_user_project, but its audience is not a workforce pool".to_owned());
        }
        let source = document.get("credential_source");
        let source = source.ok_or("missing field `credential_source`")?;
        let format = source.get("format").unwrap_or(&Value::Null);
        let field = match optional(format, "type")?.as_deref() {
            None | Some("text") => None,
            Some("json") => Some(required(format, "subject_token_field_name")?),
            Some(_) => return Err(MALFORMED.to_owned()),
        };
        // The order of AIP-4117, should there be more than one.
        let provider = if let Some(environment) = optional(source, "environment_id")? {
            Provider::Aws(Aws::from_source(source, &environment)?)
        } else if let Some(path) = optional(source, "file")? {
            Provider::File {
                path: path.into(),
                field,
            }
        } else if let Some(url) = optional(source, "url")? {
            Provider::Url {
                url,
                headers: headers(source.get("headers")).ok_or(MALFORMED)?,
                field,
            }
        } else {
            let executable = source.get("executable").filter(|executable| !executable.is_null());
            let executable = executable.ok_or("its credential_source names no supported source")?;
            let url = text(document, "service_account_impersonation_url");
            let principal = url.and_then(impersonation_principal);
            let output_file = optional(executable, "output_file")?;
            Provider::Executable(Executable::from_source(
                executable,
                &[
                    ("GOOGLE_EXTERNAL_ACCOUNT_AUDIENCE", Some(&audience)),
                    ("GOOGLE_EXTERNAL_ACCOUNT_TOKEN_TYPE", Some(&subject_token_type)),
                    // Nobody may be there to answer a question.
                    ("GOOGLE_EXTERNAL_ACCOUNT_INTERACTIVE", Some("0")),
                    ("GOOGLE_EXTERNAL_ACCOUNT_IMPERSONATED_EMAIL", principal.as_deref()),
                    ("GOOGLE_EXTERNAL_ACCOUNT_OUTPUT_FILE", output_file.as_deref()),
                ],
            )?)
        };
        Ok(Self {
            audience,
            subject_token_type,
            token_url: required(document, "token_url")?,
            user_project: user_project.filter(|_| client.is_none()),
            client,
            provider,
        })
    }
}

/// The headers that a `credential_source` has sent to its `url`.
fn headers(object: Option<&Value>) -> Option<HeaderMap> {
    let Some(object) = object.filter(|object| !object.is_null()) else {
        return Some(HeaderMap::new());
    };
    let headers = object.as_object()?.iter().map(|(name, value)| {
        let name = HeaderName::try_from(name).ok()?;
        Some((name, HeaderValue::from_str(value.as_str()?).ok()?))
    });
    headers.collect()
}

impl Grant {
    /// Exchanges a new subject token, and returns the answer to that.
    pub(super) async fn exchange_subject_token(&self, account: &ExternalAccount, exchange: &Exchange) -> Answer {
        let subject_token = match &account.provider {
            Provider::Form { url, data } => {
                let request = exchange.http()?.post(&**url).header(ACCEPT, "application/json");
                let request = request.header(CONTENT_TYPE, FORM).body(data.to_string());
                let answer = self.ask(Service::IdentityProvider, request, exchange).await?;
                self.text_in(Service::IdentityProvider, &answer, "access_token")?
            }
            Provider::File { path, field } => {
                let text = exchange.read_file(path, false).await;
                let text = text.map_err(|error| match error.kind() {
                    ErrorKind::TimedOut => {
                        token_service_outage("reading the file with the subject token took too long")
                    }
                    _ => self.refused(&format!("the file with the subject token could not be read: {error}")),
                })?;
                self.subject_token_in(text, field.as_deref())?
            }
            Provider::Url { url, headers, field } => {
                let request = exchange.http()?.get(url).headers(headers.clone());
                self.subject_token_in(self.identity(request, exchange).await?, field.as_deref())?
            }
            Provider::Executable(executable) => self.subject_token_of(executable, exchange).await?,
            Provider::Aws(aws) => self.caller_identity(aws, &account.audience, exchange).await?,
        };

        let scopes = self.scopes.join(" ");
        let options = account.user_project.as_ref();
        let options = options.map(|project| json!({"userProject": project}).to_string());
        let mut fields = vec![
            ("grant_type", "urn:ietf:params:oauth:grant-type:token-exchange"),
            ("requested_token_type", ACCESS_TOKEN),
            ("audience", &account.audience),
            ("subject_token", &subject_token),
            ("subject_token_type", &account.subject_token_type),
            ("scope", &scopes),
        ];
        fields.extend(options.as_deref().map(|options| ("options", options)));
        let mut request = exchange.http()?.post(&account.token_url);
        if let Some((id, secret)) = &account.client {
            request = request.basic_auth(id, Some(secret));
        }
        let request = request.header(CONTENT_TYPE, FORM).body(form(&fields));
        self.ask(Service::Token, request, exchange).await
    }

    /// The text that the identity provider answers to `request`.
    async fn identity(&self, request: RequestBuilder, exchange: &Exchange) -> Result<String, CredentialFailure> {
        let answer = self.ask(Service::IdentityProvider, request, exchange).await?;
        String::from_utf8(answer)
            .map_err(|_| self.refused(&format!("{}'s response is not UTF-8", Service::IdentityProvider)))
    }

    /// The subject token that is the `text`, or in the `field` of it. A file often ends with a newline,
    /// which is not part of the token.
    fn subject_token_in(&self, text: String, field: Option<&str>) -> Result<String, CredentialFailure> {
        let token = match field {
            Some(field) => json_text(text.as_bytes(), field),
            None => Some(text),
        };
        let token = token.as_deref().map(str::trim).filter(|token| !token.is_empty());
        token.map(str::to_owned).ok_or_else(|| {
            self.refused("the credential_source supplied no subject token, or not in the format that it describes")
        })
    }

    async fn subject_token_of(
        &self,
        executable: &Executable,
        exchange: &Exchange,
    ) -> Result<String, CredentialFailure> {
        if let Some((answer, time)) = &*lock(&exchange.unsettled)
            && time.elapsed() < REFRESH_LIMIT
            && let Ok(token) = executable_token(answer, false)
        {
            return Ok(token);
        }
        if let Some(path) = &executable.output_file {
            let kept = exchange.read_file(path, false).await.unwrap_or_default();
            let kept = serde_json::from_str(&kept).unwrap_or_default();
            if let Ok(token) = executable_token(&kept, true) {
                return Ok(token);
            }
        }
        let allowed = std::env::var_os("GOOGLE_EXTERNAL_ACCOUNT_ALLOW_EXECUTABLES");
        if allowed.is_none_or(|allowed| allowed != "1") {
            return Err(self.refused(
                "the credential_source names an executable, which only runs if the environment variable \
                 GOOGLE_EXTERNAL_ACCOUNT_ALLOW_EXECUTABLES is 1",
            ));
        }
        // No failure of the command counts as temporary, not even its time limit. The request would be
        // repeated, and the command could ask somebody for a password each time.
        let answer = match tokio::time::timeout(executable.limit, executable.answer()).await {
            Ok(answer) => answer.map_err(|error| format!("the executable gave no answer: {error}")),
            Err(_) => Err(format!(
                "the executable gave no answer within {} s; its timeout_millis can allow up to {} s",
                executable.limit.as_secs_f64(),
                COMMAND_LIMIT.as_secs()
            )),
        };
        let answer = answer.map_err(|reason| self.refused(&reason))?;
        let token = executable_token(&answer, false).map_err(|reason| self.refused(reason))?;
        *lock(&exchange.unsettled) = Some((answer, Times::now()));
        Ok(token)
    }

    /// The subject token of an AWS role: a signed request for its identity, which the Security Token
    /// Service sends to AWS.
    async fn caller_identity(
        &self,
        aws: &Aws,
        audience: &str,
        exchange: &Exchange,
    ) -> Result<String, CredentialFailure> {
        let variable = |name| std::env::var(name).ok().filter(|value| !value.is_empty());
        let region = variable("AWS_REGION").or_else(|| variable("AWS_DEFAULT_REGION"));
        let keys = variable("AWS_ACCESS_KEY_ID").zip(variable("AWS_SECRET_ACCESS_KEY"));
        let keys = keys.map(|(id, secret)| AwsKeys {
            id,
            secret,
            session_token: variable("AWS_SESSION_TOKEN"),
        });

        let mut session = HeaderMap::new();
        if (region.is_none() || keys.is_none())
            && let Some(url) = &aws.session_token_url
        {
            let request = direct_client(url)?.put(url);
            let request = request.header("x-aws-ec2-metadata-token-ttl-seconds", "21600");
            let token = HeaderValue::from_str(self.identity(request, exchange).await?.trim());
            let token = token.map_err(|_| self.refused("the AWS metadata server's session token is not valid"))?;
            session.insert("x-aws-ec2-metadata-token", token);
        }
        let metadata = async |url: &str| {
            let request = direct_client(url)?.get(url).headers(session.clone());
            Ok::<_, CredentialFailure>(self.identity(request, exchange).await?.trim().to_owned())
        };
        let region = match (region, &aws.region_url) {
            (Some(region), _) => region,
            (None, Some(url)) => region_of(&metadata(url).await?).to_owned(),
            (None, None) => String::new(),
        };
        if region.is_empty() {
            return Err(self.refused("the AWS region is unknown, as AWS_REGION is not set"));
        }
        let keys = match (keys, &aws.role_url) {
            (Some(keys), _) => keys,
            (None, Some(url)) => {
                let role = metadata(url).await?;
                let answer = metadata(&format!("{}/{role}", url.trim_end_matches('/'))).await?;
                let field = |name| json_text(answer.as_bytes(), name);
                let keys = field("AccessKeyId").zip(field("SecretAccessKey"));
                let (id, secret) =
                    keys.ok_or_else(|| self.refused("the AWS metadata server's answer holds no access key"))?;
                AwsKeys {
                    id,
                    secret,
                    session_token: field("Token"),
                }
            }
            (None, None) => {
                return Err(self
                    .refused("there is no AWS access key, as AWS_ACCESS_KEY_ID or AWS_SECRET_ACCESS_KEY is not set"));
            }
        };

        let url = aws.verification_url.replace("{region}", &region);
        let request = Url::parse(&url)
            .ok()
            .and_then(|url| signed_identity_request(&url, &region, &keys, audience, SystemTime::now()));
        let request =
            request.ok_or_else(|| self.refused("the regional_cred_verification_url or the AWS region is not valid"))?;
        // Encoded here, and once more with the form that it goes into.
        Ok(escape_url_component(&request).to_string())
    }
}

impl Executable {
    /// The command that a `credential_source` names, which gets the `environment`.
    fn from_source(executable: &Value, environment: &[(&'static str, Option<&str>)]) -> Result<Self, String> {
        let limit = match executable.get("timeout_millis") {
            None | Some(Value::Null) => Duration::from_secs(30),
            Some(limit) => Duration::from_millis(limit.as_u64().ok_or(MALFORMED)?),
        };
        let environment = environment.iter();
        Ok(Self {
            command: required(executable, "command")?,
            environment: environment
                .filter_map(|(name, value)| Some((*name, (*value)?.to_owned())))
                .collect(),
            limit: limit.min(COMMAND_LIMIT),
            output_file: optional(executable, "output_file")?.map(PathBuf::from),
        })
    }

    /// The JSON that the command prints. The command is killed if nothing waits for that any more.
    ///
    /// Two threads of its own start the command, read what it prints and wait for its end. Nothing waits
    /// for them, since each of these steps can hang: the command may be on a network share that is
    /// gone, may refuse to be killed, or may leave a process behind that has its output open.
    async fn answer(&self) -> io::Result<Value> {
        let mut words = self.command.split_whitespace();
        let mut command = Command::new(words.next().unwrap_or_default());
        command.args(words).envs(self.environment.iter().cloned());
        let (output, input) = io::pipe()?;
        command.stdin(Stdio::null()).stdout(input).stderr(Stdio::null());

        let printed = Arc::new(Mutex::new(Printed::default()));
        let shared = printed.clone();
        on_own_thread(Box::new(move || Printed::read(&shared, output)))?;
        let (sender, answer) = oneshot::channel();
        on_own_thread(Box::new(move || {
            let answer = run(command, &printed, &sender);
            let _ = sender.send(answer);
        }))?;
        let answer = answer.await;
        answer.unwrap_or_else(|_| Err(io::Error::other("the driver failed to run it")))
    }
}

/// Runs `work`, which can hang, on a thread that nothing waits for.
pub(in crate::config) fn on_own_thread(work: Box<dyn FnOnce() + Send>) -> io::Result<()> {
    let thread = std::thread::Builder::new().name("bigquery-adbc".to_owned());
    thread.spawn(work).map(drop)
}

/// What a command has printed so far.
#[derive(Default)]
struct Printed {
    text: Vec<u8>,
    ended: bool,
}

impl Printed {
    /// Reads all of `output`, or as much as an answer may have.
    fn read(printed: &Mutex<Self>, mut output: io::PipeReader) {
        let mut chunk = [0; 4096];
        loop {
            let length = match output.read(&mut chunk) {
                Err(error) if error.kind() == ErrorKind::Interrupted => continue,
                length => length.unwrap_or_default(),
            };
            let mut printed = lock(printed);
            printed.text.extend_from_slice(chunk.get(..length).unwrap_or_default());
            if length == 0 || printed.text.len() > ANSWER_LIMIT {
                printed.ended = true;
                return;
            }
        }
    }
}

/// Runs `command` until it ends, or until nothing waits at the other end of `sender`, and returns the
/// JSON that it has `printed`.
fn run(
    mut command: Command,
    printed: &Mutex<Printed>,
    sender: &oneshot::Sender<io::Result<Value>>,
) -> io::Result<Value> {
    unblock_sigpipe();
    let process = command.spawn();
    // This has the output open as well.
    drop(command);
    let mut process = process?;
    let mut running = true;
    while !sender.is_closed() {
        if running {
            running = match process.try_wait() {
                Ok(None) => true,
                Ok(Some(status)) if !status.success() => return Err(io::Error::other("it failed")),
                // If the application waits for all of its child processes itself, nothing tells how this
                // one ended, but what it printed is still there.
                Ok(Some(_)) | Err(_) => false,
            };
        }
        if !running {
            // Not just once the output ends, which a process that the command left behind can prevent.
            let printed = lock(printed);
            match serde_json::from_slice(&printed.text) {
                Ok(answer) => return Ok(answer),
                Err(_) if printed.ended => return Err(io::Error::other("it printed no JSON, or more than 1 MiB")),
                Err(_) => {}
            }
        }
        std::thread::sleep(POLL_INTERVAL);
    }
    if running {
        let _ = process.kill();
        let _ = process.wait();
    }
    Err(ErrorKind::TimedOut.into())
}

/// The token in the `answer` of an executable, or why there is none. One that was `kept` in a file
/// has to say how long it is valid.
fn executable_token(answer: &Value, kept: bool) -> Result<String, &'static str> {
    if answer.get("version").and_then(Value::as_i64) != Some(1) {
        return Err("the executable's response is not of version 1");
    }
    // It explains why, but nobody knows what is in there.
    if answer.get("success") != Some(&Value::Bool(true)) {
        return Err("the executable's response does not report success");
    }
    let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH);
    let now = now.unwrap_or_default().as_secs();
    let valid = match answer.get("expiration_time") {
        None | Some(Value::Null) => !kept,
        Some(end) => end.as_u64().is_some_and(|end| end > now),
    };
    if !valid {
        return Err("the expiration_time in the executable's response is not in the future");
    }
    let field = match text(answer, "token_type") {
        Some(JWT | ID_TOKEN | ACCESS_TOKEN) => "id_token",
        Some(SAML2) => "saml_response",
        _ => return Err("the executable's response names no supported token_type"),
    };
    let token = text(answer, field).filter(|token| !token.is_empty());
    let token = token.ok_or("the executable's response lacks the token of its token_type")?;
    Ok(token.to_owned())
}

impl Aws {
    fn from_source(source: &Value, environment: &str) -> Result<Self, String> {
        const VERIFICATION_URL: &str = "https://sts.{region}.amazonaws.com?Action=GetCallerIdentity&Version=2011-06-15";

        if environment != "aws1" {
            return Err("the environment_id of its credential_source is not \"aws1\"".to_owned());
        }
        let verification_url = optional(source, "regional_cred_verification_url")?;
        let verification_url = verification_url.unwrap_or_else(|| VERIFICATION_URL.to_owned());
        Ok(Self {
            session_token_url: optional(source, "imdsv2_session_token_url")?,
            region_url: optional(source, "region_url")?,
            role_url: optional(source, "url")?,
            verification_url: if verification_url.contains("://") {
                verification_url
            } else {
                format!("https://{verification_url}")
            },
        })
    }
}

/// The region that an EC2 availability `zone` such as `us-east-1a` is in.
fn region_of(zone: &str) -> &str {
    let region = zone.strip_suffix(|last: char| last.is_ascii_alphabetic());
    region
        .filter(|region| region.ends_with(|last: char| last.is_ascii_digit()))
        .unwrap_or(zone)
}

/// A request to `url` for the identity of `keys`, signed with
/// [Signature Version 4](https://docs.aws.amazon.com/IAM/latest/UserGuide/create-signed-request.html)
/// and written as JSON. The signature covers the `audience`, so that it is of no use to anyone else.
fn signed_identity_request(url: &Url, region: &str, keys: &AwsKeys, audience: &str, now: SystemTime) -> Option<String> {
    const ALGORITHM: &str = "AWS4-HMAC-SHA256";

    let sha256 = |text: &str| hexadecimal(digest::digest(&digest::SHA256, text.as_bytes()).as_ref());
    let seconds = now.duration_since(SystemTime::UNIX_EPOCH).ok()?.as_secs();
    let time = format_epoch_millis(i64::try_from(seconds).ok()? * 1_000, false);
    let time = time.replace(['-', ':'], "");
    let date = time.get(..8)?;

    let mut headers = vec![("host", url.host_str()?), ("x-amz-date", &time)];
    headers.extend(
        keys.session_token
            .as_deref()
            .map(|token| ("x-amz-security-token", token)),
    );
    headers.push(("x-goog-cloud-target-resource", audience));
    let mut query: Vec<_> = url.query_pairs().collect();
    query.sort_unstable();
    let query: Vec<_> = query.iter().map(|(name, value)| (&**name, &**value)).collect();
    let canonical = headers.iter().map(|(name, value)| format!("{name}:{}\n", value.trim()));
    let signed = headers.iter().map(|(name, _)| *name).collect::<Vec<_>>().join(";");
    let request = format!(
        "POST\n{}\n{}\n{}\n{signed}\n{}",
        url.path(),
        form(&query),
        canonical.collect::<String>(),
        sha256("")
    );

    // The secret signs the first part of the scope, the result signs the next one, and so on. The last
    // result is the signature.
    let scope = format!("{date}/{region}/sts/aws4_request");
    let to_sign = format!("{ALGORITHM}\n{time}\n{scope}\n{}", sha256(&request));
    let mut key = format!("AWS4{}", keys.secret).into_bytes();
    for text in scope.split('/').chain([&*to_sign]) {
        let signature = hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, &key), text.as_bytes());
        key = signature.as_ref().to_vec();
    }
    let authorization = format!(
        "{ALGORITHM} Credential={}/{scope}, SignedHeaders={signed}, Signature={}",
        keys.id,
        hexadecimal(&key)
    );
    headers.push(("Authorization", &authorization));
    let headers = headers.iter().map(|(name, value)| json!({"key": name, "value": value}));
    let request = json!({
        "url": url.as_str(),
        "method": "POST",
        "headers": headers.collect::<Vec<_>>(),
        "body": "",
    });
    Some(request.to_string())
}

fn hexadecimal(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[cfg(test)]
mod tests;
