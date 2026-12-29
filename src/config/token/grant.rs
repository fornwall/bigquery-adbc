//! The ways to get an access token, and the requests that each makes.

use std::io::{self, ErrorKind};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, SystemTime};

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use bytes::Bytes;
use futures_util::future::BoxFuture;
use http::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderValue};
use reqwest::RequestBuilder;
use rustls::SignatureScheme;
use rustls::crypto::CryptoProvider;
use rustls::pki_types::PrivateKeyDer;
use rustls::pki_types::pem::PemObject as _;
use serde_json::{Map, Value, json};

use super::exchange::{Answer, Exchange, FORM, REQUEST_LIMIT, direct_client, form, retried};
use super::external_account::{ExternalAccount, impersonating};
use crate::config::document::AmbientFile;
use crate::error::{
    CredentialFailure, Service, TokenSource, chain, credential_refused, is_proxy_refusal, no_answer,
    no_metadata_server, proxy_refusal, rejected,
};
use crate::lock;
use crate::rest::escape_url_component;
use crate::rows::parse_datetime;

/// IAM Credentials answers in under a second. An attempt that takes longer than the first of these is
/// repeated, for as long as the second.
const IAM_REQUEST_LIMIT: Duration = Duration::from_secs(10);
const IAM_RETRY_TIME: Duration = Duration::from_secs(60);
/// The largest answer that is read. One with a token has a few KiB.
pub(super) const ANSWER_LIMIT: usize = 1 << 20;

/// How long a token is valid unless its answer tells, and one that the driver asks for or signs.
pub(in crate::config) const HOUR: Duration = Duration::from_secs(3_600);
/// How far the clock of this machine may be off, either way.
pub(super) const CLOCK_SKEW: Duration = Duration::from_secs(300);

/// Where a user's refresh token is redeemed, unless an option or a document names another place.
pub(in crate::config) const OAUTH_TOKEN_URL: &str = "https://oauth2.googleapis.com/token";
const DEFAULT_UNIVERSE: &str = "googleapis.com";

/// Why a document is refused, if not for a missing field. A closer look could quote a value.
pub(super) const MALFORMED: &str = "check that it is as Google issued it";

/// What supplies the headers that authenticate requests.
#[expect(clippy::large_enum_variant, reason = "a database has one or two")]
pub(in crate::config) enum Supplier {
    /// The same ones always: a token that is never renewed, or none.
    Fixed(HeaderMap),
    /// Application Default Credentials in a file, which is read again if they are refused.
    File(Box<AmbientFile>),
    Grant(Grant),
    #[cfg(test)]
    Fake(Box<dyn Fake>),
}

/// Headers that authenticate requests, and for how long.
pub(super) struct Minted {
    pub(super) headers: HeaderMap,
    pub(super) lifetime: Duration,
}

impl Supplier {
    /// Gets new headers.
    pub(super) fn mint<'a>(&'a self, exchange: &'a Exchange) -> BoxFuture<'a, Result<Minted, CredentialFailure>> {
        Box::pin(async move {
            match self {
                Self::Fixed(headers) => Ok(Minted {
                    headers: headers.clone(),
                    lifetime: HOUR,
                }),
                Self::File(file) => file.supplier().mint(exchange).await,
                Self::Grant(grant) => grant.mint(exchange).await,
                #[cfg(test)]
                Self::Fake(fake) => fake
                    .mint()
                    .await
                    .map(|(headers, lifetime)| Minted { headers, lifetime }),
            }
        })
    }

    /// The universe whose services take the token: a Google Cloud of its own, whose APIs are not under
    /// `googleapis.com`. `None` is the default one, also if the metadata server fails to tell.
    pub(super) fn universe<'a>(&'a self, exchange: &'a Exchange) -> BoxFuture<'a, Option<Arc<str>>> {
        Box::pin(async move {
            match self {
                Self::Fixed(_) => None,
                Self::File(file) => file.supplier().universe(exchange).await,
                Self::Grant(grant) => grant.universe(exchange).await,
                #[cfg(test)]
                Self::Fake(fake) => fake.universe().await,
            }
        })
    }

    /// Reads the file that the credentials come from again, if there is one, and tells whether it has
    /// others now. If so, a refused token is worth another request.
    pub(super) async fn reread(&self, exchange: &Exchange) -> bool {
        let mut supplier = self;
        loop {
            supplier = match supplier {
                Self::File(file) => return file.reread(exchange).await,
                Self::Grant(Grant {
                    kind: Kind::Impersonation { source, .. },
                    ..
                }) => source,
                #[cfg(test)]
                Self::Fake(fake) => return fake.reread().await,
                _ => return false,
            }
        }
    }
}

/// An OAuth grant or something like it: what a service gives an access token for.
pub(in crate::config) struct Grant {
    pub(in crate::config) kind: Kind,
    /// Decides what a refusal advises.
    pub(in crate::config) source: TokenSource,
    /// The scopes to ask for. If empty, the request does not name any.
    pub(in crate::config) scopes: Vec<Arc<str>>,
    /// The project whose quota is charged for the requests with the token.
    pub(in crate::config) quota_project: Option<HeaderValue>,
    /// The universe that the credentials name.
    pub(in crate::config) universe: Option<Arc<str>>,
}

pub(in crate::config) enum Kind {
    /// A key that signs tokens. Google's APIs take them without an exchange.
    ServiceAccount { email: String, key_id: String, key: String },
    /// A user's sign-in, redeemed at an OAuth token endpoint.
    User {
        client_id: String,
        client_secret: String,
        refresh_token: String,
        url: String,
    },
    /// The sign-in of a user of a workforce pool, redeemed at the Security Token Service, which may
    /// replace the refresh token.
    WorkforceUser {
        client_id: String,
        client_secret: String,
        refresh_token: Mutex<String>,
        url: String,
    },
    /// An identity from outside Google Cloud, whose token the Security Token Service exchanges.
    ExternalAccount(ExternalAccount),
    /// The service account of the machine. Its universe is remembered once it is known.
    MetadataServer { host: String, universe: OnceLock<Arc<str>> },
    /// A service account that `source` may get tokens for.
    Impersonation {
        source: Box<Supplier>,
        target: Target,
        delegates: Vec<Arc<str>>,
        lifetime: Duration,
    },
}

/// The service account to impersonate.
pub(in crate::config) enum Target {
    /// Its name, for the IAM Credentials API of the universe that the source belongs to.
    Principal(Arc<str>),
    /// The URL of its `generateAccessToken`.
    Url(String),
}

impl Grant {
    /// The grant that a credential `document` describes, or `None` if its type is unknown. What the
    /// options say has priority. The source of an impersonation belongs to the `universe` that the
    /// document around it names.
    pub(in crate::config) fn from_document(
        document: &Value,
        source: TokenSource,
        scopes: &[Arc<str>],
        quota_project: Option<HeaderValue>,
        universe: Option<Arc<str>>,
    ) -> Result<Option<Self>, String> {
        let own_universe = optional(document, "universe_domain")?.map(Arc::from);
        if universe.is_some() && own_universe.is_some() && universe != own_universe {
            return Err("its universe_domain is not that of the document around it".to_owned());
        }
        let universe = universe.or(own_universe);
        let quota_project = match (quota_project, optional(document, "quota_project_id")?) {
            (None, Some(project)) => Some(HeaderValue::try_from(project).map_err(|_| MALFORMED)?),
            (configured, _) => configured,
        };
        let own_scopes = || match scopes {
            [] => strings(document, "scopes"),
            configured => Ok(configured.to_vec()),
        };
        let grant = |kind: Kind, scopes: Vec<Arc<str>>| Self {
            kind,
            source,
            scopes,
            quota_project,
            universe: universe.clone(),
        };
        Ok(Some(match text(document, "type").unwrap_or_default() {
            "service_account" => {
                let kind = Kind::ServiceAccount {
                    email: required(document, "client_email")?,
                    key_id: required(document, "private_key_id")?,
                    key: required(document, "private_key")?,
                };
                grant(kind, or_cloud_platform(scopes))
            }
            "authorized_user" => {
                if universe.as_deref().is_some_and(|universe| universe != DEFAULT_UNIVERSE) {
                    return Err("users only belong to the universe googleapis.com".to_owned());
                }
                let url = optional(document, "token_uri")?;
                let kind = Kind::User {
                    client_id: required(document, "client_id")?,
                    client_secret: required(document, "client_secret")?,
                    refresh_token: required(document, "refresh_token")?,
                    url: url.unwrap_or_else(|| OAUTH_TOKEN_URL.to_owned()),
                };
                grant(kind, scopes.to_vec())
            }
            "external_account_authorized_user" => {
                let url = optional(document, "token_url")?;
                let kind = Kind::WorkforceUser {
                    client_id: required(document, "client_id")?,
                    client_secret: required(document, "client_secret")?,
                    refresh_token: Mutex::new(required(document, "refresh_token")?),
                    url: url.unwrap_or_else(|| {
                        let universe = universe.as_deref().unwrap_or(DEFAULT_UNIVERSE);
                        format!("https://sts.{universe}/v1/oauthtoken")
                    }),
                };
                // Its token has the scopes that were granted at the sign-in.
                grant(kind, Vec::new())
            }
            "external_account" => {
                let url = optional(document, "service_account_impersonation_url")?;
                let options = document.get("service_account_impersonation").unwrap_or(&Value::Null);
                let lifetime = match options.get("token_lifetime_seconds") {
                    None | Some(Value::Null) => HOUR,
                    Some(seconds) => Duration::from_secs(seconds.as_u64().ok_or(MALFORMED)?),
                };
                let kind = Kind::ExternalAccount(ExternalAccount::from_document(document)?);
                impersonating(grant(kind, or_cloud_platform(&own_scopes()?)), url, lifetime)
            }
            "impersonated_service_account" => {
                let inner = document.get("source_credentials").unwrap_or(&Value::Null);
                let inner = Self::from_document(inner, source, &[], None, universe.clone())?;
                let inner = inner.ok_or("the type of its source_credentials is missing or not supported")?;
                let kind = Kind::Impersonation {
                    source: Box::new(Supplier::Grant(inner)),
                    target: Target::Url(required(document, "service_account_impersonation_url")?),
                    delegates: strings(document, "delegates")?,
                    lifetime: HOUR,
                };
                grant(kind, or_cloud_platform(&own_scopes()?))
            }
            _ => return Ok(None),
        }))
    }

    async fn mint(&self, exchange: &Exchange) -> Result<Minted, CredentialFailure> {
        let (token, lifetime) = match &self.kind {
            Kind::ServiceAccount { email, key_id, key } => {
                let token = signed_token(email, key_id, key, &self.scopes, SystemTime::now());
                let token = token.ok_or_else(|| self.refused("the private_key is not an RSA key in PEM form"))?;
                (token, HOUR.saturating_sub(CLOCK_SKEW * 2))
            }
            Kind::User {
                client_id,
                client_secret,
                refresh_token,
                url,
            } => {
                let scopes = self.scopes.join(" ");
                let mut fields = vec![
                    ("grant_type", "refresh_token"),
                    ("client_id", client_id),
                    ("client_secret", client_secret),
                    ("refresh_token", refresh_token),
                ];
                if !scopes.is_empty() {
                    fields.push(("scope", &scopes));
                }
                let request = exchange.http()?.post(url).header(CONTENT_TYPE, FORM);
                let request = request.body(form(&fields));
                let answer = self.ask(Service::Token, request, exchange).await?;
                self.token_in(Service::Token, &answer)?
            }
            Kind::WorkforceUser {
                client_id,
                client_secret,
                refresh_token,
                url,
            } => {
                let body = form(&[("grant_type", "refresh_token"), ("refresh_token", &lock(refresh_token))]);
                let request = exchange.http()?.post(url).basic_auth(client_id, Some(client_secret));
                let request = request.header(CONTENT_TYPE, FORM).body(body);
                let answer = self.ask(Service::Token, request, exchange).await?;
                let minted = self.token_in(Service::Token, &answer)?;
                if let Some(replacement) = json_text(&answer, "refresh_token") {
                    *lock(refresh_token) = replacement;
                }
                minted
            }
            Kind::ExternalAccount(account) => {
                let answer = Box::pin(self.exchange_subject_token(account, exchange)).await?;
                self.token_in(Service::Token, &answer)?
            }
            Kind::MetadataServer { host, .. } => {
                let mut path = "instance/service-accounts/default/token".to_owned();
                if !self.scopes.is_empty() {
                    let scopes = self.scopes.join(",");
                    path = format!("{path}?scopes={}", escape_url_component(&scopes));
                }
                let request = metadata_request(host, &path)?;
                let answer = self.ask(Service::MetadataServer, request, exchange).await?;
                self.token_in(Service::MetadataServer, &answer)?
            }
            Kind::Impersonation {
                source,
                target,
                delegates,
                lifetime,
            } => {
                let authentication = source.mint(exchange).await?.headers;
                let url = match target {
                    Target::Url(url) => url.clone(),
                    Target::Principal(principal) => {
                        let universe = source.universe(exchange).await;
                        let universe = universe.as_deref().unwrap_or(DEFAULT_UNIVERSE);
                        format!(
                            "https://iamcredentials.{universe}/v1/projects/-/serviceAccounts/{principal}:\
                             generateAccessToken"
                        )
                    }
                };
                let names = |list: &[Arc<str>]| Value::from_iter(list.iter().map(|name| &**name));
                let mut body = Map::new();
                body.insert("scope".to_owned(), names(&self.scopes));
                body.insert("lifetime".to_owned(), format!("{}s", lifetime.as_secs_f64()).into());
                if !delegates.is_empty() {
                    body.insert("delegates".to_owned(), names(delegates));
                }
                let body = Bytes::from(Value::Object(body).to_string());
                let attempt = || -> BoxFuture<Answer> {
                    Box::pin(async {
                        let request = exchange.http()?.post(&url).headers(authentication.clone());
                        let request = request.header(CONTENT_TYPE, "application/json").body(body.clone());
                        let request = request.timeout(IAM_REQUEST_LIMIT);
                        self.ask(Service::Iam, request, exchange).await
                    })
                };
                let answer = retried(u32::MAX, IAM_RETRY_TIME, &attempt).await?;
                let token = self.text_in(Service::Iam, &answer, "accessToken")?;
                (token, (*lifetime).min(until_expiry(&answer).unwrap_or(*lifetime)))
            }
        };
        let authorization = HeaderValue::try_from(format!("Bearer {token}"));
        let mut authorization =
            authorization.map_err(|_| self.refused("the access token is not valid in an HTTP header"))?;
        authorization.set_sensitive(true);
        let mut headers = HeaderMap::from_iter([(AUTHORIZATION, authorization)]);
        if let Some(project) = &self.quota_project {
            headers.insert("x-goog-user-project", project.clone());
        }
        Ok(Minted { headers, lifetime })
    }

    async fn universe(&self, exchange: &Exchange) -> Option<Arc<str>> {
        if self.universe.is_some() {
            return self.universe.clone();
        }
        let (host, universe) = match &self.kind {
            Kind::Impersonation { source, .. } => return source.universe(exchange).await,
            Kind::MetadataServer { host, universe } => (host, universe),
            _ => return None,
        };
        if universe.get().is_some() {
            return universe.get().cloned();
        }
        let attempt = || -> BoxFuture<Answer> {
            Box::pin(async {
                let request = metadata_request(host, "universe/universe-domain")?;
                let (status, body) = self.send(Service::MetadataServer, request, exchange).await?;
                // A metadata server that does not know universes is in the default one.
                if status == 404 {
                    return Ok(Vec::new());
                }
                self.accepted(Service::MetadataServer, status, body)
            })
        };
        let answer = retried(3, REQUEST_LIMIT, &attempt).await.ok()?;
        let named = String::from_utf8_lossy(&answer);
        let named = Some(named.trim()).filter(|named| !named.is_empty());
        let named = Arc::from(named.unwrap_or(DEFAULT_UNIVERSE));
        Some(universe.get_or_init(|| named).clone())
    }

    /// The `reason` must not hold a credential.
    pub(super) fn refused(&self, reason: &str) -> CredentialFailure {
        credential_refused(self.source, reason)
    }

    /// Sends `request` to `service` and returns the body of its answer, if that is a success.
    pub(super) async fn ask(&self, service: Service, request: RequestBuilder, exchange: &Exchange) -> Answer {
        let (status, body) = self.send(service, request, exchange).await?;
        self.accepted(service, status, body)
    }

    fn accepted(&self, service: Service, status: u16, body: Vec<u8>) -> Answer {
        if (200..300).contains(&status) {
            return Ok(body);
        }
        Err(rejected(service, self.source, &self.scopes, status, &body))
    }

    /// No error quotes the request, the answer or an error of the HTTP client: all can hold a
    /// credential.
    async fn send(
        &self,
        service: Service,
        request: RequestBuilder,
        exchange: &Exchange,
    ) -> Result<(u16, Vec<u8>), CredentialFailure> {
        let found = &exchange.metadata_server_found;
        let failed = |error: reqwest::Error| {
            if error.is_timeout() {
                exchange.leave_pool();
            }
            if error.is_builder() {
                self.refused(&format!("the URL of {service} is not valid"))
            } else if is_proxy_refusal(&error) {
                proxy_refusal(service)
            } else if service == Service::MetadataServer && !found.load(Ordering::Relaxed) && leads_nowhere(&error) {
                no_metadata_server()
            } else {
                no_answer(service)
            }
        };
        let (http, request) = request.build_split();
        let mut request = request.map_err(failed)?;
        request.timeout_mut().get_or_insert(REQUEST_LIMIT);
        let mut response = http.execute(request).await.map_err(failed)?;
        let status = response.status();
        if service == Service::MetadataServer {
            // On another network its name may lead to a server that is not a metadata server.
            let genuine = response.headers().get_all("metadata-flavor").iter().eq(["Google"]);
            found.fetch_or(genuine, Ordering::Relaxed);
            if status.is_success() && !genuine {
                return Err(self.refused("the answer lacks the header Metadata-Flavor: Google"));
            }
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(failed)? {
            if body.len() + chunk.len() > ANSWER_LIMIT {
                if status.is_success() {
                    return Err(self.refused(&format!("{service}'s response exceeds 1 MiB")));
                }
                break;
            }
            body.extend_from_slice(&chunk);
        }
        Ok((status.as_u16(), body))
    }

    /// The access token in the OAuth `answer` of `service`, and how long it is valid.
    fn token_in(&self, service: Service, answer: &[u8]) -> Result<(String, Duration), CredentialFailure> {
        let token = self.text_in(service, answer, "access_token")?;
        let answer: Value = serde_json::from_slice(answer).unwrap_or_default();
        let seconds = match answer.get("expires_in") {
            Some(Value::String(text)) => text.parse().ok(),
            seconds => seconds.and_then(Value::as_f64),
        };
        let lifetime = seconds.and_then(|seconds| Duration::try_from_secs_f64(seconds.max(0.0)).ok());
        Ok((token, lifetime.unwrap_or(HOUR)))
    }

    /// The string that is the `field` of a JSON `answer`.
    pub(super) fn text_in(&self, service: Service, answer: &[u8], field: &str) -> Result<String, CredentialFailure> {
        json_text(answer, field)
            .filter(|text| !text.trim().is_empty())
            .ok_or_else(|| self.refused(&format!("{service}'s response must be JSON with an {field} string")))
    }
}

/// The string that a JSON `answer` has as `field`, unless it is empty.
pub(super) fn json_text(answer: &[u8], field: &str) -> Option<String> {
    let answer: Value = serde_json::from_slice(answer).ok()?;
    optional(&answer, field).ok()?
}

/// The time that is left of the token in an `answer` of `generateAccessToken`. `None` if that is
/// next to nothing, since then the clock of this machine is ahead.
fn until_expiry(answer: &[u8]) -> Option<Duration> {
    let expiry = json_text(answer, "expireTime")?;
    let expiry = parse_datetime(expiry.strip_suffix('Z')?.as_bytes())?;
    let expiry = SystemTime::UNIX_EPOCH + Duration::from_micros(expiry.try_into().ok()?);
    let left = expiry.duration_since(SystemTime::now()).ok()?;
    (left > Duration::from_secs(60)).then_some(left)
}

/// Whether `error` means that nobody is where the request went. Whoever refuses a connection is there:
/// on a new pod, the metadata server of GKE
/// [needs a few seconds](https://docs.cloud.google.com/kubernetes-engine/docs/troubleshooting/authentication).
fn leads_nowhere(error: &reqwest::Error) -> bool {
    let refused = |cause: &(dyn std::error::Error + 'static)| {
        let cause = cause.downcast_ref::<io::Error>();
        cause.is_some_and(|cause| cause.kind() == ErrorKind::ConnectionRefused)
    };
    error.is_connect() && !chain(error).any(refused)
}

/// A request for `path` to the metadata server at `host`.
fn metadata_request(host: &str, path: &str) -> Result<RequestBuilder, CredentialFailure> {
    let url = format!("http://{host}/computeMetadata/v1/{path}");
    Ok(direct_client(&url)?.get(url).header("metadata-flavor", "Google"))
}

/// A [JWT](https://google.aip.dev/auth/4111) that names its scopes, signed with the PEM `key`. `None`
/// if that is not an RSA key.
///
/// Google takes one that is valid for at most an hour, by its own clock. The end of this one is an
/// hour after a time that has passed even if the clock of this machine is ahead.
///
/// Signing draws randomness, so it belongs on a worker of the runtime: see `draw_randomness` there.
fn signed_token(email: &str, key_id: &str, key: &str, scopes: &[Arc<str>], now: SystemTime) -> Option<String> {
    let key = PrivateKeyDer::from_pem_slice(key.as_bytes()).ok()?;
    let key = CryptoProvider::get_default()?.key_provider.load_private_key(key).ok()?;
    let signer = key.choose_scheme(&[SignatureScheme::RSA_PKCS1_SHA256])?;

    let now = now.duration_since(SystemTime::UNIX_EPOCH).ok()?;
    let issued = now.saturating_sub(CLOCK_SKEW).as_secs();
    let encoded = |part: &Value| URL_SAFE_NO_PAD.encode(part.to_string());
    let header = encoded(&json!({"alg": "RS256", "typ": "JWT", "kid": key_id}));
    let claims = encoded(&json!({
        "iss": email,
        "sub": email,
        "scope": scopes.join(" "),
        "iat": issued,
        "exp": issued + HOUR.as_secs(),
    }));
    let unsigned = format!("{header}.{claims}");
    let signature = signer.sign(unsigned.as_bytes()).ok()?;
    Some(format!("{unsigned}.{}", URL_SAFE_NO_PAD.encode(signature)))
}

/// `scopes`, or the one that covers all of Google Cloud if there are none.
pub(in crate::config) fn or_cloud_platform(scopes: &[Arc<str>]) -> Vec<Arc<str>> {
    if scopes.is_empty() {
        vec!["https://www.googleapis.com/auth/cloud-platform".into()]
    } else {
        scopes.to_vec()
    }
}

pub(in crate::config) fn text<'a>(document: &'a Value, field: &str) -> Option<&'a str> {
    document.get(field)?.as_str()
}

/// The string that a document must have as `field`.
pub(super) fn required(document: &Value, field: &str) -> Result<String, String> {
    match document.get(field) {
        None | Some(Value::Null) => Err(format!("missing field `{field}`")),
        Some(Value::String(text)) => Ok(text.clone()),
        Some(_) => Err(MALFORMED.to_owned()),
    }
}

/// The string that a document may have as `field`. An empty one is none.
pub(super) fn optional(document: &Value, field: &str) -> Result<Option<String>, String> {
    match document.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) if text.is_empty() => Ok(None),
        Some(_) => required(document, field).map(Some),
    }
}

fn strings(document: &Value, field: &str) -> Result<Vec<Arc<str>>, String> {
    let list = match document.get(field) {
        None | Some(Value::Null) => return Ok(Vec::new()),
        Some(list) => list.as_array().ok_or(MALFORMED)?,
    };
    let texts = list.iter().map(|text| Some(Arc::from(text.as_str()?)));
    texts.collect::<Option<_>>().ok_or_else(|| MALFORMED.to_owned())
}

/// Stands in for whatever gets tokens.
#[cfg(test)]
pub(crate) trait Fake: Send + Sync {
    /// The headers of requests, and their lifetime.
    fn mint(&self) -> BoxFuture<'static, Result<(HeaderMap, Duration), CredentialFailure>>;

    fn universe(&self) -> BoxFuture<'static, Option<Arc<str>>> {
        Box::pin(async { None })
    }

    fn reread(&self) -> BoxFuture<'static, bool> {
        Box::pin(async { false })
    }
}

#[cfg(test)]
mod tests;
