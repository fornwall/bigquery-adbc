use std::sync::atomic::AtomicUsize;

use adbc_core::error::{Error, Status};
use google_cloud_auth::credentials::EntityTag;
use google_cloud_gax::error::Error as GoogleError;
use http::HeaderValue;
use http::header::AUTHORIZATION;

use super::*;
use crate::options::AuthenticationType;
use crate::test_support::errors::{assert_failure, assert_message_omits};

const ADC: CredentialLayer = CredentialLayer::Authentication(AuthenticationType::Default);
const USER: CredentialLayer = CredentialLayer::Authentication(AuthenticationType::UserAuthentication);

/// Runs `future` on a clock that jumps to the next timer whenever the runtime is idle.
fn block_on<T>(future: impl Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
        .block_on(future)
}

/// Fails its first `failures` requests, then answers with `token`.
#[derive(Debug)]
struct Failing {
    failures: AtomicUsize,
    transient: bool,
    token: &'static str,
}

impl CredentialsProvider for Failing {
    async fn headers(&self, _: Extensions) -> std::result::Result<CacheableResource<HeaderMap>, CredentialsError> {
        // As an exchange would, so that requests made together see the same answer.
        tokio::task::yield_now().await;
        let fails = self
            .failures
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| left.checked_sub(1))
            .is_ok();
        if fails {
            return Err(CredentialsError::from_msg(self.transient, "secret-body"));
        }
        Ok(CacheableResource::New {
            entity_tag: EntityTag::new(),
            data: HeaderMap::from_iter([(AUTHORIZATION, HeaderValue::from_static(self.token))]),
        })
    }

    async fn universe_domain(&self) -> Option<String> {
        Some(self.token.to_owned())
    }
}

fn failing(failures: usize, transient: bool, token: &'static str) -> Credentials {
    Credentials::from(Failing {
        failures: AtomicUsize::new(failures),
        transient,
        token,
    })
}

/// Wraps `first`, which is rebuilt as `rebuild` says, and counts the rebuilds.
fn rebuilding(
    first: Credentials,
    rebuild: impl Fn() -> Result<Credentials> + Send + Sync + 'static,
) -> (Credentials, Arc<AtomicUsize>) {
    let rebuilds = Arc::new(AtomicUsize::new(0));
    let counted = rebuilds.clone();
    let credentials = token_exchange(first, USER, &[], move || {
        counted.fetch_add(1, Ordering::Relaxed);
        rebuild()
    });
    (credentials, rebuilds)
}

async fn token(credentials: &Credentials) -> std::result::Result<String, CredentialsError> {
    let CacheableResource::New { data, .. } = credentials.headers(Extensions::new()).await? else {
        panic!("expected new headers");
    };
    Ok(data[AUTHORIZATION].to_str().unwrap().to_owned())
}

/// What a query reports for a failed token request.
fn reported(source: CredentialsError) -> Error {
    crate::error::google_error("query failed", GoogleError::authentication(source))
}

#[test]
fn a_refused_credential_is_rebuilt_once_and_kept() {
    let (credentials, rebuilds) = rebuilding(failing(usize::MAX, false, "first"), || Ok(failing(0, false, "second")));
    block_on(async {
        // Requests refused together share the replacement.
        let (first, second) = tokio::join!(token(&credentials), token(&credentials));
        assert_eq!((first.unwrap(), second.unwrap()), ("second".into(), "second".into()));
        assert_eq!(token(&credentials).await.unwrap(), "second");
        assert_eq!(credentials.universe_domain().await.as_deref(), Some("second"));
    });
    assert_eq!(rebuilds.load(Ordering::Relaxed), 1);
}

/// Each request asks one replacement, so a credential that stays refused costs no loop. One that
/// cannot be built any more keeps the refusal as its failure, and the next request tries again.
#[test]
fn a_persistent_refusal_costs_each_request_one_rebuild() {
    for rebuild in ["refused", "fails", "panics"] {
        let (credentials, rebuilds) = rebuilding(failing(usize::MAX, false, "first"), move || match rebuild {
            "refused" => Ok(failing(usize::MAX, false, "second")),
            "fails" => Err(crate::error::invalid_argument("no longer builds")),
            _ => panic!("a rebuild that panics"),
        });
        block_on(async {
            for _ in 0..3 {
                let failure = token(&credentials).await.unwrap_err();
                assert!(!failure.is_transient());
                let failure = reported(failure);
                assert_failure(&failure, Status::Unauthenticated, &["bigquery.auth.refresh_token"]);
                assert_message_omits(&failure, &["secret-body"]);
            }
        });
        assert_eq!(rebuilds.load(Ordering::Relaxed), 3, "{rebuild}");
    }
}

/// A file on a network mount can take forever to read. Only the requests refused before the first
/// timeout wait for it, and callers can give up sooner. None starts a second rebuild before the first
/// one ends.
#[test]
fn a_stuck_rebuild_stalls_no_request_and_starts_no_other() {
    let (release, released) = std::sync::mpsc::channel::<()>();
    let released = Mutex::new(released);
    let (credentials, rebuilds) = rebuilding(failing(usize::MAX, false, "first"), move || {
        // Not forever, so that a request which does wait for this fails the test instead of hanging it.
        let _ = crate::lock(&released).recv_timeout(Duration::from_secs(20));
        Ok(failing(0, false, "second"))
    });
    // A running rebuild stops this clock, which then moves only as the test says.
    block_on(async {
        let request = || {
            let credentials = credentials.clone();
            tokio::spawn(async move { token(&credentials).await })
        };
        let (first, second) = (request(), request());
        while rebuilds.load(Ordering::Relaxed) == 0 {
            tokio::task::yield_now().await;
        }
        assert_eq!(credentials.universe_domain().await.as_deref(), Some("first"));
        let impatient = tokio::time::timeout(Duration::from_millis(500), token(&credentials));
        let (impatient, ()) = tokio::join!(impatient, tokio::time::advance(Duration::from_secs(1)));
        assert!(impatient.is_err());
        assert!(!first.is_finished() && !second.is_finished());

        tokio::time::advance(REBUILD_TIMEOUT).await;
        for waiting in [first, second] {
            assert!(!waiting.await.unwrap().unwrap_err().is_transient());
        }
        // Without advancing the clock.
        token(&credentials).await.unwrap_err();
        assert_eq!(rebuilds.load(Ordering::Relaxed), 1);

        drop(release);
        while token(&credentials).await.is_err() {
            tokio::task::yield_now().await;
        }
        assert_eq!(token(&credentials).await.unwrap(), "second");
        assert_eq!(rebuilds.load(Ordering::Relaxed), 2);
    });
}

/// The library's token cache retries a transient failure itself.
#[test]
fn a_transient_failure_keeps_the_credential() {
    let (credentials, rebuilds) = rebuilding(failing(1, true, "first"), || Ok(failing(0, false, "second")));
    block_on(async {
        assert!(token(&credentials).await.unwrap_err().is_transient());
        assert_eq!(token(&credentials).await.unwrap(), "first");
    });
    assert_eq!(rebuilds.load(Ordering::Relaxed), 0);
}

/// A stall costs one timeout however often the request is retried, the retries still find a token
/// that has arrived, and a success restores the full wait. It is an outage even for Application
/// Default Credentials.
#[test]
fn a_stalled_token_service_costs_one_timeout() {
    #[derive(Debug)]
    struct Stalled(Arc<AtomicBool>);

    impl CredentialsProvider for Stalled {
        async fn headers(&self, _: Extensions) -> std::result::Result<CacheableResource<HeaderMap>, CredentialsError> {
            if self.0.load(Ordering::Relaxed) {
                std::future::pending::<()>().await;
            }
            Ok(CacheableResource::NotModified)
        }

        async fn universe_domain(&self) -> Option<String> {
            std::future::pending().await
        }
    }

    let stalls = Arc::new(AtomicBool::new(true));
    let credentials = token_exchange(Credentials::from(Stalled(stalls.clone())), ADC, &[], || {
        panic!("a timeout is no refusal")
    });
    block_on(async {
        let start = tokio::time::Instant::now();
        for _ in 0..10 {
            let failure = credentials.headers(Extensions::new()).await.unwrap_err();
            assert!(failure.is_transient());
            assert_failure(&reported(failure), Status::IO, &["timed out"]);
        }
        let waited = start.elapsed();
        assert!((TOKEN_TIMEOUT..TOKEN_TIMEOUT * 2).contains(&waited), "{waited:?}");

        stalls.store(false, Ordering::Relaxed);
        credentials.headers(Extensions::new()).await.unwrap();
        stalls.store(true, Ordering::Relaxed);
        credentials.headers(Extensions::new()).await.unwrap_err();
        assert!(start.elapsed() >= waited + TOKEN_TIMEOUT);

        assert_eq!(credentials.universe_domain().await, None);
    });
}

/// Off Google Cloud, Application Default Credentials without a file fail to connect to the
/// metadata server, which means that there are none. Any other credential exists, so its failure
/// to connect is an outage, and stays its own beneath an impersonation.
#[test]
fn a_failed_connection_means_a_missing_credential_only_for_adc() {
    use AuthenticationType as A;

    let layers = [
        A::Default,
        A::ApplicationDefault,
        A::UserAuthentication,
        A::ExternalAccount,
    ]
    .map(CredentialLayer::Authentication)
    .into_iter()
    .chain([CredentialLayer::Impersonation]);
    for layer in layers {
        let source = CredentialsError::from_source(true, std::io::Error::other("secret-url"));
        let redacted = redact(redact(source, layer, &[]), CredentialLayer::Impersonation, &[]);
        assert!(redacted.is_transient());
        for cause in chain(&redacted) {
            assert!(!format!("{cause:?} {cause}").contains("secret-url"));
        }
        let missing = matches!(layer, CredentialLayer::Authentication(kind) if kind.is_application_default());
        if missing {
            assert_failure(&reported(redacted), Status::Unauthenticated, &["Application Default"]);
        } else {
            assert_failure(
                &reported(redacted),
                Status::IO,
                &["could not complete a token exchange"],
            );
        }
    }
}

/// The token endpoint names these causes only in the body, which is dropped.
#[test]
fn oauth_error_codes_survive_redaction() {
    let scopes = [Arc::from("scope-one"), Arc::from("scope-two")];
    for (code, scopes, expected) in [
        ("invalid_rapt", &scopes[..], "sign in again (invalid_rapt)"),
        ("invalid_scope", &scopes, "(invalid_scope): scope-one, scope-two;"),
        ("invalid_scope", &[], "bigquery.auth.refresh_token"),
        ("invalid_grant", &scopes, "bigquery.auth.refresh_token"),
    ] {
        let source = CredentialsError::new(
            false,
            format!("failed to refresh user access token, body=<{{\"error\": \"{code}\", \"x\": \"secret-body\"}}>"),
            std::io::Error::other("400 Bad Request"),
        );
        let failure = reported(redact(source, USER, scopes));
        assert_failure(&failure, Status::Unauthenticated, &[expected]);
        assert_message_omits(&failure, &["secret-body"]);
    }
}

#[test]
fn an_impersonation_refusal_keeps_the_reason_iam_gives() {
    let refused = |body: &'static str| {
        let answer = GoogleError::http(403, HeaderMap::new(), body.into());
        let source = CredentialsError::new(false, "failed to fetch token", answer);
        reported(redact(source, CredentialLayer::Impersonation, &[]))
    };
    let disabled = refused(
        r#"{"error": {"code": 403, "status": "PERMISSION_DENIED", "message": "The API is disabled.",
            "details": [{"@type": "type.googleapis.com/google.rpc.Help", "links": []},
                {"@type": "type.googleapis.com/google.rpc.ErrorInfo", "reason": "SERVICE_DISABLED"}]}}"#,
    );
    assert_failure(
        &disabled,
        Status::Unauthenticated,
        &[
            "roles/iam.serviceAccountTokenCreator",
            "IAM refused generateAccessToken with HTTP 403 (SERVICE_DISABLED): The API is disabled.",
        ],
    );
    // The status belongs to the token request, not to the request that needed the token.
    assert_eq!(disabled.details, None);
    let unexplained = refused(r#"{"error": {"message": "denied"}}"#);
    assert_failure(&unexplained, Status::Unauthenticated, &["with HTTP 403: denied"]);
    assert_message_omits(
        &refused(r#"{"accessToken": "secret-body"}"#),
        &["secret-body", "IAM refused"],
    );
}
