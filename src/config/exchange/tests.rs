use std::sync::atomic::AtomicUsize;

use adbc_core::error::Status;
use google_cloud_auth::credentials::EntityTag;
use http::HeaderValue;
use http::header::AUTHORIZATION;

use super::*;
use crate::error::{credentials_error, invalid_argument};
use crate::test_support::credentials::headers;
use crate::test_support::errors::{assert_failure, assert_message_omits};

/// Runs `future` on a paused clock, which moves on by itself while nothing else runs.
fn block_on<T>(future: impl Future<Output = T>) -> T {
    let mut runtime = tokio::runtime::Builder::new_current_thread();
    let runtime = runtime.enable_time().start_paused(true).build().unwrap();
    runtime.block_on(future)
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
        let failures = &self.failures;
        if failures
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| left.checked_sub(1))
            .is_ok()
        {
            return Err(CredentialsError::from_msg(self.transient, "secret-body"));
        }
        Ok(CacheableResource::New {
            entity_tag: EntityTag::new(),
            data: HeaderMap::from_iter([(AUTHORIZATION, HeaderValue::from_static(self.token))]),
        })
    }

    async fn try_universe_domain(&self) -> std::result::Result<Option<String>, CredentialsError> {
        Ok(Some(self.token.to_owned()))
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
    mut rebuild: impl FnMut() -> Result<Credentials> + Send + 'static,
) -> (Credentials, Arc<AtomicUsize>) {
    let rebuilds = Arc::new(AtomicUsize::new(0));
    let counted = rebuilds.clone();
    let mut first = Some(first);
    let credentials = token_exchange(&DatabaseConfig::default(), TokenSource::RefreshToken, move |_| {
        first.take().map_or_else(
            || {
                counted.fetch_add(1, Ordering::Relaxed);
                rebuild()
            },
            Ok,
        )
    });
    (credentials.unwrap(), rebuilds)
}

async fn token(credentials: &Credentials) -> std::result::Result<HeaderValue, CredentialsError> {
    Ok(headers(credentials).await?[AUTHORIZATION].clone())
}

#[test]
fn a_refused_credential_is_rebuilt_once_and_kept() {
    let (credentials, rebuilds) = rebuilding(failing(usize::MAX, false, "first"), || Ok(failing(0, false, "second")));
    block_on(async {
        // Requests refused together share the replacement.
        let (first, second) = tokio::join!(token(&credentials), token(&credentials));
        assert_eq!(
            (first.unwrap(), second.unwrap()),
            ("second".parse().unwrap(), "second".parse().unwrap())
        );
        assert_eq!(token(&credentials).await.unwrap(), "second");
        assert_eq!(
            credentials.try_universe_domain().await.unwrap().as_deref(),
            Some("second")
        );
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
            "fails" => Err(invalid_argument("no longer builds")),
            _ => panic!("a rebuild that panics"),
        });
        block_on(async {
            for _ in 0..3 {
                let failure = credentials_error("query failed", &token(&credentials).await.unwrap_err());
                assert_failure(&failure, Status::Unauthenticated, &["bigquery.auth.refresh_token"]);
                assert_message_omits(&failure, &["secret-body"]);
            }
        });
        assert_eq!(rebuilds.load(Ordering::Relaxed), 3, "{rebuild}");
    }
}

/// A file on a network mount can take forever to read. Requests do not, start no second build beside
/// the first, and use what the first one builds in the end.
#[test]
fn a_stuck_rebuild_stalls_no_request_and_starts_no_other() {
    let (release, released) = std::sync::mpsc::channel::<()>();
    let (credentials, rebuilds) = rebuilding(failing(usize::MAX, false, "first"), move || {
        // Not forever, so that a request which does wait for this fails the test instead of hanging it.
        let _ = released.recv_timeout(Duration::from_secs(20));
        Ok(failing(0, false, "second"))
    });
    // A running rebuild stops this clock, which then moves only as the test says.
    block_on(async {
        for _ in 0..2 {
            let requests = [(); 2].map(|()| {
                let credentials = credentials.clone();
                tokio::spawn(async move { token(&credentials).await })
            });
            while rebuilds.load(Ordering::Relaxed) == 0 {
                tokio::task::yield_now().await;
            }
            assert_eq!(
                credentials.try_universe_domain().await.unwrap().as_deref(),
                Some("first")
            );
            // Until both wait.
            for _ in 0..10 {
                tokio::task::yield_now().await;
            }
            tokio::time::advance(REBUILD_TIMEOUT).await;
            for request in requests {
                assert!(!request.await.unwrap().unwrap_err().is_transient());
            }
        }
        drop(release);
        assert_eq!(token(&credentials).await.unwrap(), "second");
    });
    assert_eq!(rebuilds.load(Ordering::Relaxed), 1);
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
/// that has arrived, and a success restores the full wait. It is an outage even for the metadata
/// server.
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

        async fn try_universe_domain(&self) -> std::result::Result<Option<String>, CredentialsError> {
            std::future::pending().await
        }
    }

    let stalls = Arc::new(AtomicBool::new(true));
    let stalled = Credentials::from(Stalled(stalls.clone()));
    let credentials = token_exchange(&DatabaseConfig::default(), TokenSource::MetadataServer, move |_| {
        Ok(stalled.clone())
    });
    let credentials = credentials.unwrap();
    block_on(async {
        let start = tokio::time::Instant::now();
        for _ in 0..10 {
            let failure = credentials.headers(Extensions::new()).await.unwrap_err();
            assert_failure(&credentials_error("query failed", &failure), Status::IO, &["timed out"]);
        }
        let waited = start.elapsed();
        assert!((TIMEOUT..TIMEOUT * 2).contains(&waited), "{waited:?}");

        stalls.store(false, Ordering::Relaxed);
        credentials.headers(Extensions::new()).await.unwrap();
        stalls.store(true, Ordering::Relaxed);
        credentials.headers(Extensions::new()).await.unwrap_err();
        assert!(start.elapsed() >= waited + TIMEOUT);

        assert_eq!(credentials.try_universe_domain().await.unwrap(), None);
    });
}
