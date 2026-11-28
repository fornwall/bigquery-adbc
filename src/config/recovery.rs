//! Recover from permanent token-cache failures by rebuilding the failed credential layer.

use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use adbc_core::error::Result;
use google_cloud_auth::credentials::{CacheableResource, Credentials, CredentialsProvider};
use google_cloud_gax::error::CredentialsError;
use http::{Extensions, HeaderMap};

use crate::diag::diag;

/// Bounds one rebuild and the wait for another request's. Building is local work, but it can open
/// files a machine's environment names, and one of them can be a pipe that never answers.
const REBUILD_TIMEOUT: Duration = if cfg!(test) {
    Duration::from_secs(2)
} else {
    Duration::from_secs(30)
};

/// The auth library stops refreshing a credential after a permanent failure (UP-140).
/// Rebuild that layer once per failed request, preserving the layers beneath it. Concurrent
/// requests share the replacement. Transient errors leave the token cache to retry.
pub(super) fn recovering_credentials(
    credentials: Credentials,
    rebuild: impl Fn() -> Result<Credentials> + Send + 'static,
) -> Credentials {
    Credentials::from(RecoveringCredentials {
        current: Mutex::new(Current {
            generation: 0,
            credentials,
        }),
        rebuilding: tokio::sync::Mutex::new(()),
        rebuild: Arc::new(tokio::sync::Mutex::new(rebuild)),
    })
}

struct RecoveringCredentials {
    /// Held only to read or replace the layer, never across a build or an exchange.
    current: Mutex<Current>,
    /// Taken by the request that rebuilds; the others that failed wait for it, then use its layer.
    rebuilding: tokio::sync::Mutex<()>,
    /// Held by the blocking task until it exits, even if its request times out or is dropped.
    rebuild: Arc<tokio::sync::Mutex<dyn Fn() -> Result<Credentials> + Send>>,
}

struct Current {
    generation: u64,
    credentials: Credentials,
}

impl fmt::Debug for RecoveringCredentials {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("RecoveringCredentials { credentials: <redacted> }")
    }
}

impl RecoveringCredentials {
    /// A poisoned lock is recovered: the slot is only ever assigned whole.
    fn current(&self) -> (u64, Credentials) {
        let current = self.current.lock().unwrap_or_else(PoisonError::into_inner);
        (current.generation, current.credentials.clone())
    }

    /// The layer to ask again after generation `failed` failed permanently: a new one, unless
    /// another request has replaced it already. `None` keeps the failed layer for the next request
    /// to try again: the configuration no longer builds, or a build is still running.
    async fn replacement(&self, failed: u64) -> Option<Credentials> {
        let _turn = tokio::time::timeout(REBUILD_TIMEOUT, self.rebuilding.lock())
            .await
            .ok()?;
        let (generation, credentials) = self.current();
        if generation != failed {
            return Some(credentials);
        }
        let rebuild = self.rebuild.clone().try_lock_owned().ok()?;
        let build = tokio::task::spawn_blocking(move || rebuild().map_err(|error| error.message));
        let failure = match tokio::time::timeout(REBUILD_TIMEOUT, build).await {
            Ok(Ok(Ok(credentials))) => {
                let mut current = self.current.lock().unwrap_or_else(PoisonError::into_inner);
                current.generation += 1;
                current.credentials = credentials.clone();
                return Some(credentials);
            }
            Ok(Ok(Err(message))) => message,
            Ok(Err(_)) => "the rebuild panicked".to_owned(),
            Err(_) => format!(
                "the rebuild did not finish within {} s",
                REBUILD_TIMEOUT.as_secs()
            ),
        };
        diag!(
            Warn,
            "could not rebuild the credential after a refused token exchange: {failure}"
        );
        None
    }
}

impl CredentialsProvider for RecoveringCredentials {
    async fn headers(
        &self,
        extensions: Extensions,
    ) -> std::result::Result<CacheableResource<HeaderMap>, CredentialsError> {
        let (generation, credentials) = self.current();
        let failure = match credentials.headers(extensions.clone()).await {
            Err(failure) if !failure.is_transient() => failure,
            headers => return headers,
        };
        match self.replacement(generation).await {
            // The tag in `extensions` names the failed layer's headers, so the new layer answers
            // with new ones.
            Some(replacement) => replacement.headers(extensions).await,
            None => Err(failure),
        }
    }

    async fn universe_domain(&self) -> Option<String> {
        self.current().1.universe_domain().await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use google_cloud_auth::credentials::EntityTag;
    use http::HeaderValue;
    use http::header::AUTHORIZATION;

    use super::*;

    /// A stack that refuses its first `refusals` requests, permanently or transiently, then
    /// answers with `token`.
    #[derive(Debug)]
    struct Refusing {
        refusals: AtomicUsize,
        transient: bool,
        token: &'static str,
        requests: Arc<AtomicUsize>,
    }

    impl CredentialsProvider for Refusing {
        async fn headers(
            &self,
            _: Extensions,
        ) -> std::result::Result<CacheableResource<HeaderMap>, CredentialsError> {
            self.requests.fetch_add(1, Ordering::Relaxed);
            // As an exchange would, so requests made together all see the same answer.
            tokio::task::yield_now().await;
            let refused = self
                .refusals
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                    left.checked_sub(1)
                })
                .is_ok();
            if refused {
                return Err(CredentialsError::from_msg(self.transient, "refused"));
            }
            let mut data = HeaderMap::new();
            data.insert(AUTHORIZATION, HeaderValue::from_static(self.token));
            Ok(CacheableResource::New {
                entity_tag: EntityTag::new(),
                data,
            })
        }

        async fn universe_domain(&self) -> Option<String> {
            Some(self.token.to_owned())
        }
    }

    /// A wrapper whose first stack refuses `first` requests and whose rebuilds refuse `later`, all
    /// permanently unless `transient`, and the number of rebuilds and of requests made.
    fn recovering(
        first: usize,
        later: usize,
        transient: bool,
    ) -> (Credentials, Arc<AtomicUsize>, Arc<AtomicUsize>) {
        let requests = Arc::new(AtomicUsize::new(0));
        let rebuilds = Arc::new(AtomicUsize::new(0));
        let stack = {
            let requests = requests.clone();
            move |refusals, token| {
                Credentials::from(Refusing {
                    refusals: AtomicUsize::new(refusals),
                    transient,
                    token,
                    requests: requests.clone(),
                })
            }
        };
        let counted = rebuilds.clone();
        let credentials = recovering_credentials(stack(first, "first"), move || {
            counted.fetch_add(1, Ordering::Relaxed);
            Ok(stack(later, "rebuilt"))
        });
        (credentials, rebuilds, requests)
    }

    fn authorization(headers: CacheableResource<HeaderMap>) -> String {
        let CacheableResource::New { data, .. } = headers else {
            panic!("expected new headers");
        };
        data[AUTHORIZATION].to_str().unwrap().to_owned()
    }

    fn block_on<T>(future: impl Future<Output = T>) -> T {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(future)
    }

    #[test]
    fn a_permanent_refusal_is_asked_again_of_a_rebuilt_stack() {
        let (credentials, rebuilds, requests) = recovering(1, 0, false);
        block_on(async {
            let headers = credentials.headers(Extensions::new()).await.unwrap();
            assert_eq!(authorization(headers), "rebuilt");
            assert_eq!(
                credentials.universe_domain().await.as_deref(),
                Some("rebuilt")
            );
            credentials.headers(Extensions::new()).await.unwrap();
        });
        assert_eq!(rebuilds.load(Ordering::Relaxed), 1);
        assert_eq!(requests.load(Ordering::Relaxed), 3);
    }

    #[test]
    fn a_persistent_refusal_costs_each_request_one_rebuild() {
        let (credentials, rebuilds, requests) = recovering(1, usize::MAX, false);
        block_on(async {
            for _ in 0..3 {
                let failure = credentials.headers(Extensions::new()).await.unwrap_err();
                assert!(!failure.is_transient());
            }
        });
        assert_eq!(rebuilds.load(Ordering::Relaxed), 3);
        assert_eq!(requests.load(Ordering::Relaxed), 6);
    }

    #[test]
    fn a_transient_failure_keeps_the_stack() {
        let (credentials, rebuilds, _) = recovering(1, 0, true);
        block_on(async {
            assert!(
                credentials
                    .headers(Extensions::new())
                    .await
                    .unwrap_err()
                    .is_transient()
            );
            let headers = credentials.headers(Extensions::new()).await.unwrap();
            assert_eq!(authorization(headers), "first");
        });
        assert_eq!(rebuilds.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn requests_failing_together_rebuild_once() {
        let (credentials, rebuilds, _) = recovering(usize::MAX, 0, false);
        block_on(async {
            let (first, second) = tokio::join!(
                credentials.headers(Extensions::new()),
                credentials.headers(Extensions::new()),
            );
            assert_eq!(authorization(first.unwrap()), "rebuilt");
            assert_eq!(authorization(second.unwrap()), "rebuilt");
        });
        assert_eq!(rebuilds.load(Ordering::Relaxed), 1);
    }

    fn failing_rebuild(
        rebuild: impl Fn(usize) + Send + 'static,
    ) -> (Credentials, Arc<AtomicUsize>) {
        let attempts = Arc::new(AtomicUsize::new(0));
        let counted = attempts.clone();
        let first = Credentials::from(Refusing {
            refusals: AtomicUsize::new(usize::MAX),
            transient: false,
            token: "first",
            requests: Arc::default(),
        });
        let credentials = recovering_credentials(first, move || {
            rebuild(counted.fetch_add(1, Ordering::Relaxed));
            Err(crate::error::invalid_argument("no longer builds"))
        });
        (credentials, attempts)
    }

    #[test]
    fn a_failed_or_panicking_rebuild_returns_the_original_failure_and_allows_a_retry() {
        for panics in [false, true] {
            let (credentials, attempts) =
                failing_rebuild(move |_| assert!(!panics, "rebuild panicked"));
            block_on(async {
                for _ in 0..2 {
                    let failure = credentials.headers(Extensions::new()).await.unwrap_err();
                    assert!(!failure.is_transient());
                    assert!(failure.to_string().contains("refused"), "{failure}");
                }
            });
            assert_eq!(attempts.load(Ordering::Relaxed), 2, "panics={panics}");
        }
    }

    #[test]
    fn a_stuck_rebuild_stalls_no_request_and_starts_no_other() {
        let (release, released) = std::sync::mpsc::channel::<()>();
        let (credentials, attempts) = failing_rebuild(move |attempt| {
            if attempt == 0 {
                let _ = released.recv();
            }
        });
        block_on(async {
            let started = tokio::time::Instant::now();
            let (stuck, universe) = tokio::join!(credentials.headers(Extensions::new()), async {
                tokio::time::sleep(REBUILD_TIMEOUT / 4).await;
                credentials.universe_domain().await
            });
            assert!(stuck.is_err());
            assert!(started.elapsed() >= REBUILD_TIMEOUT);
            assert_eq!(universe.as_deref(), Some("first"));

            let started = tokio::time::Instant::now();
            assert!(credentials.headers(Extensions::new()).await.is_err());
            assert!(started.elapsed() < REBUILD_TIMEOUT);
            assert_eq!(attempts.load(Ordering::Relaxed), 1);

            release.send(()).unwrap();
            while attempts.load(Ordering::Relaxed) < 2 {
                assert!(credentials.headers(Extensions::new()).await.is_err());
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        });
    }
}
