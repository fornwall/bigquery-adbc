use std::cell::Cell;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use adbc_core::error::Status;
use futures_util::FutureExt as _;
use futures_util::future::{BoxFuture, join_all};
use http::HeaderValue;
use http::header::AUTHORIZATION;

use super::super::grant::{Fake, HOUR};
use super::*;
use crate::error::credentials_error;
use crate::test_support::errors::assert_failure;

thread_local! {
    /// The time that the calendar shows, if a test sets it.
    pub(super) static CALENDAR: Cell<Option<SystemTime>> = const { Cell::new(None) };
}

/// Runs `future` on a paused clock, which moves on by itself while nothing else runs.
fn block_on<T>(future: impl Future<Output = T>) -> T {
    let mut runtime = tokio::runtime::Builder::new_current_thread();
    let runtime = runtime.enable_time().start_paused(true).build().unwrap();
    runtime.block_on(future)
}

/// How long a request for a token takes.
const LATENCY: Duration = Duration::from_millis(500);

/// How a request for a token goes.
#[derive(Clone, Copy)]
enum Script {
    /// The number of the request is the token, valid for so long.
    Grant(Duration),
    Refuse,
    Fail,
    Hang,
    Panic,
}

/// A token service that goes by a script.
struct Service {
    script: Mutex<Script>,
    requests: AtomicUsize,
    /// How many requests have been given up.
    dropped: AtomicUsize,
    /// How often the credentials were read again, and whether they had changed.
    rereads: AtomicUsize,
    changed: AtomicBool,
}

struct Remote(Arc<Service>);

impl Fake for Remote {
    fn mint(&self) -> BoxFuture<'static, Result<(HeaderMap, Duration), CredentialFailure>> {
        struct Unanswered(Option<Arc<Service>>);

        impl Drop for Unanswered {
            fn drop(&mut self) {
                if let Some(service) = &self.0 {
                    service.dropped.fetch_add(1, Ordering::Relaxed);
                }
            }
        }

        let service = self.0.clone();
        Box::pin(async move {
            let number = service.requests.fetch_add(1, Ordering::Relaxed) + 1;
            let mut request = Unanswered(Some(service.clone()));
            tokio::time::sleep(LATENCY).await;
            let script = *lock(&service.script);
            if matches!(script, Script::Hang) {
                std::future::pending::<()>().await;
            }
            request.0 = None;
            match script {
                Script::Grant(lifetime) => {
                    let headers = HeaderMap::from_iter([(AUTHORIZATION, HeaderValue::from(number))]);
                    Ok((headers, lifetime))
                }
                Script::Refuse => Err(CredentialFailure::unexplained()),
                Script::Fail => Err(token_service_outage("the token service is down")),
                Script::Hang | Script::Panic => panic!("a token request that panics"),
            }
        })
    }

    fn reread(&self) -> BoxFuture<'static, bool> {
        self.0.rereads.fetch_add(1, Ordering::Relaxed);
        Box::pin(std::future::ready(self.0.changed.load(Ordering::Relaxed)))
    }
}

impl Service {
    fn new(script: Script) -> (Arc<Self>, Arc<RenewedToken>) {
        let service = Arc::new(Self {
            script: Mutex::new(script),
            requests: AtomicUsize::new(0),
            dropped: AtomicUsize::new(0),
            rereads: AtomicUsize::new(0),
            changed: AtomicBool::new(false),
        });
        let supplier = Supplier::Fake(Box::new(Remote(service.clone())));
        (service, Arc::new(RenewedToken::new(supplier)))
    }

    fn follow(&self, script: Script) {
        *lock(&self.script) = script;
    }

    fn requests(&self) -> usize {
        self.requests.load(Ordering::Relaxed)
    }
}

async fn number(token: &RenewedToken) -> Result<usize, CredentialFailure> {
    let headers = token.headers().await?;
    Ok(headers[AUTHORIZATION].to_str().unwrap().parse().unwrap())
}

/// The token that a request gets without waiting.
fn number_at_hand(token: &RenewedToken) -> usize {
    number(token).now_or_never().expect("a wait for a token").unwrap()
}

/// The one that started the refresh is among those that stop waiting.
#[test]
fn requests_share_a_refresh_and_outlive_each_other() {
    let (service, token) = Service::new(Script::Grant(HOUR));
    block_on(async {
        let requests = (0..100).map(|_| {
            let token = token.clone();
            tokio::spawn(async move { number(&token).await.unwrap() })
        });
        let mut requests: Vec<_> = requests.collect();
        tokio::time::sleep(LATENCY / 2).await;
        for cancelled in requests.drain(..50) {
            cancelled.abort();
        }
        for answer in join_all(requests).await {
            assert_eq!(answer.unwrap(), 1);
        }
        assert_eq!(number_at_hand(&token), 1);
    });
    assert_eq!((service.requests(), service.dropped.load(Ordering::Relaxed)), (1, 0));
}

#[test]
fn a_refresh_that_nobody_waits_for_is_kept() {
    let (service, token) = Service::new(Script::Grant(HOUR));
    block_on(async {
        let impatient = tokio::time::timeout(LATENCY / 2, number(&token));
        impatient.await.unwrap_err();
        tokio::time::sleep(LATENCY).await;
        assert_eq!(number_at_hand(&token), 1);
    });
    assert_eq!(service.requests(), 1);
}

/// A failure answers the requests that waited for it, and no other.
#[test]
fn failures_are_shared_but_not_kept() {
    for (script, transient) in [(Script::Refuse, false), (Script::Fail, true), (Script::Panic, false)] {
        let (service, token) = Service::new(script);
        block_on(async {
            for requests in 1..=2 {
                let (first, second) = tokio::join!(number(&token), number(&token));
                assert_eq!(first.unwrap_err().is_transient(), transient);
                assert_eq!(second.unwrap_err().is_transient(), transient);
                assert_eq!(service.requests(), requests);
            }
            service.follow(Script::Grant(HOUR));
            assert_eq!(number(&token).await.unwrap(), 3);
        });
    }
}

/// Requests keep using a token while one of them has it renewed. Nothing happens without a request.
#[test]
fn a_token_is_renewed_before_it_expires() {
    let (service, token) = Service::new(Script::Grant(HOUR));
    block_on(async {
        assert_eq!(number(&token).await.unwrap(), 1);
        tokio::time::advance(HOUR - RENEWAL - Duration::from_secs(1)).await;
        assert_eq!(number_at_hand(&token), 1);
        assert_eq!(service.requests(), 1);

        // While the service is down the old token remains, and it is asked every ten seconds.
        service.follow(Script::Fail);
        for _ in 0..30 {
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert_eq!(number_at_hand(&token), 1);
        }
        assert_eq!(service.requests(), 1 + 3);
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(service.requests(), 1 + 3);

        service.follow(Script::Grant(HOUR));
        assert_eq!(number_at_hand(&token), 1);
        assert_eq!(number_at_hand(&token), 1);
        tokio::time::sleep(LATENCY * 2).await;
        assert_eq!(number_at_hand(&token), 5);
        tokio::time::sleep(HOUR * 24).await;
        assert_eq!(service.requests(), 5);
        assert_eq!(number(&token).await.unwrap(), 6);
    });
}

/// A refusal would be the same ten seconds later, and a command could ask somebody for a password each
/// time.
#[test]
fn a_refused_renewal_is_not_repeated() {
    let (service, token) = Service::new(Script::Grant(HOUR));
    block_on(async {
        assert_eq!(number(&token).await.unwrap(), 1);
        service.follow(Script::Refuse);
        tokio::time::advance(HOUR - RENEWAL).await;
        for _ in 0..200 {
            assert_eq!(number_at_hand(&token), 1);
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        assert_eq!(service.requests(), 2);
        tokio::time::sleep(RENEWAL).await;
        number(&token).await.unwrap_err();
        assert_eq!(service.requests(), 3);
    });
}

/// A token about to expire is not sent, except by those who waited for it.
#[test]
fn a_short_token_is_used_once() {
    let (service, token) = Service::new(Script::Grant(MARGIN));
    block_on(async {
        for expected in 1..=2 {
            let (first, second) = tokio::join!(number(&token), number(&token));
            assert_eq!((first.unwrap(), second.unwrap()), (expected, expected));
        }
    });
    assert_eq!(service.requests(), 2);
}

/// The monotonic clock stands still while the machine sleeps, and the calendar can be set back. If it
/// was further ahead than Google allows, the token is of no use.
#[test]
fn a_token_expires_by_either_clock() {
    let noon = SystemTime::UNIX_EPOCH + HOUR * 12;
    for (calendar, monotonic, expected) in [
        (noon + HOUR, Duration::ZERO, 2),
        (noon - CLOCK_SKEW, HOUR, 2),
        (noon - CLOCK_SKEW, Duration::ZERO, 1),
        (noon - HOUR, Duration::ZERO, 2),
    ] {
        let (_, token) = Service::new(Script::Grant(HOUR));
        block_on(async {
            CALENDAR.set(Some(noon));
            assert_eq!(number(&token).await.unwrap(), 1);
            assert_eq!(number_at_hand(&token), 1);
            CALENDAR.set(Some(calendar));
            tokio::time::advance(monotonic).await;
            assert_eq!(number(&token).await.unwrap(), expected);
            assert_eq!(number_at_hand(&token), expected);
        });
    }
}

/// A database that is closed leaves nothing behind which could hold a connection or write a log.
#[test]
fn the_last_handle_ends_the_refresh() {
    let (service, token) = Service::new(Script::Hang);
    let dropped = || service.dropped.load(Ordering::Relaxed);
    block_on(async {
        let clone = token.clone();
        let impatient = tokio::time::timeout(LATENCY * 2, number(&token));
        impatient.await.unwrap_err();
        drop(token);
        tokio::task::yield_now().await;
        assert_eq!(dropped(), 0);
        drop(clone);
        tokio::task::yield_now().await;
        assert_eq!(dropped(), 1);
    });
    assert_eq!(Arc::strong_count(&service), 1);
}

/// Each refresh reads the credentials again at most once, so ones that stay refused cost no loop.
#[test]
fn refused_credentials_are_asked_again_if_they_changed() {
    for (script, changed, requests, rereads) in [
        (Script::Refuse, false, 3, 3),
        (Script::Refuse, true, 6, 3),
        // An outage says nothing about them.
        (Script::Fail, true, 3, 0),
    ] {
        let (service, token) = Service::new(script);
        service.changed.store(changed, Ordering::Relaxed);
        block_on(async {
            for _ in 0..3 {
                number(&token).await.unwrap_err();
            }
        });
        assert_eq!(
            (service.requests(), service.rereads.load(Ordering::Relaxed)),
            (requests, rereads)
        );
    }
}

/// A stall costs one timeout however often the request is retried, the retries still find a token
/// that has arrived, and a success restores the full wait.
#[test]
fn a_stalled_token_service_costs_one_timeout() {
    let (service, token) = Service::new(Script::Hang);
    block_on(async {
        let start = Instant::now();
        for _ in 0..10 {
            let failure = token.headers().await.unwrap_err();
            assert_failure(&credentials_error("query failed", &failure), Status::IO, &["timed out"]);
        }
        let waited = start.elapsed();
        assert!((REFRESH_LIMIT..REFRESH_LIMIT * 2).contains(&waited), "{waited:?}");

        service.follow(Script::Grant(Duration::ZERO));
        tokio::time::sleep(REFRESH_LIMIT).await;
        token.headers().await.unwrap();
        service.follow(Script::Hang);
        let start = Instant::now();
        token.headers().await.unwrap_err();
        assert!(start.elapsed() >= REFRESH_LIMIT);
    });
}
