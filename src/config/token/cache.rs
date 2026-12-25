//! An access token that all requests share, and that is renewed when one of them needs that.
//!
//! A request that needs a token starts a refresh, or joins the one that is running: a task of its
//! own, so that a request which is cancelled leaves it to the others. Nothing else starts one, so an
//! idle database asks for nothing. The task ends with its answer, or with the last of the
//! credentials.

use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use http::HeaderMap;
use tokio::sync::watch;
use tokio::task::AbortHandle;
use tokio::time::Instant;

use super::exchange::Exchange;
use super::grant::{CLOCK_SKEW, HOUR, Minted, Supplier};
use crate::error::{CredentialFailure, token_service_outage};
use crate::lock;
use crate::runtime::DetachedTask;

/// Bounds a refresh, which can run a command and then ask three services in turn.
pub(super) const REFRESH_LIMIT: Duration = Duration::from_secs(120);
/// A refresh that failed after this long counts as a stall. Requests, such as the retries of those
/// that waited for it, then only wait for the first part of the next one, or each would take as long
/// again.
const STALL: Duration = Duration::from_secs(20);
const STALLED_WAIT: Duration = Duration::from_secs(5);

/// How long before it expires a token is renewed, while requests still use it. Metadata servers
/// repeat a token until five minutes before that, and those of serverless products until four.
const RENEWAL: Duration = Duration::from_secs(240);
/// The least time between the starts of two renewals.
const RENEWAL_INTERVAL: Duration = Duration::from_secs(10);
/// A token this close to its expiry is not sent, since it might arrive too late.
const MARGIN: Duration = Duration::from_secs(10);

/// The one handle to a token. Dropping it stops a refresh that is running.
pub(super) struct RenewedToken(Arc<TokenCache>);

impl RenewedToken {
    pub(super) fn new(supplier: Supplier) -> Self {
        Self(Arc::new(TokenCache {
            supplier,
            exchange: Exchange::default(),
            state: Mutex::default(),
            process: std::process::id(),
        }))
    }

    /// See [`Exchange::share_pool`].
    pub(super) fn share_pool(&self, http: &reqwest::Client) {
        self.0.exchange.share_pool(http);
    }

    /// The headers with the token.
    pub(super) async fn headers(&self) -> Result<HeaderMap, CredentialFailure> {
        self.0.headers().await
    }

    /// The universe that the token is for, unless it is the default one or unknown.
    pub(super) async fn universe(&self) -> Option<Arc<str>> {
        self.0.supplier.universe(&self.0.exchange).await
    }
}

impl Drop for RenewedToken {
    fn drop(&mut self) {
        // A `fork` child lacks the threads that may have held a lock of the runtime or this one.
        if self.0.process == std::process::id()
            && let Some(refresh) = lock(&self.0.state).refresh.take()
        {
            refresh.task.abort();
        }
    }
}

struct TokenCache {
    supplier: Supplier,
    exchange: Exchange,
    state: Mutex<State>,
    /// See [`RenewedToken::drop`].
    process: u32,
}

/// Locked only to read or change it, never while waiting.
#[derive(Default)]
struct State {
    token: Option<Token>,
    refresh: Option<Refresh>,
    /// How the last refresh failed, if it stalled.
    stalled: Option<CredentialFailure>,
}

struct Token {
    headers: HeaderMap,
    /// When the refresh that got it began, which is when it is at least this new.
    asked: Times,
    lifetime: Duration,
    /// When the next renewal may begin.
    renewable: Instant,
}

/// The time by two clocks. One stands still while the machine sleeps, the other is set by hand or
/// from the network.
#[derive(Clone, Copy)]
pub(super) struct Times {
    monotonic: Instant,
    calendar: SystemTime,
}

impl Times {
    pub(super) fn now() -> Self {
        let calendar = SystemTime::now();
        #[cfg(test)]
        let calendar = tests::CALENDAR.get().unwrap_or(calendar);
        Self {
            monotonic: Instant::now(),
            calendar,
        }
    }

    /// The time since then, by the clock that tells more of it. It is endless if the calendar was ahead
    /// then and has been set right: Google refuses a token that is signed in the future.
    pub(super) fn elapsed(self) -> Duration {
        let now = Self::now();
        let monotonic = now.monotonic.duration_since(self.monotonic);
        match now.calendar.duration_since(self.calendar) {
            Ok(calendar) => monotonic.max(calendar),
            Err(ahead) if ahead.duration() > CLOCK_SKEW => Duration::MAX,
            Err(_) => monotonic,
        }
    }
}

/// A refresh that is running, or whose task panicked.
struct Refresh {
    began: Instant,
    outcome: watch::Receiver<Outcome>,
    task: AbortHandle,
}

/// What the requests that wait for a refresh get from it. A failure goes only to them: the next
/// request asks again.
type Outcome = Option<Result<HeaderMap, CredentialFailure>>;

impl TokenCache {
    async fn headers(self: &Arc<Self>) -> Result<HeaderMap, CredentialFailure> {
        let (mut outcome, began, stalled) = {
            let mut state = lock(&self.state);
            if let Some(token) = &mut state.token {
                let left = token.lifetime.saturating_sub(token.asked.elapsed());
                if left > MARGIN {
                    let headers = token.headers.clone();
                    let now = Instant::now();
                    if left <= RENEWAL.min(token.lifetime / 2) && token.renewable <= now {
                        token.renewable = now + RENEWAL_INTERVAL;
                        self.join_refresh(&mut state);
                    }
                    return Ok(headers);
                }
            }
            let refresh = self.join_refresh(&mut state);
            (refresh.outcome.clone(), refresh.began, state.stalled.clone())
        };
        let outcome = outcome.wait_for(Option::is_some);
        let outcome = match stalled {
            None => outcome.await,
            Some(failure) => match tokio::time::timeout_at(began + STALLED_WAIT, outcome).await {
                Ok(outcome) => outcome,
                Err(_) => return Err(failure),
            },
        };
        // Without an outcome, the task panicked.
        let outcome = outcome.ok().and_then(|outcome| outcome.clone());
        outcome.unwrap_or_else(|| Err(CredentialFailure::unexplained()))
    }

    /// The refresh that is running, which is started if there is none.
    fn join_refresh<'a>(self: &Arc<Self>, state: &'a mut State) -> &'a Refresh {
        let running = state.refresh.take().filter(|refresh| !refresh.outcome.is_closed());
        state.refresh.insert(running.unwrap_or_else(|| {
            let (sender, outcome) = watch::channel(None);
            let task: DetachedTask = Box::pin(self.clone().refresh(sender));
            Refresh {
                began: Instant::now(),
                outcome,
                task: tokio::spawn(task).abort_handle(),
            }
        }))
    }

    async fn refresh(self: Arc<Self>, outcome: watch::Sender<Outcome>) {
        let began = Times::now();
        let answer = tokio::time::timeout(REFRESH_LIMIT, self.mint()).await;
        let answer = answer.unwrap_or_else(|_| Err(token_service_outage("the token request timed out")));
        // The state first: who sees the outcome, or no refresh, finds the token too.
        let mut state = lock(&self.state);
        state.refresh = None;
        state.stalled = None;
        let answer = match answer {
            Ok(Minted { headers, lifetime }) => {
                state.token = Some(Token {
                    headers: headers.clone(),
                    asked: began,
                    lifetime,
                    renewable: Instant::now(),
                });
                Ok(headers)
            }
            Err(failure) => {
                if !failure.is_transient() {
                    // The old token is used until it expires, without another renewal: that would be refused
                    // as well, and a command could ask somebody for a password each time.
                    if let Some(token) = &mut state.token {
                        token.renewable += HOUR;
                    }
                } else if began.monotonic.elapsed() >= STALL {
                    state.stalled = Some(failure.clone());
                }
                Err(failure)
            }
        };
        drop(state);
        outcome.send_replace(Some(answer));
    }

    /// Asks for a token, and once more if it is refused to credentials that have changed since they
    /// were read.
    async fn mint(&self) -> Result<Minted, CredentialFailure> {
        match self.mint_once().await {
            Err(refusal) if !refusal.is_transient() && self.supplier.reread(&self.exchange).await => {
                self.mint_once().await
            }
            answer => answer,
        }
    }

    async fn mint_once(&self) -> Result<Minted, CredentialFailure> {
        let answer = self.supplier.mint(&self.exchange).await;
        // Only an outage leaves something for the next refresh.
        if !answer.as_ref().is_err_and(CredentialFailure::is_transient) {
            *lock(&self.exchange.unsettled) = None;
        }
        answer
    }
}

#[cfg(test)]
mod tests;
