//! Fixtures shared by tests across the crate.

use std::time::Duration;

use crate::rest::retry::{RetryDelays, Schedule, Timing};

pub(crate) mod arrow;
pub(crate) mod cancellation;
pub(crate) mod credentials;
pub(crate) mod driver;
pub(crate) mod errors;
pub(crate) mod grpc;
pub(crate) mod http;
pub(crate) mod identifiers;
pub(crate) mod options;
pub(crate) mod proxy;
pub(crate) mod schema;

/// An endpoint that refuses every connection at once. No ephemeral bind is ever assigned port 1,
/// so unlike a freed ephemeral port it can never turn into another test's mock.
pub(crate) const UNREACHABLE_ENDPOINT: &str = "http://127.0.0.1:1";

/// Waits too short to notice and no patience for an outage, for tests whose requests fail. Ending a
/// session keeps seconds: tests give up on it only when they withhold its answer.
pub(crate) fn short_timing() -> Timing {
    let moment = Duration::from_millis(1);
    let schedule = Schedule::new(moment, moment, 2);
    let delays = RetryDelays::uniform(schedule);
    Timing {
        service: delays,
        prompt: delays,
        poll: delays,
        outage: Duration::ZERO,
        session_end: Duration::from_secs(3),
        session_busy: schedule,
        ..Timing::default()
    }
}

/// A current-thread runtime whose clock jumps to the next timer whenever every task is idle.
pub(crate) fn paused_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap()
}

/// Runs `future` on a [`paused_runtime`] whose clock moves only by `tokio::time::advance`.
///
/// A pending blocking task inhibits tokio's auto-advance, which would otherwise jump the paused
/// clock whenever the runtime idles on mock socket I/O.
pub(crate) fn block_on_paused_clock<F: Future>(future: F) -> F::Output {
    crate::runtime::install_crypto_provider();
    paused_runtime().block_on(async {
        let (hold, held) = std::sync::mpsc::channel::<()>();
        let inhibitor = tokio::task::spawn_blocking(move || held.recv());
        let output = future.await;
        drop(hold);
        let _ = inhibitor.await;
        output
    })
}
