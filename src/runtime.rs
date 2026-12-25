//! Synchronous-to-asynchronous bridge shared by the entire driver hierarchy.

use std::future::Future;
use std::ops::Deref;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adbc_core::error::{Result, Status};
use tokio::runtime::{Builder, Handle, Runtime, RuntimeFlavor};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinError;

use crate::error::error;
// Hosts without the C interface are Rust programs, which ignore SIGPIPE. Miri has no signals.
#[cfg(all(feature = "ffi", target_os = "linux", not(miri)))]
use crate::ffi::signals;

pub(crate) type SharedRuntime = Arc<DriverRuntime>;

/// Why a handle inherited across `fork` cannot be used. See [`DriverRuntime::orphaned`].
pub(crate) const INHERITED_ACROSS_FORK: &str = "this BigQuery handle was inherited across fork \
     and cannot be used; open a new database in this process";

/// A spawned task with no output, boxed because Tokio's task harness is instantiated for each future
/// type: this is the one that the HTTP stack already links.
pub(crate) type DetachedTask = Pin<Box<dyn Future<Output = ()> + Send>>;

#[derive(Debug)]
pub(crate) struct DriverRuntime {
    runtime: Option<Runtime>,
    /// The process that started the workers. See [`Self::orphaned`].
    process: u32,
    /// How many result batches may convert at once, across all readers.
    pub(crate) result_conversion_permits: Arc<Semaphore>,
}

impl DriverRuntime {
    /// Whether this process is a `fork` child of the one that built the runtime. It has none of the
    /// workers, so whatever it blocks on would never finish.
    pub(crate) fn orphaned(&self) -> bool {
        self.process != std::process::id()
    }

    /// Blocks on `future`, whose type is erased so that callers share Tokio's machinery. This shadows
    /// [`Runtime::block_on`].
    pub(crate) fn block_on<F: Future>(&self, future: F) -> F::Output {
        let mut output = None;
        self.block_on_erased(std::pin::pin!(async {
            output = Some(future.await);
        }));
        output.expect("the erased future stores its output before it completes")
    }

    /// Runs `work` on the blocking pool without waiting for it. It is boxed as [`DetachedTask`] is.
    pub(crate) fn spawn_detached_blocking(&self, work: impl FnOnce() + Send + 'static) {
        let work: Box<dyn FnOnce() + Send> = Box::new(work);
        self.spawn_blocking(work);
    }

    fn block_on_erased(&self, future: Pin<&mut dyn Future<Output = ()>>) {
        assert!(!self.orphaned(), "{INHERITED_ACROSS_FORK}");
        let runtime: &Runtime = self;
        block_in_place(|| {
            // Inside `block_in_place`, which can start a thread of the host that would inherit this.
            #[cfg(all(feature = "ffi", target_os = "linux", not(miri)))]
            let _sigpipe = signals::Blocked::new();
            runtime.block_on(future);
        });
    }
}

/// Unblocks SIGPIPE on the calling thread, for a new thread that will start a command. The thread
/// inherited that the driver blocks the signal, and the command would inherit it too.
#[allow(
    dead_code,
    reason = "the thread that runs the command of a credential will call this"
)]
pub(crate) fn unblock_sigpipe() {
    #[cfg(all(feature = "ffi", target_os = "linux", not(miri)))]
    signals::set_blocked(false);
}

/// Hands a multithreaded Tokio worker back to its host before blocking. Ordinary threads run
/// directly; callers in a current-thread runtime must use `spawn_blocking` instead.
pub(crate) fn block_in_place<T>(work: impl FnOnce() -> T) -> T {
    if Handle::try_current().is_ok_and(|host| host.runtime_flavor() == RuntimeFlavor::MultiThread) {
        tokio::task::block_in_place(work)
    } else {
        work()
    }
}

/// Runs CPU-heavy result work on the blocking pool under its driver-wide permit. The work holds the
/// permit until it ends, even if the caller is cancelled and drops this future.
pub(crate) async fn run_bounded_result_work<T: Send + 'static>(
    permit: OwnedSemaphorePermit,
    work: impl FnOnce() -> T + Send + 'static,
) -> std::result::Result<T, JoinError> {
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        work()
    })
    .await
}

impl Deref for DriverRuntime {
    type Target = Runtime;

    fn deref(&self) -> &Self::Target {
        self.runtime
            .as_ref()
            .expect("the driver runtime is available until its destructor runs")
    }
}

impl Drop for DriverRuntime {
    fn drop(&mut self) {
        // `Runtime`'s own destructor waits for blocking tasks, and panics in an async context, where a
        // host may drop the last driver object.
        if let Some(runtime) = self.runtime.take() {
            if self.orphaned() {
                #[expect(
                    clippy::mem_forget,
                    reason = "shutting down takes locks a worker missing from this process may hold"
                )]
                std::mem::forget(runtime);
            } else {
                runtime.shutdown_background();
            }
        }
    }
}

/// Install rustls's aws-lc-rs crypto provider as the process default, unless the host has installed
/// one. The HTTP clients are compiled without their own (see `Cargo.toml`).
pub(crate) fn install_crypto_provider() {
    static INSTALL: std::sync::Once = std::sync::Once::new();
    INSTALL.call_once(|| {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    });
}

/// Start a driver's runtime. Clients need the crypto provider that this installs.
pub(crate) fn new_runtime() -> Result<SharedRuntime> {
    install_crypto_provider();
    let processors = std::thread::available_parallelism().map_or(1, usize::from);
    // Workers mostly wait for I/O, as conversion runs on the blocking pool under its permits. At least
    // two let independent readers progress in parallel.
    let workers = processors.clamp(2, 8);
    // How many workers have drawn randomness. They must not wait for each other: if one cannot start,
    // `build` waits for the others to end before it returns the error.
    let drawn = Arc::new(AtomicUsize::new(0));
    let (on_start, opener) = (Arc::clone(&drawn), std::thread::current());
    let runtime = Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_all()
        .thread_name("bigquery-adbc")
        .on_thread_start(move || {
            #[cfg(all(feature = "ffi", target_os = "linux", not(miri)))]
            signals::set_blocked(true);
            // Later threads run blocking work, which needs no randomness.
            if on_start.load(Ordering::Relaxed) < workers {
                draw_randomness();
                on_start.fetch_add(1, Ordering::Release);
                opener.unpark();
            }
        })
        .build()
        .map_err(|source| {
            error(
                format!("failed to create the BigQuery driver Tokio runtime: {source}"),
                Status::Internal,
            )
        })?;
    while drawn.load(Ordering::Acquire) < workers {
        std::thread::park();
    }
    Ok(Arc::new(DriverRuntime {
        runtime: Some(runtime),
        process: std::process::id(),
        result_conversion_permits: Arc::new(Semaphore::new(processors)),
    }))
}

/// Draws randomness on the calling thread, so that TLS on it cannot end the process.
///
/// While the process exits, AWS-LC aborts it if a thread draws randomness for the first time, but
/// only blocks a thread that drew before. A host that exits without releasing the driver can leave
/// its workers running then, for example to refresh a token. Each worker draws before the runtime
/// is used, since one that started late would otherwise draw while the process exits.
fn draw_randomness() {
    // Miri, which checks the C interface's tests, cannot run AWS-LC's C code.
    if cfg!(miri) {
        return;
    }
    if let Some(provider) = rustls::crypto::CryptoProvider::get_default() {
        let _ = provider.secure_random.fill(&mut [0]);
    }
}

/// A runtime as a `fork` child sees it. Tests cannot fork under the threaded harness, and no
/// process has ID 0.
#[cfg(test)]
pub(crate) fn orphaned_runtime() -> SharedRuntime {
    let mut runtime = new_runtime().unwrap();
    Arc::get_mut(&mut runtime).unwrap().process = 0;
    runtime
}

/// A runtime that converts one result batch at a time.
#[cfg(test)]
pub(crate) fn single_conversion_runtime() -> SharedRuntime {
    let mut runtime = new_runtime().unwrap();
    Arc::get_mut(&mut runtime).unwrap().result_conversion_permits = Arc::new(Semaphore::new(1));
    runtime
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;
    use std::time::Duration;

    use tokio::runtime::Builder;

    use super::{new_runtime, orphaned_runtime};

    /// rustls offers the first group's key share up front; its `prefer-post-quantum` feature decides
    /// the order.
    #[test]
    fn tls_offers_a_post_quantum_key_exchange_first() {
        let _runtime = new_runtime().unwrap();
        let provider = rustls::crypto::CryptoProvider::get_default().unwrap();
        assert_eq!(provider.kx_groups[0].name(), rustls::NamedGroup::X25519MLKEM768);
    }

    /// Tokio's own destructor does both.
    #[test]
    fn a_drop_neither_waits_for_blocking_work_nor_panics_in_an_async_context() {
        let runtime = new_runtime().unwrap();
        let (started, wait_for_start) = mpsc::channel();
        let (dropped, wait_for_drop) = mpsc::channel();
        let (outcome, wait_for_outcome) = mpsc::channel();
        runtime.spawn_blocking(move || {
            started.send(()).unwrap();
            outcome
                .send(wait_for_drop.recv_timeout(Duration::from_secs(10)))
                .unwrap();
        });
        wait_for_start.recv().unwrap();
        let host = Builder::new_current_thread().build().unwrap();
        host.block_on(async move { drop(runtime) });
        let _ = dropped.send(());
        assert_eq!(wait_for_outcome.recv().unwrap(), Ok(()), "the drop waited for the work");
    }

    /// A Rust host calling the driver from its own multi-threaded runtime, from a spawned task or
    /// directly under its `block_on`, must not hit Tokio's nested `block_on` panic.
    #[test]
    fn block_on_works_inside_a_multi_threaded_host_runtime() {
        let runtime = new_runtime().unwrap();
        let host = Builder::new_multi_thread().worker_threads(1).build().unwrap();

        let direct = host.block_on(async { runtime.block_on(async { 1 }) });
        let spawned = host
            .block_on(host.spawn({
                let runtime = runtime.clone();
                async move { runtime.block_on(async { 2 }) }
            }))
            .unwrap();
        let _entered = host.enter();
        let entered = runtime.block_on(async { 3 });

        assert_eq!((direct, spawned, entered), (1, 2, 3));
    }

    /// Blocking would hang forever, so it panics; the C ABI refuses an inherited handle before it gets
    /// here. Dropping the last owner must not reach for the missing workers either.
    #[test]
    fn a_forked_child_cannot_block_on_an_inherited_runtime() {
        let runtime = orphaned_runtime();
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            runtime.block_on(async {});
        }))
        .unwrap_err();
        assert_eq!(
            panic.downcast_ref::<String>().map(String::as_str),
            Some(super::INHERITED_ACROSS_FORK)
        );
        drop(runtime);
    }
}
