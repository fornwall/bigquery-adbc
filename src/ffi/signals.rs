//! Keeps SIGPIPE from ending a host that does not ignore it, as a C program does not by default.
//!
//! On Linux, a write to a connection that the server has closed raises the signal on the thread that
//! writes, unless it is made with `MSG_NOSIGNAL`. Until Rust 1.102 the standard library leaves that out
//! of vectored writes, which hyper and rustls make, and this module can go after that. On Apple systems
//! the sockets are created with `SO_NOSIGPIPE`, and Windows has no such signal.
//!
//! The driver blocks the signal on the threads that it writes from. It must not change what the process
//! does about SIGPIPE, which also applies to what the host writes.

use std::mem::zeroed;
use std::ptr::null_mut;

use libc::{SIG_BLOCK, SIG_UNBLOCK, SIGPIPE, sigset_t};

/// Keeps SIGPIPE blocked on a thread of the host. Dropping it leaves the thread as it was, without the
/// signals that the driver raised.
pub(crate) struct Blocked {
    /// Whether the host had blocked the signal.
    before: bool,
    /// Whether one was pending, which only a blocked signal can be.
    pending: bool,
}

impl Blocked {
    pub(crate) fn new() -> Self {
        let before = set_blocked(true);
        Self {
            before,
            pending: before && is_pending(),
        }
    }
}

impl Drop for Blocked {
    fn drop(&mut self) {
        if !self.pending {
            // SAFETY: The set and the timeout of zero are valid, and null asks for no details.
            unsafe { libc::sigtimedwait(&sigpipe(), null_mut(), &zeroed()) };
        }
        if !self.before {
            set_blocked(false);
        }
    }
}

/// Blocks or unblocks SIGPIPE on the calling thread, and returns whether it was blocked.
pub(crate) fn set_blocked(blocked: bool) -> bool {
    let how = if blocked { SIG_BLOCK } else { SIG_UNBLOCK };
    let mut before = sigpipe();
    // SAFETY: Both sets are valid.
    unsafe {
        libc::pthread_sigmask(how, &sigpipe(), &mut before);
        libc::sigismember(&before, SIGPIPE) == 1
    }
}

fn is_pending() -> bool {
    let mut pending = sigpipe();
    // SAFETY: The set is valid.
    unsafe {
        libc::sigpending(&mut pending);
        libc::sigismember(&pending, SIGPIPE) == 1
    }
}

/// The set that holds only SIGPIPE.
fn sigpipe() -> sigset_t {
    // SAFETY: A `sigset_t` consists of integers, so zeros are a valid one to initialize.
    unsafe {
        let mut set = zeroed();
        libc::sigemptyset(&mut set);
        libc::sigaddset(&mut set, SIGPIPE);
        set
    }
}

#[cfg(test)]
mod tests {
    use std::io::{ErrorKind, IoSlice, Write as _};
    use std::os::unix::net::UnixStream;
    use std::os::unix::process::ExitStatusExt as _;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::process::Command;
    use std::thread;

    use super::*;
    use crate::runtime::{new_runtime, unblock_sigpipe};

    /// Writes to a closed connection as hyper and rustls do.
    fn write() {
        let (mut connection, peer) = UnixStream::pair().unwrap();
        drop(peer);
        let failure = connection.write_vectored(&[IoSlice::new(b"request")]).unwrap_err();
        assert_eq!(failure.kind(), ErrorKind::BrokenPipe);
    }

    /// Runs in a child process, as Rust's test harness ignores the signal. In the end the child writes
    /// without the driver, which must kill it.
    #[test]
    fn a_closed_connection_does_not_end_the_host() {
        const CHILD: &str = "BIGQUERY_ADBC_TEST_SIGPIPE_CHILD";
        const DONE: &str = "the driver did not end the host";
        if std::env::var_os(CHILD).is_none() {
            let test = "ffi::signals::tests::a_closed_connection_does_not_end_the_host";
            let output = Command::new(std::env::current_exe().unwrap())
                .args(["--exact", test, "--nocapture"])
                .env(CHILD, "1")
                .output()
                .unwrap();
            assert!(String::from_utf8_lossy(&output.stdout).contains(DONE), "{output:?}");
            assert_eq!(
                output.status.signal(),
                Some(SIGPIPE),
                "if vectored writes no longer raise the signal, this module can go"
            );
            return;
        }

        // SAFETY: This installs no handler.
        unsafe { libc::signal(SIGPIPE, libc::SIG_DFL) };
        let runtime = new_runtime().unwrap();
        let calls: [(&str, &(dyn Fn() + Sync)); 4] = [
            ("on the calling thread", &|| runtime.block_on(async { write() })),
            ("on a worker", &|| {
                runtime.block_on(runtime.spawn(async { write() })).unwrap();
            }),
            ("around a nested call", &|| {
                runtime.block_on(async {
                    write();
                    runtime.block_on(async { write() });
                });
            }),
            ("before a panic", &|| {
                let panicking = async {
                    write();
                    panic!("this one is expected");
                };
                catch_unwind(AssertUnwindSafe(|| runtime.block_on(panicking))).unwrap_err();
            }),
        ];
        for (blocked, pending) in [(false, false), (true, false), (true, true)] {
            let host = || {
                set_blocked(blocked);
                if pending {
                    // SAFETY: The signal is blocked. It goes with this thread.
                    unsafe { libc::raise(SIGPIPE) };
                }
                for (place, call) in calls {
                    call();
                    let after = (set_blocked(blocked), is_pending());
                    assert_eq!(after, (blocked, pending), "{place}");
                }
            };
            thread::scope(|scope| scope.spawn(host).join().unwrap());
        }

        // A command inherits what the thread that starts it blocks, as that thread did.
        let command = || {
            unblock_sigpipe();
            Command::new("sh").args(["-c", "kill -PIPE $$"]).status().unwrap()
        };
        let started = runtime.spawn_blocking(move || thread::spawn(command).join().unwrap());
        assert_eq!(runtime.block_on(started).unwrap().signal(), Some(SIGPIPE));

        println!("{DONE}");
        write();
    }
}
