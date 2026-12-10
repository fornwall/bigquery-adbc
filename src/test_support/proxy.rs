//! Checks that a request follows the process's proxy environment.

use std::io::{ErrorKind, Read as _, Write as _};
use std::net::TcpListener;
use std::process::Command;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use super::http::loopback_listener;

/// The endpoint for the child process to send its request to.
const ENDPOINT: &str = "BIGQUERY_ADBC_PROXY_TEST_ENDPOINT";

/// Deadlock guard for accepting a connection and capturing its first bytes. Allows time for the
/// child process, its runtime and a TLS handshake to start under load.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(60);

/// Asserts that `request`, which sends a request with the secret `secret` to the HTTPS endpoint it
/// is given, goes through `HTTPS_PROXY` without showing the proxy the secret, and straight to a
/// host in `NO_PROXY`.
///
/// `test` is the path of the calling test. It is run again in a child process, because changing
/// this process's environment would race other tests. No TLS handshake can complete, so `request`
/// has to give up by itself.
pub(crate) fn assert_follows_proxy_environment(test: &str, secret: &str, request: impl FnOnce(String)) {
    if let Ok(endpoint) = std::env::var(ENDPOINT) {
        return request(endpoint);
    }

    let proxy = loopback_listener();
    let proxy_url = format!("http://{}", proxy.local_addr().unwrap());
    let captured = capture_connection(proxy);
    run_child(test, "https://service.invalid", &proxy_url, None);
    let captured = captured.join().unwrap().expect("nothing connected to the proxy");
    let captured = String::from_utf8_lossy(&captured);
    assert!(
        captured.starts_with("CONNECT service.invalid:443 HTTP/1.1\r\n"),
        "{captured}"
    );
    assert!(!captured.contains(secret), "{captured}");

    let endpoint = loopback_listener();
    let endpoint_url = format!("https://{}", endpoint.local_addr().unwrap());
    let captured = capture_connection(endpoint);
    run_child_beside_proxy(test, &endpoint_url, Some("127.0.0.1"));
    let captured = captured.join().unwrap().expect("nothing connected to the endpoint");
    assert_eq!(captured.first(), Some(&0x16), "expected a TLS ClientHello");
}

/// Asserts that nothing `requests` does goes through the proxy that the environment names for every
/// scheme. Like [`assert_follows_proxy_environment`], it runs `test` again in a child process.
pub(crate) fn assert_bypasses_proxies(test: &str, requests: impl FnOnce()) {
    if std::env::var_os(ENDPOINT).is_some() {
        return requests();
    }
    run_child_beside_proxy(test, "unused", None);
}

/// Runs the child process, and asserts that it does not connect to its proxy.
fn run_child_beside_proxy(test: &str, endpoint: &str, no_proxy: Option<&str>) {
    let proxy = loopback_listener();
    proxy.set_nonblocking(true).unwrap();
    let proxy_url = format!("http://{}", proxy.local_addr().unwrap());
    run_child(test, endpoint, &proxy_url, no_proxy);
    assert!(
        matches!(proxy.accept(), Err(source) if source.kind() == ErrorKind::WouldBlock),
        "a request went through the proxy"
    );
}

/// The first bytes of the first connection to `listener`: the plaintext `CONNECT` to a proxy, or the
/// TLS ClientHello to an HTTPS endpoint. `None` if nothing connects in time.
fn capture_connection(listener: TcpListener) -> JoinHandle<Option<Vec<u8>>> {
    listener.set_nonblocking(true).unwrap();
    std::thread::spawn(move || {
        let deadline = Instant::now() + CONNECT_TIMEOUT;
        while Instant::now() < deadline {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    // On Windows the stream inherits the listener's non-blocking mode.
                    stream.set_nonblocking(false).unwrap();
                    stream.set_read_timeout(Some(CONNECT_TIMEOUT)).unwrap();
                    let mut bytes = vec![0; 4_096];
                    let count = stream.read(&mut bytes).unwrap_or(0);
                    bytes.truncate(count);
                    let _ = stream.write_all(b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n");
                    return Some(bytes);
                }
                Err(source) if source.kind() == ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(source) => panic!("failed to accept a connection: {source}"),
            }
        }
        None
    })
}

fn run_child(test: &str, endpoint: &str, proxy: &str, no_proxy: Option<&str>) {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command.args(["--exact", test]).env(ENDPOINT, endpoint);
    // Remove before setting: Windows variable names ignore case, so removing `https_proxy` would
    // also remove an `HTTPS_PROXY` set earlier on this command.
    for key in [
        "https_proxy",
        "http_proxy",
        "ALL_PROXY",
        "all_proxy",
        "NO_PROXY",
        "no_proxy",
    ] {
        command.env_remove(key);
    }
    command.env("HTTPS_PROXY", proxy).env("HTTP_PROXY", proxy);
    if let Some(no_proxy) = no_proxy {
        command.env("NO_PROXY", no_proxy);
    }
    assert!(command.status().unwrap().success());
}
