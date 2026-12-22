//! Checks that a request follows the process's proxy environment.

use std::io::{ErrorKind, Read as _, Write as _};
use std::net::TcpListener;
use std::process::Command;
use std::thread::JoinHandle;

use super::http::{accept, mock_listener};

/// The endpoint for the child process to send its request to.
const ENDPOINT: &str = "BIGQUERY_ADBC_PROXY_TEST_ENDPOINT";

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

    let (proxy, proxy_url) = mock_listener();
    let captured = capture_connection(proxy);
    run_child(test, "https://service.invalid", &proxy_url, None);
    let captured = captured.join().unwrap();
    let captured = String::from_utf8_lossy(&captured);
    assert!(
        captured.starts_with("CONNECT service.invalid:443 HTTP/1.1\r\n"),
        "{captured}"
    );
    assert!(!captured.contains(secret), "{captured}");

    let (endpoint, endpoint_url) = mock_listener();
    let captured = capture_connection(endpoint);
    run_child_beside_proxy(test, &endpoint_url.replacen("http", "https", 1), Some("127.0.0.1"));
    let captured = captured.join().unwrap();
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
    let (proxy, proxy_url) = mock_listener();
    run_child(test, endpoint, &proxy_url, no_proxy);
    assert!(
        matches!(proxy.accept(), Err(source) if source.kind() == ErrorKind::WouldBlock),
        "a request went through the proxy"
    );
}

/// The first bytes of the first connection to `listener`: the plaintext `CONNECT` to a proxy, or the
/// TLS ClientHello to an HTTPS endpoint.
fn capture_connection(listener: TcpListener) -> JoinHandle<Vec<u8>> {
    std::thread::spawn(move || {
        let mut stream = accept(&listener, None).unwrap();
        let mut bytes = vec![0; 4_096];
        let count = stream.read(&mut bytes).unwrap_or(0);
        bytes.truncate(count);
        let _ = stream.write_all(b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n");
        bytes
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
