//! The token exchange follows the process's proxy environment.

use super::*;
use crate::test_support::proxy::assert_follows_proxy_environment;

/// reqwest's `system-proxy` feature makes google-cloud-auth's own client do so.
///
/// The token endpoints are not Google hosts, so the request needs
/// `bigquery.allow_untrusted_endpoint`, as for any caller using a test server.
#[test]
fn token_exchanges_honor_the_proxy_environment() {
    let test = "config::tests::proxy::token_exchanges_honor_the_proxy_environment";
    assert_follows_proxy_environment(test, "test-refresh-token", |endpoint| {
        let runtime = crate::runtime::new_runtime().unwrap();
        let _guard = runtime.enter();
        let settings = settings(|config| {
            config.authentication_type = AuthenticationType::UserAuthentication;
            config.user_authentication.client_id = Some(Arc::from("test-client-id"));
            config.user_authentication.client_secret = Some(Secret::from("test-client-secret"));
            config.user_authentication.refresh_token = Some(Secret::from("test-refresh-token"));
            config.user_authentication.access_token_endpoint = Some(Arc::from(format!("{endpoint}/token")));
            config.allow_untrusted_endpoint = true;
        });
        let configuration = ClientConfiguration::build(&settings).unwrap();
        let headers = configuration.credentials.headers(http::Extensions::new());
        let _ = runtime.block_on(tokio::time::timeout(Duration::from_secs(2), headers));
    });
}
