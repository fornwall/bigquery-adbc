//! The token exchange follows the process's proxy environment.

use super::*;
use crate::test_support::credentials::headers;
use crate::test_support::proxy::assert_follows_proxy_environment;

/// reqwest's `system-proxy` feature makes google-cloud-auth's own client do so.
#[test]
fn token_exchanges_honor_the_proxy_environment() {
    let test = "config::tests::proxy::token_exchanges_honor_the_proxy_environment";
    assert_follows_proxy_environment(test, "refresh-token", |endpoint| {
        let runtime = crate::runtime::new_runtime().unwrap();
        let _guard = runtime.enter();
        let settings = user_authentication_via(&format!("{endpoint}/token"), true);
        let configuration = ClientConfiguration::build(&settings).unwrap();
        let _ = runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(2), headers(&configuration.credentials)).await
        });
    });
}
