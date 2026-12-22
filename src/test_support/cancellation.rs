//! REST job clients and cancellation scopes, for tests below the statement layer.

use std::sync::Arc;

use google_cloud_auth::credentials::{Credentials, anonymous};

use crate::cancellation::{Cancellation, Operation};
use crate::clients::ClientState;
use crate::config::ServiceEndpointKind;
use crate::rest::client::{RestClient, USER_AGENT};
use crate::runtime::{SharedRuntime, new_runtime};

impl RestClient {
    /// An anonymous client on `endpoint` that waits for nothing.
    pub(crate) fn for_test(endpoint: &str) -> Self {
        Self::for_test_with(anonymous::Builder::new().build(), endpoint)
    }

    /// [`Self::for_test`], with `credentials`.
    pub(crate) fn for_test_with(credentials: Credentials, endpoint: &str) -> Self {
        // Building any reqwest client needs the rustls provider the driver runtime installs.
        crate::runtime::install_crypto_provider();
        Self::new(credentials, endpoint, USER_AGENT, None, super::short_timing()).unwrap()
    }
}

/// A fresh runtime with a client for `endpoint`.
pub(crate) fn job_client(endpoint: &str) -> (SharedRuntime, RestClient) {
    (new_runtime().unwrap(), RestClient::for_test(endpoint))
}

/// A statement's cancellation scope, whose remote cancels go to `endpoint`.
pub(crate) fn cancellation_at(runtime: &SharedRuntime, endpoint: &str) -> Arc<Cancellation> {
    let state = ClientState::for_test_at(ServiceEndpointKind::BigQuery, endpoint);
    Cancellation::new(runtime.clone(), state, "statement")
}

/// A statement's cancellation scope over `state`, with an operation begun in it.
pub(crate) fn operation(runtime: &SharedRuntime, state: Arc<ClientState>) -> (Arc<Cancellation>, Operation) {
    let cancellation = Cancellation::new(runtime.clone(), state, "statement");
    let operation = cancellation.begin();
    (cancellation, operation)
}

/// [`cancellation_at`], with an operation begun in it.
pub(crate) fn operation_at(runtime: &SharedRuntime, endpoint: &str) -> (Arc<Cancellation>, Operation) {
    let cancellation = cancellation_at(runtime, endpoint);
    let operation = cancellation.begin();
    (cancellation, operation)
}
