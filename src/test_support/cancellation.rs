//! REST job clients and cancellation scopes, for tests below the statement layer.

use std::sync::Arc;

use adbc_core::error::Result;
use bytes::Bytes;
use google_cloud_auth::credentials::{Credentials, anonymous};
use reqwest::StatusCode;

use crate::cancellation::{Cancellation, Operation};
use crate::clients::ClientState;
use crate::query::ExecutionContext;
use crate::rest::client::{RestClient, USER_AGENT};
use crate::rest::request::Request;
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

    /// Sends `request` once.
    pub(crate) async fn send_once(&self, operation: &Operation, request: Request<'_>) -> Result<(StatusCode, Bytes)> {
        self.send(operation, &request, &mut false).await
    }
}

impl ExecutionContext {
    /// The settings of a connection billed to `project`, on a fresh runtime, whose REST requests
    /// reach `endpoint`.
    pub(crate) fn for_test(endpoint: &str) -> Self {
        Self {
            runtime: new_runtime().unwrap(),
            state: ClientState::for_test_at(endpoint),
            billing_project_id: Some(super::identifiers::project("project")),
            namespace: Default::default(),
            location: None,
            result_options: Default::default(),
        }
    }
}

/// A fresh runtime with a client for `endpoint`.
pub(crate) fn job_client(endpoint: &str) -> (SharedRuntime, RestClient) {
    (new_runtime().unwrap(), RestClient::for_test(endpoint))
}

/// A statement's cancellation scope, whose remote cancels go to `endpoint`.
pub(crate) fn cancellation_at(runtime: &SharedRuntime, endpoint: &str) -> Arc<Cancellation> {
    let state = ClientState::for_test_at(endpoint);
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
