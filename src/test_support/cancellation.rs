//! REST job clients, cancellation scopes and credentials that cancel, for tests below the
//! statement layer.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use adbc_core::CancelHandle as _;
use google_cloud_auth::credentials::{CacheableResource, CredentialsProvider, EntityTag};
use google_cloud_gax::error::CredentialsError;
use http::HeaderMap;

use crate::BigQueryAuthenticationType;
use crate::cancellation::{Cancellation, Operation, OperationCancelHandle};
use crate::clients::ClientState;
use crate::config::ServiceEndpointKind;
use crate::error::{CredentialFailure, CredentialLayer, TokenServiceFailure};
use crate::rest::jobs::JobClient;
use crate::runtime::{SharedRuntime, new_runtime};

/// A fresh runtime with a job client for `endpoint`.
pub(crate) fn job_client(endpoint: &str) -> (SharedRuntime, JobClient) {
    (new_runtime().unwrap(), JobClient::for_test(endpoint))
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

/// Credentials whose first token request cancels every operation of `cancellation`, as a cancel
/// arriving while a request waits for its token does. That token then fails as a transient token
/// service failure when `fail` is set, and otherwise arrives once the cancel could be seen. Later
/// requests get theirs at once.
#[derive(Debug)]
pub(crate) struct CancelWhileAuthenticating {
    cancellation: Arc<Cancellation>,
    fail: bool,
    cancelled: AtomicBool,
}

impl CancelWhileAuthenticating {
    pub(crate) fn new(cancellation: Arc<Cancellation>, fail: bool) -> Self {
        Self {
            cancellation,
            fail,
            cancelled: AtomicBool::new(false),
        }
    }
}

impl CredentialsProvider for CancelWhileAuthenticating {
    async fn headers(&self, _: http::Extensions) -> Result<CacheableResource<HeaderMap>, CredentialsError> {
        if !self.cancelled.swap(true, Ordering::SeqCst) {
            OperationCancelHandle(self.cancellation.clone())
                .try_cancel()
                .expect("the test operation is active");
            if self.fail {
                let layer = CredentialLayer::Authentication(BigQueryAuthenticationType::UserAuthentication);
                let unavailable = Some(TokenServiceFailure::Http(503));
                let failure = CredentialFailure::new(layer, None, unavailable);
                return Err(CredentialsError::from_source(true, failure));
            }
            // Let cancellation win before the token arrives. A request that kept going would
            // resume here and send its first POST.
            tokio::task::yield_now().await;
        }
        Ok(CacheableResource::New {
            entity_tag: EntityTag::new(),
            data: HeaderMap::new(),
        })
    }

    async fn universe_domain(&self) -> Option<String> {
        Some("googleapis.com".to_owned())
    }
}
