//! What authenticates a database's requests.

use google_cloud_auth::credentials::{self as library, CacheableResource, anonymous};
use google_cloud_gax::error::CredentialsError;
use http::{Extensions, HeaderMap};

use crate::error::{CredentialFailure, chain};

#[expect(dead_code, reason = "the next change puts it to use")]
mod cache;
#[cfg_attr(not(test), expect(dead_code, reason = "the next change puts it to use"))]
mod exchange;
#[expect(dead_code, reason = "the next change puts it to use")]
mod external_account;
#[expect(dead_code, reason = "the next change puts it to use")]
mod grant;

/// The credentials of a database. Clones share one access token.
#[derive(Clone, Debug)]
pub(crate) struct Credentials(pub(super) library::Credentials);

impl Credentials {
    #[cfg(test)]
    pub(crate) fn from_library(credentials: library::Credentials) -> Self {
        Self(credentials)
    }

    pub(crate) fn anonymous() -> Self {
        Self(anonymous::Builder::new().build())
    }

    /// The headers that authenticate a request.
    pub(crate) async fn headers(&self) -> Result<HeaderMap, CredentialFailure> {
        match self.0.headers(Extensions::new()).await {
            Ok(CacheableResource::New { data, .. }) => Ok(data),
            // Only a request that names a cached version is answered without headers.
            Ok(CacheableResource::NotModified) => Err(CredentialFailure::unexplained()),
            Err(source) => Err(failure(&source)),
        }
    }

    /// The universe whose APIs take the credentials, unless it is unknown. Only credentials from the
    /// metadata server ask the network for it.
    pub(crate) async fn universe_domain(&self) -> Option<String> {
        self.0.try_universe_domain().await.ok().flatten()
    }
}

/// Why the library reports no token. Every credential that requests tokens reports a
/// `CredentialFailure`. The text of any other error could hold a credential.
fn failure(source: &CredentialsError) -> CredentialFailure {
    let failure = chain(source).find_map(|cause| cause.downcast_ref::<CredentialFailure>());
    failure.cloned().unwrap_or_else(CredentialFailure::unexplained)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// No credential reports such an error, and its text could hold anything.
    #[test]
    fn an_unattributed_error_is_not_quoted() {
        let source = CredentialsError::new(false, "secret-message", std::io::Error::other("secret-cause"));
        let failure = failure(&source);
        assert!(!failure.is_transient());
        assert_eq!(failure.to_string(), "the credentials supplied no access token");
    }
}
