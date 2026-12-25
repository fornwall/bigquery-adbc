//! The credentials of a database: the headers that authenticate its requests.

use std::fmt;
use std::sync::Arc;

use http::HeaderMap;

use self::cache::RenewedToken;
use self::grant::Supplier;
use crate::error::CredentialFailure;

mod cache;
pub(super) mod exchange;
pub(super) mod external_account;
pub(super) mod grant;

/// The credentials of a database. Clones share one access token.
#[derive(Clone)]
pub(crate) struct Credentials(Headers);

#[derive(Clone)]
enum Headers {
    /// The same ones for every request, which have a token that is never renewed, or none.
    Fixed(Arc<HeaderMap>),
    Renewed(Arc<RenewedToken>),
}

impl fmt::Debug for Credentials {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Credentials")
    }
}

impl Credentials {
    pub(super) fn new(supplier: Supplier) -> Self {
        Self(match supplier {
            Supplier::Fixed(headers) => Headers::Fixed(Arc::new(headers)),
            supplier => Headers::Renewed(Arc::new(RenewedToken::new(supplier))),
        })
    }

    #[cfg(test)]
    pub(crate) fn anonymous() -> Self {
        Self(Headers::Fixed(Arc::default()))
    }

    #[cfg(test)]
    pub(crate) fn fake(fake: impl grant::Fake + 'static) -> Self {
        Self::new(Supplier::Fake(Box::new(fake)))
    }

    /// Sends token requests over `http`, the pool of the database's REST requests.
    pub(crate) fn share_pool(&self, http: &reqwest::Client) {
        if let Headers::Renewed(token) = &self.0 {
            token.share_pool(http);
        }
    }

    /// The headers that authenticate a request.
    pub(crate) async fn headers(&self) -> Result<HeaderMap, CredentialFailure> {
        match &self.0 {
            Headers::Fixed(headers) => Ok(HeaderMap::clone(headers)),
            Headers::Renewed(token) => token.headers().await,
        }
    }

    /// The universe whose APIs take the credentials, unless it is `googleapis.com` or unknown. Only
    /// credentials from the metadata server ask the network for it.
    pub(crate) async fn universe_domain(&self) -> Option<Arc<str>> {
        match &self.0 {
            Headers::Fixed(_) => None,
            Headers::Renewed(token) => token.universe().await,
        }
    }
}
