//! Driver and database objects: their lifecycle, and the clients a database hands out.
//!
//! The option surface lives in [`options`] and URI parsing in [`uri`].

mod options;
mod uri;

use std::sync::{Arc, OnceLock};

use adbc_core::error::Result;
use adbc_core::options::{OptionConnection, OptionDatabase, OptionValue};
use adbc_core::{Database, Driver, Optionable};

use crate::clients::ClientState;
use crate::config::DatabaseConfig;
use crate::config::secret::Secret;
use crate::connection::BigQueryConnection;
use crate::rest::client::IdlePools;
use crate::rest::retry::Timing;
use crate::runtime::{SharedRuntime, new_runtime};

#[cfg(feature = "ffi")]
pub(crate) use options::database_option_kind;
pub(crate) use uri::uri_parameter;

/// The ADBC driver, which creates databases through the [`Driver`] trait.
///
/// A driver has worker threads, which its clones and everything created from it share, so one is
/// enough for a process.
#[derive(Clone, Debug)]
pub struct BigQueryDriver {
    runtime: SharedRuntime,
    /// The REST connection pools the runtime's databases leave idle for the next one.
    idle_pools: Arc<IdlePools>,
}

impl BigQueryDriver {
    /// Creates a driver and starts its worker threads, which stop once the driver and everything
    /// created from it are dropped.
    pub fn try_new() -> Result<Self> {
        crate::diag::init();
        Ok(Self {
            runtime: new_runtime()?,
            idle_pools: IdlePools::new(),
        })
    }
}

impl Driver for BigQueryDriver {
    type DatabaseType = BigQueryDatabase;

    /// A `fork` child inherits the C ABI's process-wide driver without the runtime's workers, so
    /// each database it opens starts a runtime of its own, with no pools to share.
    fn new_database(&mut self) -> Result<Self::DatabaseType> {
        if self.runtime.orphaned() {
            self.runtime = new_runtime()?;
            self.idle_pools = IdlePools::new();
        }
        Ok(BigQueryDatabase::new(self.runtime.clone(), self.idle_pools.clone()))
    }

    fn new_database_with_opts(
        &mut self,
        opts: impl IntoIterator<Item = (OptionDatabase, OptionValue)>,
    ) -> Result<Self::DatabaseType> {
        let mut database = self.new_database()?;
        // The URI goes first so explicit options override it whatever their order; of several
        // URIs only the last is applied.
        let (uris, explicit): (Vec<_>, Vec<_>) = opts.into_iter().partition(|(key, _)| *key == OptionDatabase::Uri);
        for (key, value) in uris.into_iter().last().into_iter().chain(explicit) {
            database.set_option(key, value)?;
        }
        Ok(database)
    }
}

/// An ADBC database: the configuration its connections start from.
///
/// Connections share the database's credentials and network connections. Changing an option affects
/// connections opened afterwards.
#[derive(Debug)]
pub struct BigQueryDatabase {
    runtime: SharedRuntime,
    idle_pools: Arc<IdlePools>,
    config: DatabaseConfig,
    pub(crate) timing: Timing,
    /// Built from `config` for the first connection. An option that affects the clients clears this,
    /// so the next connection builds new ones and connections already open keep theirs.
    clients: OnceLock<Arc<ClientState>>,
    /// The last `uri` the caller set, with its credential values redacted so the standard option
    /// can be read back. Still a [`Secret`], so a parameter that escaped redaction cannot reach a
    /// log through `Debug`.
    uri: Option<Secret>,
}

impl BigQueryDatabase {
    pub(crate) fn new(runtime: SharedRuntime, idle_pools: Arc<IdlePools>) -> Self {
        Self {
            runtime,
            idle_pools,
            config: DatabaseConfig::default(),
            timing: Timing::default(),
            clients: OnceLock::new(),
            uri: None,
        }
    }

    fn clients(&self) -> &Arc<ClientState> {
        self.clients
            .get_or_init(|| ClientState::new(&self.config, Some(self.idle_pools.clone()), self.timing))
    }

    /// A copy sharing this database's runtime and client generation, from which connections can
    /// be built without holding whatever guards the database: building one can create credentials
    /// and validate the current catalog and schema over the network.
    #[cfg(feature = "ffi")]
    pub(crate) fn snapshot(&self) -> Self {
        Self {
            runtime: self.runtime.clone(),
            idle_pools: self.idle_pools.clone(),
            config: self.config.clone(),
            timing: self.timing,
            clients: OnceLock::from(Arc::clone(self.clients())),
            uri: self.uri.clone(),
        }
    }
}

impl Database for BigQueryDatabase {
    type ConnectionType = BigQueryConnection;

    fn new_connection(&self) -> Result<Self::ConnectionType> {
        // Build the shared credential now, so malformed authentication fails the connection
        // rather than its first statement.
        let clients = self.clients();
        clients.configuration(&self.runtime)?;
        Ok(BigQueryConnection::new(
            self.runtime.clone(),
            clients.clone(),
            self.config.project_id.clone(),
            self.config.dataset_id.clone(),
            self.config.location.clone(),
            self.config.hidden_objects,
        ))
    }

    fn new_connection_with_opts(
        &self,
        opts: impl IntoIterator<Item = (OptionConnection, OptionValue)>,
    ) -> Result<Self::ConnectionType> {
        let mut connection = self.new_connection()?;
        // The current schema is validated in the current catalog, so the catalog goes first
        // whatever the order: the C driver manager replays pre-Init options in hash-map order.
        let (catalog, rest): (Vec<_>, Vec<_>) = opts
            .into_iter()
            .partition(|(key, _)| *key == OptionConnection::CurrentCatalog);
        for (key, value) in catalog.into_iter().chain(rest) {
            connection.set_option(key, value)?;
        }
        Ok(connection)
    }
}

#[cfg(test)]
mod tests;
