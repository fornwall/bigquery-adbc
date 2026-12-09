//! Opening a database without going through the ADBC traits.

use std::fmt;

use adbc_core::error::Result;
use adbc_core::options::{OptionDatabase, OptionValue};
use adbc_core::{Database, Driver};

use crate::options::{AuthenticationType, BigQueryDatabaseOption};
use crate::{BigQueryConnection, BigQueryDatabase, BigQueryDriver};

impl BigQueryDatabase {
    /// Opens the database a connection URI describes, such as
    /// `bigquery:///my-project?DatasetId=my_dataset&Location=EU`.
    ///
    /// [`builder`](Self::builder) sets the same things by name, and can add to a URI.
    pub fn open(uri: &str) -> Result<Self> {
        Self::builder().uri(uri).open()
    }

    /// Describes a database to open, starting from Application Default Credentials and no project.
    ///
    /// ```no_run
    /// # fn main() -> adbc_driver_bigquery::adbc_core::error::Result<()> {
    /// use adbc_driver_bigquery::BigQueryDatabase;
    /// use adbc_driver_bigquery::options::BigQueryDatabaseOption;
    ///
    /// let database = BigQueryDatabase::builder()
    ///     .project("my-project")
    ///     .dataset("my_dataset")
    ///     .location("EU")
    ///     .credentials_file("service-account.json")
    ///     .option(BigQueryDatabaseOption::UserAgent, "my-app/1.0")
    ///     .open()?;
    /// let connection = database.connect()?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn builder() -> BigQueryDatabaseBuilder {
        BigQueryDatabaseBuilder { options: Vec::new() }
    }

    /// Opens a connection. Connections share the database's credentials and network connections.
    ///
    /// Fails if the configuration is incomplete or contradictory, but sends no query: BigQuery
    /// first checks the credentials and the project when the connection is used.
    pub fn connect(&self) -> Result<BigQueryConnection> {
        self.new_connection()
    }
}

/// The settings of a database to open, from [`BigQueryDatabase::builder`].
///
/// Settings are checked by [`open`](Self::open). They override the URI's, whatever the order, and
/// the last of two values for one setting applies.
#[derive(Clone)]
pub struct BigQueryDatabaseBuilder {
    options: Vec<(OptionDatabase, OptionValue)>,
}

impl BigQueryDatabaseBuilder {
    /// A connection URI to take settings from; see [`BigQueryDatabase::open`].
    pub fn uri(self, uri: &str) -> Self {
        self.option(OptionDatabase::Uri, uri)
    }

    /// The project that runs and pays for jobs.
    pub fn project(self, project: &str) -> Self {
        self.option(BigQueryDatabaseOption::ProjectId, project)
    }

    /// The dataset unqualified table names resolve in.
    pub fn dataset(self, dataset: &str) -> Self {
        self.option(BigQueryDatabaseOption::DatasetId, dataset)
    }

    /// The location queries and transactions run in, such as `US` or `europe-west1`. When unset,
    /// BigQuery infers a query's location from the datasets it reads.
    pub fn location(self, location: &str) -> Self {
        self.option(BigQueryDatabaseOption::Location, location)
    }

    /// Authenticates with the JSON credential file at `path`, such as a service account key.
    pub fn credentials_file(self, path: &str) -> Self {
        self.authentication(AuthenticationType::JsonCredentialFile)
            .option(BigQueryDatabaseOption::AuthenticationCredentials, path)
    }

    /// Authenticates with a JSON credential document, such as a service account key.
    pub fn credentials_json(self, json: &str) -> Self {
        self.authentication(AuthenticationType::JsonCredentialString)
            .option(BigQueryDatabaseOption::AuthenticationCredentials, json)
    }

    /// Authenticates with an OAuth access token. The driver does not refresh it, so requests fail
    /// once it expires.
    pub fn access_token(self, token: &str) -> Self {
        self.authentication(AuthenticationType::TemporaryAccessToken)
            .option(BigQueryDatabaseOption::AuthenticationAccessToken, token)
    }

    fn authentication(self, authentication: AuthenticationType) -> Self {
        self.option(BigQueryDatabaseOption::AuthenticationType, authentication)
    }

    /// Any other database option, such as the [`BigQueryDatabaseOption`]s for impersonation,
    /// endpoints and other ways to authenticate.
    pub fn option(mut self, key: impl Into<OptionDatabase>, value: impl Into<OptionValue>) -> Self {
        self.options.push((key.into(), value.into()));
        self
    }

    /// Opens the database on a [`BigQueryDriver`] of its own.
    ///
    /// A driver starts its own worker threads, so open one database and take every connection from
    /// it. To open several databases on one driver, use [`BigQueryDriver`] and the ADBC traits.
    pub fn open(self) -> Result<BigQueryDatabase> {
        BigQueryDriver::try_new()?.new_database_with_opts(self.options)
    }
}

/// Lists the options set without their values, which can be credentials.
impl fmt::Debug for BigQueryDatabaseBuilder {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let keys = self.options.iter().map(|(key, _)| key.as_ref());
        formatter.write_str("BigQueryDatabaseBuilder ")?;
        formatter.debug_set().entries(keys).finish()
    }
}
