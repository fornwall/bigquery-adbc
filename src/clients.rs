//! Lazily initialized clients sharing one immutable configuration snapshot.

use std::borrow::Cow;
use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Mutex, OnceLock};

use adbc_core::error::Result;

use crate::cancellation::Operation;
use crate::config::{ClientConfiguration, DatabaseConfig, ServiceEndpointKind};
use crate::error::invalid_argument;
use crate::identifiers::ProjectIdentifier;
use crate::lock;
use crate::rest::client::{IdlePools, RestClient, pooled_rest_client, user_agent};
use crate::rest::jobs::JobClient;
use crate::rest::metadata::{DatasetId, MetadataClient, MetadataError};
use crate::rest::retry::Timing;
use crate::runtime::SharedRuntime;
use crate::storage_api::StorageClient;

#[derive(Default)]
struct ClientCache {
    configuration: OnceLock<Arc<ClientConfiguration>>,
    metadata: OnceLock<MetadataClient>,
    /// Transport shared by metadata, jobs and media uploads.
    rest: OnceLock<RestClient>,
    jobs: OnceLock<JobClient>,
    write: OnceLock<StorageClient>,
}

/// Clients for one immutable database configuration. Changing database options replaces this
/// state for new connections; existing connections keep their credentials and endpoints.
pub(crate) struct ClientState {
    settings: DatabaseConfig,
    pub(crate) timing: Timing,
    cache: ClientCache,
    /// The driver's idle REST connection pools, of which the REST transport takes one and to
    /// which it returns; `None` where no database owns the state.
    idle_pools: Option<Arc<IdlePools>>,
    /// Projects with a permanent Storage Read refusal. Shared across connections because
    /// `bigquery.readsessions.create` is granted per project. Automatic fallback leaves the
    /// configured opt-out value unchanged; re-enabling Storage Read clears the project's entry.
    storage_read_disabled: Mutex<HashSet<String>>,
    /// Dataset locations shared across connections, oldest first. Locations are fixed at dataset
    /// creation; `crate::dbt::jobs::in_job_location` invalidates entries after a failed job.
    dataset_locations: Mutex<VecDeque<(DatasetKey, Arc<str>)>>,
}

/// A dataset's project and dataset IDs.
pub(crate) type DatasetKey = (ProjectIdentifier, Arc<str>);

/// FIFO eviction bounds retained state; lookups scan at most 32 entries.
const DATASET_LOCATION_CACHE_ENTRIES: usize = 32;

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct InitializedClients {
    pub(crate) configuration: bool,
    pub(crate) metadata: bool,
    pub(crate) rest: bool,
    pub(crate) jobs: bool,
    pub(crate) write: bool,
}

impl ClientState {
    pub(crate) fn new(config: &DatabaseConfig, idle_pools: Option<Arc<IdlePools>>, timing: Timing) -> Arc<Self> {
        Arc::new(Self {
            settings: config.clone(),
            timing,
            cache: ClientCache::default(),
            idle_pools,
            storage_read_disabled: Mutex::default(),
            dataset_locations: Mutex::default(),
        })
    }

    pub(crate) fn configuration(&self, runtime: &SharedRuntime) -> Result<Arc<ClientConfiguration>> {
        // Credential construction may read a JSON file or discover Application Default
        // Credentials. Build outside the OnceLock so a concurrent cancellation can initialize its
        // job transport without waiting on this builder.
        cached(&self.cache.configuration, || {
            let _runtime_guard = runtime.enter();
            ClientConfiguration::build(&self.settings).map(Arc::new)
        })
    }

    pub(crate) fn metadata_client(&self, runtime: &SharedRuntime) -> Result<MetadataClient> {
        cached(&self.cache.metadata, || {
            let configuration = self.configuration(runtime)?;
            Ok(MetadataClient::new(
                configuration.credentials.clone(),
                configuration.endpoints.get(ServiceEndpointKind::BigQuery),
                self.rest_client()?,
                self.timing,
            ))
        })
    }

    /// Reuses one TLS configuration and connection pool for all REST operations. Per-request
    /// deadlines in `rest::request` let media uploads use the same pool.
    pub(crate) fn rest_client(&self) -> Result<RestClient> {
        cached(&self.cache.rest, || {
            Ok(
                pooled_rest_client("direct REST transport", &self.user_agent(), self.idle_pools.as_ref())?
                    .with_unauthenticated_remedy(unauthenticated_remedy(&self.settings)),
            )
        })
    }

    pub(crate) fn user_agent(&self) -> Cow<'static, str> {
        user_agent(self.settings.user_agent.as_deref())
    }

    pub(crate) fn rest_job_client(&self, runtime: &SharedRuntime) -> Result<JobClient> {
        cached(&self.cache.jobs, || {
            let configuration = self.configuration(runtime)?;
            Ok(JobClient::new(
                configuration.credentials.clone(),
                configuration.endpoints.get(ServiceEndpointKind::BigQuery),
                self.rest_client()?,
                self.timing,
            ))
        })
    }

    pub(crate) async fn write_client(&self, runtime: &SharedRuntime) -> Result<StorageClient> {
        if let Some(client) = self.cache.write.get() {
            return Ok(client.clone());
        }
        let client = self.read_client(runtime).await?;
        Ok(self.cache.write.get_or_init(|| client).clone())
    }

    /// A connection owned by one result, including its session creation and resumed streams.
    /// Sharing one HTTP/2 connection would let paused results exhaust its receive window and
    /// prevent unrelated results or new sessions from progressing. Credentials remain shared.
    ///
    /// The default endpoint must not see the token of another universe: a Google Cloud of its own,
    /// whose APIs are not under `googleapis.com`. Only the metadata server's credentials ask the
    /// network for theirs, and the auth library remembers the answer.
    pub(crate) async fn read_client(&self, runtime: &SharedRuntime) -> Result<StorageClient> {
        let configuration = self.configuration(runtime)?;
        if configuration.endpoints.get(ServiceEndpointKind::Storage).is_none()
            && let Some(universe) = configuration.credentials.universe_domain().await
            && universe != "googleapis.com"
        {
            return Err(invalid_argument(
                "the credentials belong to a universe other than googleapis.com, whose Storage APIs the driver uses \
                 by default; set bigquery.storage_endpoint to those of the universe",
            ));
        }
        StorageClient::new(
            &configuration.endpoints,
            configuration.credentials.clone(),
            &self.user_agent(),
        )
    }

    pub(crate) fn storage_read_disabled(&self, project: &str) -> bool {
        lock(&self.storage_read_disabled).contains(project)
    }

    pub(crate) fn disable_storage_read(&self, project: &str) {
        lock(&self.storage_read_disabled).insert(project.to_owned());
    }

    pub(crate) fn enable_storage_read(&self, project: &str) {
        lock(&self.storage_read_disabled).remove(project);
    }

    pub(crate) fn dataset_location(&self, dataset: &DatasetKey) -> Option<Arc<str>> {
        lock(&self.dataset_locations)
            .iter()
            .find(|(key, _)| key == dataset)
            .map(|(_, location)| location.clone())
    }

    /// Replacing an entry keeps its place in the eviction order.
    fn remember_dataset_location(&self, dataset: DatasetKey, location: Arc<str>) {
        let mut cache = lock(&self.dataset_locations);
        if let Some((_, cached)) = cache.iter_mut().find(|(key, _)| *key == dataset) {
            *cached = location;
            return;
        }
        if cache.len() == DATASET_LOCATION_CACHE_ENTRIES {
            cache.pop_front();
        }
        cache.push_back((dataset, location));
    }

    pub(crate) fn forget_dataset_location(&self, dataset: &DatasetKey) {
        lock(&self.dataset_locations).retain(|(key, _)| key != dataset);
    }

    /// The location of `dataset`, read from BigQuery unless it is cached. Callers add context to
    /// lookup errors.
    pub(crate) async fn find_dataset_location(
        &self,
        runtime: &SharedRuntime,
        operation: Option<&Operation>,
        dataset: &DatasetKey,
    ) -> std::result::Result<Arc<str>, MetadataError> {
        if let Some(location) = self.dataset_location(dataset) {
            return Ok(location);
        }
        let id = DatasetId {
            project_id: dataset.0.as_str(),
            dataset_id: &dataset.1,
        };
        let metadata = self.metadata_client(runtime)?;
        let location = Arc::<str>::from(metadata.get_dataset_location(operation, id).await?);
        self.remember_dataset_location(dataset.clone(), location.clone());
        Ok(location)
    }

    pub(crate) fn initialized_clients(&self) -> InitializedClients {
        InitializedClients {
            configuration: self.cache.configuration.get().is_some(),
            metadata: self.cache.metadata.get().is_some(),
            rest: self.cache.rest.get().is_some(),
            jobs: self.cache.jobs.get().is_some(),
            write: self.cache.write.get().is_some(),
        }
    }

    /// Anonymous credentials and unreachable endpoints keep incidental work, such as background
    /// cancellation, from contacting Google during tests.
    #[cfg(test)]
    pub(crate) fn for_test() -> Arc<Self> {
        Self::for_test_with(&test_config())
    }

    /// State no database owns, on a pool of its own and with waits too short to notice.
    #[cfg(test)]
    pub(crate) fn for_test_with(config: &DatabaseConfig) -> Arc<Self> {
        Self::new(config, None, crate::test_support::short_timing())
    }

    /// Points one service at a mock; all other services stay unreachable.
    #[cfg(test)]
    pub(crate) fn for_test_at(kind: ServiceEndpointKind, endpoint: &str) -> Arc<Self> {
        let mut config = test_config();
        config.endpoints.set(kind, Some(endpoint));
        Self::for_test_with(&config)
    }
}

/// The cell's value, built if it has none. A failure is not cached, so the next caller tries again;
/// a build that loses a race is dropped. `OnceLock::get_or_try_init` is unstable.
fn cached<T: Clone>(cell: &OnceLock<T>, build: impl FnOnce() -> Result<T>) -> Result<T> {
    if let Some(value) = cell.get() {
        return Ok(value.clone());
    }
    let value = build()?;
    Ok(cell.get_or_init(|| value).clone())
}

/// The remedy for an HTTP 401 under the two credential types that never mint a token, where the
/// rejection is the only sign of a bad credential.
fn unauthenticated_remedy(settings: &DatabaseConfig) -> Option<String> {
    use crate::options::{AuthenticationType as Type, BigQueryDatabaseOption as O};

    match settings.authentication_type {
        Type::TemporaryAccessToken => Some(format!(
            "the token set as {} was rejected; set a fresh token with the BigQuery scope, \
             since the driver never refreshes it",
            O::AuthenticationAccessToken.as_str()
        )),
        Type::Anonymous => Some(format!(
            "{} is {:?}, which sends no credentials",
            O::AuthenticationType.as_str(),
            Type::Anonymous.as_str()
        )),
        _ => None,
    }
}

/// An anonymous configuration whose every service endpoint is unreachable.
#[cfg(test)]
pub(crate) fn test_config() -> DatabaseConfig {
    let mut config = DatabaseConfig {
        authentication_type: crate::options::AuthenticationType::Anonymous,
        ..DatabaseConfig::default()
    };
    for kind in ServiceEndpointKind::ALL {
        config
            .endpoints
            .set(kind, Some(crate::test_support::UNREACHABLE_ENDPOINT));
    }
    config
}

/// Like [`test_config`], without a Storage endpoint and with the credentials of another universe.
#[cfg(test)]
pub(crate) fn other_universe_config() -> DatabaseConfig {
    let mut document = crate::test_support::credentials::service_account_json("a@data-project.iam.gserviceaccount.com");
    document["universe_domain"] = "apis.example".into();
    let mut config = test_config();
    config.authentication_type = crate::options::AuthenticationType::JsonCredentialString;
    config.credentials = Some(document.to_string().into());
    config.allow_untrusted_endpoint = true;
    config.endpoints.set(ServiceEndpointKind::Storage, None::<&str>);
    config
}

impl std::fmt::Debug for ClientState {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ClientState")
            .field("settings", &self.settings)
            .field("initialized", &self.initialized_clients())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use adbc_core::CancelHandle as _;
    use adbc_core::error::{Result, Status};
    use adbc_core::options::IngestMode;
    use google_cloud_auth::credentials::{CacheableResource, Credentials, CredentialsProvider};
    use google_cloud_gax::error::CredentialsError;

    use super::{ClientState, DATASET_LOCATION_CACHE_ENTRIES, test_config};
    use crate::cancellation::{Operation, OperationCancelHandle};
    use crate::config::{ClientConfiguration, ServiceEndpointKind, ServiceEndpoints};
    use crate::options::AuthenticationType;
    use crate::runtime::{SharedRuntime, new_runtime};
    use crate::test_support::cancellation::operation;
    use crate::test_support::http::capture_requests;
    use crate::test_support::identifiers::project;
    use crate::test_support::proxy::assert_follows_proxy_environment;

    /// A metadata server may not answer when a read or an ingest asks for the universe of its
    /// credentials.
    #[test]
    fn a_cancel_ends_the_question_for_the_universe() {
        #[derive(Debug)]
        struct Stalled(Arc<tokio::sync::Notify>);

        impl CredentialsProvider for Stalled {
            async fn headers(
                &self,
                _: http::Extensions,
            ) -> std::result::Result<CacheableResource<http::HeaderMap>, CredentialsError> {
                Err(CredentialsError::from_msg(false, "the universe comes first"))
            }

            async fn universe_domain(&self) -> Option<String> {
                self.0.notify_one();
                std::future::pending().await
            }
        }

        fn read(runtime: &SharedRuntime, state: &Arc<ClientState>, operation: &Operation) -> Result<()> {
            let job = crate::rest::jobs::JobReference::new("p", None, "job".to_owned());
            let table = crate::storage_read::ResultTable {
                table: crate::rest::model::TableReference {
                    project_id: "p".to_owned(),
                    dataset_id: "d".to_owned(),
                    table_id: "t".to_owned(),
                },
                job_end: None,
            };
            let schema = Arc::new(arrow_schema::Schema::empty());
            crate::storage_read::reader(runtime, state, Some(operation), 1, &job, table, schema).map(drop)
        }

        fn ingest(runtime: &SharedRuntime, state: &Arc<ClientState>, operation: &Operation) -> Result<()> {
            let context = crate::ingest::IngestContext {
                runtime,
                state,
                billing_project_id: None,
                current_catalog: None,
                current_schema: Some("d"),
                location: None,
                operation,
            };
            let project = project("data-project");
            let options = crate::ingest::IngestOptions {
                mode: IngestMode::Create,
                target_catalog: Some(project),
                target_db_schema: None,
                target_table: Some("t".into()),
            };
            let id = arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false);
            crate::ingest::validate_ingest(context, &options, &arrow_schema::Schema::new(vec![id]))
        }

        let runtime = new_runtime().unwrap();
        for run in [read, ingest] {
            let asked = Arc::new(tokio::sync::Notify::new());
            let state = ClientState::for_test();
            let configuration = ClientConfiguration {
                credentials: Credentials::from(Stalled(asked.clone())),
                execution_principal: None,
                endpoints: ServiceEndpoints::default(),
            };
            state.cache.configuration.set(Arc::new(configuration)).unwrap();
            let (cancellation, operation) = operation(&runtime, state.clone());
            runtime.spawn(async move {
                asked.notified().await;
                OperationCancelHandle(cancellation).try_cancel().unwrap();
            });
            assert_eq!(run(&runtime, &state, &operation).unwrap_err().status, Status::Cancelled);
            operation.finish();
        }
    }

    /// The proxy only tunnels: it must not see the access token.
    #[test]
    fn storage_calls_honor_the_proxy_environment() {
        let test = "clients::tests::storage_calls_honor_the_proxy_environment";
        assert_follows_proxy_environment(test, "test-access-token", |endpoint| {
            let mut config = test_config();
            config.authentication_type = AuthenticationType::TemporaryAccessToken;
            config.access_token = Some("test-access-token".into());
            config.endpoints.set(ServiceEndpointKind::Storage, Some(endpoint));
            config.allow_untrusted_endpoint = true;
            let runtime = new_runtime().unwrap();
            let state = ClientState::for_test_with(&config);
            let client = runtime.block_on(state.write_client(&runtime)).unwrap();
            let call = client.create_pending_stream("projects/p/datasets/d/tables/t");
            runtime.block_on(call).unwrap_err();
        });
    }

    #[test]
    fn a_dataset_location_is_read_once() {
        let (endpoint, requests) = capture_requests(vec![(200, serde_json::json!({"location": "asia-northeast1"}))]);
        let runtime = new_runtime().unwrap();
        let state = ClientState::for_test_at(ServiceEndpointKind::BigQuery, &endpoint);
        let dataset = (project("data-project"), Arc::from("reporting"));
        let (_cancellation, cancelled) = operation(&runtime, state.clone());
        cancelled.finish();
        let find = |operation| {
            runtime
                .block_on(state.find_dataset_location(&runtime, operation, &dataset))
                .map_err(|failure| failure.into_error("lookup"))
        };

        assert_eq!(find(Some(&cancelled)).unwrap_err().status, Status::Cancelled);
        let found = find(None).unwrap();
        assert_eq!(&*found, "asia-northeast1");
        assert!(Arc::ptr_eq(&found, &find(None).unwrap()));
        assert_eq!(
            requests.served(1)[0].path(),
            "/bigquery/v2/projects/data-project/datasets/reporting?fields=location"
        );
    }

    /// The cache stays bounded, evicts oldest first (a replacement keeps its place), and releases
    /// what it evicts.
    #[test]
    fn dataset_location_cache_evicts_in_insertion_order() {
        let state = ClientState::for_test();
        let evicted_location = Arc::<str>::from("asia-northeast1");
        let evicted_owner = Arc::downgrade(&evicted_location);
        state.remember_dataset_location((project("data-project"), Arc::from("evicted")), evicted_location);
        let datasets = (0..=DATASET_LOCATION_CACHE_ENTRIES)
            .map(|index| (project("data-project"), Arc::<str>::from(format!("scratch_{index}"))))
            .collect::<Vec<_>>();
        for dataset in &datasets[..DATASET_LOCATION_CACHE_ENTRIES] {
            state.remember_dataset_location(dataset.clone(), Arc::from("US"));
        }
        assert!(evicted_owner.upgrade().is_none());
        state.remember_dataset_location(datasets[0].clone(), Arc::from("EU"));
        assert_eq!(state.dataset_location(&datasets[0]).as_deref(), Some("EU"));
        assert_eq!(state.dataset_location(&datasets[1]).as_deref(), Some("US"));

        state.forget_dataset_location(&datasets[0]);
        assert!(state.dataset_location(&datasets[0]).is_none());
        state.remember_dataset_location(datasets[0].clone(), Arc::from("asia-northeast1"));
        state.remember_dataset_location(datasets[DATASET_LOCATION_CACHE_ENTRIES].clone(), Arc::from("US"));
        assert_eq!(state.dataset_location(&datasets[0]).as_deref(), Some("asia-northeast1"));
        assert!(state.dataset_location(&datasets[1]).is_none());
        let cache = state.dataset_locations.lock().unwrap();
        assert_eq!(cache.len(), DATASET_LOCATION_CACHE_ENTRIES);
    }
}
