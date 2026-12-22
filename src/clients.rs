//! Lazily initialized clients sharing one immutable configuration snapshot.

use std::borrow::Cow;
use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Mutex, OnceLock};

use adbc_core::error::Result;

use crate::cancellation::Operation;
use crate::config::{ClientConfiguration, DatabaseConfig};
use crate::error::invalid_argument;
use crate::identifiers::ProjectIdentifier;
use crate::lock;
use crate::rest::client::{IdlePools, RestClient, user_agent};
use crate::rest::metadata::DatasetId;
use crate::rest::retry::{RequestFailure, Timing};
use crate::runtime::SharedRuntime;
use crate::storage_api::StorageClient;

/// Clients for one immutable database configuration. Changing database options replaces this
/// state for new connections; existing connections keep their credentials and endpoints.
pub(crate) struct ClientState {
    settings: DatabaseConfig,
    pub(crate) timing: Timing,
    configuration: OnceLock<ClientConfiguration>,
    rest: OnceLock<RestClient>,
    write: OnceLock<StorageClient>,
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

impl ClientState {
    pub(crate) fn new(config: &DatabaseConfig, idle_pools: Option<Arc<IdlePools>>, timing: Timing) -> Arc<Self> {
        Arc::new(Self {
            settings: config.clone(),
            timing,
            configuration: OnceLock::new(),
            rest: OnceLock::new(),
            write: OnceLock::new(),
            idle_pools,
            storage_read_disabled: Mutex::default(),
            dataset_locations: Mutex::default(),
        })
    }

    pub(crate) fn configuration(&self, runtime: &SharedRuntime) -> Result<&ClientConfiguration> {
        // Building reads files and can take long, so not under the lock of `OnceLock::get_or_init`:
        // a concurrent cancellation would wait for it.
        cached(&self.configuration, || {
            let _runtime_guard = runtime.enter();
            ClientConfiguration::build(&self.settings)
        })
    }

    pub(crate) fn rest_client(&self, runtime: &SharedRuntime) -> Result<&RestClient> {
        cached(&self.rest, || {
            let configuration = self.configuration(runtime)?;
            let client = RestClient::new(
                configuration.credentials.clone(),
                configuration.endpoints.bigquery(),
                &self.user_agent(),
                self.idle_pools.as_ref(),
                self.timing,
            )?;
            Ok(client.with_unauthenticated_remedy(unauthenticated_remedy(&self.settings)))
        })
    }

    pub(crate) fn user_agent(&self) -> Cow<'static, str> {
        user_agent(self.settings.user_agent.as_deref())
    }

    pub(crate) async fn write_client(&self, runtime: &SharedRuntime) -> Result<StorageClient> {
        if let Some(client) = self.write.get() {
            return Ok(client.clone());
        }
        let client = self.read_client(runtime).await?;
        Ok(self.write.get_or_init(|| client).clone())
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
        if configuration.endpoints.storage.is_none()
            && let Ok(Some(universe)) = configuration.credentials.try_universe_domain().await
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
        operation: &Operation,
        dataset: &DatasetKey,
    ) -> std::result::Result<Arc<str>, RequestFailure> {
        if let Some(location) = self.dataset_location(dataset) {
            return Ok(location);
        }
        let id = DatasetId {
            project_id: dataset.0.as_str(),
            dataset_id: &dataset.1,
        };
        let client = self.rest_client(runtime)?;
        let location = Arc::<str>::from(client.get_dataset_location(operation, id).await?);
        self.remember_dataset_location(dataset.clone(), location.clone());
        Ok(location)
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

    /// Points BigQuery REST at a mock; all other services stay unreachable.
    #[cfg(test)]
    pub(crate) fn for_test_at(endpoint: &str) -> Arc<Self> {
        let mut config = test_config();
        config.endpoints.bigquery = Some(endpoint.into());
        Self::for_test_with(&config)
    }

    /// Points the Storage API at a mock; all other services stay unreachable.
    #[cfg(test)]
    pub(crate) fn for_test_storage_at(endpoint: &str) -> Arc<Self> {
        let mut config = test_config();
        config.endpoints.storage = Some(endpoint.into());
        Self::for_test_with(&config)
    }
}

/// The cell's value, built if it has none. A failure is not cached, so the next caller tries again;
/// a build that loses a race is dropped. `OnceLock::get_or_try_init` is unstable.
fn cached<T>(cell: &OnceLock<T>, build: impl FnOnce() -> Result<T>) -> Result<&T> {
    if let Some(value) = cell.get() {
        return Ok(value);
    }
    let value = build()?;
    Ok(cell.get_or_init(|| value))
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
    let unreachable = Some(Arc::from(crate::test_support::UNREACHABLE_ENDPOINT));
    DatabaseConfig {
        authentication_type: crate::options::AuthenticationType::Anonymous,
        endpoints: crate::config::ServiceEndpoints {
            bigquery: unreachable.clone(),
            storage: unreachable.clone(),
            gcs: unreachable.clone(),
            dataproc: unreachable.clone(),
            vertex: unreachable,
        },
        ..DatabaseConfig::default()
    }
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
    config.endpoints.storage = None;
    config
}

impl std::fmt::Debug for ClientState {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ClientState")
            .field("settings", &self.settings)
            .finish_non_exhaustive()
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
    use crate::cancellation::{Operation, OperationCancelHandle, UNCANCELLABLE};
    use crate::config::{ClientConfiguration, ServiceEndpoints};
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

            async fn try_universe_domain(&self) -> std::result::Result<Option<String>, CredentialsError> {
                self.0.notify_one();
                std::future::pending().await
            }
        }

        fn read(runtime: &SharedRuntime, state: &Arc<ClientState>, operation: &Operation) -> Result<()> {
            use crate::storage_read::{ResultTable, Unopened};

            let job = crate::rest::jobs::JobReference::new("p", None, "job".to_owned());
            let table = ResultTable {
                table: crate::rest::model::TableReference {
                    project_id: "p".to_owned(),
                    dataset_id: "d".to_owned(),
                    table_id: "t".to_owned(),
                },
                job_end: None,
            };
            let schema = Arc::new(arrow_schema::Schema::empty());
            match crate::storage_read::reader(runtime, state, operation, 1, &job, &table, schema) {
                Err(Unopened::Failed(failure) | Unopened::Refused(failure)) => Err(failure),
                Ok(_) => Ok(()),
            }
        }

        fn ingest(runtime: &SharedRuntime, state: &Arc<ClientState>, operation: &Operation) -> Result<()> {
            let execution = crate::query::ExecutionContext {
                runtime: runtime.clone(),
                state: state.clone(),
                ..crate::query::ExecutionContext::for_test(crate::test_support::UNREACHABLE_ENDPOINT)
            };
            let context = crate::ingest::IngestContext {
                execution: &execution,
                operation,
            };
            let project = project("data-project");
            let options = crate::ingest::IngestOptions {
                mode: IngestMode::Create,
                target_catalog: Some(project),
                target_db_schema: Some("d".into()),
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
            state.configuration.set(configuration).unwrap();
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
            config.endpoints.storage = Some(endpoint.into());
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
        let state = ClientState::for_test_at(&endpoint);
        let dataset = (project("data-project"), Arc::from("reporting"));
        let (_cancellation, cancelled) = operation(&runtime, state.clone());
        cancelled.finish();
        let find = |operation| {
            runtime
                .block_on(state.find_dataset_location(&runtime, operation, &dataset))
                .map_err(|failure| failure.into_error("lookup"))
        };

        assert_eq!(find(&cancelled).unwrap_err().status, Status::Cancelled);
        let found = find(&UNCANCELLABLE).unwrap();
        assert_eq!(&*found, "asia-northeast1");
        assert!(Arc::ptr_eq(&found, &find(&UNCANCELLABLE).unwrap()));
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
