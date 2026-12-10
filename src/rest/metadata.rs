//! The table and dataset requests.
//!
//! [`document`] decodes the responses.

use std::sync::Arc;

use adbc_core::error::{Error, Result};
use google_cloud_auth::credentials::Credentials;

use super::model::{DatasetReference, TableReference, TableSchema};
use crate::cancellation::{self, Operation};
use crate::diag::diag;
use crate::error::{invalid_data, named};
use crate::rest::client::RestClient;
use crate::rest::json::encode_json;
use crate::rest::rejection::{precondition_error, service_error, service_failure};
use crate::rest::request::{Request, refused, submit};
use crate::rest::retry::{MAX_ATTEMPTS, RetryClass, RetryDelays, Timing, retry_class};
use crate::rest::{append_parameter, escape_url_component, projects_prefix};

mod document;

use document::Document;
pub(crate) use document::{Dataset, ListedTable, Page, Table};

/// The `project.dataset` pair a dataset request names, serialized as a `DatasetReference`.
#[derive(Clone, Copy, Debug, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DatasetId<'a> {
    pub(crate) project_id: &'a str,
    pub(crate) dataset_id: &'a str,
}

/// The `project.dataset.table` triple a table request names, serialized as a `TableReference`.
#[derive(Clone, Copy, Debug, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TableId<'a> {
    pub(crate) project_id: &'a str,
    pub(crate) dataset_id: &'a str,
    pub(crate) table_id: &'a str,
}

impl<'a> TableId<'a> {
    /// The table's resource name in the Storage Read and Storage Write APIs.
    pub(crate) fn storage_path(self) -> String {
        format!(
            "projects/{}/datasets/{}/tables/{}",
            self.project_id, self.dataset_id, self.table_id
        )
    }

    fn dataset(self) -> DatasetId<'a> {
        DatasetId {
            project_id: self.project_id,
            dataset_id: self.dataset_id,
        }
    }
}

impl std::fmt::Display for DatasetId<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}.{}", self.project_id, self.dataset_id)
    }
}

impl std::fmt::Display for TableId<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}.{}.{}", self.project_id, self.dataset_id, self.table_id)
    }
}

/// Which locally consumed projection a `tables.get` describes.
#[derive(Clone, Copy)]
pub(crate) enum TableView {
    /// The type and names of an exact object, which no listing supplied.
    Type,
    /// The schema alone, which a dbt 2.0 column metadata update rewrites.
    Schema,
    /// Constraints explicitly requested at ADBC table depth, without column schemas.
    Constraints,
    /// The schema and constraints an ADBC `get_objects` column listing reports, with the type an
    /// ingest checks its target against.
    Basic,
    /// The storage statistics `get_statistics` reports, and nothing else.
    StorageStats,
    /// The schema and configuration dbt 2.0 reconstructs a relation from.
    Configuration,
}

impl TableView {
    fn as_str(self) -> &'static str {
        match self {
            Self::Type | Self::Schema | Self::Constraints | Self::Basic | Self::Configuration => "BASIC",
            Self::StorageStats => "STORAGE_STATS",
        }
    }

    /// The response fields the caller of this view consumes.
    ///
    /// Every view a `TableWalk` describes with carries `tableReference` too: an exact lookup
    /// reports the names BigQuery resolved, which differ from the filter's in a case-insensitive
    /// dataset.
    fn fields(self) -> &'static str {
        match self {
            Self::Type => "tableReference(datasetId,tableId),type",
            Self::Schema => "schema",
            Self::Constraints => "tableConstraints,tableReference(datasetId,tableId),type",
            Self::Basic => "schema,tableConstraints,tableReference(datasetId,tableId),type",
            // `type` is not a statistic, but an exact lookup in a `TableWalk` classifies the
            // table from whichever view's response it gets.
            Self::StorageStats => {
                "lastModifiedTime,numActiveLogicalBytes,numBytes,numLongTermBytes,\
                 numLongTermLogicalBytes,numPartitions,numPhysicalBytes,numRows,\
                 numTimeTravelPhysicalBytes,numTotalLogicalBytes,numTotalPhysicalBytes,\
                 streamingBuffer,tableReference(datasetId,tableId),type"
            }
            Self::Configuration => {
                "clustering,description,encryptionConfiguration,expirationTime,\
                 externalDataConfiguration,labels,materializedView,maxStaleness,\
                 rangePartitioning,requirePartitionFilter,resourceTags,schema,timePartitioning,\
                 type,view"
            }
        }
    }
}

/// The partial response of a write, which reads nothing back.
const ETAG_FIELDS: &str = "etag";

/// Why one metadata request produced no document.
///
/// Kept apart because each call site words its own failure, and several treat a rejection (a
/// missing table, a dropped dataset) as an ordinary outcome. Metadata requests are sent unnamed,
/// so the call site's context is the only name a failure carries.
pub(crate) enum MetadataError {
    /// The request never reached an answer: cancelled, unauthenticated, a transport failure, or
    /// a response the driver could not decode. Worded without naming the request.
    Failed {
        error: Error,
        /// See [`crate::rest::request::Submission::may_have_created`].
        may_have_applied: bool,
    },
    /// The service refused the request.
    Rejected(reqwest::StatusCode, bytes::Bytes),
}

impl MetadataError {
    /// Whether the request may still have changed what it was sent to change.
    pub(crate) fn may_have_applied(&self) -> bool {
        match self {
            Self::Failed { may_have_applied, .. } => *may_have_applied,
            Self::Rejected(status, _) => !refused(*status),
        }
    }

    /// Whether the service answered that the named object does not exist.
    pub(crate) fn is_not_found(&self) -> bool {
        matches!(self, Self::Rejected(status, _) if *status == reqwest::StatusCode::NOT_FOUND)
    }

    /// Whether `datasets.get` answered that the dataset is missing. A missing project is a 404
    /// with the same `notFound` reason, so only the message tells the two apart.
    pub(crate) fn is_missing_dataset(&self) -> bool {
        match self {
            Self::Rejected(status, body) if *status == reqwest::StatusCode::NOT_FOUND => {
                super::rejection::service_message(body).is_some_and(|message| message.starts_with("Not found: Dataset"))
            }
            _ => false,
        }
    }

    /// BigQuery rejects an invalid project spelling with 400 rather than 404. Such a catalog
    /// filter matches nothing; unrelated request errors must still reach the caller.
    pub(crate) fn is_invalid_project(&self) -> bool {
        match self {
            Self::Rejected(status, body) if *status == reqwest::StatusCode::BAD_REQUEST => {
                super::rejection::reason_message(body, "invalid")
                    .is_some_and(|message| message.starts_with("Invalid project ID "))
            }
            _ => false,
        }
    }

    /// The ADBC error, led by the caller's `context` ("failed to get BigQuery table metadata for
    /// p.d.t").
    ///
    /// A [`Self::Failed`] message names neither the request nor the operation, so `context` is
    /// prepended; its status, details, and SQLSTATE are kept. An empty `context` leaves the error
    /// unnamed (see [`crate::error::named`]).
    pub(crate) fn into_error(self, context: &str) -> Error {
        match self {
            Self::Failed { mut error, .. } => {
                error.message = named(context, &error.message);
                error
            }
            Self::Rejected(status, body) => service_error(context, status, &body),
        }
    }
}

/// A request body that could not be encoded, or a 2xx response that could not be read.
impl From<Error> for MetadataError {
    fn from(error: Error) -> Self {
        Self::Failed {
            error,
            may_have_applied: true,
        }
    }
}

type MetadataResult<T> = std::result::Result<T, MetadataError>;

/// One request [`MetadataClient::send_with_retry`] sends, and may resend.
#[derive(Clone, Copy)]
enum Call<'a> {
    Get,
    /// A `PATCH` of `body`, guarded by `etag` as an `If-Match` precondition unless it is empty.
    Patch {
        etag: &'a str,
        body: &'a bytes::Bytes,
    },
    /// A `POST` of `body` that creates a resource.
    Create {
        body: &'a bytes::Bytes,
    },
}

impl Call<'_> {
    /// Whether a replay after a success that went unseen leaves the same state. A replayed
    /// creation would be refused with 409, and a replayed guarded patch with 412.
    fn idempotent(self) -> bool {
        match self {
            Self::Get => true,
            Self::Patch { etag, .. } => etag.is_empty(),
            Self::Create { .. } => false,
        }
    }
}

/// The transport for the driver's table and dataset requests. Clones are cheap and share one
/// connection pool.
#[derive(Clone)]
pub(crate) struct MetadataClient {
    http: RestClient,
    credentials: Credentials,
    /// The prefix every metadata URL is built on. See [`projects_prefix`].
    projects: Arc<str>,
    /// The backoff between attempts. See [`Timing::service`].
    delays: RetryDelays,
}

impl MetadataClient {
    /// Builds the client for one database's credentials and endpoint.
    pub(crate) fn new(
        credentials: Credentials,
        configured_endpoint: Option<&str>,
        http: RestClient,
        timing: Timing,
    ) -> Self {
        Self {
            http,
            credentials,
            projects: projects_prefix(configured_endpoint),
            delays: timing.service,
        }
    }

    fn dataset_url(&self, dataset: DatasetId<'_>) -> String {
        format!(
            "{}/{}/datasets/{}",
            self.projects,
            escape_url_component(dataset.project_id),
            escape_url_component(dataset.dataset_id)
        )
    }

    fn table_url(&self, table: TableId<'_>) -> String {
        format!(
            "{}/tables/{}",
            self.dataset_url(table.dataset()),
            escape_url_component(table.table_id)
        )
    }

    fn table_get_url(&self, table: TableId<'_>, view: TableView) -> String {
        response_fields(
            format!("{}?view={}", self.table_url(table), view.as_str()),
            view.fields(),
        )
    }

    fn dataset_list_url(&self, project_id: &str, max_results: u32, page_token: &str, hidden: bool) -> String {
        let mut url = format!(
            "{}/{}/datasets?maxResults={max_results}",
            self.projects,
            escape_url_component(project_id)
        );
        append_parameter(&mut url, "pageToken", page_token);
        url = response_fields(url, "datasets(datasetReference(datasetId)),nextPageToken");
        // ADBC metadata includes hidden datasets unless `bigquery.skip_hidden_datasets` is set.
        // INFORMATION_SCHEMA cannot describe them, but `get_objects` and `get_statistics` use the
        // table metadata API, which can.
        if hidden {
            url.push_str("&all=true");
        }
        url
    }

    fn table_list_url(&self, dataset: DatasetId<'_>, page_token: &str) -> String {
        let mut url = format!("{}/tables?maxResults={METADATA_PAGE_SIZE}", self.dataset_url(dataset));
        append_parameter(&mut url, "pageToken", page_token);
        response_fields(url, "nextPageToken,tables(tableReference(datasetId,tableId),type)")
    }

    /// `datasets.patch` of an access list, guarded by `etag` as an `If-Match` precondition.
    ///
    /// The body replaces the whole list, so the precondition keeps a stale read from dropping
    /// entries added since. A header, because BigQuery ignores an `etag` in the request body.
    /// `action` names the change in every message ("authorize view v on BigQuery dataset p.d");
    /// `changed` replaces the service's 412 message.
    pub(crate) async fn patch_dataset_access(
        &self,
        operation: &Operation,
        dataset: DatasetId<'_>,
        etag: &str,
        body: Vec<u8>,
        action: &str,
        changed: &str,
    ) -> Result<()> {
        if etag.is_empty() {
            return Err(invalid_data(format!(
                "cannot {action}: BigQuery returned no ETag for the metadata precondition"
            )));
        }
        let url = response_fields(self.dataset_url(dataset), ETAG_FIELDS);
        let body = bytes::Bytes::from(body);
        let context = format!("failed to {action}");
        match self
            .send_with_retry(Some(operation), &url, Call::Patch { etag, body: &body })
            .await
        {
            Ok(_) => Ok(()),
            Err(MetadataError::Rejected(status, response)) => {
                Err(precondition_error(&context, status, &response, changed))
            }
            Err(failure) => Err(failure.into_error(&context)),
        }
    }

    /// Backs off before `round` + 1 of a read-modify-write the caller repeats itself.
    pub(crate) async fn back_off(&self, operation: &Operation, round: u32) -> Result<()> {
        let delay = self.delays.delay(RetryClass::Transient, round);
        cancellation::sleep(Some(operation), delay).await
    }

    /// The body of one successful `call`, resent after failures that say nothing about the
    /// resource (5xx, quota, transport, timeout), as the Go client's `runWithRetry` does. The last
    /// failure is returned whole.
    ///
    /// A call that is not [idempotent](Call::idempotent) is resent only after a rate-limit
    /// rejection, which applied nothing. BigQuery allows about five metadata updates per table or
    /// dataset every ten seconds, and dbt sends them back to back, such as one access-list patch
    /// per authorized view.
    async fn send_with_retry(
        &self,
        operation: Option<&Operation>,
        url: &str,
        call: Call<'_>,
    ) -> MetadataResult<bytes::Bytes> {
        let mut attempt = 1;
        let mut may_have_applied = false;
        loop {
            let request = match call {
                Call::Get => Request::get(url, ""),
                Call::Patch { etag, body } => Request::patch(url, etag, body.clone(), ""),
                Call::Create { body } => Request::post_json(url, body.clone(), ""),
            };
            let submission = submit(operation, &self.credentials, &self.http, request).await;
            may_have_applied |= submission.may_have_created();
            let (cause, class, failure) = match submission.answer {
                Ok((status, body)) if status.is_success() => return Ok(body),
                Ok((status, body)) => {
                    let (rendered, reason) = service_failure("", status, &body);
                    (
                        rendered.status,
                        retry_class(Some(status), reason.as_deref(), rendered.status),
                        MetadataError::Rejected(status, body),
                    )
                }
                Err(error) => (
                    error.status,
                    retry_class(None, None, error.status),
                    MetadataError::Failed {
                        error,
                        may_have_applied,
                    },
                ),
            };
            let resend = match class {
                RetryClass::Final => false,
                RetryClass::Transient => call.idempotent(),
                RetryClass::RateLimited => true,
            };
            if !resend || attempt == MAX_ATTEMPTS {
                return Err(failure);
            }
            diag!(
                Debug,
                "resending a BigQuery metadata request to {url} after attempt {attempt} ({cause:?})"
            );
            cancellation::sleep(operation, self.delays.delay(class, attempt))
                .await
                .map_err(|error| MetadataError::Failed {
                    error,
                    may_have_applied,
                })?;
            attempt += 1;
        }
    }

    /// `tables.get`, asking BigQuery for exactly the fields `view`'s consumer reads.
    pub(crate) async fn get_table(
        &self,
        operation: Option<&Operation>,
        table: TableId<'_>,
        view: TableView,
    ) -> MetadataResult<Table> {
        let url = self.table_get_url(table, view);
        let body = self.send_with_retry(operation, &url, Call::Get).await?;
        Ok(Table::decode(&body)?)
    }

    /// A table listing reports the canonical project ID even when requested with a project
    /// number; `tables.get` and `datasets.get` echo the number instead. One table suffices, and
    /// the caller handles an empty dataset or a missing project reference without guessing.
    pub(crate) async fn get_dataset_project(
        &self,
        operation: Option<&Operation>,
        dataset: DatasetId<'_>,
    ) -> MetadataResult<Option<String>> {
        let url = response_fields(
            format!("{}/tables?maxResults=1", self.dataset_url(dataset)),
            "tables(tableReference(projectId))",
        );
        let body = self.send_with_retry(operation, &url, Call::Get).await?;
        let page = Page::decode(&body, "BigQuery table listing", "tables", |document| {
            Ok(document
                .value::<TableReference>("tableReference")?
                .map(|reference| reference.project_id))
        })?;
        Ok(page.items.into_iter().next().flatten())
    }

    /// `tables.insert` of an empty table with `schema`, resent only after a rate-limit
    /// rejection. The response is ignored.
    pub(crate) async fn insert_table(
        &self,
        operation: Option<&Operation>,
        table: TableId<'_>,
        schema: &TableSchema,
    ) -> MetadataResult<()> {
        let tables = format!("{}/tables", self.dataset_url(table.dataset()));
        let url = response_fields(tables, ETAG_FIELDS);
        let definition = TableDefinition {
            table_reference: Some(table),
            schema,
        };
        let body = encode_json(&definition, "the BigQuery table definition")?.into();
        self.send_with_retry(operation, &url, Call::Create { body: &body })
            .await
            .map(|_| ())
    }

    /// `tables.patch` of the table schema alone, sent blind: see the caller for why it carries no
    /// `If-Match`.
    pub(crate) async fn patch_table_schema(
        &self,
        operation: Option<&Operation>,
        table: TableId<'_>,
        schema: &TableSchema,
    ) -> MetadataResult<()> {
        let definition = TableDefinition {
            table_reference: None,
            schema,
        };
        let body = encode_json(&definition, "the BigQuery column metadata")?;
        self.patch_table(operation, table, body).await
    }

    /// `tables.patch` of the table description alone, sent blind: see the caller for why it
    /// carries no `If-Match`.
    pub(crate) async fn patch_table_description(
        &self,
        operation: Option<&Operation>,
        table: TableId<'_>,
        description: &str,
    ) -> MetadataResult<()> {
        let description = TableDescription { description };
        let body = encode_json(&description, "the BigQuery table description")?;
        self.patch_table(operation, table, body).await
    }

    /// One `tables.patch` without a precondition, resent like a read, with the last rejection
    /// handed back whole. See [`Self::send_with_retry`].
    async fn patch_table(
        &self,
        operation: Option<&Operation>,
        table: TableId<'_>,
        body: Vec<u8>,
    ) -> MetadataResult<()> {
        let url = response_fields(self.table_url(table), ETAG_FIELDS);
        let body = body.into();
        self.send_with_retry(operation, &url, Call::Patch { etag: "", body: &body })
            .await
            .map(|_| ())
    }

    /// One page of `datasets.list`, continuing `page_token` when the caller has one.
    ///
    /// `max_results` bounds the page; the current-catalog check asks for one dataset to prove the
    /// project is readable. `hidden` includes the datasets whose names start with an underscore.
    pub(crate) async fn list_datasets(
        &self,
        operation: Option<&Operation>,
        project_id: &str,
        max_results: u32,
        page_token: &str,
        hidden: bool,
    ) -> MetadataResult<Page<String>> {
        let url = self.dataset_list_url(project_id, max_results, page_token, hidden);
        let body = self.send_with_retry(operation, &url, Call::Get).await?;
        Page::decode(&body, "BigQuery dataset listing", "datasets", |entry| {
            Ok(entry
                .value::<DatasetReference>("datasetReference")?
                .map_or_default(|reference| reference.dataset_id))
        })
        .map_err(MetadataError::from)
    }

    /// One page of `tables.list`, continuing `page_token` when the caller has one.
    pub(crate) async fn list_tables(
        &self,
        operation: Option<&Operation>,
        dataset: DatasetId<'_>,
        page_token: &str,
    ) -> MetadataResult<Page<ListedTable>> {
        let url = self.table_list_url(dataset, page_token);
        let body = self.send_with_retry(operation, &url, Call::Get).await?;
        Page::decode(&body, "BigQuery table listing", "tables", |entry| {
            Ok(ListedTable {
                reference: entry.value("tableReference")?,
                table_type: entry.value_or_default("type")?,
            })
        })
        .map_err(MetadataError::from)
    }

    /// `datasets.get`, which proves that the named dataset exists and is readable.
    ///
    /// Returns the `datasetReference.datasetId` BigQuery resolved the name to, which differs from
    /// the request only in case, in a case-insensitive dataset; empty if the response omits it.
    pub(crate) async fn get_dataset(
        &self,
        operation: Option<&Operation>,
        dataset: DatasetId<'_>,
    ) -> MetadataResult<String> {
        let url = response_fields(self.dataset_url(dataset), "datasetReference(datasetId)");
        let body = self.send_with_retry(operation, &url, Call::Get).await?;
        let reference =
            Document::decode(&body, "BigQuery dataset metadata")?.value::<DatasetReference>("datasetReference")?;
        Ok(reference.map_or_default(|reference| reference.dataset_id))
    }

    /// `datasets.get` of the dataset's location, such as `US` or `asia-northeast1`.
    pub(crate) async fn get_dataset_location(
        &self,
        operation: Option<&Operation>,
        dataset: DatasetId<'_>,
    ) -> MetadataResult<String> {
        let url = response_fields(self.dataset_url(dataset), "location");
        let body = self.send_with_retry(operation, &url, Call::Get).await?;
        let location = Document::decode(&body, "BigQuery dataset metadata")?.value_or_default::<String>("location")?;
        if location.is_empty() {
            return Err(invalid_data("BigQuery returned dataset metadata without a location").into());
        }
        Ok(location)
    }

    /// `datasets.get` for the access-list read half of a guarded read-modify-write.
    pub(crate) async fn get_dataset_access(
        &self,
        operation: Option<&Operation>,
        dataset: DatasetId<'_>,
    ) -> MetadataResult<Dataset> {
        let url = response_fields(self.dataset_url(dataset), "access,etag");
        let body = self.send_with_retry(operation, &url, Call::Get).await?;
        Ok(Dataset::decode(&body)?)
    }
}

/// `url`, asking for a partial response with only `fields`.
fn response_fields(mut url: String, fields: &str) -> String {
    append_parameter(&mut url, "fields", fields);
    url
}

/// The page both metadata walks ask `datasets.list` and `tables.list` for.
///
/// Without `maxResults` the service picks the page size, and each listing walk is sequential. The
/// discovery document sets no maximum on either method; 1000 keeps a large dataset or project to
/// a few requests.
pub(crate) const METADATA_PAGE_SIZE: u32 = 1_000;

/// The `tables.insert` and `tables.patch` request bodies: a schema, and for a creation the
/// reference naming the table to create.
///
/// A struct rather than `serde_json::json!`, which would build a `Value` tree and link a second
/// serializer for `TableSchema` and everything under it.
#[derive(Debug, serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct TableDefinition<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    table_reference: Option<TableId<'a>>,
    schema: &'a TableSchema,
}

/// The `tables.patch` body that sets the description and nothing else.
#[derive(serde::Serialize)]
struct TableDescription<'a> {
    description: &'a str,
}

#[cfg(test)]
mod tests;
