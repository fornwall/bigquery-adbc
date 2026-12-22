//! The table and dataset requests.
//!
//! [`document`] decodes the responses.

use adbc_core::error::Result;
use reqwest::StatusCode;

use super::model::{DatasetReference, TableReference, TableSchema};
use crate::cancellation::Operation;
use crate::error::invalid_data;
use crate::rest::client::RestClient;
use crate::rest::json::encode_json;
use crate::rest::rejection::{reason_message, service_message};
use crate::rest::request::Request;
use crate::rest::retry::{RequestFailure, RetryClass};
use crate::rest::{append_parameter, escape_url_component};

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

impl RequestFailure {
    /// Whether the service answered that the named object does not exist.
    pub(crate) fn is_not_found(&self) -> bool {
        self.answered(StatusCode::NOT_FOUND).is_some()
    }

    /// Whether `datasets.get` answered that the dataset is missing. A missing project is a 404
    /// with the same `notFound` reason, so only the message tells the two apart.
    pub(crate) fn is_missing_dataset(&self) -> bool {
        self.answered(StatusCode::NOT_FOUND)
            .and_then(|body| service_message(body))
            .is_some_and(|message| message.starts_with("Not found: Dataset"))
    }

    /// BigQuery rejects an invalid project spelling with 400 rather than 404. Such a catalog
    /// filter matches nothing; unrelated request errors must still reach the caller.
    pub(crate) fn is_invalid_project(&self) -> bool {
        self.answered(StatusCode::BAD_REQUEST)
            .and_then(|body| reason_message(body, "invalid"))
            .is_some_and(|message| message.starts_with("Invalid project ID "))
    }
}

type MetadataResult<T> = std::result::Result<T, RequestFailure>;

/// BigQuery's datasets and tables.
impl RestClient {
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
        let patched = self
            .write(operation, &|| Request::patch(&url, etag, body.clone(), ""))
            .await;
        patched.map_err(|mut failure| {
            // The resource changed between the read and the write: say what to do about that.
            if failure.answered(StatusCode::PRECONDITION_FAILED).is_some() {
                changed.clone_into(&mut failure.error.message);
            }
            failure.into_error(&format!("failed to {action}"))
        })
    }

    /// Backs off before `round` + 1 of a read-modify-write the caller repeats itself.
    pub(crate) async fn back_off(&self, operation: &Operation, round: u32) -> Result<()> {
        let delay = self.timing.service.delay(RetryClass::Transient, round);
        operation.sleep(delay).await
    }

    async fn read(&self, operation: &Operation, url: &str) -> MetadataResult<bytes::Bytes> {
        self.call(operation, &|| Request::get(url, ""), self.timing.service)
            .await
    }

    async fn write<'r>(&self, operation: &Operation, request: &(dyn Fn() -> Request<'r> + Sync)) -> MetadataResult<()> {
        self.call(operation, request, self.timing.service).await.map(|_| ())
    }

    /// `tables.get`, asking BigQuery for exactly the fields `view`'s consumer reads.
    pub(crate) async fn get_table(
        &self,
        operation: &Operation,
        table: TableId<'_>,
        view: TableView,
    ) -> MetadataResult<Table> {
        let url = self.table_get_url(table, view);
        let body = self.read(operation, &url).await?;
        Ok(Table::decode(&body)?)
    }

    /// A table listing reports the canonical project ID even when requested with a project
    /// number; `tables.get` and `datasets.get` echo the number instead. One table suffices, and
    /// the caller handles an empty dataset or a missing project reference without guessing.
    pub(crate) async fn get_dataset_project(
        &self,
        operation: &Operation,
        dataset: DatasetId<'_>,
    ) -> MetadataResult<Option<String>> {
        let url = response_fields(
            format!("{}/tables?maxResults=1", self.dataset_url(dataset)),
            "tables(tableReference(projectId))",
        );
        let body = self.read(operation, &url).await?;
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
        operation: &Operation,
        table: TableId<'_>,
        schema: &TableSchema,
    ) -> MetadataResult<()> {
        let tables = format!("{}/tables", self.dataset_url(table.dataset()));
        let url = response_fields(tables, ETAG_FIELDS);
        let definition = TableDefinition {
            table_reference: Some(table),
            schema,
        };
        let body = bytes::Bytes::from(encode_json(&definition, "the BigQuery table definition")?);
        self.write(operation, &|| Request::post_json(&url, body.clone(), ""))
            .await
    }

    /// `tables.patch` of the table schema alone, sent blind: see the caller for why it carries no
    /// `If-Match`.
    pub(crate) async fn patch_table_schema(
        &self,
        operation: &Operation,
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
        operation: &Operation,
        table: TableId<'_>,
        description: &str,
    ) -> MetadataResult<()> {
        let description = TableDescription { description };
        let body = encode_json(&description, "the BigQuery table description")?;
        self.patch_table(operation, table, body).await
    }

    /// One `tables.patch` without a precondition, resent like a read.
    async fn patch_table(&self, operation: &Operation, table: TableId<'_>, body: Vec<u8>) -> MetadataResult<()> {
        let url = response_fields(self.table_url(table), ETAG_FIELDS);
        let body = bytes::Bytes::from(body);
        self.write(operation, &|| Request::patch(&url, "", body.clone(), ""))
            .await
    }

    /// One page of `datasets.list`, continuing `page_token` when the caller has one.
    ///
    /// `max_results` bounds the page; the current-catalog check asks for one dataset to prove the
    /// project is readable. `hidden` includes the datasets whose names start with an underscore.
    pub(crate) async fn list_datasets(
        &self,
        operation: &Operation,
        project_id: &str,
        max_results: u32,
        page_token: &str,
        hidden: bool,
    ) -> MetadataResult<Page<String>> {
        let url = self.dataset_list_url(project_id, max_results, page_token, hidden);
        let body = self.read(operation, &url).await?;
        Page::decode(&body, "BigQuery dataset listing", "datasets", |entry| {
            Ok(entry
                .value::<DatasetReference>("datasetReference")?
                .map_or_default(|reference| reference.dataset_id))
        })
        .map_err(RequestFailure::from)
    }

    /// One page of `tables.list`, continuing `page_token` when the caller has one.
    pub(crate) async fn list_tables(
        &self,
        operation: &Operation,
        dataset: DatasetId<'_>,
        page_token: &str,
    ) -> MetadataResult<Page<ListedTable>> {
        let url = self.table_list_url(dataset, page_token);
        let body = self.read(operation, &url).await?;
        Page::decode(&body, "BigQuery table listing", "tables", |entry| {
            Ok(ListedTable {
                reference: entry.value("tableReference")?,
                table_type: entry.value_or_default("type")?,
            })
        })
        .map_err(RequestFailure::from)
    }

    /// `datasets.get`, which proves that the named dataset exists and is readable.
    ///
    /// Returns the `datasetReference.datasetId` BigQuery resolved the name to, which differs from
    /// the request only in case, in a case-insensitive dataset; empty if the response omits it.
    pub(crate) async fn get_dataset(&self, operation: &Operation, dataset: DatasetId<'_>) -> MetadataResult<String> {
        let url = response_fields(self.dataset_url(dataset), "datasetReference(datasetId)");
        let body = self.read(operation, &url).await?;
        let reference =
            Document::decode(&body, "BigQuery dataset metadata")?.value::<DatasetReference>("datasetReference")?;
        Ok(reference.map_or_default(|reference| reference.dataset_id))
    }

    /// `datasets.get` of the dataset's location, such as `US` or `asia-northeast1`.
    pub(crate) async fn get_dataset_location(
        &self,
        operation: &Operation,
        dataset: DatasetId<'_>,
    ) -> MetadataResult<String> {
        let url = response_fields(self.dataset_url(dataset), "location");
        let body = self.read(operation, &url).await?;
        let location = Document::decode(&body, "BigQuery dataset metadata")?.value_or_default::<String>("location")?;
        if location.is_empty() {
            return Err(invalid_data("BigQuery returned dataset metadata without a location").into());
        }
        Ok(location)
    }

    /// `datasets.get` for the access-list read half of a guarded read-modify-write.
    pub(crate) async fn get_dataset_access(
        &self,
        operation: &Operation,
        dataset: DatasetId<'_>,
    ) -> MetadataResult<Dataset> {
        let url = response_fields(self.dataset_url(dataset), "access,etag");
        let body = self.read(operation, &url).await?;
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
