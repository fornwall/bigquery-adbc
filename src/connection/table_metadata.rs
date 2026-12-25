//! The dataset and table walk behind `get_objects` and `get_statistics`: `datasets.list`, then
//! `tables.list` and the `tables.get` describe requests, fanned out across every dataset at once.

use std::fmt::Arguments;

use adbc_core::error::{Error, Result, Status};
use adbc_core::options::ObjectDepth;
use futures_util::stream::{self, StreamExt as _, TryStreamExt as _};
use reqwest::StatusCode;
use tokio::sync::Semaphore;

use super::BigQueryConnection;
use crate::cancellation::Operation;
use crate::connection::info::{MATERIALIZED_VIEW, TABLE, TABLE_TYPES};
use crate::connection::sql_pattern::SqlPattern;
use crate::diag::diag;
use crate::error::{failure_reason, invalid_data};
use crate::identifiers::ProjectIdentifier;
use crate::rest::client::RestClient;
use crate::rest::metadata::{DatasetId, METADATA_PAGE_SIZE, Table, TableId, TableView};
use crate::rest::rejection::reason_message;
use crate::rest::retry::RequestFailure;

/// The metadata requests one walk keeps in flight, across all of its datasets.
///
/// Shared rather than per dataset: listing many small datasets is bound by round trips.
const TABLE_METADATA_CONCURRENCY: usize = 16;

/// The hidden objects the walks leave out, from `bigquery.skip_hidden_datasets` and
/// `bigquery.skip_query_result_tables`. A database's value is each new connection's default.
///
/// Both skip an object before any request about it: a listing of a busy project otherwise spends a
/// `tables.get` on every cached query result, most of them other users' and refused.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct HiddenObjects {
    pub(crate) skip_hidden_datasets: bool,
    pub(crate) skip_query_result_tables: bool,
}

impl HiddenObjects {
    /// Whether `dataset_id` is left out: BigQuery hides a dataset whose name starts with an
    /// underscore, and lists it only when `datasets.list` sends `all=true`.
    pub(super) fn hides_dataset(self, dataset_id: &str) -> bool {
        self.skip_hidden_datasets && dataset_id.starts_with('_')
    }

    /// Whether `table_id` is a cached query result that is left out. BigQuery names those tables
    /// `anon…` and keeps them in hidden datasets named `_` and 40 lowercase hex digits. A table in
    /// any other dataset, including a user's own hidden one, is kept.
    pub(super) fn hides_table(self, dataset_id: &str, table_id: &str) -> bool {
        self.skip_query_result_tables
            && table_id.starts_with("anon")
            && dataset_id
                .strip_prefix('_')
                .is_some_and(|hex| hex.len() == 40 && hex.bytes().all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f')))
    }
}

/// What one `get_objects` or `get_statistics` call lists.
#[derive(Clone, Copy)]
pub(super) struct Listing<'a> {
    pub(super) depth: ObjectDepth,
    pub(super) catalog: Option<SqlPattern<'a>>,
    pub(super) db_schema: Option<SqlPattern<'a>>,
    pub(super) table_name: Option<SqlPattern<'a>>,
    /// As [`TABLE_TYPES`] spells them.
    pub(super) table_types: Option<&'a [&'a str]>,
    /// The projection each table is described with, or `None` to report its listing entry alone.
    pub(super) describe: Option<TableView>,
}

impl<'a> Listing<'a> {
    fn exact_dataset(&self) -> Option<&'a str> {
        self.db_schema?.exact()
    }

    fn exact_table(&self) -> Option<&'a str> {
        self.table_name?.exact()
    }

    fn keeps_type(&self, table_type: &str) -> bool {
        self.table_types.is_none_or(|types| types.contains(&table_type))
    }
}

/// The one catalog a listing found, with its datasets sorted by name, or `None` at catalog depth.
pub(super) struct ScannedCatalog {
    pub(super) name: ProjectIdentifier,
    pub(super) db_schemas: Option<Vec<ScannedSchema>>,
}

/// A dataset, with its tables sorted by name, or `None` at schema depth.
pub(super) struct ScannedSchema {
    pub(super) name: String,
    pub(super) tables: Option<Vec<ScannedTable>>,
}

pub(super) struct ScannedTable {
    pub(super) name: String,
    /// One of [`TABLE_TYPES`].
    pub(super) table_type: &'static str,
    /// The `tables.get` answer, present exactly when the listing describes tables. Boxed because it
    /// is large and most listings have none.
    pub(super) metadata: Option<Box<Table>>,
}

/// What a walk found in one dataset.
enum DatasetScan {
    Tables {
        tables: Vec<ScannedTable>,
        /// The dataset's ID as the first table BigQuery listed or described named it (see
        /// [`resolved_name`]). `None` if there was none, which leaves open whether the dataset
        /// exists.
        dataset_id: Option<String>,
    },
    /// The dataset does not exist, or was dropped after it was listed.
    Missing,
    /// The principal may see the dataset but not list its tables. It is left out, since an empty
    /// table list would claim it has none.
    Unlistable,
}

/// The tokens of a listing's pages so far, the last of which asks for the current page.
#[derive(Default)]
struct PageTokens(Vec<String>);

impl PageTokens {
    fn current(&self) -> &str {
        self.0.last().map_or("", String::as_str)
    }

    /// Whether `token` leads to another page. A repeated one is refused, since it would loop forever
    /// while the result grows without bound.
    fn advance(&mut self, token: String, subject: Arguments<'_>) -> Result<bool> {
        if token.is_empty() {
            return Ok(false);
        }
        if self.0.contains(&token) {
            return Err(invalid_data(format!(
                "BigQuery repeated a page token while listing {subject}"
            )));
        }
        self.0.push(token);
        Ok(true)
    }
}

impl BigQueryConnection {
    /// The catalog `listing` covers, or `None` if it covers none.
    ///
    /// A filter without wildcards can name any project. Any other considers only the current
    /// catalog: discovering projects needs the Resource Manager API.
    pub(super) fn list(&self, operation: &Operation, listing: Listing<'_>) -> Result<Option<ScannedCatalog>> {
        let namespace = &self.context.namespace;
        let current = namespace
            .catalog
            .as_ref()
            .filter(|name| listing.catalog.is_none_or(|pattern| pattern.matches(name)));
        let named = || ProjectIdentifier::try_new(listing.catalog?.exact()?);
        let Some(project_id) = current.cloned().or_else(named) else {
            return Ok(None);
        };
        if current.is_some() && listing.depth == ObjectDepth::Catalogs {
            return Ok(Some(ScannedCatalog {
                name: project_id,
                db_schemas: None,
            }));
        }
        let walk = TableWalk {
            client: self.rest_client()?,
            operation,
            permits: Semaphore::new(TABLE_METADATA_CONCURRENCY),
            hidden: self.hidden_objects,
            project_id: &project_id,
            listing,
        };
        self.context.runtime.block_on(walk.catalog(current.is_some()))
    }
}

/// One [`Listing`] of the project `project_id`.
struct TableWalk<'a> {
    client: &'a RestClient,
    operation: &'a Operation,
    /// Held by each table request, across all datasets.
    permits: Semaphore,
    hidden: HiddenObjects,
    project_id: &'a ProjectIdentifier,
    listing: Listing<'a>,
}

impl TableWalk<'_> {
    /// The catalog, or `None` if it does not exist, which the current one is not asked about.
    ///
    /// Another project is probed only if the walk cannot have proved that it exists. A dataset
    /// listing that succeeds, or any dataset found, proves it. A lookup of one dataset does not:
    /// BigQuery answers 404 for a missing project as for a missing dataset, and 400 for a malformed
    /// project ID (verified live).
    async fn catalog(&self, current: bool) -> Result<Option<ScannedCatalog>> {
        let catalog = |db_schemas| ScannedCatalog {
            name: self.project_id.clone(),
            db_schemas,
        };
        if self.listing.depth == ObjectDepth::Catalogs {
            return Ok(self.catalog_exists().await?.then(|| catalog(None)));
        }
        let scanned = self.db_schemas().await;
        let unproved = match &scanned {
            Ok(db_schemas) => db_schemas.is_empty() && self.listing.exact_dataset().is_some(),
            Err(failure) => matches!(failure.status, Status::NotFound | Status::InvalidArguments),
        };
        if unproved && !current {
            match self.catalog_exists().await {
                Ok(true) => {}
                Ok(false) => return Ok(None),
                // The walk's own failure is the one to report.
                Err(failure) => return Err(scanned.err().unwrap_or(failure)),
            }
        }
        Ok(Some(catalog(Some(scanned?))))
    }

    /// Whether a one-item dataset listing finds the project. It does not if BigQuery answers that it
    /// is missing or that its name cannot be a project ID.
    async fn catalog_exists(&self) -> Result<bool> {
        let project_id = self.project_id;
        match self.client.list_datasets(self.operation, project_id, 1, "", true).await {
            Ok(_) => Ok(true),
            Err(source) if source.is_not_found() || source.is_invalid_project() => Ok(false),
            Err(source) => {
                Err(source.into_error(&format!("failed to validate the BigQuery catalog filter {project_id}")))
            }
        }
    }

    async fn db_schemas(&self) -> Result<Vec<ScannedSchema>> {
        if let Some(dataset_id) = self.listing.exact_dataset() {
            if dataset_id.is_empty() || self.hidden.hides_dataset(dataset_id) {
                return Ok(Vec::new());
            }
            return Ok(self.exact_db_schema(dataset_id).await?.into_iter().collect());
        }
        let found: Vec<_> = stream::iter(self.listed_datasets().await?)
            .map(async |name| {
                let tables = if self.listing.depth == ObjectDepth::Schemas {
                    None
                } else if let DatasetScan::Tables { tables, .. } = self.tables(&name).await? {
                    Some(tables)
                } else {
                    return Ok::<_, Error>(None);
                };
                Ok(Some(ScannedSchema { name, tables }))
            })
            .buffer_unordered(TABLE_METADATA_CONCURRENCY)
            .try_collect()
            .await?;
        let mut db_schemas: Vec<_> = found.into_iter().flatten().collect();
        db_schemas.sort_unstable_by(|left, right| left.name.cmp(&right.name));
        Ok(db_schemas)
    }

    /// The one dataset the filter names, if it exists. Its tables come first, since any of them
    /// proves that the dataset exists and names it as BigQuery resolved the filter. Only without one
    /// is a `datasets.get` spent.
    async fn exact_db_schema(&self, dataset_id: &str) -> Result<Option<ScannedSchema>> {
        let mut listable = true;
        let tables = if self.listing.depth == ObjectDepth::Schemas {
            None
        } else {
            match self.tables(dataset_id).await? {
                DatasetScan::Tables {
                    tables,
                    dataset_id: Some(name),
                } => {
                    return Ok(Some(ScannedSchema {
                        name,
                        tables: Some(tables),
                    }));
                }
                DatasetScan::Missing => return Ok(None),
                DatasetScan::Tables { .. } => {}
                // The lookup below still runs, so that a refusal naming the dataset is reported.
                DatasetScan::Unlistable => listable = false,
            }
            Some(Vec::new())
        };
        let dataset = DatasetId {
            project_id: self.project_id,
            dataset_id,
        };
        match self.client.get_dataset(self.operation, dataset).await {
            Ok(reported) => Ok(listable.then(|| ScannedSchema {
                name: resolved_name(reported, dataset_id),
                tables,
            })),
            Err(source) if source.is_not_found() => Ok(None),
            Err(source) => Err(source.into_error(&format!("failed to get BigQuery dataset {dataset}"))),
        }
    }

    /// The datasets the filter matches, without those in a location that BigQuery cannot reach. Only
    /// the log names the location, since an error would let one outage end every listing.
    async fn listed_datasets(&self) -> Result<Vec<String>> {
        let project_id = self.project_id;
        let mut datasets = Vec::new();
        let mut unreachable = Vec::new();
        let mut tokens = PageTokens::default();
        loop {
            let page = self
                .client
                .list_datasets(
                    self.operation,
                    project_id,
                    METADATA_PAGE_SIZE,
                    tokens.current(),
                    !self.hidden.skip_hidden_datasets,
                )
                .await
                .map_err(|source| {
                    source.into_error(&format!("failed to list BigQuery datasets in project {project_id}"))
                })?;
            for dataset in page.datasets {
                let name = dataset.reference.dataset_id;
                if name.is_empty() {
                    return Err(invalid_data(format!(
                        "BigQuery returned a dataset without an ID while listing project {project_id}"
                    )));
                }
                // Without `all=true` BigQuery leaves hidden datasets out; the check keeps the rule
                // independent of that.
                if !self.hidden.hides_dataset(&name)
                    && self.listing.db_schema.is_none_or(|pattern| pattern.matches(&name))
                {
                    datasets.push(name);
                }
            }
            for location in page.unreachable {
                if !unreachable.contains(&location) {
                    unreachable.push(location);
                }
            }
            if !tokens.advance(page.next_page_token, format_args!("datasets in project {project_id}"))? {
                break;
            }
        }
        if !unreachable.is_empty() {
            diag!(
                Warn,
                "a listing of BigQuery project {project_id} lacks the datasets in {}, which could not be reached",
                unreachable.join(", ")
            );
        }
        Ok(datasets)
    }

    /// The tables of one dataset. An exact name is one `tables.get`; otherwise each table listed is
    /// described, if the listing describes tables.
    async fn tables(&self, dataset_id: &str) -> Result<DatasetScan> {
        let exact_table = self.listing.exact_table();
        // What can match no table sends nothing. BigQuery rejects an empty table ID, and a table ID
        // cannot contain `$` or `@`, which `tables.get` resolves as a partition or snapshot
        // decorator of another table.
        let matches_nothing = self.listing.table_types.is_some_and(<[_]>::is_empty)
            || exact_table.is_some_and(|table_id| {
                table_id.is_empty() || table_id.contains(['$', '@']) || self.hidden.hides_table(dataset_id, table_id)
            });
        if matches_nothing {
            return Ok(DatasetScan::Tables {
                tables: Vec::new(),
                dataset_id: None,
            });
        }
        if let Some(table_id) = exact_table {
            let (table, dataset_id) = self.describe(dataset_id, table_id, TABLE).await?.unzip();
            return Ok(self.kept_tables(table.into_iter().collect(), dataset_id));
        }
        let dataset = DatasetId {
            project_id: self.project_id,
            dataset_id,
        };
        let mut tables = Vec::new();
        let mut resolved_dataset_id = None;
        let mut tokens = PageTokens::default();
        loop {
            let page = {
                let _permit = self.permits.acquire().await;
                self.client.list_tables(self.operation, dataset, tokens.current()).await
            };
            let page = match page {
                Ok(page) => page,
                // Only an exact filter can supply a name that cannot be a dataset ID.
                Err(source)
                    if source.is_not_found() || (tokens.current().is_empty() && rejected_as_invalid(&source)) =>
                {
                    return Ok(DatasetScan::Missing);
                }
                Err(source) => {
                    skip_unreadable(source, &format!("failed to list BigQuery tables in {dataset}"))?;
                    return Ok(DatasetScan::Unlistable);
                }
            };
            for table in page.tables {
                let reference = table.reference.unwrap_or_default();
                let name = reference.table_id;
                if name.is_empty() {
                    return Err(invalid_data(format!(
                        "BigQuery returned a table without an ID while listing {dataset}"
                    )));
                }
                resolved_dataset_id.get_or_insert_with(|| resolved_name(reference.dataset_id, dataset_id));
                let table_type = reported_table_type(&table.table_type);
                if !self.hidden.hides_table(dataset_id, &name)
                    && self.listing.table_name.is_none_or(|pattern| pattern.matches(&name))
                    && self.listing.keeps_type(table_type)
                {
                    tables.push(ScannedTable {
                        name,
                        table_type,
                        metadata: None,
                    });
                }
            }
            if !tokens.advance(page.next_page_token, format_args!("tables in {dataset}"))? {
                break;
            }
        }
        if self.listing.describe.is_some() {
            let described: Vec<_> = stream::iter(tables)
                .map(async |table| self.describe(dataset_id, &table.name, table.table_type).await)
                .buffer_unordered(TABLE_METADATA_CONCURRENCY)
                .try_collect()
                .await?;
            tables = described.into_iter().flatten().map(|(table, _)| table).collect();
        }
        Ok(self.kept_tables(tables, resolved_dataset_id))
    }

    /// Filters by type once more, because a table may have been replaced since it was listed.
    fn kept_tables(&self, mut tables: Vec<ScannedTable>, dataset_id: Option<String>) -> DatasetScan {
        tables.retain(|table| self.listing.keeps_type(table.table_type));
        tables.sort_unstable_by(|left, right| left.name.cmp(&right.name));
        DatasetScan::Tables { tables, dataset_id }
    }

    /// The `tables.get` of one table, beside the ID of its dataset, or `None` if there is nothing to
    /// report about it. `listed_type` stands in for a type BigQuery omits.
    async fn describe(
        &self,
        dataset_id: &str,
        table_id: &str,
        listed_type: &'static str,
    ) -> Result<Option<(ScannedTable, String)>> {
        let _permit = self.permits.acquire().await;
        let table = TableId {
            project_id: self.project_id,
            dataset_id,
            table_id,
        };
        let view = self.listing.describe.unwrap_or(TableView::Type);
        let mut metadata = match self.client.get_table(self.operation, table, view).await {
            Ok(metadata) => Box::new(metadata),
            // A filter can name what cannot be a table ID, which matches no table.
            Err(source) if self.listing.exact_table().is_some() && rejected_as_invalid(&source) => return Ok(None),
            Err(source) => {
                skip_unreadable(source, &format!("failed to get BigQuery table metadata for {table}"))?;
                return Ok(None);
            }
        };
        let reference = metadata.table_reference.take().unwrap_or_default();
        let table = ScannedTable {
            name: resolved_name(reference.table_id, table_id),
            table_type: if metadata.table_type.is_empty() {
                listed_type
            } else {
                reported_table_type(&metadata.table_type)
            },
            metadata: self.listing.describe.map(|_| metadata),
        };
        Ok(Some((table, resolved_name(reference.dataset_id, dataset_id))))
    }
}

/// Whether BigQuery answered 400 `invalid` rather than 404, as it does for a name that cannot be an
/// object ID. Other 400s are requests the driver got wrong.
fn rejected_as_invalid(source: &RequestFailure) -> bool {
    source
        .answered(StatusCode::BAD_REQUEST)
        .is_some_and(|body| reason_message(body, "invalid").is_some())
}

/// The ID BigQuery reported for an object, or the requested one when the response named none. The
/// two differ only in case, in a dataset created with `isCaseInsensitive`.
fn resolved_name(reported: String, requested: &str) -> String {
    if reported.is_empty() {
        requested.to_owned()
    } else {
        reported
    }
}

/// `Ok(())` if a failed request for one listed object means only that there is nothing to report: a
/// 404, since the object may have vanished after it was listed, or an access denial. Any other
/// failure is returned.
///
/// A listing meets objects the principal may not read: other users' anonymous result tables, and
/// datasets whose tables a custom role without `bigquery.tables.list` cannot enumerate. HTTP 403 also
/// covers quota, billing and service restrictions, so only an `accessDenied` reason, or none, hides
/// an object.
fn skip_unreadable(source: RequestFailure, context: &str) -> Result<()> {
    let denied = source.answered(StatusCode::FORBIDDEN).is_some()
        && failure_reason(&source.error).is_none_or(|reason| reason == "accessDenied");
    if source.is_not_found() || denied {
        return Ok(());
    }
    Err(source.into_error(context))
}

/// The error for a failed `tables.get` that names what the caller asked for.
///
/// dbt 2.0 detects a missing relation by the text `404 Not Found:` (`is_bigquery_not_found_error` in
/// `crates/dbt-adapter/src/metadata/bigquery/mod.rs`), not by the ADBC status. The service's own
/// account and status still follow.
pub(super) fn table_metadata_error(table: TableId<'_>, source: RequestFailure) -> Error {
    let context = format!("failed to get BigQuery table metadata for {table}");
    if source.is_not_found() {
        return source.into_error(&format!("{context}: 404 Not Found"));
    }
    // An invalid dataset or table ID, or a partition decorator on an unpartitioned table (verified
    // live). ADBC treats an invalid object name as a missing object.
    if rejected_as_invalid(&source) {
        let context = format!("{context}: 404 Not Found: BigQuery rejected the dataset or table ID");
        return Error {
            status: Status::NotFound,
            ..source.into_error(&context)
        };
    }
    source.into_error(&context)
}

/// `name` as [`TABLE_TYPES`] spells it, if it is the REST API's name for a materialized view, which
/// earlier releases of this driver reported, or the `INFORMATION_SCHEMA.TABLES` name for a table. The
/// Go driver accepts both as filters. Other names are unchanged.
pub(super) fn table_type_name(name: &str) -> &str {
    match name {
        "BASE TABLE" => TABLE,
        "MATERIALIZED_VIEW" => MATERIALIZED_VIEW,
        name => name,
    }
}

/// The [`TABLE_TYPES`] entry for a table's REST type.
///
/// An omitted type, or one the REST API added later, is `TABLE`, which keeps the relation listed:
/// dbt 2.0's `RelationType::from_adapter_type` (`crates/dbt-schemas/src/dbt_types.rs`) panics on an
/// unknown BigQuery type.
pub(super) fn reported_table_type(rest_type: &str) -> &'static str {
    let name = table_type_name(rest_type);
    if let Some(known) = TABLE_TYPES.into_iter().find(|known| *known == name) {
        return known;
    }
    if !name.is_empty() {
        diag!(
            Debug,
            "BigQuery reported the unknown table type {name:?}; reporting it as TABLE"
        );
    }
    TABLE
}
