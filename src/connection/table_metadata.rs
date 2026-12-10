//! The dataset and table walks behind `get_objects` and `get_statistics`: `datasets.list`, then
//! `tables.list` and the `tables.get` describe requests, fanned out across every dataset at once.

use std::collections::HashSet;

use adbc_core::error::{Result, Status};
use futures_util::stream::{self, StreamExt as _, TryStreamExt as _};
use tokio::sync::Semaphore;

use super::BigQueryConnection;
use crate::cancellation::Operation;
use crate::connection::info::{EXTERNAL, MATERIALIZED_VIEW, SNAPSHOT, TABLE, TABLE_TYPES, VIEW};
use crate::connection::sql_pattern::SqlPattern;
use crate::diag::diag;
use crate::error::invalid_data;
use crate::identifiers::ProjectIdentifier;
use crate::rest::metadata::{DatasetId, METADATA_PAGE_SIZE, MetadataClient, MetadataError, Table, TableId, TableView};
use crate::rest::model::TableReference;
use crate::rest::rejection::{service_error, service_failure};

/// The metadata requests one scan keeps in flight, across all of its datasets.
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

/// Guards a paginated listing against a repeated page token, which would otherwise loop forever
/// while the result grows without bound.
fn accept_page_token(seen: &mut HashSet<String>, token: &str, subject: std::fmt::Arguments<'_>) -> Result<()> {
    if seen.insert(token.to_owned()) {
        return Ok(());
    }
    Err(invalid_data(format!(
        "BigQuery repeated a page token while listing {subject}"
    )))
}

/// Which of a dataset's tables a scan keeps, and what it asks BigQuery about each.
#[derive(Clone, Copy)]
pub(super) struct TableScan<'a> {
    pub(super) table_name: Option<SqlPattern<'a>>,
    pub(super) table_types: Option<&'a [&'a str]>,
    /// The projection each kept table is described with, or `None` to report the listing entry
    /// alone.
    pub(super) describe: Option<TableView>,
    /// What is being read, named in the failures, so a describe that fails under
    /// `get_statistics` does not report itself as a `get_objects` one.
    pub(super) item: &'static str,
}

impl TableScan<'_> {
    /// Whether the scan matches nothing without asking: an empty type set, or an exact table name
    /// no table can have. BigQuery rejects an empty table ID, and a table ID cannot contain `$` or
    /// `@`, which `tables.get` resolves as a partition or snapshot decorator of another table.
    pub(super) fn matches_nothing(&self) -> bool {
        self.table_types.is_some_and(<[_]>::is_empty)
            || self
                .table_name
                .and_then(SqlPattern::exact)
                .is_some_and(|table_id| table_id.is_empty() || table_id.contains(['$', '@']))
    }

    fn keeps_type(&self, table_type: &str) -> bool {
        self.table_types.is_none_or(|types| types.contains(&table_type))
    }
}

/// One table a scan kept.
pub(super) struct ScannedTable {
    /// The table's ID as BigQuery reported it; see [`resolved_name`].
    pub(super) name: String,
    /// Normalized by [`reported_table_type`].
    pub(super) table_type: &'static str,
    /// The `tables.get` answer, present exactly when the scan describes tables.
    pub(super) metadata: Option<Table>,
}

/// What a scan found in one dataset.
pub(super) enum DatasetScan {
    /// The kept tables, sorted by name.
    Tables {
        tables: Vec<ScannedTable>,
        /// The dataset's ID as the first table BigQuery listed or described named it (see
        /// [`resolved_name`]), or `None` if no table was listed or described.
        dataset_id: Option<String>,
    },
    /// An exact table filter named a table that is missing or unreadable. Unlike an empty
    /// [`Self::Tables`], this does not show that the dataset exists.
    ExactTableUnavailable,
    /// The table listing answered 404: the dataset does not exist, or was dropped after it was
    /// listed.
    Missing,
    /// The principal may see the dataset but not list its tables. It is left out, since an empty
    /// table list would claim it has none.
    Unlistable,
}

impl BigQueryConnection {
    pub(super) fn list_datasets(
        &self,
        operation: &Operation,
        project_id: &str,
        db_schema: Option<SqlPattern<'_>>,
    ) -> Result<Vec<String>> {
        let hidden = self.hidden_objects;
        if let Some(dataset_id) = db_schema.and_then(SqlPattern::exact) {
            if dataset_id.is_empty() || hidden.hides_dataset(dataset_id) {
                return Ok(Vec::new());
            }
            let result = self.context.runtime.block_on(
                self.metadata_client()?
                    .get_dataset(Some(operation), DatasetId { project_id, dataset_id }),
            );
            return match result {
                Ok(resolved) => Ok(vec![resolved_name(resolved, dataset_id)]),
                Err(source) if source.is_not_found() => Ok(Vec::new()),
                Err(source) => {
                    Err(source.into_error(&format!("failed to get BigQuery dataset {project_id}.{dataset_id}")))
                }
            };
        }

        let metadata_client = self.metadata_client()?;
        self.context.runtime.block_on(async {
            let mut datasets = Vec::new();
            let mut page_token = String::new();
            let mut seen_tokens = HashSet::new();
            loop {
                let page = metadata_client
                    .list_datasets(
                        Some(operation),
                        project_id,
                        METADATA_PAGE_SIZE,
                        &page_token,
                        !hidden.skip_hidden_datasets,
                    )
                    .await
                    .map_err(|source| {
                        source.into_error(&format!("failed to list BigQuery datasets in project {project_id}"))
                    })?;
                for dataset_id in page.items {
                    if dataset_id.is_empty() {
                        return Err(invalid_data(format!(
                            "BigQuery returned a dataset without an ID while listing project {project_id}"
                        )));
                    }
                    // Without `all=true` BigQuery leaves hidden datasets out; the check keeps the
                    // rule independent of that.
                    if !hidden.hides_dataset(&dataset_id)
                        && db_schema.is_none_or(|pattern| pattern.matches(&dataset_id))
                    {
                        datasets.push(dataset_id);
                    }
                }
                if page.next_page_token.is_empty() {
                    break;
                }
                accept_page_token(
                    &mut seen_tokens,
                    &page.next_page_token,
                    format_args!("datasets in project {project_id}"),
                )?;
                page_token = page.next_page_token;
            }
            Ok::<_, adbc_core::error::Error>(datasets)
        })
    }

    pub(super) fn table_walk<'a>(
        &self,
        operation: &'a Operation,
        project_id: &'a ProjectIdentifier,
        scan: TableScan<'a>,
    ) -> Result<TableWalk<'a>> {
        Ok(TableWalk {
            client: self.metadata_client()?,
            permits: Semaphore::new(TABLE_METADATA_CONCURRENCY),
            operation,
            project_id,
            hidden: self.hidden_objects,
            scan,
        })
    }
}

/// Finds the tables a [`TableScan`] keeps in the datasets of one project.
///
/// An exact table name is one `tables.get` per dataset; otherwise each `tables.list` page is
/// followed by a `tables.get` of each kept table, if the scan describes them. A table that
/// vanishes or denies access to its metadata is dropped; see [`skip_unreadable`]. A cached query
/// result [`HiddenObjects`] leaves out is dropped without a request.
pub(super) struct TableWalk<'a> {
    client: MetadataClient,
    /// Held by each request, across all datasets.
    permits: Semaphore,
    operation: &'a Operation,
    project_id: &'a ProjectIdentifier,
    hidden: HiddenObjects,
    scan: TableScan<'a>,
}

impl TableWalk<'_> {
    /// Scans every dataset, in no particular order.
    pub(super) async fn datasets(&self, dataset_ids: Vec<String>) -> Result<Vec<(String, DatasetScan)>> {
        stream::iter(dataset_ids)
            .map(|dataset_id| async {
                let scan = self.dataset(&dataset_id).await?;
                Ok((dataset_id, scan))
            })
            .buffer_unordered(TABLE_METADATA_CONCURRENCY)
            .try_collect()
            .await
    }

    pub(super) async fn dataset(&self, dataset_id: &str) -> Result<DatasetScan> {
        let exact_table = self.scan.table_name.and_then(SqlPattern::exact);
        if self.scan.matches_nothing()
            || exact_table.is_some_and(|table_id| self.hidden.hides_table(dataset_id, table_id))
        {
            return Ok(DatasetScan::Tables {
                tables: Vec::new(),
                dataset_id: None,
            });
        }
        match exact_table {
            Some(table_id) => self.exact_table(dataset_id, table_id).await,
            None => self.listed_tables(dataset_id).await,
        }
    }

    async fn exact_table(&self, dataset_id: &str, table_id: &str) -> Result<DatasetScan> {
        let mut metadata = match self.get_table(dataset_id, table_id).await {
            Ok(metadata) => metadata,
            Err(source) => {
                // `tables.get` answers a name that cannot be a table ID with 400 `invalid` rather
                // than 404, and a filter naming one matches no table.
                if !rejected_as_invalid(&source) {
                    self.skip_unreadable_table(source, dataset_id, table_id)?;
                }
                return Ok(DatasetScan::ExactTableUnavailable);
            }
        };
        let reference = metadata.table_reference.take().unwrap_or_default();
        let table = ScannedTable {
            name: resolved_name(reference.table_id, table_id),
            table_type: reported_table_type(&metadata.table_type),
            metadata: self.scan.describe.is_some().then_some(metadata),
        };
        Ok(DatasetScan::Tables {
            tables: self
                .scan
                .keeps_type(table.table_type)
                .then_some(table)
                .into_iter()
                .collect(),
            dataset_id: Some(resolved_name(reference.dataset_id, dataset_id)),
        })
    }

    async fn listed_tables(&self, dataset_id: &str) -> Result<DatasetScan> {
        let project_id = self.project_id;
        let mut tables = Vec::new();
        let mut resolved_dataset_id = None;
        let mut page_token = String::new();
        let mut seen_tokens = HashSet::new();
        loop {
            let page = {
                let _permit = self.permits.acquire().await;
                let dataset = DatasetId {
                    project_id: project_id.as_str(),
                    dataset_id,
                };
                self.client
                    .list_tables(Some(self.operation), dataset, &page_token)
                    .await
            };
            let page = match page {
                Ok(page) => page,
                // `tables.list` answers a name that cannot be a dataset ID with 400 `invalid`
                // rather than 404; only an exact filter can supply one.
                Err(source) if source.is_not_found() || (page_token.is_empty() && rejected_as_invalid(&source)) => {
                    return Ok(DatasetScan::Missing);
                }
                Err(source) => {
                    skip_unreadable(
                        source,
                        &format!("failed to list BigQuery tables in {project_id}.{dataset_id}"),
                    )?;
                    return Ok(DatasetScan::Unlistable);
                }
            };
            let mut kept = Vec::new();
            for table in page.items {
                let reference = listed_table_reference(table.reference, project_id, dataset_id)?;
                resolved_dataset_id.get_or_insert_with(|| resolved_name(reference.dataset_id, dataset_id));
                let name = reference.table_id;
                let table_type = reported_table_type(&table.table_type);
                if !self.hidden.hides_table(dataset_id, &name)
                    && self.scan.table_name.is_none_or(|pattern| pattern.matches(&name))
                    && self.scan.keeps_type(table_type)
                {
                    kept.push(ScannedTable {
                        name,
                        table_type,
                        metadata: None,
                    });
                }
            }
            if self.scan.describe.is_some() {
                let described: Vec<_> = stream::iter(kept)
                    .map(|table| self.describe(dataset_id, table))
                    .buffer_unordered(TABLE_METADATA_CONCURRENCY)
                    .try_collect()
                    .await?;
                tables.extend(described.into_iter().flatten());
            } else {
                tables.append(&mut kept);
            }
            if page.next_page_token.is_empty() {
                break;
            }
            accept_page_token(
                &mut seen_tokens,
                &page.next_page_token,
                format_args!("tables in {project_id}.{dataset_id}"),
            )?;
            page_token = page.next_page_token;
        }
        tables.sort_unstable_by(|left, right| left.name.cmp(&right.name));
        Ok(DatasetScan::Tables {
            tables,
            dataset_id: resolved_dataset_id,
        })
    }

    /// Adds the metadata of a listed table, or drops a table there is nothing to report about.
    async fn describe(&self, dataset_id: &str, listed: ScannedTable) -> Result<Option<ScannedTable>> {
        let metadata = match self.get_table(dataset_id, &listed.name).await {
            Ok(metadata) => metadata,
            Err(source) => {
                self.skip_unreadable_table(source, dataset_id, &listed.name)?;
                return Ok(None);
            }
        };
        // A table may have been replaced since it was listed. Keep its type consistent with the
        // schema and statistics from this description.
        let table_type = if metadata.table_type.is_empty() {
            listed.table_type
        } else {
            reported_table_type(&metadata.table_type)
        };
        Ok(self.scan.keeps_type(table_type).then_some(ScannedTable {
            name: listed.name,
            table_type,
            metadata: Some(metadata),
        }))
    }

    /// Looks a table up with the scan's view, or with just its type when the scan only lists.
    async fn get_table(&self, dataset_id: &str, table_id: &str) -> std::result::Result<Table, MetadataError> {
        let _permit = self.permits.acquire().await;
        let table = TableId {
            project_id: self.project_id.as_str(),
            dataset_id,
            table_id,
        };
        let view = self.scan.describe.unwrap_or(TableView::Type);
        self.client.get_table(Some(self.operation), table, view).await
    }

    fn skip_unreadable_table(&self, source: MetadataError, dataset_id: &str, table_id: &str) -> Result<()> {
        let (item, project_id) = (self.scan.item, self.project_id);
        skip_unreadable(
            source,
            &format!("failed to get BigQuery {item} for {project_id}.{dataset_id}.{table_id}"),
        )
    }
}

/// Whether BigQuery answered 400 `invalid`, its answer to a name that cannot be an object ID.
/// Other 400s are requests the driver got wrong.
fn rejected_as_invalid(source: &MetadataError) -> bool {
    matches!(
        source,
        MetadataError::Rejected(status, body)
            if *status == reqwest::StatusCode::BAD_REQUEST
                && service_failure("", *status, body).1.as_deref() == Some("invalid")
    )
}

fn listed_table_reference(
    reference: Option<TableReference>,
    project_id: &ProjectIdentifier,
    dataset_id: &str,
) -> Result<TableReference> {
    let invalid = |problem: &str| {
        invalid_data(format!(
            "BigQuery returned a table without {problem} while listing {project_id}.{dataset_id}"
        ))
    };
    match reference {
        None => Err(invalid("a reference")),
        Some(reference) if reference.table_id.is_empty() => Err(invalid("an ID")),
        Some(reference) => Ok(reference),
    }
}

/// The ID BigQuery reported for an object it listed or looked up, or the requested one when the
/// response named none.
///
/// An exact filter reports the object BigQuery resolved it to, as a listing would. The two
/// spellings differ only in case, in a dataset created with `isCaseInsensitive`, where BigQuery
/// resolves dataset and table names without regard to case.
pub(super) fn resolved_name(reported: String, requested: &str) -> String {
    if reported.is_empty() {
        requested.to_owned()
    } else {
        reported
    }
}

/// Whether a failed request for one listed object means only that there is nothing to report:
/// `Ok(())` for a 404 (the object vanished after it was listed) or an access denial; every other
/// failure is returned.
///
/// Discovery races concurrent DDL and meets objects the principal may not read: other users'
/// anonymous result tables, and datasets (`datasets.list` sends `all=true`) whose tables a custom
/// role without `bigquery.tables.list` cannot enumerate. HTTP 403 also covers quota, billing and
/// service restrictions, so only an `accessDenied` reason, or none, hides an object.
///
/// Direct schema requests and the dataset walk itself propagate every failure, since they name
/// what the caller asked for.
fn skip_unreadable(source: MetadataError, context: &str) -> Result<()> {
    match source {
        source if source.is_not_found() => Ok(()),
        MetadataError::Rejected(status, body) if status == reqwest::StatusCode::FORBIDDEN => {
            let (failure, reason) = service_failure(context, status, &body);
            if reason.as_deref().is_none_or(|reason| reason == "accessDenied") {
                Ok(())
            } else {
                Err(failure)
            }
        }
        source => Err(source.into_error(context)),
    }
}

/// Maps a `tables.get` failure for `project.dataset.table` to an ADBC error.
///
/// The `404 Not Found:` text is load-bearing: dbt 2.0 detects a missing relation by that
/// substring (`is_bigquery_not_found_error` in `crates/dbt-adapter/src/metadata/bigquery/mod.rs`),
/// not by the ADBC status. It is only a compatibility marker, so the rejection's usual details
/// and `(HTTP n)` still follow, and a rejected name shows both the 404 and the service's 400.
pub(super) fn table_metadata_error(
    project_id: &str,
    dataset_id: &str,
    table_name: &str,
    source: MetadataError,
) -> adbc_core::error::Error {
    let context = format!("failed to get BigQuery table metadata for {project_id}.{dataset_id}.{table_name}");
    let invalid_name = rejected_as_invalid(&source);
    match source {
        MetadataError::Rejected(status, body) if status == reqwest::StatusCode::NOT_FOUND => {
            service_error(&format!("{context}: 404 Not Found"), status, &body)
        }
        // ADBC GetTableSchema treats an invalid object name as a missing object; BigQuery answers
        // an invalid dataset or table ID, or a partition decorator on an unpartitioned table, with
        // 400 `invalid` rather than 404 (verified live). Other 400s stay errors.
        MetadataError::Rejected(status, body) if invalid_name => {
            let mut failure = service_error(
                &format!("{context}: 404 Not Found: BigQuery rejected the dataset or table ID"),
                status,
                &body,
            );
            failure.status = Status::NotFound;
            failure
        }
        source => source.into_error(&context),
    }
}

/// Each REST table kind, which `get_table_schema` reports under `Type` as dbt's fork of the Go
/// driver does, beside the [`TABLE_TYPES`] entry `get_objects` reports for it.
const TABLE_KINDS: [(&str, &str); TABLE_TYPES.len()] = [
    ("TABLE", TABLE),
    ("VIEW", VIEW),
    ("EXTERNAL", EXTERNAL),
    ("MATERIALIZED_VIEW", MATERIALIZED_VIEW),
    ("SNAPSHOT", SNAPSHOT),
];

/// The REST kind of a table, restricted to the five that have a table type.
///
/// An omitted kind, or one the REST API added later, is `TABLE`, which keeps the relation listed:
/// dbt 2.0's `RelationType::from_adapter_type` (`crates/dbt-schemas/src/dbt_types.rs`) panics on an
/// unknown BigQuery type.
fn table_kind(kind: &str) -> (&'static str, &'static str) {
    if let Some(&known) = TABLE_KINDS.iter().find(|(known, _)| *known == kind) {
        return known;
    }
    if !kind.is_empty() {
        diag!(
            Debug,
            "BigQuery reported the unknown table type {kind:?}; reporting it as TABLE"
        );
    }
    TABLE_KINDS[0]
}

/// The REST spelling of a table's kind, for `get_table_schema`'s `Type`. See [`table_kind`].
pub(super) fn bigquery_table_type(kind: &str) -> &'static str {
    table_kind(kind).0
}

/// The [`TABLE_TYPES`] entry a listing reports for a table's REST kind. See [`table_kind`].
pub(super) fn reported_table_type(kind: &str) -> &'static str {
    table_kind(kind).1
}

/// The table type a `get_objects` filter entry stands for. `BASE TABLE` is how
/// `INFORMATION_SCHEMA.TABLES` names a table, and `MATERIALIZED_VIEW` is the REST spelling, which
/// earlier releases of this driver reported. The Go driver accepts both. Other entries match exactly.
pub(super) fn requested_table_type(name: &str) -> &str {
    match name {
        "BASE TABLE" => TABLE,
        "MATERIALIZED_VIEW" => MATERIALIZED_VIEW,
        name => name,
    }
}
