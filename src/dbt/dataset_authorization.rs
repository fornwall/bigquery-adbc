//! dbt 2.0's option-only BigQuery authorized-view operation.
//!
//! A view that reads another dataset must be listed in that dataset's access control list. dbt's
//! `grant_access_to` model config sets this option. See `DBT.md`.

use std::collections::BTreeMap;

use adbc_core::error::{Result, Status};
use serde::ser::SerializeStruct as _;

use super::{parse_json_option, required_string};
use crate::BigQueryStatementOption;
use crate::cancellation::Operation;
use crate::diag::diag;
use crate::error::{error, invalid_argument, option_value_json};
use crate::identifiers::ProjectIdentifier;
use crate::identifiers::validate_dataset_id;
use crate::query::{ExecutionContext, QualifiedTableName};
use crate::rest::json::{encode_failure, encode_json};
use crate::rest::metadata::{DatasetId, MetadataClient, TableId};
use crate::rest::model::TableReference;
use crate::rest::retry::retryable_failure;

/// The datasets each resolved view is authorized on.
///
/// Both levels are sorted and deduplicated, so requests and read-back are deterministic and a
/// repeated entry is sent once. Sorted vectors rather than B-trees: a payload holds a handful of
/// entries, and the B-tree insert and drop code costs kilobytes of binary.
pub(crate) type ViewAuthorizations = Vec<(QualifiedTableName, Vec<SourceDataset>)>;

/// A dataset whose tables an authorized view is granted read access to.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct SourceDataset {
    project_id: ProjectIdentifier,
    dataset_id: String,
}

impl serde::Serialize for SourceDataset {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        let mut dataset = serializer.serialize_struct("SourceDataset", 2)?;
        dataset.serialize_field("dataset", &self.dataset_id)?;
        dataset.serialize_field("project", self.project_id.as_str())?;
        dataset.end()
    }
}

/// Authorizations parsed and resolved against the statement defaults when set.
#[derive(Debug, Default)]
pub(crate) struct DatasetAuthorizationOptions {
    pub(super) views: Option<ViewAuthorizations>,
}

impl DatasetAuthorizationOptions {
    pub(crate) fn is_active(&self) -> bool {
        self.views.is_some()
    }

    /// Serializes configured authorizations with fully qualified names in sorted order.
    pub(crate) fn option_value(&self) -> Result<Option<String>> {
        let Some(views) = self.views.as_deref() else {
            return Ok(None);
        };
        // Sort by the rendered name, which can differ from component ordering (p-1 before p).
        let mut object = BTreeMap::new();
        for (view, datasets) in views {
            object.insert(view.as_option_value(), datasets);
        }
        option_value_json(&object, "view authorizations").map(Some)
    }

    /// Adds each view to the access control list of every dataset it is configured for. Views
    /// already listed are skipped, so a re-run issues no patch.
    pub(crate) fn execute(&self, context: &ExecutionContext, operation: &Operation) -> Result<()> {
        let Some(views) = self.views.as_deref() else {
            return Ok(());
        };
        let client = context.state.metadata_client(&context.runtime)?;
        context.runtime.block_on(async {
            for (view, datasets) in views {
                let project = canonical_view_project(&client, operation, view.id()).await?;
                let view = TableId {
                    project_id: project
                        .as_ref()
                        .map_or_else(|| view.project_id().as_str(), |id| id.as_str()),
                    ..view.id()
                };
                for dataset in datasets {
                    let dataset = DatasetId {
                        project_id: dataset.project_id.as_str(),
                        dataset_id: &dataset.dataset_id,
                    };
                    Box::pin(authorize(&client, operation, view, dataset)).await?;
                }
            }
            Ok(())
        })
    }
}

/// Access lists store canonical project IDs. Only project numbers require another request, so a
/// caller using canonical names need not have permission to list the view's dataset.
async fn canonical_view_project(
    client: &MetadataClient,
    operation: &Operation,
    view: TableId<'_>,
) -> Result<Option<ProjectIdentifier>> {
    if !view.project_id.bytes().all(|byte| byte.is_ascii_digit()) {
        return Ok(None);
    }
    let project = client
        .get_dataset_project(
            Some(operation),
            DatasetId {
                project_id: view.project_id,
                dataset_id: view.dataset_id,
            },
        )
        .await
        .map_err(|source| {
            let mut failure = source.into_error(&format!(
                "failed to resolve the numeric project of authorized view {view}"
            ));
            if failure.status == Status::Unauthorized {
                failure.message.push_str(
                    "; use the canonical project ID in the view name, or grant \
                     bigquery.tables.list on its dataset to resolve the project number",
                );
            }
            failure
        })?;
    let project = project.and_then(|project| {
        (!project.bytes().all(|byte| byte.is_ascii_digit()))
            .then(|| ProjectIdentifier::try_new(project))
            .flatten()
    });
    project.map(Some).ok_or_else(|| {
        error(
            format!(
                "BigQuery returned no canonical project ID for authorized view {view}; \
                 use the canonical project ID in the view name"
            ),
            Status::InvalidData,
        )
    })
}

/// Read-modify-write rounds one grant may take. Each race lost is another writer's success, so
/// this is how many dbt threads can grant on one dataset at once. See [`authorize`].
const MAX_GRANT_ROUNDS: u32 = 16;

/// Lists `view` in the access control list of `dataset`.
///
/// The whole list is sent back, so the patch carries the fetched ETag as `If-Match` and another
/// writer's entries are never dropped. A patch that lost that race (412), or that failed in a way
/// that may have applied it unseen, starts another round after a jittered backoff: the fresh read
/// shows whether the view is listed, and otherwise supplies the ETag to patch under.
async fn authorize(
    client: &MetadataClient,
    operation: &Operation,
    view: TableId<'_>,
    dataset: DatasetId<'_>,
) -> Result<()> {
    let view_name = view.to_string();
    let action = format!("authorize view {view_name} on BigQuery dataset {dataset}");
    let mut round = 1;
    loop {
        let metadata = Box::pin(client.get_dataset_access(Some(operation), dataset))
            .await
            .map_err(|source| {
                source.into_error(&format!(
                    "failed to fetch BigQuery dataset metadata for {dataset} before authorizing \
                     view {view_name}"
                ))
            })?;
        if metadata.access.iter().any(|entry| {
            authorized_view(entry).is_some_and(|existing| {
                existing.project_id == view.project_id
                    && existing.dataset_id == view.dataset_id
                    && existing.table_id == view.table_id
            })
        }) {
            return Ok(());
        }
        let mut access = metadata.access;
        // An authorized view carries no role: BigQuery grants it READ implicitly.
        access.push(
            serde_json::value::to_raw_value(&AccessEntry { view })
                .map_err(|source| encode_failure("the BigQuery dataset access entry", &source))?,
        );
        let body = encode_json(
            &AccessList { access: &access },
            "the BigQuery dataset access list",
        )?;
        let failure = match Box::pin(client.patch_dataset_access(
            operation,
            dataset,
            &metadata.etag,
            body,
            &action,
            "the dataset access list kept changing concurrently; retry the authorization",
        ))
        .await
        {
            Ok(()) => return Ok(()),
            Err(failure) => failure,
        };
        let reread = failure.vendor_code == 412 || retryable_failure(failure.status);
        if !reread || round == MAX_GRANT_ROUNDS {
            return Err(failure);
        }
        diag!(
            Debug,
            "re-reading the access list of {dataset} after: {}",
            failure.message
        );
        client.back_off(operation, round).await?;
        round += 1;
    }
}

/// The entry this operation adds. Existing entries are sent back as BigQuery's raw bytes, so this
/// is the only entry shape the driver encodes.
#[derive(Debug, serde::Serialize)]
struct AccessEntry<'a> {
    view: TableId<'a>,
}

/// The patch body: the whole access list, existing entries verbatim.
#[derive(Debug, serde::Serialize)]
struct AccessList<'a> {
    access: &'a [Box<serde_json::value::RawValue>],
}

/// The table one existing access entry authorizes, or `None` when it authorizes something else.
///
/// Only `view` is decoded; the raw entry is what is sent back.
fn authorized_view(entry: &serde_json::value::RawValue) -> Option<TableReference> {
    #[derive(serde::Deserialize)]
    struct Entry {
        #[serde(default)]
        view: Option<TableReference>,
    }

    serde_json::from_slice::<Entry>(entry.get().as_bytes())
        .ok()?
        .view
}

/// Parses `{"[[project.]dataset.]view": [{"project": ..., "dataset": ...}, ...]}`, where a view
/// may also be `project.catalog.namespace.view`, resolving every view name against the statement
/// defaults exactly as a destination table resolves.
///
/// An empty payload clears the option, as does one whose every view lists no source dataset.
pub(crate) fn parse_view_authorizations(
    value: &str,
    default_project_id: Option<&ProjectIdentifier>,
    default_dataset_id: Option<&str>,
) -> Result<Option<ViewAuthorizations>> {
    if value.is_empty() {
        return Ok(None);
    }
    let serde_json::Value::Object(object) =
        parse_json_option(value, BigQueryStatementOption::AuthorizeViewToDatasets)?
    else {
        return Err(invalid_payload());
    };
    let mut views = ViewAuthorizations::new();
    for (view_name, datasets) in object {
        let view = QualifiedTableName::parse_option(
            BigQueryStatementOption::AuthorizeViewToDatasets.as_str(),
            &view_name,
            default_project_id,
            default_dataset_id,
        )?;
        let serde_json::Value::Array(datasets) = datasets else {
            return Err(invalid_payload());
        };
        // A view with no source datasets grants nothing. Dropping it keeps an all-empty payload
        // from selecting this operation (deselecting any other one configured) only to send no
        // request; such a payload clears the option, as `{}` does.
        if datasets.is_empty() {
            continue;
        }
        let index = match views.binary_search_by(|(existing, _)| existing.cmp(&view)) {
            // Two spellings of one view, such as `view` and `project.dataset.view`, merge.
            Ok(index) => index,
            Err(index) => {
                views.insert(index, (view, Vec::with_capacity(datasets.len())));
                index
            }
        };
        let (_, sources) = views
            .get_mut(index)
            .expect("the view was found or inserted");
        for dataset in datasets {
            let dataset = parse_source_dataset(&dataset)?;
            if let Err(index) = sources.binary_search(&dataset) {
                sources.insert(index, dataset);
            }
        }
    }
    Ok((!views.is_empty()).then_some(views))
}

fn parse_source_dataset(value: &serde_json::Value) -> Result<SourceDataset> {
    let serde_json::Value::Object(object) = value else {
        return Err(invalid_payload());
    };
    let project_id = required_string(
        object,
        "project",
        BigQueryStatementOption::AuthorizeViewToDatasets,
    )?;
    let dataset_id = required_string(
        object,
        "dataset",
        BigQueryStatementOption::AuthorizeViewToDatasets,
    )?;
    validate_dataset_id(
        &format!(
            "the dataset in BigQuery option {}",
            BigQueryStatementOption::AuthorizeViewToDatasets.as_str()
        ),
        dataset_id,
    )?;
    Ok(SourceDataset {
        project_id: ProjectIdentifier::try_new_from(
            &format!(
                "BigQuery option {}",
                BigQueryStatementOption::AuthorizeViewToDatasets.as_str()
            ),
            project_id,
        )?,
        dataset_id: dataset_id.to_owned(),
    })
}

fn invalid_payload() -> adbc_core::error::Error {
    invalid_argument(format!(
        "BigQuery option {} must be a JSON object mapping each view name to an array of \
         {{\"project\": ..., \"dataset\": ...}} objects",
        BigQueryStatementOption::AuthorizeViewToDatasets.as_str()
    ))
}

#[cfg(test)]
mod tests;
