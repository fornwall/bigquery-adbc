//! The authorized-view update behind dbt's `grant_access_to` model config: a view that reads
//! another dataset must be listed in that dataset's access control list.

use adbc_core::error::{Result, Status};
use serde_json::{Map, Value as JsonValue, json};

use super::statement::Run;
use super::{dataset_reference, parse_json_object};
use crate::cancellation::Operation;
use crate::connection::Namespace;
use crate::diag::diag;
use crate::error::{invalid_argument, invalid_data, option_value_json};
use crate::identifiers::{ProjectIdentifier, validate_dataset_id};
use crate::options::BigQueryStatementOption;
use crate::query::QualifiedTableName;
use crate::rest::client::RestClient;
use crate::rest::json::{decode_message, encode_failure, encode_json, messages};
use crate::rest::metadata::{DatasetId, TableId};
use crate::rest::model::TableReference;
use crate::rest::retry::retryable_failure;
use crate::statement::OptionOnlyOutcome;

const OPTION: BigQueryStatementOption = BigQueryStatementOption::AuthorizeViewToDatasets;

/// Adds each view to the access control list of every dataset it is configured for. Views already
/// listed are skipped, so a re-run issues no patch.
pub(crate) fn run(run: &Run<'_>) -> Result<OptionOnlyOutcome> {
    let views = parse_json_object(run.required(OPTION)?, OPTION, invalid_payload)?;
    let runtime = &run.context.runtime;
    let client = run.context.state.rest_client(runtime)?;
    runtime.block_on(async {
        for (view, datasets) in &views {
            let view = QualifiedTableName::parse_option(OPTION.as_str(), view, &Namespace::default())?;
            let project = canonical_view_project(client, run.operation, &view).await?;
            let view = TableId {
                project_id: project.as_str(),
                ..view.id()
            };
            for dataset in datasets.as_array().into_iter().flatten() {
                let (project, dataset_id) = source_dataset(dataset)?;
                let dataset = DatasetId {
                    project_id: project.as_str(),
                    dataset_id,
                };
                Box::pin(authorize(client, run.operation, view, dataset)).await?;
            }
        }
        Ok(OptionOnlyOutcome::rows(Some(0)))
    })
}

/// The canonical project ID that access lists store for the view `name`. Only a project number
/// requires a request, so a caller using canonical names need not have permission to list the
/// view's dataset.
async fn canonical_view_project(
    client: &RestClient,
    operation: &Operation,
    name: &QualifiedTableName,
) -> Result<ProjectIdentifier> {
    let view = name.id();
    if !view.project_id.bytes().all(|byte| byte.is_ascii_digit()) {
        return Ok(name.project_id().clone());
    }
    let project = client
        .get_dataset_project(
            operation,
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
    project
        .filter(|project| !project.bytes().all(|byte| byte.is_ascii_digit()))
        .and_then(ProjectIdentifier::try_new)
        .ok_or_else(|| {
            invalid_data(format!(
                "BigQuery returned no canonical project ID for authorized view {view}; use \
                 the canonical project ID in the view name"
            ))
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
    client: &RestClient,
    operation: &Operation,
    view: TableId<'_>,
    dataset: DatasetId<'_>,
) -> Result<()> {
    let view_name = view.to_string();
    let action = format!("authorize view {view_name} on BigQuery dataset {dataset}");
    let mut round = 1;
    loop {
        let metadata = Box::pin(client.get_dataset_access(operation, dataset))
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
        let body = encode_json(&AccessList { access: &access }, "the BigQuery dataset access list")?;
        let Err(failure) = Box::pin(client.patch_dataset_access(
            operation,
            dataset,
            &metadata.etag,
            body,
            &action,
            "the dataset access list kept changing concurrently; retry the authorization",
        ))
        .await
        else {
            return Ok(());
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

messages! {
    /// What is read of an existing access entry. The raw entry is what is sent back.
    #[derive(Default)]
    struct ExistingEntry {
        "view" => view: Option<TableReference>,
    }
}

/// The table one existing access entry authorizes, or `None` when it authorizes something else.
fn authorized_view(entry: &serde_json::value::RawValue) -> Option<TableReference> {
    decode_message::<ExistingEntry>(entry.get().as_bytes(), "").ok()?.view
}

/// Checks `{"[[project.]dataset.]view": [{"project": ..., "dataset": ...}, ...]}`, where a view may
/// also be `project.catalog.namespace.view`, and returns it as it reads back: each view name
/// resolved against the statement defaults exactly as a destination table resolves, and two
/// spellings of one view merged.
///
/// An empty payload clears the option, as does one whose every view lists no source dataset.
pub(super) fn checked(payload: &str, defaults: &Namespace) -> Result<String> {
    if payload.is_empty() {
        return Ok(String::new());
    }
    let mut views = Map::new();
    for (name, datasets) in parse_json_object(payload, OPTION, invalid_payload)? {
        let view = QualifiedTableName::parse_option(OPTION.as_str(), &name, defaults)?;
        let datasets = datasets.as_array().ok_or_else(invalid_payload)?;
        // A view with no source datasets grants nothing. Dropping it keeps an all-empty payload
        // from selecting this operation (deselecting any other one configured) only to send no
        // request.
        if datasets.is_empty() {
            continue;
        }
        let sources = views.entry(view.as_option_value()).or_insert_with(|| json!([]));
        let sources = sources.as_array_mut().expect("each view maps to an array");
        for dataset in datasets {
            let (project, dataset) = source_dataset(dataset)?;
            let source = json!({"project": project.as_str(), "dataset": dataset});
            if !sources.contains(&source) {
                sources.push(source);
            }
        }
    }
    if views.is_empty() {
        return Ok(String::new());
    }
    option_value_json(&views, "view authorizations")
}

fn source_dataset(value: &JsonValue) -> Result<(ProjectIdentifier, &str)> {
    let object = value.as_object().ok_or_else(invalid_payload)?;
    let (project_id, dataset_id) = dataset_reference(object, OPTION)?;
    validate_dataset_id(
        &format!("the dataset in BigQuery option {}", OPTION.as_str()),
        dataset_id,
    )?;
    Ok((project_id, dataset_id))
}

fn invalid_payload() -> adbc_core::error::Error {
    invalid_argument(format!(
        "BigQuery option {} must be a JSON object mapping each view name to an array of \
         {{\"project\": ..., \"dataset\": ...}} objects",
        OPTION.as_str()
    ))
}

#[cfg(test)]
mod tests;
