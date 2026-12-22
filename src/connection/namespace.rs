//! The connection's current catalog and schema: the `adbc.connection.catalog` and
//! `adbc.connection.db_schema` options, and how statements see them.

use std::sync::{Arc, PoisonError, RwLock};

use adbc_core::error::Result;

use super::BigQueryConnection;
use crate::cancellation::Operation;
use crate::identifiers::{ProjectIdentifier, validate_dataset_id};
use crate::options::dataset_needs_a_project;
use crate::rest::metadata::DatasetId;

/// The connection's current catalog and schema, shared with every statement it created.
///
/// Statements read it when they execute, not when they are created, so a change also applies to
/// existing statements (Python's dbapi keeps one statement per cursor).
#[derive(Debug, Default)]
pub(crate) struct CurrentNamespace(RwLock<Namespace>);

/// The value of a [`CurrentNamespace`] at one point in time.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Namespace {
    /// The billing project unless another is set, since BigQuery requires a project alongside a
    /// default dataset.
    pub(crate) catalog: Option<ProjectIdentifier>,
    pub(crate) schema: Option<Arc<str>>,
}

impl Namespace {
    /// The dataset in which a query resolves unqualified names, if there is one.
    pub(crate) fn dataset(&self) -> Option<DatasetId<'_>> {
        Some(DatasetId {
            project_id: self.catalog.as_ref()?.as_str(),
            dataset_id: self.schema.as_deref()?,
        })
    }
}

impl CurrentNamespace {
    // The lock guards a value written only in whole assignments, so a poisoned guard is
    // recovered rather than reported.
    pub(crate) fn get(&self) -> Namespace {
        self.0.read().unwrap_or_else(PoisonError::into_inner).clone()
    }

    pub(super) fn set(&self, namespace: Namespace) {
        *self.0.write().unwrap_or_else(PoisonError::into_inner) = namespace;
    }
}

impl BigQueryConnection {
    /// Sets the current catalog after a one-dataset listing proves that the project exists and is
    /// readable. The empty string selects the billing project.
    pub(super) fn set_current_catalog(&mut self, operation: &Operation, project_id: String) -> Result<()> {
        let named = ProjectIdentifier::from_option("adbc.connection.catalog", project_id)?;
        let catalog = named.clone().or_else(|| self.context.billing_project_id.clone());
        if catalog == self.context.namespace.catalog {
            return Ok(());
        }
        if let Some(project_id) = &named {
            let probe = self.rest_client()?.list_datasets(operation, project_id, 1, "", true);
            self.context.runtime.block_on(probe).map_err(|source| {
                source.into_error(&format!("failed to validate the current BigQuery catalog {project_id}"))
            })?;
        }
        self.context.namespace.catalog = catalog;
        self.schema_predates_catalog = self.context.namespace.schema.is_some();
        self.namespace.set(self.context.namespace.clone());
        Ok(())
    }

    /// Sets the current schema after proving the dataset exists in the current catalog. The empty
    /// string clears it.
    pub(super) fn set_current_schema(&mut self, operation: &Operation, dataset_id: String) -> Result<()> {
        validate_dataset_id("BigQuery option adbc.connection.db_schema", &dataset_id)?;
        if self.context.namespace.schema.as_deref().unwrap_or_default() == dataset_id
            && (dataset_id.is_empty() || !self.schema_predates_catalog)
        {
            return Ok(());
        }
        if !dataset_id.is_empty() {
            let project_id = self.context.namespace.catalog.as_ref().ok_or_else(|| {
                dataset_needs_a_project(
                    "the connection option adbc.connection.db_schema",
                    &[
                        "the connection option adbc.connection.catalog",
                        "the database option bigquery.project_id",
                    ],
                )
            })?;
            let dataset = DatasetId {
                project_id,
                dataset_id: &dataset_id,
            };
            let probe = self.rest_client()?.get_dataset(operation, dataset);
            self.context.runtime.block_on(probe).map_err(|source| {
                source.into_error(&format!("failed to validate the current BigQuery schema {dataset}"))
            })?;
        }
        self.context.namespace.schema = (!dataset_id.is_empty()).then(|| Arc::from(dataset_id));
        self.schema_predates_catalog = false;
        self.namespace.set(self.context.namespace.clone());
        Ok(())
    }
}
