//! The ADBC connection: metadata calls, the current catalog and schema, transactions, and
//! partition reads.

mod arrow;
mod info;
mod namespace;
mod objects;
mod options;
mod sql_pattern;
mod statistics;
mod table_metadata;
mod table_schema;

pub(crate) use namespace::{CurrentNamespace, Namespace};
pub(crate) use table_metadata::HiddenObjects;

use std::collections::HashSet;
use std::sync::Arc;

use adbc_core::error::Result;
use adbc_core::options::{InfoCode, ObjectDepth};
use adbc_core::{CancelHandle, Connection};
use arrow_array::RecordBatchReader;
use arrow_schema::Schema;

use crate::cancellation::{Cancellation, Operation, OperationCancelHandle, operation_reader};
use crate::clients::ClientState;
use crate::config::DatabaseConfig;
use crate::connection::info::{MATERIALIZED_VIEW, SNAPSHOT, TABLE, info_reader, table_types_reader};
use crate::connection::objects::objects_reader;
use crate::connection::sql_pattern::SqlPattern;
use crate::connection::statistics::{statistic_names_reader, statistics_reader};
use crate::error::invalid_data;
use crate::pipeline::QueryResultOptions;
use crate::query::{ExecutionContext, read_query_partition};
use crate::rest::client::RestClient;
use crate::rest::metadata::TableView;
use crate::rest::model::TableSchema;
use crate::runtime::SharedRuntime;
use crate::statement::BigQueryStatement;
use crate::transaction::{FinishAction, TransactionState, end_released_session};
use crate::types::schema::convert_schema;
use table_metadata::{Listing, table_metadata_error, table_type_name};
use table_schema::table_schema_metadata;

/// An ADBC connection: a current catalog and schema, transaction state, and the metadata calls.
///
/// Connections from one [`BigQueryDatabase`](crate::BigQueryDatabase) share its clients.
#[derive(Debug)]
pub struct BigQueryConnection {
    /// The connection-scoped execution state each new statement snapshots at creation, except for
    /// the current catalog and schema, which statements read through `namespace`.
    context: ExecutionContext,
    namespace: Arc<CurrentNamespace>,
    /// The current catalog changed after the current schema was set, so naming the same schema
    /// again validates it in the new catalog instead of being a no-op.
    schema_predates_catalog: bool,
    get_objects_skip_table_metadata: bool,
    get_objects_disable_wildcards: bool,
    /// Seeded from the database, then overridable per connection.
    hidden_objects: HiddenObjects,
    transaction: Arc<TransactionState>,
    cancellation: Arc<Cancellation>,
}

impl Drop for BigQueryConnection {
    /// Ends the BigQuery session the connection opened.
    ///
    /// The cleanup runs queries, and `block_on` panics on a Tokio worker thread (Tokio hosts link
    /// the driver as an rlib). As in `Cancellation::try_cancel`, it runs inline on a host thread
    /// and on the driver's blocking pool otherwise, so drop never panics or blocks a worker.
    fn drop(&mut self) {
        // A `fork` child inherits the session but does not own it: the parent may still use it.
        if self.context.runtime.orphaned() {
            return;
        }
        let Some((session_id, open_transaction)) = self.transaction.release() else {
            return;
        };
        if tokio::runtime::Handle::try_current().is_ok() {
            let context = self.context.clone();
            self.context.runtime.spawn_detached_blocking(Box::new(move || {
                end_released_session(&context, &session_id, open_transaction);
            }));
        } else {
            end_released_session(&self.context, &session_id, open_transaction);
        }
    }
}

impl BigQueryConnection {
    pub(crate) fn new(runtime: SharedRuntime, state: Arc<ClientState>, config: &DatabaseConfig) -> Self {
        let cancellation = Cancellation::new(runtime.clone(), state.clone(), "connection");
        let context = ExecutionContext {
            runtime,
            state,
            billing_project_id: config.project_id.clone(),
            namespace: Namespace {
                catalog: config.project_id.clone(),
                schema: config.dataset_id.clone(),
            },
            location: config.location.clone(),
            result_options: QueryResultOptions::default(),
        };
        let namespace = Arc::new(CurrentNamespace::default());
        namespace.set(context.namespace.clone());
        Self {
            context,
            namespace,
            schema_predates_catalog: false,
            get_objects_skip_table_metadata: true,
            get_objects_disable_wildcards: false,
            hidden_objects: config.hidden_objects,
            transaction: Arc::new(TransactionState::default()),
            cancellation,
        }
    }

    fn rest_client(&self) -> Result<&RestClient> {
        self.context.state.rest_client(&self.context.runtime)
    }

    /// Builds a metadata result under an operation that the returned stream holds.
    fn metadata_reader(
        &self,
        build: impl FnOnce(&Operation) -> Result<Box<dyn RecordBatchReader + Send>>,
    ) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
        let operation = self.cancellation.begin_concurrent();
        let reader = build(&operation)?;
        Ok(operation_reader(reader, operation))
    }
}

impl Connection for BigQueryConnection {
    type StatementType = BigQueryStatement;

    fn new_statement(&mut self) -> Result<Self::StatementType> {
        Ok(BigQueryStatement::new(
            self.context.clone(),
            self.namespace.clone(),
            self.transaction.clone(),
        ))
    }

    fn get_cancel_handle(&self) -> Box<dyn CancelHandle> {
        Box::new(OperationCancelHandle(self.cancellation.clone()))
    }

    fn get_info(&self, codes: Option<HashSet<InfoCode>>) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
        self.metadata_reader(|_| info_reader(codes.as_ref()))
    }

    fn get_objects(
        &self,
        depth: ObjectDepth,
        catalog: Option<&str>,
        db_schema: Option<&str>,
        table_name: Option<&str>,
        mut table_type: Option<Vec<&str>>,
        column_name: Option<&str>,
    ) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
        for requested in table_type.iter_mut().flatten() {
            *requested = table_type_name(requested);
        }
        let filter = if self.get_objects_disable_wildcards {
            SqlPattern::literal
        } else {
            SqlPattern::new
        };
        let include_columns = matches!(depth, ObjectDepth::All | ObjectDepth::Columns);
        let listing = Listing {
            depth,
            catalog: catalog.map(filter),
            db_schema: db_schema.map(filter),
            table_name: table_name.map(filter),
            table_types: table_type.as_deref(),
            describe: if include_columns {
                Some(TableView::Basic)
            } else {
                (!self.get_objects_skip_table_metadata).then_some(TableView::Constraints)
            },
        };
        self.metadata_reader(|operation| {
            let catalog = self.list(operation, listing)?;
            objects_reader(catalog.as_ref(), include_columns, column_name.map(filter))
        })
    }

    fn get_table_schema(&self, catalog: Option<&str>, db_schema: Option<&str>, table_name: &str) -> Result<Schema> {
        self.cancellation.run(|operation| {
            let table_id = self.table_id(catalog, db_schema, table_name)?;
            let request = self
                .rest_client()?
                .get_table(operation, table_id, TableView::Configuration);
            let table = self
                .context
                .runtime
                .block_on(request)
                .map_err(|source| table_metadata_error(table_id, source))?;
            // A table created without columns has no `schema`; a view has none only when its SQL
            // no longer compiles, which an empty schema would hide.
            let no_columns = TableSchema::default();
            let table_schema = match &table.schema {
                Some(table_schema) => table_schema,
                None if !matches!(table.table_type.as_str(), "VIEW" | "MATERIALIZED_VIEW") => &no_columns,
                None => {
                    return Err(invalid_data(format!(
                        "BigQuery returned view metadata without a schema for {table_id}; its SQL may \
                         no longer compile"
                    )));
                }
            };
            let schema = convert_schema(table_schema)?;
            Ok(Arc::unwrap_or_clone(schema).with_metadata(table_schema_metadata(table)))
        })
    }

    fn get_table_types(&self) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
        self.metadata_reader(|_| table_types_reader())
    }

    fn get_statistic_names(&self) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
        self.metadata_reader(|_| statistic_names_reader())
    }

    fn get_statistics(
        &self,
        catalog: Option<&str>,
        db_schema: Option<&str>,
        table_name: Option<&str>,
        // Statistics come from table metadata; exact values would need a query. adbc.h allows
        // approximate values regardless.
        _approximate: bool,
    ) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
        // BigQuery describes views and external tables with zero rows and zero bytes, even over
        // a non-empty source (observed, not documented), so they get no statistics.
        let listing = Listing {
            depth: ObjectDepth::Tables,
            catalog: catalog.map(SqlPattern::new),
            db_schema: db_schema.map(SqlPattern::new),
            table_name: table_name.map(SqlPattern::new),
            table_types: Some(&[TABLE, MATERIALIZED_VIEW, SNAPSHOT]),
            describe: Some(TableView::StorageStats),
        };
        self.metadata_reader(|operation| statistics_reader(self.list(operation, listing)?.as_ref()))
    }

    // A cancel finds an operation to accept, but neither call is cancellable; see
    // `transaction::run_to_verdict`.
    fn commit(&mut self) -> Result<()> {
        self.cancellation
            .run(|_| self.transaction.finish(&self.context, FinishAction::Commit))
    }

    fn rollback(&mut self) -> Result<()> {
        self.cancellation
            .run(|_| self.transaction.finish(&self.context, FinishAction::Rollback))
    }

    fn read_partition(&self, partition: impl AsRef<[u8]>) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
        // A partition stream is meant to be read alongside the connection's other partition
        // streams, so it is not superseded by whatever the connection is asked to do next.
        let operation = self.cancellation.begin_concurrent();
        let reader = read_query_partition(&self.context, &operation, partition.as_ref())?;
        Ok(operation_reader(reader, operation))
    }
}

#[cfg(test)]
mod tests;
