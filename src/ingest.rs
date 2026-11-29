//! BigQuery bulk ingestion: validate the target and schema, prepare the table, then write and
//! commit rows through the Storage Write API.

use std::sync::Arc;

use adbc_core::constants::{
    ADBC_INGEST_OPTION_MODE, ADBC_INGEST_OPTION_MODE_APPEND, ADBC_INGEST_OPTION_MODE_CREATE_APPEND,
    ADBC_INGEST_OPTION_MODE_REPLACE,
};
use adbc_core::error::{Result, Status};
use adbc_core::options::IngestMode;
use arrow_array::RecordBatchReader;
use arrow_schema::Schema;

use crate::cancellation::Operation;
use crate::clients::ClientState;
use crate::error::{append_remedy, error, invalid_state};
use crate::identifiers::{ProjectIdentifier, write_quoted_identifier};
use crate::query::{QueryContext, QueryDefaults, execute_driver_statement};
use crate::rest::metadata::{MetadataClient, MetadataError, Table, TableId, TableView};
use crate::rest::model::TableSchema;
use crate::rest::rejection::service_error;
use crate::rest::request::RequestStart;
use crate::runtime::SharedRuntime;

mod align;
pub(crate) mod normalize;
pub(crate) mod schema;
mod write;

use align::{align_with_table, has_null_field};
use schema::{
    arrow_schema_to_bigquery, create_or_replace_table_ddl, normalize_schema,
    reject_repeated_timestamps, schemaless_target, schemas_match, storage_write_schema,
    validate_existing_schema, validate_ingestible_target,
};
#[cfg(feature = "benchmark")]
pub(crate) use write::encode_for_benchmark;
use write::{CommitFailure, FirstBatch, check_append_schema, read_batch, write_batches};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct IngestOptions {
    pub(crate) mode: IngestMode,
    pub(crate) target_catalog: Option<ProjectIdentifier>,
    pub(crate) target_db_schema: Option<String>,
    pub(crate) target_table: Option<String>,
}

impl Default for IngestOptions {
    fn default() -> Self {
        Self {
            mode: IngestMode::Create,
            target_catalog: None,
            target_db_schema: None,
            target_table: None,
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct IngestContext<'a> {
    pub(crate) runtime: &'a SharedRuntime,
    pub(crate) state: &'a Arc<ClientState>,
    pub(crate) billing_project_id: Option<&'a ProjectIdentifier>,
    /// The project an unqualified target lands in: the statement's default project, else the
    /// connection's current catalog, else the billing project.
    pub(crate) current_catalog: Option<&'a ProjectIdentifier>,
    /// The dataset an unqualified target lands in: the statement's default dataset, else the
    /// connection's current schema.
    pub(crate) current_schema: Option<&'a str>,
    /// The database location: the one execution setting ingest DDL carries (see
    /// [`run_ingest_ddl`]).
    pub(crate) location: Option<&'a str>,
    pub(crate) operation: &'a Operation,
}

/// Checks the target, schema and ingest mode for `bigquery.query.dry_run`.
/// Reads table metadata but preserves the bound stream, so row values are not validated.
///
/// The checks run in the ingest's order: a schema that leaves an AppendRows request no room for
/// rows is refused before a `create` or `replace` reads its target, though an ingest of an empty
/// stream, which sends no append, would not refuse it.
pub(crate) fn validate_ingest(
    context: IngestContext<'_>,
    options: &IngestOptions,
    schema: &Schema,
) -> Result<()> {
    let target = Target::resolve(context, options)?;
    let settled = target.settle_schema(schema)?;
    check_append_schema(Arc::new(storage_write_schema(&settled.normalized_schema)))?;
    if settled.plan.is_none() {
        target.plan(&settled.table_schema)?;
    }
    Ok(())
}

pub(crate) fn execute_ingest(
    context: IngestContext<'_>,
    options: &IngestOptions,
    mut reader: Box<dyn RecordBatchReader + Send>,
) -> Result<i64> {
    let target = Target::resolve(context, options)?;
    let input_schema = reader.schema();
    let settled = target.settle_schema(&input_schema)?;
    let normalized_schema = Arc::new(storage_write_schema(&settled.normalized_schema));
    // Check the first batch whole before CREATE or REPLACE can mutate the target. An append into
    // an existing table changes nothing before its commit, so it checks each row once, as it is
    // sent.
    let check_first_rows = settled.plan != Some(TablePlan::Reuse);
    let first = loop {
        context.operation.check()?;
        let Some(batch) = reader.next() else {
            break None;
        };
        let batch = read_batch(batch, &input_schema)?;
        if batch.num_rows() != 0 {
            break Some(FirstBatch::new(
                normalized_schema,
                batch,
                check_first_rows,
                context.operation,
            )?);
        }
    };
    let table_schema = settled.table_schema;
    let plan = match settled.plan {
        Some(plan) => plan,
        // Its insert learns of an existing table atomically, so a `create` reads nothing first.
        None if options.mode == IngestMode::Create => TablePlan::Create,
        None => target.plan(&table_schema)?,
    };
    let plan = target.prepare(&table_schema, plan)?;
    let table = target.table;
    let table_path = table.storage_path();

    // New rows become visible only at commit; Recreate has already removed the old rows.
    let staged: Result<_> = (|| {
        context.operation.check()?;
        let Some(first) = first else {
            if plan == TablePlan::Truncate {
                target.truncate(Some(context.operation))?;
            }
            return Ok(None);
        };
        let write_client = context
            .state
            .write_client(context.runtime, Some(context.operation))?;
        let stream = context.runtime.block_on(write_batches(
            &write_client,
            &table_path,
            input_schema,
            first,
            reader,
            context.operation,
        ))?;
        // Check cancellation before Truncate removes the old rows.
        context.operation.check()?;
        Ok(Some(stream))
    })();
    let stream = match staged {
        Ok(Some(stream)) => stream,
        Ok(None) => return Ok(0),
        Err(failure) if options.mode == IngestMode::Create => {
            // Even an empty-table check followed by DROP can race a concurrent writer's commit.
            // Keep the table; this ingest has not committed any rows, so retrying append is safe.
            return Err(kept_created_table(
                failure,
                table,
                "committed no rows but kept",
                false,
            ));
        }
        Err(failure) if plan == TablePlan::Recreate => return Err(recreated(failure, table)),
        Err(failure) => return Err(failure),
    };

    if plan == TablePlan::Truncate {
        // The target is emptied only once every row is on the finalized stream (which TRUNCATE
        // leaves intact), so a replace that fails while uploading keeps the old rows. From here
        // the ingest runs to its commit uncancellable: a cancel interrupting a TRUNCATE that had
        // landed would leave the table empty with the new rows uncommitted.
        target
            .truncate(None)
            .map_err(|failure| noted(failure, "none of this ingest's rows were committed"))?;
    }
    context
        .runtime
        .block_on(stream.commit(&table_path))
        .map_err(|failure: CommitFailure| match plan {
            TablePlan::Truncate => noted(
                failure.error,
                &format!("this replace had already emptied {table}"),
            ),
            TablePlan::Recreate => recreated(failure.error, table),
            // The commit says whether its rows can be retried, but not that a `create` retry
            // would only meet the table this one created.
            TablePlan::Create if options.mode == IngestMode::Create => {
                kept_created_table(failure.error, table, "kept", failure.outcome_unknown)
            }
            TablePlan::Reuse | TablePlan::Create => failure.error,
        })
}

/// `failure` with `note` appended to its message, ahead of any job link (see [`append_remedy`]).
fn noted(mut failure: adbc_core::error::Error, note: &str) -> adbc_core::error::Error {
    append_remedy(&mut failure, note);
    failure
}

/// Tells the caller of a failed `create` that the table it created remains, so a retry in that
/// mode would only meet it. `outcome` is what the ingest did, ending in the table being kept.
///
/// Appending is the retry only when none of the rows can have been committed: after a commit that
/// ended without BigQuery's verdict, every row may already be in the table, and appending them
/// again would write each twice.
fn kept_created_table(
    failure: adbc_core::error::Error,
    table: TableId<'_>,
    outcome: &str,
    rows_may_be_committed: bool,
) -> adbc_core::error::Error {
    let remedy = if rows_may_be_committed {
        "check its rows before any retry, since appending them again could duplicate them"
            .to_owned()
    } else {
        format!(
            "retry with {ADBC_INGEST_OPTION_MODE}={ADBC_INGEST_OPTION_MODE_APPEND:?}, or drop the \
             table and retry"
        )
    };
    noted(
        failure,
        &format!("the ingest {outcome} the table it created, {table}; {remedy}"),
    )
}

/// Tells the caller of a `replace` that failed after recreating its target that the old table's
/// rows are gone, since nothing else in the failure would.
fn recreated(failure: adbc_core::error::Error, table: TableId<'_>) -> adbc_core::error::Error {
    noted(
        failure,
        &format!(
            "this replace had already recreated {table} with the bound schema, so its previous \
             rows are gone"
        ),
    )
}

/// How long BigQuery may take over ingest DDL nothing can cancel, counted from the job's creation.
/// Generous, as a job can queue behind a busy reservation. BigQuery stops the job rather than the
/// driver abandoning it, so no `TRUNCATE` stays queued to land after a rerun's commit.
const UNCANCELLABLE_DDL_TIMEOUT_MS: i64 = 600_000;

/// Table action derived from read-only metadata and schema comparison.
/// Create-only execution skips this lookup and lets the insert check existence.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TablePlan {
    /// The target exists and its schema already accepts the bound data.
    Reuse,
    /// The target does not exist and must be created.
    Create,
    /// A `replace` over a table whose schema matches: empty it in place, once the rows are staged.
    Truncate,
    /// A `replace` over a table with a different schema: use `CREATE OR REPLACE TABLE`.
    Recreate,
}

/// The schemas an ingest writes under, and its table action if schema resolution planned it.
struct IngestSchema {
    /// What every batch is normalized to.
    normalized_schema: Schema,
    /// The BigQuery schema the rows are written under.
    table_schema: TableSchema,
    /// Appends inspect and validate the target before reading rows. Other modes defer planning
    /// until the first batch is valid, or until a dry run has checked the schema.
    plan: Option<TablePlan>,
}

/// An ingest's resolved target table, with the context and client that reach it.
struct Target<'a> {
    context: IngestContext<'a>,
    metadata: MetadataClient,
    table: TableId<'a>,
    mode: IngestMode,
}

impl<'a> Target<'a> {
    fn resolve(context: IngestContext<'a>, options: &'a IngestOptions) -> Result<Self> {
        context.operation.check()?;
        let table = resolve_table(context.current_catalog, context.current_schema, options)?;
        Ok(Self {
            context,
            metadata: context.state.metadata_client(context.runtime)?,
            table,
            mode: options.mode,
        })
    }

    /// Converts the bound schema for an ingest in this target's mode.
    ///
    /// Every check the bound schema allows on its own runs before any request. An append then
    /// reads its target, which settles what the bound schema leaves open (see [`align`]); a `Null`
    /// field waits for that. Other modes read the target, if at all, only once the first batch is
    /// known to be valid.
    fn settle_schema(&self, schema: &Schema) -> Result<IngestSchema> {
        let mut normalized_schema = normalize_schema(schema)?;
        let appends = matches!(self.mode, IngestMode::Append | IngestMode::CreateAppend);
        if !appends || !has_null_field(normalized_schema.fields()) {
            let table_schema = checked_table_schema(&normalized_schema)?;
            if !appends {
                return Ok(IngestSchema {
                    normalized_schema,
                    table_schema,
                    plan: None,
                });
            }
        }
        let table = self.table;
        let existing = self.fetch()?;
        // A target that cannot take the append at all is the error to report, not what its
        // columns make of the bound fields, nor a `Null` field it left untyped.
        if let Some(found) = &existing {
            validate_ingestible_target(table, &found.table_type)?;
            if let Some(actual) = &found.schema {
                normalized_schema = align_with_table(&normalized_schema, actual)?;
            }
        }
        if has_null_field(normalized_schema.fields()) {
            match &existing {
                None if self.mode == IngestMode::Append => return Err(missing_target(table)),
                Some(found) if found.schema.is_none() => return Err(schemaless_target(table)),
                _ => {}
            }
        }
        let table_schema = checked_table_schema(&normalized_schema)?;
        let plan = self.decide(existing, &table_schema)?;
        Ok(IngestSchema {
            table_schema,
            normalized_schema,
            plan: Some(plan),
        })
    }

    /// Reads the target's metadata; `None` if it does not exist.
    fn fetch(&self) -> Result<Option<Table>> {
        let Self { context, table, .. } = self;
        // Basic includes the object type, needed to reject views and external tables.
        match context.runtime.block_on(self.metadata.get_table(
            Some(context.operation),
            *table,
            TableView::Basic,
        )) {
            Ok(existing) => Ok(Some(existing)),
            Err(source) if source.is_not_found() => Ok(None),
            Err(source) => {
                Err(source.into_error(&format!("failed to inspect BigQuery ingest target {table}")))
            }
        }
    }

    /// Reads the target and decides what the ingest does with it.
    fn plan(&self, expected_schema: &TableSchema) -> Result<TablePlan> {
        self.decide(self.fetch()?, expected_schema)
    }

    fn decide(&self, existing: Option<Table>, expected_schema: &TableSchema) -> Result<TablePlan> {
        let table = self.table;
        match (self.mode, existing) {
            (IngestMode::Create, Some(_)) => {
                Err(error(already_exists(table), Status::AlreadyExists))
            }
            (IngestMode::Append, None) => Err(missing_target(table)),
            (IngestMode::Append | IngestMode::CreateAppend, Some(existing)) => {
                validate_ingestible_target(table, &existing.table_type)?;
                validate_existing_schema(table, existing.schema.as_ref(), expected_schema)
                    .map(|()| TablePlan::Reuse)
            }
            (IngestMode::Replace, Some(existing)) => {
                // Reject non-table objects before issuing CREATE OR REPLACE TABLE.
                validate_ingestible_target(table, &existing.table_type)?;
                Ok(
                    if existing
                        .schema
                        .as_ref()
                        .is_some_and(|actual| schemas_match(actual, expected_schema))
                    {
                        TablePlan::Truncate
                    } else {
                        TablePlan::Recreate
                    },
                )
            }
            (IngestMode::Create | IngestMode::Replace | IngestMode::CreateAppend, None) => {
                Ok(TablePlan::Create)
            }
        }
    }

    /// Creates or recreates the target as `plan` says, and returns the plan the target ended up
    /// with. A `Truncate` is left to the caller, which runs it only once the rows are ready to
    /// commit.
    fn prepare(&self, expected_schema: &TableSchema, mut plan: TablePlan) -> Result<TablePlan> {
        if plan == TablePlan::Create && !self.create(expected_schema)? {
            // Another writer created the target between lookup and insert. Replan against it.
            plan = self.plan(expected_schema)?;
            if plan == TablePlan::Create {
                return Err(error(
                    format!(
                        "BigQuery ingest target {} was created by another writer and then removed \
                         while this ingest prepared it; retry the ingest",
                        self.table
                    ),
                    Status::IO,
                ));
            }
        }
        if plan == TablePlan::Recreate {
            self.recreate(expected_schema)?;
        }
        Ok(plan)
    }

    /// The table name as a GoogleSQL statement has to spell it: one backtick-quoted
    /// `project.dataset.table`.
    fn quoted_name(&self) -> String {
        let TableId {
            project_id,
            dataset_id,
            table_id,
        } = self.table;
        let mut quoted = String::new();
        write_quoted_identifier(&mut quoted, &[project_id, dataset_id, table_id]);
        quoted
    }

    fn truncate(&self, operation: Option<&Operation>) -> Result<()> {
        let statement = format!("TRUNCATE TABLE {}", self.quoted_name());
        self.run_ddl(operation, &statement, ("empty", "emptied"))
    }

    /// Atomically replaces a target whose schema differs, avoiding a delete/create gap.
    fn recreate(&self, expected_schema: &TableSchema) -> Result<()> {
        let ddl = create_or_replace_table_ddl(&self.quoted_name(), expected_schema)?;
        self.run_ddl(Some(self.context.operation), &ddl, ("replace", "replaced"))
    }

    /// Runs ingest DDL with only the configured location. User query options such as
    /// destination tables, batch priority and session creation do not apply to these statements.
    /// `verb` and `done` say what the statement does to its target's rows. With no `operation` to
    /// cancel it, the statement carries [`UNCANCELLABLE_DDL_TIMEOUT_MS`].
    ///
    /// A statement that was sent and then cancelled or left unanswered cannot say the target is
    /// untouched: BigQuery can finish a statement it was asked to cancel, or whose answer was
    /// lost. A cancel that arrived before it was sent changed nothing, and says nothing more.
    fn run_ddl(
        &self,
        operation: Option<&Operation>,
        statement: &str,
        (verb, done): (&str, &str),
    ) -> Result<()> {
        let Self { context, table, .. } = self;
        let labelled = |mut source: adbc_core::error::Error| {
            source.message = format!(
                "failed to {verb} BigQuery ingest target {table}: {}",
                source.message
            );
            source
        };
        if let Some(operation) = operation {
            operation.check().map_err(labelled)?;
        }
        execute_driver_statement(
            context.runtime,
            context.state,
            context.billing_project_id,
            QueryContext {
                defaults: QueryDefaults::default(),
                location: context.location,
                session_id: None,
                operation,
            },
            statement,
            if operation.is_some() {
                0
            } else {
                UNCANCELLABLE_DDL_TIMEOUT_MS
            },
        )
        .map_err(|source| {
            let failure = labelled(source);
            if !without_verdict(failure.status) {
                return failure;
            }
            noted(
                failure,
                &format!(
                    "BigQuery may still have {done} {table}, in which case its previous rows are \
                     gone"
                ),
            )
        })
    }

    /// Creates the target, answering `false` when it already exists under a mode other than
    /// `create`, all of which can write into it instead.
    fn create(&self, schema: &TableSchema) -> Result<bool> {
        let Self {
            context,
            table,
            mode,
            ..
        } = self;
        let start = RequestStart::default();
        match context.runtime.block_on(self.metadata.insert_table(
            Some(context.operation),
            *table,
            schema,
            &start,
        )) {
            Ok(()) => Ok(true),
            Err(MetadataError::Rejected(status, body))
                if status == reqwest::StatusCode::CONFLICT =>
            {
                if *mode != IngestMode::Create {
                    return Ok(false);
                }
                // Create mode skips the preflight read, so the insert's conflict is where it
                // learns the table exists. The rendered rejection is kept only for its reason and
                // HTTP details.
                let mut failure = service_error("", status, &body);
                failure.message = format!("{} (HTTP 409)", already_exists(*table));
                failure.status = Status::AlreadyExists;
                Err(failure)
            }
            Err(source) => {
                let mut failure =
                    source.into_error(&format!("failed to create BigQuery ingest target {table}"));
                // The insert is resent only after a refusal that created nothing (see
                // `send_with_retry`), so a rerun is the retry, and a `create` rerun would only
                // meet the table if this one landed. An insert that never reached BigQuery
                // (cancelled before it was sent, or unable to connect), or that BigQuery refused
                // on every attempt, created nothing and says nothing more.
                if start.started() && without_verdict(failure.status) {
                    append_remedy(
                        &mut failure,
                        &format!("BigQuery may still have created {table}"),
                    );
                    if *mode == IngestMode::Create {
                        append_remedy(
                            &mut failure,
                            &format!(
                                "retry with {ADBC_INGEST_OPTION_MODE}=\
                                 {ADBC_INGEST_OPTION_MODE_CREATE_APPEND:?}, which writes into it \
                                 if it exists, or check for it before retrying"
                            ),
                        );
                    }
                }
                Err(failure)
            }
        }
    }
}

/// The table an ingest writes to. Each part comes from the ingest options, else from the
/// statement's defaults, which already fall back to the connection's current catalog and schema
/// and the billing project. Every name was validated when the option holding it was set.
fn resolve_table<'a>(
    default_catalog: Option<&'a ProjectIdentifier>,
    default_schema: Option<&'a str>,
    options: &'a IngestOptions,
) -> Result<TableId<'a>> {
    let project_id = options
        .target_catalog
        .as_ref()
        .or(default_catalog)
        .ok_or_else(|| {
            invalid_state(
                "bulk ingest needs a BigQuery project; set adbc.ingest.target_catalog or \
                 bigquery.project_id",
            )
        })?;
    let dataset_id = options
        .target_db_schema
        .as_deref()
        .or(default_schema)
        .ok_or_else(|| {
            invalid_state(
                "bulk ingest needs a BigQuery dataset; set adbc.ingest.target_db_schema or \
                 bigquery.dataset_id",
            )
        })?;
    let table_id = options.target_table.as_deref().ok_or_else(|| {
        invalid_state("bulk ingest needs a target table; set adbc.ingest.target_table")
    })?;
    Ok(TableId {
        project_id: project_id.as_str(),
        dataset_id,
        table_id,
    })
}

/// The BigQuery schema a normalized schema is written under, checked for what Storage Write
/// cannot append.
fn checked_table_schema(normalized_schema: &Schema) -> Result<TableSchema> {
    let table_schema = arrow_schema_to_bigquery(normalized_schema)?;
    reject_repeated_timestamps(&table_schema)?;
    Ok(table_schema)
}

/// Whether a request that failed with `status` may still have been carried out: BigQuery can
/// finish a request it was asked to cancel, or whose answer was lost or never came.
fn without_verdict(status: Status) -> bool {
    matches!(
        status,
        Status::Cancelled | Status::IO | Status::Timeout | Status::Unknown
    )
}

fn missing_target(table: TableId<'_>) -> adbc_core::error::Error {
    error(
        format!("BigQuery ingest target {table} does not exist"),
        Status::NotFound,
    )
}

fn already_exists(table: TableId<'_>) -> String {
    format!(
        "BigQuery ingest target {table} already exists; set {ADBC_INGEST_OPTION_MODE} to \
         {ADBC_INGEST_OPTION_MODE_APPEND:?} or {ADBC_INGEST_OPTION_MODE_REPLACE:?}"
    )
}

#[cfg(test)]
mod tests;
