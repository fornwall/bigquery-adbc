//! Statement option dispatch and validation.

use std::sync::Arc;

use adbc_core::Optionable;
use adbc_core::constants::ADBC_OPTION_VALUE_DISABLED;
use adbc_core::error::{Error, Result};
use adbc_core::options::{OptionStatement, OptionValue};

use crate::dbt::statement::dbt_statement_option;
use crate::error::{
    invalid_argument, invalid_state, not_found, not_implemented, option_not_set,
    option_set_refusal, option_value_json, unknown_or_wrong_type, wrong_option_type,
};
use crate::identifiers::{ProjectIdentifier, validate_dataset_id, validate_table_id};
use crate::options::OptionKind;
use crate::options::keys::OPTION_BIND_BY_NAME;
use crate::options::{
    boolean_option, boolean_value, dataset_needs_a_project, enum_value, ingest_mode_value,
    integer_value, json_object_value, refuse_enabling, string_value, validate_ingest_method,
};
use crate::parameters::ParameterMode;
use crate::query::QualifiedTableName;
use crate::{BigQueryBulkIngestMethod, BigQueryStatementOption as BqOption};

use super::BigQueryStatement;
use super::operations::StatementMode;

impl Optionable for BigQueryStatement {
    type Option = OptionStatement;

    fn set_option(&mut self, key: Self::Option, value: OptionValue) -> Result<()> {
        // Many options affect the parameter dry run (the parameter mode, the name-resolution
        // defaults), so every option drops the memo rather than keeping a list that could drift.
        *self.parameter_schema.get_mut() = None;
        // Options that name tables resolve them against the connection's namespace as it is now.
        self.refresh_namespace();
        let name = key.as_ref();
        match &key {
            key if is_bind_by_name_option(key) => {
                self.parameter_mode = if boolean_value(name, value)? {
                    ParameterMode::Named
                } else {
                    ParameterMode::Positional
                };
            }
            key if let Some(option) = statement_option_key(key) => {
                self.set_bigquery_option(option, name, value)?;
            }
            OptionStatement::IngestMode => self.ingest.mode = ingest_mode_value(name, value)?,
            OptionStatement::TargetTable => {
                let value = string_value(name, value)?;
                if value.is_empty() {
                    // An empty value only clears the ingest target; a SQL query that was
                    // already set on the statement stays configured.
                    self.ingest.target_table = None;
                } else {
                    // Checked before the statement enters ingest mode, so a name that cannot
                    // work leaves the statement exactly as it was.
                    validate_table_id(&format!("BigQuery option {name}"), &value)?;
                    self.enter_mode(StatementMode::Ingest);
                    self.ingest.target_table = Some(value);
                }
            }
            OptionStatement::TargetCatalog => {
                self.ingest.target_catalog =
                    ProjectIdentifier::from_option(name, string_value(name, value)?)?;
            }
            OptionStatement::TargetDbSchema => {
                let value = string_value(name, value)?;
                validate_dataset_id(&format!("BigQuery option {name}"), &value)?;
                self.ingest.target_db_schema = (!value.is_empty()).then_some(value);
            }
            OptionStatement::Temporary => refuse_enabling(
                name,
                value,
                "temporary tables are not implemented for BigQuery bulk ingest; ingest into a \
                 named table instead",
            )?,
            OptionStatement::Incremental => refuse_enabling(
                name,
                value,
                "AdbcStatementExecutePartitions returns all partitions together once the query \
                 completes",
            )?,
            _ => return Err(option_set_refusal("statement", name)),
        }
        Ok(())
    }

    fn get_option_string(&self, key: Self::Option) -> Result<String> {
        let value = match &key {
            key if is_bind_by_name_option(key) => {
                Some(boolean_option(self.parameter_mode == ParameterMode::Named))
            }
            key if let Some(option) = statement_option_key(key) => {
                self.bigquery_option_string(option, key.as_ref())?
            }
            OptionStatement::IngestMode => Some(String::from(self.ingest.mode)),
            OptionStatement::TargetTable => self.ingest.target_table.clone(),
            OptionStatement::TargetCatalog => {
                self.ingest.target_catalog.as_deref().map(str::to_owned)
            }
            OptionStatement::TargetDbSchema => self.ingest.target_db_schema.clone(),
            OptionStatement::Temporary | OptionStatement::Incremental => {
                Some(ADBC_OPTION_VALUE_DISABLED.to_owned())
            }
            _ => return Err(wrong_accessor(&key, "a string")),
        };
        value.ok_or_else(|| option_not_set(key.as_ref()))
    }

    fn get_option_bytes(&self, key: Self::Option) -> Result<Vec<u8>> {
        match statement_option_key(&key) {
            Some(BqOption::CsvSchema) => self
                .dbt
                .csv_schema()
                .map(<[u8]>::to_vec)
                .ok_or_else(|| option_not_set(key.as_ref())),
            _ => Err(wrong_accessor(&key, "bytes")),
        }
    }

    fn get_option_int(&self, key: Self::Option) -> Result<i64> {
        let results = &self.context.result_options;
        match statement_option_key(&key) {
            Some(BqOption::MaximumBytesBilled) => Ok(self.query_options.maximum_bytes_billed),
            Some(BqOption::JobTimeout) => Ok(self.query_options.job_timeout_ms),
            Some(BqOption::MaximumBillingTier) => {
                Err(not_found(maximum_billing_tier_unsupported(key.as_ref())))
            }
            Some(BqOption::PrefetchConcurrency) => Ok(results.prefetch_concurrency_option_value()),
            Some(BqOption::DataprocPoolingTimeout) => Ok(self.dbt.pooling_timeout_seconds()),
            _ => Err(wrong_accessor(&key, "an integer")),
        }
    }

    /// `adbc.statement.exec.progress` and `adbc.statement.exec.max_progress`: bytes processed as
    /// reported by responses already received, the maximum staying adbc.h's "not known" 0.0 until
    /// a terminal response. Neither getter sends a request, and the export layer answers both
    /// without the statement's state lock, so a monitoring thread may poll during an execute.
    fn get_option_double(&self, key: Self::Option) -> Result<f64> {
        match key {
            OptionStatement::Progress => Ok(self.progress.current()),
            OptionStatement::MaxProgress => Ok(self.progress.maximum()),
            key => Err(wrong_accessor(&key, "a double")),
        }
    }
}

impl BigQueryStatement {
    fn set_bigquery_option(
        &mut self,
        option: BqOption,
        name: &str,
        value: OptionValue,
    ) -> Result<()> {
        let query = &mut self.query_options;
        match option {
            dbt_statement_option!() => {
                let defaults = self.context.statement_defaults(&self.query_options);
                if let Some(mode) = self.dbt.set_option(option, name, value, defaults)? {
                    self.enter_mode(StatementMode::Dbt(mode));
                }
            }
            BqOption::BulkIngestMethod => validate_ingest_method(name, value)?,
            BqOption::ParameterMode => self.parameter_mode = enum_value(name, value)?,
            BqOption::DestinationTable => {
                let value = string_value(name, value)?;
                self.query_options.destination_table =
                    self.query_defaults().table_option(name, &value)?;
            }
            BqOption::DefaultProjectId => {
                let project = ProjectIdentifier::from_option(name, string_value(name, value)?)?;
                if project.is_none()
                    && query.default_dataset_id.is_some()
                    && self.context.current_catalog.is_none()
                    && self.context.billing_project_id.is_none()
                {
                    let dataset = BqOption::DefaultDatasetId.as_str();
                    return Err(invalid_state(format!(
                        "BigQuery option {name} cannot be cleared while the statement option \
                         {dataset} is set and no other project is configured; clear {dataset} \
                         first, or set the connection option adbc.connection.catalog or the \
                         database option bigquery.project_id",
                    )));
                }
                query.default_project_id = project;
            }
            BqOption::DefaultDatasetId => {
                let value = string_value(name, value)?;
                if !value.is_empty() && self.query_defaults().catalog.is_none() {
                    return Err(dataset_needs_a_project(
                        &format!("the statement option {name}"),
                        &[
                            "the statement option bigquery.query.default_project_id",
                            "the connection option adbc.connection.catalog",
                            "the database option bigquery.project_id",
                        ],
                    ));
                }
                validate_dataset_id(&format!("BigQuery option {name}"), &value)?;
                self.query_options.default_dataset_id =
                    (!value.is_empty()).then(|| Arc::from(value));
            }
            BqOption::CreateDisposition => query.create_disposition = enum_value(name, value)?,
            BqOption::WriteDisposition => query.write_disposition = enum_value(name, value)?,
            BqOption::Priority => query.priority = enum_value(name, value)?,
            BqOption::MaximumBytesBilled => {
                query.maximum_bytes_billed = override_value(name, value)?;
            }
            BqOption::JobTimeout => query.job_timeout_ms = override_value(name, value)?,
            BqOption::Reservation => {
                let value = string_value(name, value)?;
                query.reservation = (!value.is_empty()).then(|| Arc::from(value));
            }
            BqOption::Labels => {
                let value = string_value(name, value)?;
                query.labels =
                    json_object_value(name, &value, "a JSON object of string label values")?;
            }
            BqOption::LinkFailedJob => self.link_failed_job = boolean_value(name, value)?,
            // Refused before its value is parsed: no value of a removed option is valid.
            BqOption::MaximumBillingTier => {
                return Err(not_implemented(maximum_billing_tier_unsupported(name)));
            }
            BqOption::PrefetchConcurrency => self
                .context
                .result_options
                .set_prefetch_concurrency(name, integer_value(name, value)?)?,
            BqOption::UnorderedRead => {
                self.context.result_options.unordered_read = boolean_value(name, value)?;
            }
            BqOption::UseStorageApiDisabledClient => {
                // Only the connection setter clears the shared per-project Storage Read refusal.
                self.context.result_options.use_storage_read = !boolean_value(name, value)?;
            }
            BqOption::CreateSession => query.create_session = boolean_value(name, value)?,
            BqOption::DisableQueryCache => query.disable_query_cache = boolean_value(name, value)?,
            BqOption::DryRun => query.dry_run = boolean_value(name, value)?,
        }
        Ok(())
    }

    /// Returns `None` for unset options and the effective value for options with defaults.
    fn bigquery_option_string(&self, option: BqOption, name: &str) -> Result<Option<String>> {
        let query = &self.query_options;
        let results = &self.context.result_options;
        Ok(match option {
            dbt_statement_option!() => return self.dbt.option_string(option, name),
            BqOption::BulkIngestMethod => {
                Some(BigQueryBulkIngestMethod::StorageWrite.as_str().to_owned())
            }
            BqOption::ParameterMode => Some(self.parameter_mode.as_str().to_owned()),
            BqOption::DestinationTable => query
                .destination_table
                .as_ref()
                .map(QualifiedTableName::as_option_value),
            // The defaults a query resolves names against, the connection's included.
            BqOption::DefaultProjectId => self
                .current_context()
                .statement_defaults(query)
                .catalog
                .map(|project_id| project_id.as_str().to_owned()),
            BqOption::DefaultDatasetId => self
                .current_context()
                .statement_defaults(query)
                .db_schema
                .map(str::to_owned),
            BqOption::CreateDisposition => Some(query.create_disposition.as_str().to_owned()),
            BqOption::WriteDisposition => Some(query.write_disposition.as_str().to_owned()),
            BqOption::Priority => Some(query.priority.as_str().to_owned()),
            BqOption::CreateSession => Some(boolean_option(query.create_session)),
            BqOption::DisableQueryCache => Some(boolean_option(query.disable_query_cache)),
            BqOption::DryRun => Some(boolean_option(query.dry_run)),
            BqOption::Reservation => query.reservation.as_deref().map(str::to_owned),
            BqOption::Labels => query
                .labels
                .as_ref()
                .map(|labels| option_value_json(labels.as_ref(), "job labels"))
                .transpose()?,
            BqOption::LinkFailedJob => Some(boolean_option(self.link_failed_job)),
            BqOption::UnorderedRead => Some(boolean_option(results.unordered_read)),
            BqOption::UseStorageApiDisabledClient => {
                Some(boolean_option(!results.use_storage_read))
            }
            // The integer options, which read back through `get_option_int`.
            BqOption::JobTimeout
            | BqOption::MaximumBillingTier
            | BqOption::MaximumBytesBilled
            | BqOption::PrefetchConcurrency => {
                return Err(wrong_option_type(name, option.option_kind(), "a string"));
            }
        })
    }
}

/// An integer query option whose override zero clears and whose negative values mean nothing.
fn override_value(key: &str, value: OptionValue) -> Result<i64> {
    let value = integer_value(key, value)?;
    if value < 0 {
        return Err(invalid_argument(format!(
            "BigQuery option {key} must not be negative; zero clears the override"
        )));
    }
    Ok(value)
}

fn statement_option_key(key: &OptionStatement) -> Option<BqOption> {
    let OptionStatement::Other(name) = key else {
        return None;
    };
    BqOption::from_name(name)
}

fn is_bind_by_name_option(key: &OptionStatement) -> bool {
    matches!(key, OptionStatement::Other(name) if name == OPTION_BIND_BY_NAME)
}

/// A getter's refusal of a key it does not serve: a known option of another type reports both
/// types, anything else is an unknown option.
///
/// The double-typed progress options are handled here because [`OptionKind`] has no double
/// variant.
fn wrong_accessor(key: &OptionStatement, requested: &str) -> Error {
    let kind = match key {
        OptionStatement::Progress | OptionStatement::MaxProgress => {
            return not_found(format!(
                "BigQuery option {} has type double, but was requested as {requested}",
                key.as_ref()
            ));
        }
        OptionStatement::IngestMode
        | OptionStatement::TargetTable
        | OptionStatement::TargetCatalog
        | OptionStatement::TargetDbSchema
        | OptionStatement::Temporary
        | OptionStatement::Incremental => Some(OptionKind::String),
        key if is_bind_by_name_option(key) => Some(OptionKind::String),
        key => statement_option_key(key).map(BqOption::option_kind),
    };
    unknown_or_wrong_type("statement", key.as_ref(), kind, requested)
}

/// The deprecated option's refusal: `NOT_IMPLEMENTED` from the setter, and `NOT_FOUND` from the
/// getters, the only failure adbc.h documents for `AdbcStatementGetOptionInt`.
fn maximum_billing_tier_unsupported(key: &str) -> String {
    format!(
        "BigQuery option {key} is deprecated by Google and is not supported; cap query cost with \
         {} instead",
        BqOption::MaximumBytesBilled.as_str()
    )
}
