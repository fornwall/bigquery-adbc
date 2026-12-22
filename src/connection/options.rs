//! Connection options.

use adbc_core::Optionable;
use adbc_core::constants::{
    ADBC_OPTION_ISOLATION_LEVEL_DEFAULT, ADBC_OPTION_ISOLATION_LEVEL_SNAPSHOT, ADBC_OPTION_VALUE_DISABLED,
};
use adbc_core::error::Result;
use adbc_core::options::{OptionConnection, OptionValue};

use super::BigQueryConnection;
use crate::error::{not_implemented, option_get_refusal, option_not_set, option_set_refusal};
use crate::options::{
    BigQueryConnectionOption as O, BigQueryDatabaseOption, CONNECTION, OptionKind, STORAGE_WRITE, StringEnum as _,
    boolean_value, positive_integer_value, quoted_list, refuse_enabling, string_value, validate_ingest_method,
};
use crate::transaction::FinishAction;

impl Optionable for BigQueryConnection {
    type Option = OptionConnection;

    fn set_option(&mut self, key: Self::Option, value: OptionValue) -> Result<()> {
        let name = key.as_ref();
        if let Some(option) = O::from_name(name) {
            let results = &mut self.context.result_options;
            match option {
                O::GetObjectsSkipTableMetadata => self.get_objects_skip_table_metadata = boolean_value(name, value)?,
                O::GetObjectsDisableWildcards => self.get_objects_disable_wildcards = boolean_value(name, value)?,
                O::SkipHiddenDatasets => self.hidden_objects.skip_hidden_datasets = boolean_value(name, value)?,
                O::SkipQueryResultTables => self.hidden_objects.skip_query_result_tables = boolean_value(name, value)?,
                O::BulkIngestMethod => validate_ingest_method(name, value)?,
                O::PrefetchConcurrency => results.prefetch_concurrency = positive_integer_value(name, value)?,
                O::UnorderedRead => results.unordered_read = boolean_value(name, value)?,
                O::UseStorageApiDisabledClient => {
                    results.use_storage_read = !boolean_value(name, value)?;
                    // Re-enabling on a connection retries Storage Read after a permission change.
                    // Statement overrides must not reset this shared per-project refusal.
                    if results.use_storage_read
                        && let Some(project) = &self.context.billing_project_id
                    {
                        self.context.state.enable_storage_read(project.as_str());
                    }
                }
            }
            return Ok(());
        }
        // A clone, so the work can borrow the connection mutably.
        self.cancellation.clone().run(|operation| match key {
            OptionConnection::AutoCommit => {
                if boolean_value(name, value)? {
                    self.transaction.finish(&self.context, FinishAction::EnableAutocommit)
                } else {
                    self.transaction.disable_autocommit()
                }
            }
            OptionConnection::CurrentCatalog => self.set_current_catalog(operation, string_value(name, value)?),
            OptionConnection::CurrentSchema => self.set_current_schema(operation, string_value(name, value)?),
            OptionConnection::ReadOnly => refuse_enabling(
                name,
                value,
                "read-only connections are not implemented; restrict the credential's IAM permissions instead",
            ),
            // Both spellings describe BigQuery's snapshot isolation.
            OptionConnection::IsolationLevel => {
                let levels = [
                    ADBC_OPTION_ISOLATION_LEVEL_DEFAULT,
                    ADBC_OPTION_ISOLATION_LEVEL_SNAPSHOT,
                ];
                if levels.contains(&string_value(name, value)?.as_str()) {
                    return Ok(());
                }
                Err(not_implemented(format!(
                    "BigQuery option {name} must be {}, because BigQuery transactions are snapshot-isolated",
                    quoted_list(levels),
                )))
            }
            _ => Err(option_set_refusal(&CONNECTION, name)),
        })
    }

    fn get_option_string(&self, key: Self::Option) -> Result<String> {
        if let Some(option) = O::from_name(key.as_ref()) {
            let results = &self.context.result_options;
            let value = match option {
                O::GetObjectsSkipTableMetadata => self.get_objects_skip_table_metadata,
                O::GetObjectsDisableWildcards => self.get_objects_disable_wildcards,
                O::SkipHiddenDatasets => self.hidden_objects.skip_hidden_datasets,
                O::SkipQueryResultTables => self.hidden_objects.skip_query_result_tables,
                O::UnorderedRead => results.unordered_read,
                O::UseStorageApiDisabledClient => !results.use_storage_read,
                O::BulkIngestMethod => return Ok(STORAGE_WRITE.to_owned()),
                O::PrefetchConcurrency => {
                    return Err(option_get_refusal(&CONNECTION, key.as_ref(), OptionKind::String));
                }
            };
            return Ok(value.to_string());
        }
        // The database's project and dataset options are other names for the current ones.
        let key = match BigQueryDatabaseOption::from_name(key.as_ref()) {
            Some(BigQueryDatabaseOption::ProjectId) => OptionConnection::CurrentCatalog,
            Some(BigQueryDatabaseOption::DatasetId) => OptionConnection::CurrentSchema,
            _ => key,
        };
        let value = match key {
            OptionConnection::AutoCommit => Some(self.transaction.is_autocommit()?.to_string()),
            // The effective value: a cleared catalog resolves names in the billing project.
            OptionConnection::CurrentCatalog => self.name_catalog().map(ToString::to_string),
            OptionConnection::CurrentSchema => self.context.namespace.schema.as_deref().map(str::to_owned),
            OptionConnection::ReadOnly => Some(ADBC_OPTION_VALUE_DISABLED.to_owned()),
            OptionConnection::IsolationLevel => Some(ADBC_OPTION_ISOLATION_LEVEL_SNAPSHOT.to_owned()),
            _ => return Err(option_get_refusal(&CONNECTION, key.as_ref(), OptionKind::String)),
        };
        value.ok_or_else(|| option_not_set(key.as_ref()))
    }

    fn get_option_bytes(&self, key: Self::Option) -> Result<Vec<u8>> {
        Err(option_get_refusal(&CONNECTION, key.as_ref(), OptionKind::Bytes))
    }

    fn get_option_int(&self, key: Self::Option) -> Result<i64> {
        if O::from_name(key.as_ref()) == Some(O::PrefetchConcurrency) {
            return Ok(self.context.result_options.prefetch_concurrency);
        }
        Err(option_get_refusal(&CONNECTION, key.as_ref(), OptionKind::Int))
    }

    fn get_option_double(&self, key: Self::Option) -> Result<f64> {
        Err(option_get_refusal(&CONNECTION, key.as_ref(), OptionKind::Double))
    }
}
