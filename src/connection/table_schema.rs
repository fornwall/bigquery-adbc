//! What `get_table_schema` needs beside the fields: the table it describes, and the schema metadata.

use std::time::Duration;

use adbc_core::error::Result;
use arrow_schema::Metadata;

use super::BigQueryConnection;
use super::table_metadata::reported_table_type;
use crate::duration::format_go_duration;
use crate::error::{invalid_argument, invalid_state};
use crate::identifiers::{ProjectIdentifier, is_dot_segment};
use crate::rest::metadata::{Table, TableId};
use crate::types::temporal::format_epoch_millis;

/// A table's configuration under the keys dbt 2.0 reads. Missing values are omitted except `Type`,
/// which dbt 2.0 requires.
///
/// Moves text from the response, including potentially large view definitions.
pub(super) fn table_schema_metadata(table: Table) -> Metadata {
    // A table-level field that is published only for a materialized view.
    let max_staleness = table.materialized_view.is_some().then_some(table.max_staleness);
    let view = table.view.unwrap_or_default();
    let materialized_view = table.materialized_view.unwrap_or_default();
    let time = table.time_partitioning.unwrap_or_default();
    let range_partitioning = table.range_partitioning.unwrap_or_default();
    let range = range_partitioning.range.unwrap_or_default();
    let external = table.external_data_configuration.unwrap_or_default();
    let hive = external.hive_partitioning_options.unwrap_or_default();
    let encryption = table.encryption_configuration.unwrap_or_default();
    // dbt 2.0 parses this with an RFC 3339 parser, so the rendering must be exact.
    let expiration_time = table.expiration_time.filter(|&milliseconds| milliseconds > 0);
    let expiration_time = expiration_time.map(|milliseconds| format_epoch_millis(milliseconds, false));
    // The REST spelling, as dbt's fork of the Go driver reports.
    let table_type = reported_table_type(&table.table_type).replace(' ', "_");
    let entries = [
        ("Type", table_type),
        ("Description", table.description),
        ("ViewQuery", view.query),
        ("UseLegacySQL", text(view.use_legacy_sql)),
        ("Labels", json(&table.labels)),
        ("ResourceTags", json(&table.resource_tags)),
        ("Clustering.Fields", json(&table.clustering.unwrap_or_default().fields)),
        ("TimePartitioning.Type", time.r#type),
        ("TimePartitioning.Field", text(time.field)),
        ("TimePartitioning.Expiration", duration(time.expiration_ms)),
        ("RangePartitioning.Field", range_partitioning.field),
        ("RangePartitioning.Range.Start", range.start),
        ("RangePartitioning.Range.End", range.end),
        ("RangePartitioning.Range.Interval", range.interval),
        // Governs time and range partitioning alike.
        ("RequirePartitionFilter", text(table.require_partition_filter)),
        ("ExpirationTime", text(expiration_time)),
        ("ExternalDataConfig.SourceFormat", external.source_format),
        ("ExternalDataConfig.Compression", external.compression),
        ("ExternalDataConfig.ConnectionID", external.connection_id),
        (
            "ExternalDataConfig.ReferenceFileSchemaURI",
            external.reference_file_schema_uri,
        ),
        ("ExternalDataConfig.MetadataCacheMode", external.metadata_cache_mode),
        ("ExternalDataConfig.SourceURIs", json(&external.source_uris)),
        (
            "ExternalDataConfig.DecimalTargetTypes",
            json(&external.decimal_target_types),
        ),
        ("ExternalDataConfig.AutoDetect", text(external.auto_detect)),
        (
            "ExternalDataConfig.IgnoreUnknownValues",
            text(external.ignore_unknown_values),
        ),
        ("ExternalDataConfig.MaxBadRecords", text(external.max_bad_records)),
        ("ExternalDataConfig.HivePartitioningOptions.Mode", hive.mode),
        (
            "ExternalDataConfig.HivePartitioningOptions.SourceURIPrefix",
            hive.source_uri_prefix,
        ),
        (
            "ExternalDataConfig.HivePartitioningOptions.RequirePartitionFilter",
            text(hive.require_partition_filter),
        ),
        ("EncryptionConfig.KMSKeyName", text(encryption.kms_key_name)),
        ("MaterializedView.Query", materialized_view.query),
        ("MaterializedView.MaxStaleness", text(max_staleness)),
        ("MaterializedView.EnableRefresh", text(materialized_view.enable_refresh)),
        (
            "MaterializedView.AllowNonIncrementalDefinition",
            text(materialized_view.allow_non_incremental_definition),
        ),
        (
            "MaterializedView.RefreshInterval",
            duration(materialized_view.refresh_interval_ms),
        ),
    ];
    let given = entries.into_iter().filter(|(_, value)| !value.is_empty());
    // Collecting them would add a sort of string pairs to the library.
    given.fold(Metadata::new(), |metadata, (key, value)| metadata.with(key, value))
}

fn text(value: Option<impl ToString>) -> String {
    value.map_or_default(|value| value.to_string())
}

/// A list in its significant order, or a map in key order; nothing if it is empty.
fn json(value: &impl serde::Serialize) -> String {
    let json = serde_json::to_string(value).expect("strings serialize to JSON");
    if matches!(json.as_str(), "[]" | "{}") {
        String::new()
    } else {
        json
    }
}

fn duration(milliseconds: Option<u64>) -> String {
    let milliseconds = milliseconds.filter(|&milliseconds| milliseconds > 0);
    text(milliseconds.map(|milliseconds| format_go_duration(Duration::from_millis(milliseconds))))
}

impl BigQueryConnection {
    /// The table that `get_table_schema`'s arguments name, with the connection's current catalog and
    /// schema in place of absent ones.
    pub(super) fn table_id<'a>(
        &'a self,
        catalog: Option<&'a str>,
        db_schema: Option<&'a str>,
        table_id: &'a str,
    ) -> Result<TableId<'a>> {
        let component = |argument, given: Option<&'a str>, current: Option<&'a str>, kind, option| match given {
            Some("") => Err(invalid_argument(format!(
                "the BigQuery {argument} argument must not be empty; pass NULL to use the \
                 connection's current value"
            ))),
            given => given.or(current).ok_or_else(|| {
                invalid_state(format!(
                    "a BigQuery {kind} must be supplied as the {argument} argument, or set with the \
                     connection option adbc.connection.{argument} or the database option {option}"
                ))
            }),
        };
        let current_catalog = self.context.namespace.catalog.as_deref();
        let current_schema = self.context.namespace.schema.as_deref();
        let project_id = component("catalog", catalog, current_catalog, "project", "bigquery.project_id")?;
        let dataset_id = component("db_schema", db_schema, current_schema, "dataset", "bigquery.dataset_id")?;
        ProjectIdentifier::try_new_from("the catalog argument", project_id)?;
        if table_id.is_empty() {
            return Err(invalid_argument("BigQuery table name must not be empty"));
        }
        // A dot segment would address the parent resource, and unlike get_objects this call cannot
        // answer with an empty listing.
        for (subject, name) in [("dataset", dataset_id), ("table name", table_id)] {
            if is_dot_segment(name) {
                return Err(invalid_argument(format!(
                    "BigQuery {subject} must not be \".\" or \"..\""
                )));
            }
        }
        Ok(TableId {
            project_id,
            dataset_id,
            table_id,
        })
    }
}
