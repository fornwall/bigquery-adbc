//! What `get_table_schema` needs beside the fields: the table it describes, and the schema metadata.

use std::time::Duration;

use adbc_core::error::Result;
use arrow_schema::Metadata;
use serde_json::Value as JsonValue;

use super::BigQueryConnection;
use super::table_metadata::reported_table_type;
use crate::duration::format_go_duration;
use crate::error::{invalid_argument, invalid_state};
use crate::identifiers::{ProjectIdentifier, is_dot_segment};
use crate::rest::metadata::{Table, TableId};
use crate::types::temporal::format_epoch_millis;

/// The metadata keys that dbt 2.0 reads beside `Type`, and the paths of their values in `tables.get`.
/// Types for the objects on these paths would add 15 KB to the library.
#[rustfmt::skip]
const CONFIGURATION: [(&str, &str); 34] = [
    ("Description", "description"),
    ("ViewQuery", "view.query"),
    // Tells why a view cannot be read: this driver runs GoogleSQL only.
    ("UseLegacySQL", "view.useLegacySql"),
    ("Labels", "labels"),
    ("ResourceTags", "resourceTags"),
    ("Clustering.Fields", "clustering.fields"),
    ("TimePartitioning.Type", "timePartitioning.type"),
    ("TimePartitioning.Field", "timePartitioning.field"),
    ("TimePartitioning.Expiration", "timePartitioning.expirationMs"),
    ("RangePartitioning.Field", "rangePartitioning.field"),
    ("RangePartitioning.Range.Start", "rangePartitioning.range.start"),
    ("RangePartitioning.Range.End", "rangePartitioning.range.end"),
    ("RangePartitioning.Range.Interval", "rangePartitioning.range.interval"),
    // Governs time and range partitioning alike.
    ("RequirePartitionFilter", "requirePartitionFilter"),
    ("ExpirationTime", "expirationTime"),
    ("ExternalDataConfig.SourceFormat", "externalDataConfiguration.sourceFormat"),
    ("ExternalDataConfig.Compression", "externalDataConfiguration.compression"),
    ("ExternalDataConfig.ConnectionID", "externalDataConfiguration.connectionId"),
    ("ExternalDataConfig.ReferenceFileSchemaURI", "externalDataConfiguration.referenceFileSchemaUri"),
    ("ExternalDataConfig.MetadataCacheMode", "externalDataConfiguration.metadataCacheMode"),
    ("ExternalDataConfig.SourceURIs", "externalDataConfiguration.sourceUris"),
    ("ExternalDataConfig.DecimalTargetTypes", "externalDataConfiguration.decimalTargetTypes"),
    ("ExternalDataConfig.AutoDetect", "externalDataConfiguration.autodetect"),
    ("ExternalDataConfig.IgnoreUnknownValues", "externalDataConfiguration.ignoreUnknownValues"),
    ("ExternalDataConfig.MaxBadRecords", "externalDataConfiguration.maxBadRecords"),
    ("ExternalDataConfig.HivePartitioningOptions.Mode", "externalDataConfiguration.hivePartitioningOptions.mode"),
    ("ExternalDataConfig.HivePartitioningOptions.SourceURIPrefix",
        "externalDataConfiguration.hivePartitioningOptions.sourceUriPrefix"),
    ("ExternalDataConfig.HivePartitioningOptions.RequirePartitionFilter",
        "externalDataConfiguration.hivePartitioningOptions.requirePartitionFilter"),
    ("EncryptionConfig.KMSKeyName", "encryptionConfiguration.kmsKeyName"),
    ("MaterializedView.Query", "materializedView.query"),
    ("MaterializedView.MaxStaleness", "maxStaleness"),
    ("MaterializedView.EnableRefresh", "materializedView.enableRefresh"),
    ("MaterializedView.AllowNonIncrementalDefinition", "materializedView.allowNonIncrementalDefinition"),
    ("MaterializedView.RefreshInterval", "materializedView.refreshIntervalMs"),
];

/// A table's configuration under the keys dbt 2.0 reads. Missing and empty values are omitted, except
/// `Type`, which dbt 2.0 requires.
pub(super) fn table_schema_metadata(table: Table) -> Metadata {
    // The REST spelling, as dbt's fork of the Go driver reports.
    let table_type = reported_table_type(&table.table_type).replace(' ', "_");
    let mut metadata = Metadata::new().with("Type", table_type);
    let mut configuration = JsonValue::Object(table.configuration);
    for &(key, path) in &CONFIGURATION {
        let value = path
            .split('.')
            .try_fold(&mut configuration, |object, field| object.get_mut(field));
        let text = match value.map(JsonValue::take) {
            None | Some(JsonValue::Null) => continue,
            Some(JsonValue::String(text)) => text,
            Some(JsonValue::Array(list)) if list.is_empty() => continue,
            Some(JsonValue::Object(map)) if map.is_empty() => continue,
            // A list in its significant order, or a map in key order.
            Some(value) => value.to_string(),
        };
        let milliseconds = || text.parse().ok().filter(|&milliseconds: &i64| milliseconds > 0);
        let text = match key {
            // Other tables can have one too, which is not published.
            "MaterializedView.MaxStaleness" if configuration.get("materializedView").is_none() => None,
            // dbt 2.0 parses this with an RFC 3339 parser, so the rendering must be exact.
            "ExpirationTime" => milliseconds().map(|milliseconds| format_epoch_millis(milliseconds, false)),
            "TimePartitioning.Expiration" | "MaterializedView.RefreshInterval" => milliseconds()
                .map(|milliseconds| format_go_duration(Duration::from_millis(milliseconds.unsigned_abs()))),
            _ => Some(text),
        };
        if let Some(text) = text.filter(|text| !text.is_empty()) {
            metadata.insert(key, text);
        }
    }
    metadata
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
