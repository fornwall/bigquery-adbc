//! The table description `get_table_schema` reports: the dbt 2.0 schema metadata built from a
//! `tables.get` response, and the resolution of a table reference from its arguments.

use adbc_core::error::Result;
use arrow_schema::Metadata;

use super::table_metadata::bigquery_table_type;
use crate::error::{invalid_argument, invalid_state};
use crate::identifiers::{ProjectIdentifier, is_dot_segment};
use crate::rest::metadata::Table;
use crate::rest::model::{
    ExternalDataConfiguration, MaterializedViewDefinition, RangePartitioning, TimePartitioning,
};
use crate::types::temporal::civil_from_days;

/// Schema-level metadata mirroring the dbt-labs Go driver's `GetTableSchema` contract.
///
/// Moves text from the consumed response, including potentially large view definitions.
/// Missing values are omitted except `Type`, which dbt 2.0 requires.
pub(super) fn table_schema_metadata(table: Table) -> Metadata {
    let mut metadata = Metadata::new();
    metadata.insert("Type", bigquery_table_type(&table.table_type));
    insert_text(&mut metadata, "Description", table.description);
    if let Some(view) = table.view {
        insert_text(&mut metadata, "ViewQuery", view.query);
        insert_option(&mut metadata, "UseLegacySQL", view.use_legacy_sql);
    }
    if !table.labels.is_empty() {
        metadata.insert("Labels", to_json(&table.labels));
    }
    if !table.resource_tags.is_empty() {
        metadata.insert("ResourceTags", to_json(&table.resource_tags));
    }
    if let Some(clustering) = table
        .clustering
        .as_ref()
        .filter(|clustering| !clustering.fields.is_empty())
    {
        metadata.insert("Clustering.Fields", to_json(&clustering.fields));
    }
    insert_partitioning(
        &mut metadata,
        table.time_partitioning,
        table.range_partitioning,
        table.require_partition_filter,
    );
    if let Some(epoch_ms) = table.expiration_time.filter(|&ms| ms > 0) {
        metadata.insert("ExpirationTime", format_rfc3339_millis(epoch_ms));
    }
    insert_external_data_config(&mut metadata, table.external_data_configuration);
    if let Some(kms_key) = table
        .encryption_configuration
        .and_then(|configuration| configuration.kms_key_name)
    {
        insert_text(&mut metadata, "EncryptionConfig.KMSKeyName", kms_key);
    }
    insert_materialized_view(&mut metadata, table.materialized_view, table.max_staleness);
    metadata
}

fn insert_text(metadata: &mut Metadata, key: &str, value: String) {
    if !value.is_empty() {
        metadata.insert(key, value);
    }
}

fn insert_option(metadata: &mut Metadata, key: &str, value: Option<impl ToString>) {
    if let Some(value) = value {
        metadata.insert(key, value.to_string());
    }
}

fn insert_duration(metadata: &mut Metadata, key: &str, millis: Option<u64>) {
    if let Some(ms) = millis.filter(|&ms| ms > 0) {
        metadata.insert(
            key,
            crate::duration::format_go_duration(std::time::Duration::from_millis(ms)),
        );
    }
}

/// The time and range partitioning keys, and the partition-filter requirement that governs both.
fn insert_partitioning(
    metadata: &mut Metadata,
    time: Option<TimePartitioning>,
    range: Option<RangePartitioning>,
    require_partition_filter: Option<bool>,
) {
    if let Some(partitioning) = time {
        insert_text(metadata, "TimePartitioning.Type", partitioning.r#type);
        if let Some(field) = partitioning.field {
            insert_text(metadata, "TimePartitioning.Field", field);
        }
        insert_duration(
            metadata,
            "TimePartitioning.Expiration",
            partitioning.expiration_ms,
        );
    }
    if let Some(partitioning) = range {
        insert_text(metadata, "RangePartitioning.Field", partitioning.field);
        if let Some(range) = partitioning.range {
            // Start, end, and interval arrive as INT64 values already rendered as strings.
            for (key, value) in [
                ("RangePartitioning.Range.Start", range.start),
                ("RangePartitioning.Range.End", range.end),
                ("RangePartitioning.Range.Interval", range.interval),
            ] {
                insert_text(metadata, key, value);
            }
        }
    }
    insert_option(metadata, "RequirePartitionFilter", require_partition_filter);
}

/// External sources and their parsing options.
fn insert_external_data_config(
    metadata: &mut Metadata,
    external: Option<ExternalDataConfiguration>,
) {
    let Some(external) = external else {
        return;
    };
    for (key, value) in [
        ("ExternalDataConfig.SourceFormat", external.source_format),
        ("ExternalDataConfig.Compression", external.compression),
        ("ExternalDataConfig.ConnectionID", external.connection_id),
        (
            "ExternalDataConfig.ReferenceFileSchemaURI",
            external.reference_file_schema_uri,
        ),
        (
            "ExternalDataConfig.MetadataCacheMode",
            external.metadata_cache_mode,
        ),
    ] {
        insert_text(metadata, key, value);
    }
    if !external.source_uris.is_empty() {
        metadata.insert(
            "ExternalDataConfig.SourceURIs",
            to_json(&external.source_uris),
        );
    }
    if !external.decimal_target_types.is_empty() {
        metadata.insert(
            "ExternalDataConfig.DecimalTargetTypes",
            to_json(&external.decimal_target_types),
        );
    }
    insert_option(
        metadata,
        "ExternalDataConfig.AutoDetect",
        external.auto_detect,
    );
    insert_option(
        metadata,
        "ExternalDataConfig.IgnoreUnknownValues",
        external.ignore_unknown_values,
    );
    insert_option(
        metadata,
        "ExternalDataConfig.MaxBadRecords",
        external.max_bad_records,
    );
    if let Some(hive) = external.hive_partitioning_options {
        insert_text(
            metadata,
            "ExternalDataConfig.HivePartitioningOptions.Mode",
            hive.mode,
        );
        insert_text(
            metadata,
            "ExternalDataConfig.HivePartitioningOptions.SourceURIPrefix",
            hive.source_uri_prefix,
        );
        insert_option(
            metadata,
            "ExternalDataConfig.HivePartitioningOptions.RequirePartitionFilter",
            hive.require_partition_filter,
        );
    }
}

/// The materialized view's definition and refresh policy.
///
/// `max_staleness` is a table-level field, but the Go driver publishes it under the
/// `MaterializedView.` prefix, and only for a materialized view.
fn insert_materialized_view(
    metadata: &mut Metadata,
    view: Option<MaterializedViewDefinition>,
    max_staleness: String,
) {
    let Some(view) = view else { return };
    insert_text(metadata, "MaterializedView.Query", view.query);
    insert_option(
        metadata,
        "MaterializedView.EnableRefresh",
        view.enable_refresh,
    );
    insert_option(
        metadata,
        "MaterializedView.AllowNonIncrementalDefinition",
        view.allow_non_incremental_definition,
    );
    insert_duration(
        metadata,
        "MaterializedView.RefreshInterval",
        view.refresh_interval_ms,
    );
    insert_text(metadata, "MaterializedView.MaxStaleness", max_staleness);
}

/// Serializes a list of strings (in its significant order: clustering keys, declared source URIs)
/// or a `BTreeMap` of labels or tags (in sorted key order) as JSON, as the Go driver does.
fn to_json(value: &impl serde::Serialize) -> String {
    serde_json::to_string(value).expect("strings serialize to JSON")
}

/// Formats Unix epoch milliseconds as RFC 3339 UTC, e.g. `2026-01-01T00:00:00Z`.
///
/// dbt 2.0 parses `ExpirationTime` with an RFC 3339 parser, so the rendering must be exact.
pub(super) fn format_rfc3339_millis(epoch_ms: i64) -> String {
    let seconds = epoch_ms.div_euclid(1_000);
    let millis = epoch_ms.rem_euclid(1_000);
    let (year, month, day) = civil_from_days(seconds.div_euclid(86_400));
    let second_of_day = seconds.rem_euclid(86_400);
    let fraction = if millis == 0 {
        String::new()
    } else {
        format!(".{millis:03}")
    };
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}{fraction}Z",
        second_of_day / 3_600,
        second_of_day % 3_600 / 60,
        second_of_day % 60,
    )
}

pub(super) fn resolve_table_reference<'a>(
    configured_project: Option<&ProjectIdentifier>,
    configured_schema: Option<&'a str>,
    catalog: Option<&'a str>,
    db_schema: Option<&'a str>,
    table_name: &'a str,
) -> Result<(ProjectIdentifier, &'a str, &'a str)> {
    let project_id = match catalog {
        // Like an empty db_schema below: an empty catalog names no project, not the current one.
        Some("") => {
            return Err(invalid_argument(
                "the BigQuery catalog argument must not be empty; pass NULL to use the \
                 connection's current catalog",
            ));
        }
        Some(project_id) => ProjectIdentifier::try_new_from("the catalog argument", project_id)?,
        None => configured_project.cloned().ok_or_else(|| {
            invalid_state(
                "a BigQuery project must be supplied as the catalog argument, or set with the \
                 connection option adbc.connection.catalog or the database option \
                 bigquery.project_id",
            )
        })?,
    };
    let dataset_id = match db_schema {
        // BigQuery has no table outside a dataset, as an empty name would ask for.
        Some("") => {
            return Err(invalid_argument(
                "the BigQuery db_schema argument must not be empty; pass NULL to use the \
                 connection's current schema",
            ));
        }
        Some(dataset_id) => dataset_id,
        // Never empty: setting either option to "" clears it.
        None => configured_schema.ok_or_else(|| {
            invalid_state(
                "a BigQuery dataset must be supplied as the db_schema argument, or set with the \
                 connection option adbc.connection.db_schema or the database option \
                 bigquery.dataset_id",
            )
        })?,
    };
    if table_name.is_empty() {
        return Err(invalid_argument("BigQuery table name must not be empty"));
    }
    // A dot segment would address the parent resource, and unlike get_objects this call cannot
    // answer with an empty listing.
    for (subject, name) in [("dataset", dataset_id), ("table name", table_name)] {
        if is_dot_segment(name) {
            return Err(invalid_argument(format!(
                "BigQuery {subject} must not be \".\" or \"..\""
            )));
        }
    }
    Ok((project_id, dataset_id, table_name))
}
