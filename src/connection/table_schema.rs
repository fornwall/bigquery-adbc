//! The table description `get_table_schema` reports: the dbt 2.0 schema metadata built from a
//! `tables.get` response, and the resolution of a table reference from its arguments.

use adbc_core::error::Result;
use arrow_schema::Metadata;

use super::table_metadata::bigquery_table_type;
use crate::error::{invalid_argument, invalid_state};
use crate::identifiers::{ProjectIdentifier, is_dot_segment};
use crate::rest::metadata::Table;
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
    if let Some(clustering) = table.clustering {
        insert_list(&mut metadata, "Clustering.Fields", &clustering.fields);
    }
    if let Some(partitioning) = table.time_partitioning {
        for (key, value) in [
            ("TimePartitioning.Type", partitioning.r#type),
            (
                "TimePartitioning.Field",
                partitioning.field.unwrap_or_default(),
            ),
        ] {
            insert_text(&mut metadata, key, value);
        }
        insert_duration(
            &mut metadata,
            "TimePartitioning.Expiration",
            partitioning.expiration_ms,
        );
    }
    if let Some(partitioning) = table.range_partitioning {
        insert_text(&mut metadata, "RangePartitioning.Field", partitioning.field);
        if let Some(range) = partitioning.range {
            // Start, end, and interval arrive as INT64 values already rendered as strings.
            for (key, value) in [
                ("RangePartitioning.Range.Start", range.start),
                ("RangePartitioning.Range.End", range.end),
                ("RangePartitioning.Range.Interval", range.interval),
            ] {
                insert_text(&mut metadata, key, value);
            }
        }
    }
    // Governs time and range partitioning alike.
    insert_option(
        &mut metadata,
        "RequirePartitionFilter",
        table.require_partition_filter,
    );
    if let Some(epoch_ms) = table.expiration_time.filter(|&ms| ms > 0) {
        metadata.insert("ExpirationTime", format_rfc3339_millis(epoch_ms));
    }
    if let Some(external) = table.external_data_configuration {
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
            insert_text(&mut metadata, key, value);
        }
        for (key, values) in [
            ("ExternalDataConfig.SourceURIs", &external.source_uris),
            (
                "ExternalDataConfig.DecimalTargetTypes",
                &external.decimal_target_types,
            ),
        ] {
            insert_list(&mut metadata, key, values);
        }
        for (key, value) in [
            ("ExternalDataConfig.AutoDetect", external.auto_detect),
            (
                "ExternalDataConfig.IgnoreUnknownValues",
                external.ignore_unknown_values,
            ),
        ] {
            insert_option(&mut metadata, key, value);
        }
        insert_option(
            &mut metadata,
            "ExternalDataConfig.MaxBadRecords",
            external.max_bad_records,
        );
        if let Some(hive) = external.hive_partitioning_options {
            for (key, value) in [
                ("ExternalDataConfig.HivePartitioningOptions.Mode", hive.mode),
                (
                    "ExternalDataConfig.HivePartitioningOptions.SourceURIPrefix",
                    hive.source_uri_prefix,
                ),
            ] {
                insert_text(&mut metadata, key, value);
            }
            insert_option(
                &mut metadata,
                "ExternalDataConfig.HivePartitioningOptions.RequirePartitionFilter",
                hive.require_partition_filter,
            );
        }
    }
    if let Some(kms_key) = table
        .encryption_configuration
        .and_then(|configuration| configuration.kms_key_name)
    {
        insert_text(&mut metadata, "EncryptionConfig.KMSKeyName", kms_key);
    }
    // `max_staleness` is a table-level field, but the Go driver publishes it under the
    // `MaterializedView.` prefix, and only for a materialized view.
    if let Some(view) = table.materialized_view {
        for (key, value) in [
            ("MaterializedView.Query", view.query),
            ("MaterializedView.MaxStaleness", table.max_staleness),
        ] {
            insert_text(&mut metadata, key, value);
        }
        for (key, value) in [
            ("MaterializedView.EnableRefresh", view.enable_refresh),
            (
                "MaterializedView.AllowNonIncrementalDefinition",
                view.allow_non_incremental_definition,
            ),
        ] {
            insert_option(&mut metadata, key, value);
        }
        insert_duration(
            &mut metadata,
            "MaterializedView.RefreshInterval",
            view.refresh_interval_ms,
        );
    }
    metadata
}

fn insert_text(metadata: &mut Metadata, key: &str, value: String) {
    if !value.is_empty() {
        metadata.insert(key, value);
    }
}

/// A list in its significant order (clustering keys, declared source URIs), as JSON.
fn insert_list(metadata: &mut Metadata, key: &str, values: &[String]) {
    if !values.is_empty() {
        metadata.insert(key, to_json(&values));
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

/// Serializes a list, or a `BTreeMap` of labels or tags in sorted key order, as JSON, as the Go
/// driver does.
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
