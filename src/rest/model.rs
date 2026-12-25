//! The BigQuery REST message shapes the driver builds and reads itself.
//!
//! They have only the fields the driver needs, and are decoded by [`messages`].
//!
//! * A field with its default value is not sent. `Option` marks fields whose empty value has a
//!   meaning and must be sent, such as `description: Some("")`.
//! * The two schema types keep unknown fields, because a `tables.patch` of a schema
//!   (`src/dbt/table_mutation.rs`) deletes what it leaves out. Schema properties that the driver
//!   reads but does not interpret stay JSON, so that they return unchanged.

use serde::Serialize;
use serde_json::Value as JsonValue;

use crate::rest::json::{JsonInt, messages};

/// Job settings accepted by `jobs.query` and by the query, load and copy configurations in
/// `jobs.insert`. Borrowed so building a request does not copy labels or the reservation name.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct JobOptions<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    job_timeout_ms: Option<JsonInt<i64>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    labels: Option<&'a std::collections::BTreeMap<String, String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reservation: Option<&'a str>,
}

impl<'a> JobOptions<'a> {
    pub(crate) fn new(
        job_timeout_ms: i64,
        labels: Option<&'a std::collections::BTreeMap<String, String>>,
        reservation: Option<&'a str>,
    ) -> Self {
        Self {
            job_timeout_ms: (job_timeout_ms != 0).then_some(JsonInt(job_timeout_ms)),
            labels: labels.filter(|labels| !labels.is_empty()),
            reservation,
        }
    }
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde's skip_serializing_if predicate is always called with a reference"
)]
fn is_zero(value: &i64) -> bool {
    *value == 0
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde's serialize_with signature is always called with a reference"
)]
fn serialize_int64<S: serde::Serializer>(value: &i64, serializer: S) -> Result<S::Ok, S::Error> {
    JsonInt(*value).serialize(serializer)
}

messages! {
    /// The columns of a table, as `tables.get` reports them and `tables.insert` and `tables.patch`
    /// declare them.
    #[derive(Clone, Debug, Default, PartialEq, Serialize)]
    #[serde(rename_all = "camelCase")]
    pub(crate) struct TableSchema {
        #[serde(skip_serializing_if = "Vec::is_empty")]
        "fields" => fields: Vec<TableFieldSchema>,
        ..other
    }

    /// One column of a table schema, at any nesting depth.
    #[derive(Clone, Debug, Default, PartialEq, Serialize)]
    #[serde(rename_all = "camelCase")]
    pub(crate) struct TableFieldSchema {
        #[serde(skip_serializing_if = "String::is_empty")]
        "name" => name: String,
        /// The BigQuery type name, in either its REST or its GoogleSQL spelling.
        #[serde(skip_serializing_if = "String::is_empty")]
        "type" => r#type: String,
        /// `NULLABLE`, `REQUIRED` or `REPEATED`; an absent mode means `NULLABLE`.
        #[serde(skip_serializing_if = "String::is_empty")]
        "mode" => mode: String,
        #[serde(skip_serializing_if = "Vec::is_empty")]
        "fields" => fields: Vec<Self>,
        /// The column description. Omitting it from a complete schema patch clears an existing one.
        #[serde(skip_serializing_if = "Option::is_none")]
        "description" => description: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        "policyTags" => policy_tags: Option<PolicyTagList>,
        /// The `STRING` or `BYTES` length constraint; zero when unconstrained.
        #[serde(serialize_with = "serialize_int64", skip_serializing_if = "is_zero")]
        "maxLength" => max_length: i64,
        /// The `NUMERIC` or `BIGNUMERIC` precision; zero when unconstrained.
        #[serde(serialize_with = "serialize_int64", skip_serializing_if = "is_zero")]
        "precision" => precision: i64,
        /// The `NUMERIC` or `BIGNUMERIC` scale; zero when unconstrained.
        #[serde(serialize_with = "serialize_int64", skip_serializing_if = "is_zero")]
        "scale" => scale: i64,
        #[serde(skip_serializing_if = "Option::is_none")]
        "defaultValueExpression" => default_value_expression: Option<String>,
        /// The element type of a `RANGE` column, required when the type is `RANGE`.
        #[serde(skip_serializing_if = "Option::is_none")]
        "rangeElementType" => range_element_type: Option<FieldElementType>,
        /// The collation specification, as raw JSON: read for the `BIGQUERY:collation` field
        /// metadata (`src/types/schema.rs`), never interpreted.
        #[serde(skip_serializing_if = "Option::is_none")]
        "collation" => collation: Option<JsonValue>,
        /// The sub-second digits a temporal column declares, as raw JSON because BigQuery spells an
        /// int64 as a string and a schema patch has to echo it back exactly
        /// (`declared_subsecond_digits`, `src/types/schema.rs`).
        #[serde(skip_serializing_if = "Option::is_none")]
        "timestampPrecision" => timestamp_precision: Option<JsonValue>,
        /// The generating expression, read only for `xdbc_is_generatedcolumn`
        /// (`build_columns`, `src/connection/objects.rs`); its shape is never inspected.
        #[serde(skip_serializing_if = "Option::is_none")]
        "generatedColumn" => generated_column: Option<JsonValue>,
        ..other
    }

    /// The element type of a `RANGE` column: `DATE`, `DATETIME` or `TIMESTAMP`.
    #[derive(Clone, Debug, Default, PartialEq, Serialize)]
    #[serde(rename_all = "camelCase")]
    pub(crate) struct FieldElementType {
        #[serde(skip_serializing_if = "String::is_empty")]
        "type" => r#type: String,
    }

    /// The Data Catalog policy tags attached to one column.
    #[derive(Clone, Debug, Default, PartialEq, Serialize)]
    #[serde(rename_all = "camelCase")]
    pub(crate) struct PolicyTagList {
        /// The fully qualified policy tag names.
        #[serde(skip_serializing_if = "Vec::is_empty")]
        "names" => names: Vec<String>,
    }
}

messages! {
    /// One `jobs.query` query parameter: a name (empty when positional), a type, and a value.
    #[derive(Clone, Debug, Default, PartialEq, Serialize)]
    #[serde(rename_all = "camelCase")]
    pub(crate) struct QueryParameter {
        #[serde(skip_serializing_if = "String::is_empty")]
        "name" => name: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        "parameterType" => parameter_type: Option<QueryParameterType>,
        /// The parameter value. An `Option` because an empty value is SQL `NULL` and must be sent.
        /// Not read, because BigQuery returns only the undeclared parameters of a dry run.
        #[serde(skip_serializing_if = "Option::is_none")]
        parameter_value: Option<QueryParameterValue>,
    }

    /// The type of one query parameter, recursive through `ARRAY`, `STRUCT` and `RANGE`.
    #[derive(Clone, Debug, Default, PartialEq, Serialize)]
    #[serde(rename_all = "camelCase")]
    pub(crate) struct QueryParameterType {
        /// The GoogleSQL type name.
        #[serde(skip_serializing_if = "String::is_empty")]
        "type" => r#type: String,
        /// The seconds precision BigQuery inferred for a `TIMESTAMP` parameter.
        #[serde(skip_serializing_if = "Option::is_none")]
        "timestampPrecision" => timestamp_precision: Option<i64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        "arrayType" => array_type: Option<Box<Self>>,
        #[serde(skip_serializing_if = "Vec::is_empty")]
        "structTypes" => struct_types: Vec<QueryParameterStructType>,
        #[serde(skip_serializing_if = "Option::is_none")]
        "rangeElementType" => range_element_type: Option<Box<Self>>,
    }

    /// One member of a `STRUCT` parameter type.
    #[derive(Clone, Debug, Default, PartialEq, Serialize)]
    #[serde(rename_all = "camelCase")]
    pub(crate) struct QueryParameterStructType {
        #[serde(skip_serializing_if = "String::is_empty")]
        "name" => name: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        "type" => r#type: Option<Box<QueryParameterType>>,
    }
}

/// The value of one query parameter. Every field absent is SQL `NULL`.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct QueryParameterValue {
    /// The scalar value, already rendered the way BigQuery spells its literal form.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) value: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(crate) array_values: Vec<Self>,
    /// The members of a `STRUCT` and their names.
    #[serde(serialize_with = "serialize_members", skip_serializing_if = "Vec::is_empty")]
    pub(crate) struct_values: Vec<(String, Self)>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) range_value: Option<Box<RangeValue>>,
}

fn serialize_members<S: serde::Serializer>(
    members: &[(String, QueryParameterValue)],
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.collect_map(members.iter().map(|(name, value)| (name, value)))
}

/// The two bounds of a `RANGE` parameter value; an absent bound is unbounded.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RangeValue {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) start: Option<Box<QueryParameterValue>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) end: Option<Box<QueryParameterValue>>,
}

messages! {
    /// The `project.dataset.table` triple that names one table in a request or response body.
    #[derive(Clone, Debug, Default, PartialEq, Serialize)]
    #[serde(rename_all = "camelCase")]
    pub(crate) struct TableReference {
        #[serde(skip_serializing_if = "String::is_empty")]
        "projectId" => project_id: String,
        #[serde(skip_serializing_if = "String::is_empty")]
        "datasetId" => dataset_id: String,
        #[serde(skip_serializing_if = "String::is_empty")]
        "tableId" => table_id: String,
    }

    /// One structured error entry, as every BigQuery job status and REST rejection carries it.
    ///
    /// Decode-only: the driver reports these, never sends them.
    #[derive(Debug, Default, PartialEq)]
    pub(crate) struct ErrorProto {
        /// BigQuery's own machine-readable cause, such as `notFound` or `rateLimitExceeded`.
        "reason" => reason: String,
        /// Where the failure occurred, such as a query position or a field name.
        "location" => location: String,
        /// The human-readable explanation.
        "message" => message: String,
        // `debugInfo` is Google-internal troubleshooting text, never rendered, so it is not read.
    }

    /// The status of a BigQuery job, as every `jobs.*` response carries it.
    ///
    /// Shared by the query path and the dbt load and copy jobs so only one deserializer is linked.
    /// Decode-only.
    #[derive(Debug, Default)]
    pub(crate) struct JobStatus {
        /// The authoritative failure, when the job has one.
        "errorResult" => error_result: Option<ErrorProto>,
        /// Every error and warning the job accumulated, the authoritative one among them.
        "errors" => errors: Vec<ErrorProto>,
        /// `PENDING`, `RUNNING` or `DONE`.
        "state" => state: String,
    }
}

impl JobStatus {
    pub(crate) fn is_done(&self) -> bool {
        self.state == "DONE"
    }

    /// Takes a terminal error list only when a `DONE` job's `errorResult` says it failed.
    ///
    /// `errors` usually repeats the primary error but is documented as errors *or warnings*, so it
    /// cannot establish failure alone. A sparse status may omit `errors` but must still be `DONE`.
    pub(crate) fn take_terminal_errors(&mut self) -> Option<Vec<ErrorProto>> {
        if !self.is_done() {
            return None;
        }
        let primary = self.error_result.take()?;
        // The primary goes first, so status classification cannot pick a warning or a secondary
        // failure. A repeat compares equal because `debugInfo`, where it may differ, is not read.
        self.errors.retain(|error| *error != primary);
        self.errors.insert(0, primary);
        Some(std::mem::take(&mut self.errors))
    }
}

messages! {
    /// The clustering columns of a table, in order.
    #[derive(Debug, Default)]
    pub(crate) struct Clustering {
        "fields" => fields: Vec<String>,
    }

    /// A table's ingestion-time or column-based time partitioning.
    #[derive(Debug, Default)]
    pub(crate) struct TimePartitioning {
        /// The partition granularity: `HOUR`, `DAY`, `MONTH` or `YEAR`.
        "type" => r#type: String,
        /// The partitioning column, absent for ingestion-time partitioning.
        "field" => field: Option<String>,
        /// How long a partition is kept, in milliseconds, absent when partitions never expire.
        "expirationMs" => expiration_ms: Option<u64>,
    }

    /// A table's integer-range partitioning.
    #[derive(Debug, Default)]
    pub(crate) struct RangePartitioning {
        "field" => field: String,
        "range" => range: Option<PartitionRange>,
    }

    /// The bounds and width of an integer-range partitioning.
    ///
    /// BigQuery sends all three as `int64` strings, which the driver reports verbatim.
    #[derive(Debug, Default)]
    pub(crate) struct PartitionRange {
        /// The inclusive lower bound.
        "start" => start: String,
        /// The exclusive upper bound.
        "end" => end: String,
        "interval" => interval: String,
    }

    /// A table's customer-managed encryption key.
    #[derive(Debug, Default)]
    pub(crate) struct EncryptionConfiguration {
        "kmsKeyName" => kms_key_name: Option<String>,
    }

    /// The refresh settings of a materialized view.
    #[derive(Debug, Default)]
    pub(crate) struct MaterializedViewDefinition {
        "query" => query: String,
        "enableRefresh" => enable_refresh: Option<bool>,
        /// The automatic refresh interval, in milliseconds.
        "refreshIntervalMs" => refresh_interval_ms: Option<u64>,
        /// Whether the definition may be one BigQuery cannot refresh incrementally.
        "allowNonIncrementalDefinition" => allow_non_incremental_definition: Option<bool>,
    }

    /// The definition of a logical view.
    #[derive(Debug, Default)]
    pub(crate) struct ViewDefinition {
        "query" => query: String,
        /// Whether the query is legacy SQL. Reported, not acted on: it tells a caller why a visible
        /// view cannot be read through this GoogleSQL-only driver.
        "useLegacySql" => use_legacy_sql: Option<bool>,
    }

    /// Where an external table's data lives and how BigQuery reads it.
    #[derive(Debug, Default)]
    pub(crate) struct ExternalDataConfiguration {
        /// The data format, such as `CSV`, `PARQUET` or `GOOGLE_SHEETS`.
        "sourceFormat" => source_format: String,
        "sourceUris" => source_uris: Vec<String>,
        /// Whether BigQuery infers the schema from the data. Spelled `autodetect` on the wire.
        "autodetect" => auto_detect: Option<bool>,
        /// The compression of the source data, such as `GZIP`.
        "compression" => compression: String,
        /// Whether rows with extra values are read rather than rejected.
        "ignoreUnknownValues" => ignore_unknown_values: Option<bool>,
        /// How many bad records a scan tolerates before it fails.
        "maxBadRecords" => max_bad_records: Option<i64>,
        "hivePartitioningOptions" => hive_partitioning_options: Option<HivePartitioningOptions>,
        /// The types a source decimal may be read as, in preference order.
        "decimalTargetTypes" => decimal_target_types: Vec<String>,
        "connectionId" => connection_id: String,
        /// The file whose schema describes the whole source, for self-describing formats.
        "referenceFileSchemaUri" => reference_file_schema_uri: String,
        /// How long BigQuery may serve cached metadata for the source: `AUTOMATIC` or `MANUAL`.
        "metadataCacheMode" => metadata_cache_mode: String,
    }

    /// How an external table's source URIs encode its partition columns.
    #[derive(Debug, Default)]
    pub(crate) struct HivePartitioningOptions {
        /// How the partition keys are detected: `AUTO`, `STRINGS` or `CUSTOM`.
        "mode" => mode: String,
        "sourceUriPrefix" => source_uri_prefix: String,
        "requirePartitionFilter" => require_partition_filter: Option<bool>,
    }

    /// A table's declared key constraints. BigQuery does not enforce them; it reports them.
    #[derive(Debug, Default)]
    pub(crate) struct TableConstraints {
        "primaryKey" => primary_key: Option<PrimaryKey>,
        "foreignKeys" => foreign_keys: Vec<ForeignKey>,
    }

    /// The columns of a declared primary key, in key order.
    #[derive(Debug, Default)]
    pub(crate) struct PrimaryKey {
        "columns" => columns: Vec<String>,
    }

    /// One declared foreign key.
    #[derive(Debug, Default)]
    pub(crate) struct ForeignKey {
        /// The constraint name, empty when BigQuery reports none.
        "name" => name: String,
        "referencedTable" => referenced_table: Option<TableReference>,
        "columnReferences" => column_references: Vec<ColumnReference>,
    }

    /// One referencing/referenced column pair of a foreign key.
    #[derive(Debug, Default)]
    pub(crate) struct ColumnReference {
        "referencingColumn" => referencing_column: String,
        "referencedColumn" => referenced_column: String,
    }

    /// The `project.dataset` pair one `datasets.list` entry names.
    #[derive(Debug, Default)]
    pub(crate) struct DatasetReference {
        "datasetId" => dataset_id: String,
    }
}

#[cfg(test)]
mod tests;
