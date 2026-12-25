//! The table, dataset and listing documents BigQuery answers with. The types nested in them are in
//! [`crate::rest::model`].

use std::collections::BTreeMap;

use serde_json::value::RawValue;

use crate::rest::json::messages;
use crate::rest::model::{
    Clustering, DatasetReference, EncryptionConfiguration, ExternalDataConfiguration, MaterializedViewDefinition,
    RangePartitioning, TableConstraints, TableReference, TableSchema, TimePartitioning, ViewDefinition,
};

messages! {
    /// The `tables.get` fields the driver reads, and only those.
    #[derive(Debug, Default)]
    pub(crate) struct Table {
        /// The dataset and table IDs BigQuery resolved the requested names to.
        "tableReference" => table_reference: Option<TableReference>,
        /// BigQuery's own name for the object kind: `TABLE`, `VIEW`, `MATERIALIZED_VIEW`, ...
        "type" => table_type: String,
        "description" => description: String,
        "labels" => labels: BTreeMap<String, String>,
        "resourceTags" => resource_tags: BTreeMap<String, String>,
        "clustering" => clustering: Option<Clustering>,
        "schema" => schema: Option<TableSchema>,
        "timePartitioning" => time_partitioning: Option<TimePartitioning>,
        "rangePartitioning" => range_partitioning: Option<RangePartitioning>,
        "requirePartitionFilter" => require_partition_filter: Option<bool>,
        "view" => view: Option<ViewDefinition>,
        "materializedView" => materialized_view: Option<MaterializedViewDefinition>,
        "externalDataConfiguration" => external_data_configuration: Option<ExternalDataConfiguration>,
        "encryptionConfiguration" => encryption_configuration: Option<EncryptionConfiguration>,
        "tableConstraints" => table_constraints: Option<TableConstraints>,
        "maxStaleness" => max_staleness: String,
        "expirationTime" => expiration_time: Option<i64>,
        "lastModifiedTime" => last_modified_time: u64,
        "numRows" => num_rows: Option<u64>,
        "streamingBuffer" => streaming_buffer: StreamingBuffer,
        "numBytes" => num_bytes: Option<i64>,
        "numPhysicalBytes" => num_physical_bytes: Option<i64>,
        "numLongTermBytes" => num_long_term_bytes: Option<i64>,
        "numTotalLogicalBytes" => num_total_logical_bytes: Option<i64>,
        "numActiveLogicalBytes" => num_active_logical_bytes: Option<i64>,
        "numLongTermLogicalBytes" => num_long_term_logical_bytes: Option<i64>,
        "numTotalPhysicalBytes" => num_total_physical_bytes: Option<i64>,
        "numTimeTravelPhysicalBytes" => num_time_travel_physical_bytes: Option<i64>,
        "numPartitions" => num_partitions: Option<i64>,
    }

    /// Rows that `numRows` does not include yet.
    #[derive(Debug, Default)]
    pub(crate) struct StreamingBuffer {
        "estimatedRows" => estimated_rows: u64,
    }

    /// One page of `tables.list`, which leaves out the tables if there are none.
    #[derive(Debug, Default)]
    pub(crate) struct TablePage {
        "tables" => tables: Vec<ListedTable>,
        /// Empty on the last page.
        "nextPageToken" => next_page_token: String,
    }

    /// One entry of a `tables.list` page.
    #[derive(Debug, Default)]
    pub(crate) struct ListedTable {
        "tableReference" => reference: Option<TableReference>,
        "type" => table_type: String,
    }

    /// One page of `datasets.list`, which leaves out the datasets if there are none.
    #[derive(Debug, Default)]
    pub(crate) struct DatasetPage {
        "datasets" => datasets: Vec<Dataset>,
        /// The locations BigQuery could not reach, whose datasets are missing.
        "unreachable" => unreachable: Vec<String>,
        /// Empty on the last page.
        "nextPageToken" => next_page_token: String,
    }

    /// A dataset, as `datasets.get` and `datasets.list` return it.
    #[derive(Debug, Default)]
    pub(crate) struct Dataset {
        "datasetReference" => reference: DatasetReference,
        "location" => location: String,
        "etag" => etag: String,
        /// The access control list, each entry as raw JSON.
        ///
        /// Authorizing a view appends an entry and sends the whole list back, so every entry must
        /// return exactly as it came. The caller decodes only `view`.
        "access" => access: Vec<Box<RawValue>>,
    }
}

#[cfg(test)]
mod tests;
