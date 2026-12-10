//! The table, dataset and listing documents BigQuery answers with.
//!
//! Decoding only the fields the driver uses avoids linking the generated service models; see
//! `docs/BINARY-SIZE.md`. The types nested in them are in [`crate::rest::model`].
//!
//! Unknown fields are ignored. Dataset access entries keep their original JSON, so that updating an
//! access list preserves fields this driver does not know.

use std::borrow::{Borrow, Cow};
use std::collections::{BTreeMap, HashMap};

use adbc_core::error::Result;
use serde::de::DeserializeOwned;
use serde_json::value::RawValue;

use crate::error::invalid_data;
use crate::rest::json::{JsonInt, JsonIntValue, decode_json};
use crate::rest::model::{
    Clustering, EncryptionConfiguration, ExternalDataConfiguration, MaterializedViewDefinition, RangePartitioning,
    TableConstraints, TableReference, TableSchema, TimePartitioning, ViewDefinition,
};

/// The `tables.get` fields the driver reads, and only those.
///
/// `get_table_schema` and `get_objects` report the configuration and columns, `get_statistics`
/// the storage counters, and the dbt 2.0 column metadata update the schema.
#[derive(Debug, Default)]
pub(crate) struct Table {
    /// The dataset and table IDs BigQuery resolved the requested names to.
    pub(crate) table_reference: Option<TableReference>,
    /// BigQuery's own name for the object kind: `TABLE`, `VIEW`, `MATERIALIZED_VIEW`, ...
    pub(crate) table_type: String,
    pub(crate) description: String,
    pub(crate) labels: BTreeMap<String, String>,
    pub(crate) resource_tags: BTreeMap<String, String>,
    pub(crate) clustering: Option<Clustering>,
    pub(crate) schema: Option<TableSchema>,
    pub(crate) time_partitioning: Option<TimePartitioning>,
    pub(crate) range_partitioning: Option<RangePartitioning>,
    pub(crate) require_partition_filter: Option<bool>,
    pub(crate) view: Option<ViewDefinition>,
    pub(crate) materialized_view: Option<MaterializedViewDefinition>,
    pub(crate) external_data_configuration: Option<ExternalDataConfiguration>,
    pub(crate) encryption_configuration: Option<EncryptionConfiguration>,
    pub(crate) table_constraints: Option<TableConstraints>,
    pub(crate) max_staleness: String,
    pub(crate) expiration_time: Option<i64>,
    pub(crate) last_modified_time: u64,
    pub(crate) num_rows: Option<u64>,
    /// `streamingBuffer.estimatedRows`, present only while the table has a streaming buffer,
    /// whose rows `numRows` excludes.
    pub(crate) streaming_buffer_rows: Option<u64>,
    pub(crate) num_bytes: Option<i64>,
    pub(crate) num_physical_bytes: Option<i64>,
    pub(crate) num_long_term_bytes: Option<i64>,
    pub(crate) num_total_logical_bytes: Option<i64>,
    pub(crate) num_active_logical_bytes: Option<i64>,
    pub(crate) num_long_term_logical_bytes: Option<i64>,
    pub(crate) num_total_physical_bytes: Option<i64>,
    pub(crate) num_time_travel_physical_bytes: Option<i64>,
    pub(crate) num_partitions: Option<i64>,
}

impl Table {
    pub(crate) fn decode(body: &[u8]) -> Result<Self> {
        let mut document = Document::decode(body, "BigQuery table metadata")?;
        let streaming_buffer_rows = match document.field("streamingBuffer") {
            None => None,
            // A buffer without an estimate still makes the row count approximate.
            Some(buffer) => Some(
                Document::object(buffer, "BigQuery table streaming buffer metadata")?
                    .integer("estimatedRows")?
                    .unwrap_or_default(),
            ),
        };
        Ok(Self {
            table_reference: document.value("tableReference")?,
            table_type: document.value_or_default("type")?,
            description: document.value_or_default("description")?,
            labels: document.value_or_default("labels")?,
            resource_tags: document.value_or_default("resourceTags")?,
            clustering: document.value("clustering")?,
            schema: document.value("schema")?,
            time_partitioning: document.value("timePartitioning")?,
            range_partitioning: document.value("rangePartitioning")?,
            require_partition_filter: document.value("requirePartitionFilter")?,
            view: document.value("view")?,
            materialized_view: document.value("materializedView")?,
            external_data_configuration: document.value("externalDataConfiguration")?,
            encryption_configuration: document.value("encryptionConfiguration")?,
            table_constraints: document.value("tableConstraints")?,
            max_staleness: document.value_or_default("maxStaleness")?,
            expiration_time: document.integer("expirationTime")?,
            last_modified_time: document.integer("lastModifiedTime")?.unwrap_or_default(),
            num_rows: document.integer("numRows")?,
            streaming_buffer_rows,
            num_bytes: document.integer("numBytes")?,
            num_physical_bytes: document.integer("numPhysicalBytes")?,
            num_long_term_bytes: document.integer("numLongTermBytes")?,
            num_total_logical_bytes: document.integer("numTotalLogicalBytes")?,
            num_active_logical_bytes: document.integer("numActiveLogicalBytes")?,
            num_long_term_logical_bytes: document.integer("numLongTermLogicalBytes")?,
            num_total_physical_bytes: document.integer("numTotalPhysicalBytes")?,
            num_time_travel_physical_bytes: document.integer("numTimeTravelPhysicalBytes")?,
            num_partitions: document.integer("numPartitions")?,
        })
    }
}

/// One listing page and its continuation token, which is empty on the last page.
pub(crate) struct Page<T> {
    pub(crate) items: Vec<T>,
    pub(crate) next_page_token: String,
}

impl<T> Page<T> {
    /// Decodes one listing page, mapping each entry with `entry`.
    ///
    /// `key` names the entry array, which the service omits for an empty dataset or project.
    pub(super) fn decode(
        body: &[u8],
        what: &'static str,
        key: &str,
        entry: impl Fn(&mut Document<'_>) -> Result<T>,
    ) -> Result<Self> {
        let mut document = Document::decode(body, what)?;
        let entries: Vec<&RawValue> = match document.field(key) {
            None => Vec::new(),
            Some(raw) => serde_json::from_slice(raw.get().as_bytes())
                .map_err(|_| invalid_data(format!("BigQuery returned {what} whose {key} is not an array")))?,
        };
        Ok(Self {
            items: entries
                .into_iter()
                .map(|item| entry(&mut Document::object(item, what)?))
                .collect::<Result<_>>()?,
            next_page_token: document.value_or_default("nextPageToken")?,
        })
    }
}

/// One entry of a `tables.list` page.
pub(crate) struct ListedTable {
    /// The listed `tableReference`, or `None` when the entry has none (reported differently from
    /// an empty table ID).
    pub(crate) reference: Option<TableReference>,
    pub(crate) table_type: String,
}

/// The `datasets.get` fields the driver reads.
#[derive(Debug, Default)]
pub(crate) struct Dataset {
    pub(crate) etag: String,
    /// The access control list, each entry as raw JSON.
    ///
    /// Authorizing a view appends an entry and sends the whole list back, so every entry must
    /// round-trip exactly, including unknown fields. Raw entries are never normalized or
    /// reordered, and no `Access` decoder is linked; the caller decodes only `view`.
    pub(crate) access: Vec<Box<RawValue>>,
}

impl Dataset {
    pub(crate) fn decode(body: &[u8]) -> Result<Self> {
        let mut document = Document::decode(body, "BigQuery dataset metadata")?;
        Ok(Self {
            etag: document.value_or_default("etag")?,
            access: document.value_or_default("access")?,
        })
    }
}

/// Borrowed JSON fields, removed as they are decoded. Raw values avoid an intermediate `Value`
/// tree and a second deserializer specialization for each nested type; see `BINARY-SIZE.md`.
pub(super) struct Document<'a> {
    fields: HashMap<FieldName<'a>, &'a RawValue>,
    /// The document in error messages, as a noun phrase: "BigQuery table metadata".
    what: &'static str,
}

/// A document's field name, borrowed from the body unless it is spelled with an escape.
#[derive(PartialEq, Eq, Hash, serde::Deserialize)]
struct FieldName<'a>(#[serde(borrow)] Cow<'a, str>);

impl Borrow<str> for FieldName<'_> {
    fn borrow(&self) -> &str {
        &self.0
    }
}

impl<'a> Document<'a> {
    pub(super) fn decode(body: &'a [u8], what: &'static str) -> Result<Self> {
        Self::object(decode_json(body, what)?, what)
    }

    fn object(document: &'a RawValue, what: &'static str) -> Result<Self> {
        // The value is already parsed, so the only way it fails to read as a map is not being one.
        let Ok(fields) = serde_json::from_slice(document.get().as_bytes()) else {
            return Err(invalid_data(format!(
                "BigQuery returned {what} that is not a JSON object"
            )));
        };
        Ok(Self { fields, what })
    }

    /// A field that is present and not JSON `null`, still unparsed.
    ///
    /// An explicit `null` is treated as absent.
    fn field(&mut self, key: &str) -> Option<&'a RawValue> {
        self.fields.remove(key).filter(|raw| raw.get() != "null")
    }

    /// Decodes a present field. Wrong-typed fields must not become absent metadata.
    pub(super) fn value<T: DeserializeOwned>(&mut self, key: &str) -> Result<Option<T>> {
        match self.field(key) {
            None => Ok(None),
            Some(raw) => decode_json(raw.get().as_bytes(), self.what).map(Some),
        }
    }

    /// Uses the default only for absent or null fields.
    pub(super) fn value_or_default<T: DeserializeOwned + Default>(&mut self, key: &str) -> Result<T> {
        Ok(self.value(key)?.unwrap_or_default())
    }

    /// An integer field in either [`JsonInt`] spelling. Anything else is an error, not an absent
    /// field, so a malformed statistic is never mistaken for an unreported one.
    fn integer<T: JsonIntValue>(&mut self, key: &str) -> Result<Option<T>> {
        self.field(key)
            .map(|raw| {
                serde_json::from_slice::<JsonInt<T>>(raw.get().as_bytes())
                    .map(|value| value.0)
                    .map_err(|_| invalid_data(format!("BigQuery returned {} with a non-integer {key}", self.what)))
            })
            .transpose()
    }
}

#[cfg(test)]
mod tests;
