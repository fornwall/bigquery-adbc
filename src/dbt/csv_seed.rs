//! dbt 2.0's option-only CSV seed ingestion adapter.

use adbc_core::error::Result;
use arrow_schema::Field;

use super::missing_option;
use super::statement::DbtOperation;
use crate::BigQueryStatementOption;
use crate::arrow_ipc_bigquery::reader::decode_schema as decode_ipc_schema;
use crate::error::{invalid_argument, not_implemented, unreadable_file};
use crate::rest::model::{TableFieldSchema, TableSchema};
use crate::types::decimal::{
    BigQueryDecimalType, DecimalMapping, bigquery_decimal_data_type, decimal_mapping,
};
use crate::types::{BIGQUERY_TYPE_METADATA_KEY, BigQueryType, scalar_arrow_field_type};

const DEFAULT_DELIMITER: char = ',';

/// An opened seed and the length snapshotted for its streamed multipart framing.
#[derive(Debug)]
pub(crate) struct CsvSeedFile<'a> {
    pub(super) file: std::fs::File,
    pub(super) length: u64,
    /// Where it was opened, so that a resent upload reads it from the start through a file
    /// description of its own.
    pub(super) path: &'a str,
}

impl<'a> CsvSeedFile<'a> {
    /// Opens the seed at `path` without reading it, recording the length that frames the streamed
    /// upload. The bytes are sent unmodified; BigQuery owns CSV parsing (quoting, nulls, numbers,
    /// temporals, malformed rows). A path naming something other than a regular file is refused
    /// here rather than failing mid-upload.
    pub(super) fn open(path: &'a str) -> Result<Self> {
        let unreadable = |source: std::io::Error| {
            unreadable_file(
                format!("failed to read BigQuery CSV seed file {path:?}: {source}"),
                &source,
            )
        };
        let mut options = std::fs::File::options();
        // Opening a FIFO must not wait for a writer before the regular-file check.
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::custom_flags(&mut options, libc::O_NONBLOCK);
        let file = options.read(true).open(path).map_err(unreadable)?;
        let metadata = file.metadata().map_err(unreadable)?;
        if !metadata.is_file() {
            return Err(invalid_argument(format!(
                "BigQuery CSV seed file {path:?} is not a regular file"
            )));
        }
        Ok(Self {
            file,
            length: metadata.len(),
            path,
        })
    }
}

pub(crate) struct CsvSeedOptions {
    pub(super) filepath: Option<String>,
    pub(super) delimiter: char,
    /// Keep the original IPC bytes for option read-back alongside the validated load schema.
    schema: Option<(Vec<u8>, TableSchema)>,
}

impl std::fmt::Debug for CsvSeedOptions {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CsvSeedOptions")
            .field("filepath_set", &self.filepath.is_some())
            .field("delimiter", &self.delimiter)
            .field("schema_set", &self.schema.is_some())
            .finish()
    }
}

impl Default for CsvSeedOptions {
    fn default() -> Self {
        Self {
            filepath: None,
            delimiter: DEFAULT_DELIMITER,
            schema: None,
        }
    }
}

impl CsvSeedOptions {
    pub(crate) fn set_delimiter(&mut self, value: &str) -> Result<()> {
        self.delimiter = match value.as_bytes() {
            [] => DEFAULT_DELIMITER,
            [byte] if byte.is_ascii() => char::from(*byte),
            _ => {
                return Err(invalid_argument(format!(
                    "BigQuery option {} must be one ASCII character",
                    BigQueryStatementOption::CsvDelimiter.as_str()
                )));
            }
        };
        Ok(())
    }

    pub(crate) fn set_schema(&mut self, encoded: Vec<u8>) -> Result<()> {
        let schema = load_schema(&encoded)?;
        self.schema = Some((encoded, schema));
        Ok(())
    }

    pub(crate) fn encoded_schema(&self) -> Option<&[u8]> {
        self.schema.as_ref().map(|(encoded, _)| encoded.as_slice())
    }

    /// Opens the seed (see [`CsvSeedFile::open`]) and answers it with the load job's schema.
    pub(crate) fn open_seed(&self) -> Result<(CsvSeedFile<'_>, &TableSchema)> {
        let missing = |option| missing_option(DbtOperation::CsvSeed.subject(), option);
        let filepath = self
            .filepath
            .as_deref()
            .ok_or_else(|| missing(BigQueryStatementOption::CsvFilepath))?;
        let (_, schema) = self
            .schema
            .as_ref()
            .ok_or_else(|| missing(BigQueryStatementOption::CsvSchema))?;
        Ok((CsvSeedFile::open(filepath)?, schema))
    }
}

/// dbt's explicit column type overrides the Arrow type because BigQuery parses the CSV text.
fn load_schema(encoded: &[u8]) -> Result<TableSchema> {
    let schema = decode_ipc_schema(encoded).map_err(|source| {
        invalid_argument(format!(
            "failed to decode the BigQuery CSV seed Arrow IPC schema: {source}"
        ))
    })?;
    if schema.fields().is_empty() {
        return Err(invalid_argument(
            "the BigQuery CSV seed Arrow IPC schema has no columns",
        ));
    }
    let fields = schema
        .fields()
        .iter()
        .map(|field| load_field(field))
        .collect::<Result<Vec<_>>>()?;
    Ok(TableSchema {
        fields,
        ..TableSchema::default()
    })
}

enum SeedType {
    Plain(BigQueryType),
    Decimal(DecimalMapping),
    Limited(BigQueryType, i64),
}

fn load_field(field: &Field) -> Result<TableFieldSchema> {
    let logical_name = field.metadata().get(BIGQUERY_TYPE_METADATA_KEY);
    let seed_type = match logical_name {
        Some(logical_name) => parse_logical_type(logical_name).ok_or_else(|| {
            not_implemented(format!(
                "BigQuery CSV seed field {:?} has unsupported GoogleSQL type {logical_name:?}",
                field.name()
            ))
        })?,
        None => logical_type_from_physical(field)?,
    };
    let mut result = TableFieldSchema {
        name: field.name().clone(),
        mode: if field.is_nullable() {
            "NULLABLE"
        } else {
            "REQUIRED"
        }
        .to_owned(),
        ..TableFieldSchema::default()
    };
    let kind = match seed_type {
        SeedType::Plain(kind) => kind,
        SeedType::Limited(kind, length) => {
            result.max_length = length;
            kind
        }
        SeedType::Decimal(mapping) => {
            // Zero precision would read as the parameter-free type.
            if mapping.precision == 0 {
                return Err(invalid_decimal(field, "precision must be at least 1"));
            }
            result.precision = i64::from(mapping.precision);
            result.scale = i64::from(mapping.scale);
            bigquery_decimal_data_type(mapping.bigquery_type, result.precision, result.scale)
                .map_err(|reason| invalid_decimal(field, &reason))?;
            mapping.bigquery_type.bigquery_type()
        }
    };
    if !kind.is_scalar() {
        return Err(not_implemented(format!(
            "BigQuery CSV seed field {:?} has unsupported composite GoogleSQL type",
            field.name(),
        )));
    }
    result.r#type = kind.rest().to_owned();
    Ok(result)
}

#[cold]
fn invalid_decimal(field: &Field, reason: &str) -> adbc_core::error::Error {
    invalid_argument(format!(
        "BigQuery CSV seed field {:?} has invalid decimal parameters: {reason}",
        field.name()
    ))
}

fn parse_logical_type(value: &str) -> Option<SeedType> {
    let upper = value.trim().to_ascii_uppercase();
    let (name, parameters) = match upper.split_once('(') {
        Some((name, tail)) => (name.trim_end(), Some(tail.strip_suffix(')')?)),
        None => (upper.as_str(), None),
    };
    let name = match name {
        "TEXT" => "STRING",
        "INTEGER" => "INT64",
        "FLOAT" => "FLOAT64",
        "BOOLEAN" => "BOOL",
        "DECIMAL" => "NUMERIC",
        "BIGDECIMAL" => "BIGNUMERIC",
        name => name,
    };
    let logical_type = BigQueryType::from_sql(name)?;
    let Some(parameters) = parameters else {
        return Some(SeedType::Plain(logical_type));
    };
    match logical_type {
        BigQueryType::Numeric | BigQueryType::BigNumeric => {
            let (precision, scale) = parameters.split_once(',').unwrap_or((parameters, "0"));
            Some(SeedType::Decimal(DecimalMapping {
                bigquery_type: BigQueryDecimalType::from_name(logical_type.sql())?,
                precision: precision.trim().parse().ok()?,
                scale: scale.trim().parse().ok()?,
            }))
        }
        BigQueryType::String | BigQueryType::Bytes => {
            let length = parameters.trim().parse().ok()?;
            (length > 0).then_some(SeedType::Limited(logical_type, length))
        }
        _ => None,
    }
}

fn logical_type_from_physical(field: &Field) -> Result<SeedType> {
    if let Some(logical_type) =
        scalar_arrow_field_type(field.data_type(), field, "BigQuery CSV seed field")?
    {
        return Ok(SeedType::Plain(logical_type));
    }
    match field.data_type() {
        data_type if data_type.is_decimal() => {
            let mapping = decimal_mapping(data_type, None).map_err(|source| {
                invalid_argument(format!(
                    "BigQuery CSV seed field {:?} has invalid Arrow decimal type: {source}",
                    field.name()
                ))
            })?;
            Ok(if mapping.narrows_its_arrow_domain() {
                SeedType::Plain(mapping.bigquery_type.bigquery_type())
            } else {
                SeedType::Decimal(mapping)
            })
        }
        data_type => Err(not_implemented(format!(
            "BigQuery CSV seed field {:?} has unsupported Arrow type {data_type}",
            field.name()
        ))),
    }
}

#[cfg(test)]
mod tests;
