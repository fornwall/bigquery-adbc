use std::collections::HashMap;
use std::sync::Arc;

use adbc_core::error::Status;
use arrow_array::{
    Array, ArrayRef, Decimal32Array, Decimal64Array, Decimal128Array, Decimal256Array, Int64Array, ListArray,
    RecordBatch, StructArray,
};
use arrow_buffer::{OffsetBuffer, ScalarBuffer, i256};
use arrow_schema::{DataType, Field, Fields, IntervalUnit, Schema, TimeUnit};

use crate::ingest::normalize::normalize_rows;
use crate::rest::metadata::{Table, TableId};
use crate::rest::model::{FieldElementType, TableFieldSchema, TableSchema};
use crate::test_support::arrow::{bigquery_typed, decimal_array, range_bounds, typed as array_as};
use crate::test_support::schema::{decimal, field, field_mode, record, table_schema};
use crate::types::MAX_SCHEMA_NESTING_DEPTH;

use super::{
    appendable_schema, arrow_schema_to_bigquery, canonical_mode, create_or_replace_table_ddl, normalize_schema,
    reject_untyped_fields, schemas_match, storage_write_schema, validate_existing_schema, validate_ingestible_target,
};
use crate::test_support::errors::assert_failure;

mod comparison;
mod conversion;
mod ddl;
mod decimals;
mod metadata;
mod ranges;

/// The table an ingest of `schema` creates.
fn created_table(schema: &Schema) -> adbc_core::error::Result<TableSchema> {
    arrow_schema_to_bigquery(&normalize_schema(schema)?)
}

fn column_as<T: Array + 'static>(batch: &RecordBatch, index: usize) -> &T {
    array_as(batch.column(index))
}

fn range(name: &str, element: &str) -> TableFieldSchema {
    TableFieldSchema {
        range_element_type: Some(FieldElementType {
            r#type: element.to_owned(),
        }),
        ..field(name, "RANGE")
    }
}
