//! Decoding of BigQuery REST JSON result rows into Arrow.
//!
//! [`rest`] reads a response's rows into cells, before the schema is known. [`values`] converts
//! the cells into the canonical Arrow schema of [`crate::types::schema`], with the parsers of
//! [`scalars`]. [`crate::storage_read`] converts to the same schema.

mod rest;
mod scalars;
mod values;

#[cfg(any(test, feature = "internals"))]
pub(crate) use rest::read_rows;
pub(crate) use rest::{RestRows, take_rows};
pub(crate) use scalars::parse_datetime;
pub(crate) use values::rest_rows_to_record_batch;
