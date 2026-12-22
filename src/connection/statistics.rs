//! The `GetStatistics` and `GetStatisticNames` results.

use std::sync::Arc;

use adbc_core::error::Result;
use adbc_core::options::Statistics;
use adbc_core::schemas;
use arrow_array::{BooleanArray, Float64Array, Int16Array, Int64Array, RecordBatchReader, StringArray, StructArray};

use super::arrow::{dense_union, listing_reader, single_batch_reader, struct_array, union_offset};
use super::table_metadata::{ScannedCatalog, ScannedTable};
use crate::rest::metadata::Table;

const LAST_MODIFIED_TIME_KEY: i16 = 1031;

type StatisticValue = fn(&Table) -> Option<i64>;

/// The statistics ADBC does not define: the name and key of each, and its value in a table's
/// metadata.
const STATISTICS: [(&str, i16, StatisticValue); 7] = [
    ("bigquery.statistic.total_logical_bytes", 1024, |table| {
        table.num_total_logical_bytes.or(table.num_bytes)
    }),
    ("bigquery.statistic.total_physical_bytes", 1026, |table| {
        table.num_total_physical_bytes.or(table.num_physical_bytes)
    }),
    ("bigquery.statistic.active_logical_bytes", 1027, |table| {
        table.num_active_logical_bytes
    }),
    ("bigquery.statistic.long_term_logical_bytes", 1028, |table| {
        table.num_long_term_logical_bytes.or(table.num_long_term_bytes)
    }),
    ("bigquery.statistic.time_travel_physical_bytes", 1029, |table| {
        table.num_time_travel_physical_bytes
    }),
    ("bigquery.statistic.partition_count", 1030, |table| table.num_partitions),
    // In milliseconds since the Unix epoch.
    (
        "bigquery.statistic.last_modified_time",
        LAST_MODIFIED_TIME_KEY,
        |table| {
            i64::try_from(table.last_modified_time)
                .ok()
                .filter(|&milliseconds| milliseconds != 0)
        },
    ),
];

pub(super) fn statistic_names_reader() -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
    single_batch_reader(
        &schemas::GET_STATISTIC_NAMES_SCHEMA,
        vec![
            Arc::new(StringArray::from_iter_values(STATISTICS.map(|(name, ..)| name))),
            Arc::new(Int16Array::from_iter_values(STATISTICS.map(|(_, key, _)| key))),
        ],
    )
}

pub(super) fn statistics_reader(
    catalog: Option<&ScannedCatalog>,
) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
    listing_reader(
        &schemas::GET_STATISTICS_SCHEMA,
        &schemas::STATISTICS_DB_SCHEMA_SCHEMA,
        catalog,
        |db_schema| Some(db_schema.tables.iter().flatten().flat_map(table_statistics)),
        build_statistics,
    )
}

struct Statistic<'a> {
    table_name: &'a str,
    key: i16,
    value: i64,
}

/// The statistics BigQuery reported for one table, in ascending key order.
///
/// All are approximate. BigQuery's table metadata trails its writes: for several seconds after a
/// Storage Write commit `numRows` leaves out the new rows with no streaming buffer reported, and
/// `lastModifiedTime` moves only once the buffer is flushed (verified live). Nothing in the response
/// tells such a value from a current one.
fn table_statistics(table: &ScannedTable) -> Vec<Statistic<'_>> {
    let Some(metadata) = &table.metadata else {
        return Vec::new();
    };
    // `numRows` excludes the rows in a streaming buffer, which BigQuery estimates.
    let rows = metadata
        .num_rows
        .map(|rows| rows.saturating_add(metadata.streaming_buffer_rows.unwrap_or(0)));
    let row_count = (
        Statistics::RowCount.into(),
        rows.and_then(|rows| i64::try_from(rows).ok()),
    );
    let statistics: Vec<_> = std::iter::once(row_count)
        .chain(STATISTICS.iter().map(|(_, key, value)| (*key, value(metadata))))
        .filter_map(|(key, value)| {
            Some(Statistic {
                table_name: &table.name,
                key,
                value: value?,
            })
        })
        .collect();
    // Alone, a modification time describes no stored data.
    if matches!(
        statistics.as_slice(),
        [Statistic {
            key: LAST_MODIFIED_TIME_KEY,
            ..
        }]
    ) {
        return Vec::new();
    }
    statistics
}

fn build_statistics(statistics: &[Statistic<'_>]) -> Result<StructArray> {
    let mut integers = Vec::with_capacity(statistics.len());
    let mut row_counts = Vec::new();
    let (type_ids, offsets) = statistics
        .iter()
        .map(|statistic| {
            if statistic.key == i16::from(Statistics::RowCount) {
                // adbc.h types an approximate row count as float64.
                #[allow(clippy::cast_precision_loss, reason = "an approximate count is what float64 is for")]
                (2, union_offset(&mut row_counts, statistic.value as f64))
            } else {
                (0, union_offset(&mut integers, statistic.value))
            }
        })
        .unzip();
    let values = dense_union(
        &schemas::STATISTIC_VALUE_SCHEMA,
        type_ids,
        offsets,
        &[
            (0, Arc::new(Int64Array::from(integers))),
            (2, Arc::new(Float64Array::from(row_counts))),
        ],
    )?;
    struct_array(
        &schemas::STATISTICS_SCHEMA,
        vec![
            Arc::new(StringArray::from_iter_values(
                statistics.iter().map(|statistic| statistic.table_name),
            )),
            // Every statistic describes a whole table: the table resource has none for a column.
            Arc::new(StringArray::new_null(statistics.len())),
            Arc::new(Int16Array::from_iter_values(
                statistics.iter().map(|statistic| statistic.key),
            )),
            values,
            Arc::new(BooleanArray::from(vec![true; statistics.len()])),
        ],
    )
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use arrow_array::cast::AsArray as _;
    use arrow_array::types::{Float64Type, Int16Type, Int64Type};
    use arrow_array::{Array, UnionArray};
    use serde_json::json;

    use super::*;
    use crate::connection::tests::described_table_of;
    use crate::test_support::arrow::{child_structs, typed};

    #[test]
    fn statistic_names_use_standard_schema() {
        let mut reader = statistic_names_reader().unwrap();
        assert_eq!(reader.schema(), schemas::GET_STATISTIC_NAMES_SCHEMA.clone());
        let batch = reader.next().unwrap().unwrap();
        let names = typed::<StringArray>(batch.column(0));
        assert_eq!(names.iter().collect::<HashSet<_>>().len(), STATISTICS.len());
        assert_eq!(
            typed::<Int16Array>(batch.column(1)).values(),
            &[1024, 1026, 1027, 1028, 1029, 1030, 1031]
        );
        assert!(reader.next().is_none());
    }

    /// BigQuery renders these int64 counters as JSON strings. A row count adds the streaming buffer's
    /// estimate, and `lastModifiedTime` alone reports nothing.
    #[test]
    fn converts_bigquery_storage_metadata() {
        for (metadata, expected) in [
            (
                json!({
                    "numRows": "42",
                    "numTotalLogicalBytes": "1024",
                    "numTotalPhysicalBytes": "512",
                    "numActiveLogicalBytes": "768",
                    "numLongTermLogicalBytes": "256",
                    "numTimeTravelPhysicalBytes": "64",
                    "numPartitions": "3",
                    "lastModifiedTime": "1756382400123"
                }),
                &[
                    (6, 42),
                    (1024, 1024),
                    (1026, 512),
                    (1027, 768),
                    (1028, 256),
                    (1029, 64),
                    (1030, 3),
                    (1031, 1_756_382_400_123),
                ][..],
            ),
            (
                json!({"numRows": "42", "streamingBuffer": {"estimatedRows": "5", "estimatedBytes": "587"}}),
                &[(6, 47)],
            ),
            (json!({"lastModifiedTime": "1756382400123"}), &[]),
        ] {
            let mut reader = statistics_reader(Some(&described_table_of(&metadata))).unwrap();
            assert_eq!(reader.schema(), schemas::GET_STATISTICS_SCHEMA.clone());
            let batch = reader.next().unwrap().unwrap();
            let statistics = child_structs(child_structs(batch.column(1)).column(1));
            assert_eq!(
                statistics.column(1).null_count(),
                statistics.len(),
                "no column statistics"
            );
            assert_eq!(
                typed::<BooleanArray>(statistics.column(4)).true_count(),
                statistics.len()
            );
            let keys = statistics.column(2).as_primitive::<Int16Type>().values();
            let values = typed::<UnionArray>(statistics.column(3));
            let reported = keys.iter().enumerate().map(|(row, key)| {
                let value = values.value(row);
                let value = if *key == 6 {
                    value.as_primitive::<Float64Type>().value(0).to_string()
                } else {
                    value.as_primitive::<Int64Type>().value(0).to_string()
                };
                (*key, value.parse::<i64>().unwrap())
            });
            assert_eq!(reported.collect::<Vec<_>>(), expected);
            assert!(reader.next().is_none());
        }
    }
}
