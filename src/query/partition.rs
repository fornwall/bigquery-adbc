//! Encode and validate an ADBC partition descriptor: the job whose results it reads, and the
//! result options of the statement that ran the job.
//!
//! The options travel with the descriptor, so a statement's `bigquery.query.unordered_read`,
//! `bigquery.query.use_storage_api_disabled_client` and `bigquery.query.prefetch_concurrency`
//! apply to its partitions as to its `ExecuteQuery` results, whichever connection reads them.

use adbc_core::error::Result;
use serde_json::value::RawValue;

use crate::error::invalid_argument;
use crate::identifiers::{ProjectIdentifier, is_dot_segment};
use crate::pipeline::QueryResultOptions;
use crate::rest::jobs::JobReference;
use crate::rest::json::{decode_json, decode_message, encode_failure};

/// The prefix of every partition descriptor, before its JSON. Its last byte is the format version,
/// so a descriptor in another layout is refused rather than misread.
const PARTITION_MAGIC: &[u8; 8] = b"SQBQJOB\x03";

pub(super) fn encode_partition(reference: &JobReference, options: QueryResultOptions) -> Result<Vec<u8>> {
    let mut partition = PARTITION_MAGIC.to_vec();
    serde_json::to_writer(&mut partition, &(reference, options))
        .map_err(|source| encode_failure("a BigQuery partition descriptor", &source))?;
    Ok(partition)
}

pub(super) fn decode_partition(partition: &[u8]) -> Result<(JobReference, QueryResultOptions)> {
    let body = partition
        .strip_prefix(PARTITION_MAGIC)
        .ok_or_else(|| invalid_partition("invalid header"))?;
    let damaged = |_| invalid_partition("damaged contents");
    let (reference, options): (&RawValue, QueryResultOptions) = decode_json(body, "").map_err(damaged)?;
    let reference: JobReference = decode_message(reference.get().as_bytes(), "").map_err(damaged)?;
    // Percent-encoding leaves dots intact, and the HTTP URL parser resolves dot segments.
    if reference.job_id.is_empty() || is_dot_segment(&reference.job_id) {
        return Err(invalid_partition("job ID must not be empty, \".\" or \"..\""));
    }
    if options.prefetch_concurrency <= 0 {
        return Err(invalid_partition("its prefetch concurrency is not positive"));
    }
    ProjectIdentifier::try_new_from("the partition descriptor", reference.project_id.as_str())?;
    Ok((reference, options))
}

/// Include the descriptor's origin because its bytes are opaque to the caller.
fn invalid_partition(reason: &str) -> adbc_core::error::Error {
    invalid_argument(format!(
        "invalid BigQuery partition descriptor: {reason}; pass back a descriptor returned by \
         AdbcStatementExecutePartitions on this driver, unmodified"
    ))
}

#[cfg(test)]
mod tests;
