//! Query response projections limited to rows, job identity, schema and execution statistics.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use adbc_core::error::Result;
use arrow_schema::{Schema, SchemaRef};
use bytes::Bytes;
use serde::Deserialize;
use tokio::sync::Semaphore;

use crate::cancellation::{Operation, gate};
use crate::error::{driver_defect, invalid_data};
use crate::metadata::{self, legacy};
use crate::pipeline::conversion_permit;
use crate::rest::jobs::JobReference;
use crate::rest::json::{decode_failure, optional_json_int};
use crate::rest::model::{ErrorProto, JobStatus, QueryParameter, TableReference, TableSchema};
use crate::rows::RestRows;
use crate::runtime::run_bounded_result_work;
use crate::types::schema::convert_schema;

use super::request::ResultMode;

/// Small response envelopes can be decoded without handing work to the blocking pool.
pub(super) const INLINE_RESULT_BYTES: usize = 4 * 1024;

/// The most rows a complete result can hold and still skip the buffered pipeline.
pub(super) const INLINE_RESULT_ROWS: usize = 32;

/// What BigQuery has said about a query so far, with its first page of rows.
///
/// Decodes the answers of `jobs.query` and `jobs.getQueryResults`. Neither they nor the job's
/// resource report everything, so [`Self::absorb`] and [`Self::absorb_job`] combine them.
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct QueryResponse {
    #[serde(default, deserialize_with = "from_slice")]
    pub(super) schema: Option<TableSchema>,
    #[serde(default, deserialize_with = "from_slice")]
    pub(super) job_reference: Option<JobReference>,
    #[serde(default)]
    pub(super) query_id: String,
    #[serde(default)]
    pub(super) location: String,
    #[serde(default, deserialize_with = "optional_json_int")]
    pub(super) total_rows: Option<u64>,
    /// Empty when no further page follows.
    #[serde(default)]
    pub(super) page_token: String,
    #[serde(default)]
    pub(super) rows: RestRows,
    #[serde(default, deserialize_with = "optional_json_int")]
    pub(super) total_bytes_processed: Option<i64>,
    #[serde(default, deserialize_with = "optional_json_int")]
    pub(super) total_bytes_billed: Option<i64>,
    #[serde(default, deserialize_with = "optional_json_int")]
    pub(super) total_slot_ms: Option<i64>,
    #[serde(default)]
    pub(super) job_complete: bool,
    #[serde(default, deserialize_with = "from_slice")]
    pub(super) errors: Vec<ErrorProto>,
    #[serde(default, deserialize_with = "optional_json_int")]
    pub(super) num_dml_affected_rows: Option<i64>,
    #[serde(default, deserialize_with = "from_slice")]
    pub(super) session_info: Option<SessionInfo>,
    #[serde(default)]
    pub(super) statement_type: String,
    #[serde(skip)]
    pub(super) undeclared_query_parameters: Option<Vec<QueryParameter>>,
    /// The size of the response with the rows, which bounds what the resident reader takes.
    #[serde(skip)]
    pub(super) encoded_len: usize,
    /// BigQuery refused to return a page of the result because a row exceeds its 20 MiB response
    /// limit, so only Storage Read can return the rows.
    #[serde(skip)]
    pub(super) rows_exceed_rest: bool,
    /// The job completed through `jobs.getQueryResults`, which reports neither its billed bytes
    /// nor its slot time, so a result that reports them describes the job.
    #[serde(skip)]
    pub(super) completed_by_poll: bool,
    /// The finished job's resource, if it was received.
    #[serde(skip)]
    pub(super) job: Option<JobResponse>,
}

/// Decodes a field of the `from_str` row page with the slice reader its type uses elsewhere, so the
/// binary does not link a second, `StrRead` copy of that decoder.
fn from_slice<'de, D: serde::Deserializer<'de>, T: serde::de::DeserializeOwned>(
    deserializer: D,
) -> std::result::Result<T, D::Error> {
    let raw = <&serde_json::value::RawValue>::deserialize(deserializer)?;
    serde_json::from_slice(raw.get().as_bytes()).map_err(serde::de::Error::custom)
}

impl QueryResponse {
    pub(super) fn decode(body: &[u8], what: &str) -> Result<Self> {
        // One UTF-8 check over the whole body, then `from_str`: `from_slice` validates each JSON
        // string separately, and a row page has thousands.
        let body = std::str::from_utf8(body)
            .map_err(|source| invalid_data(format!("failed to decode {what}: the response is not UTF-8: {source}")))?;
        let mut response: Self = serde_json::from_str(body).map_err(|source| decode_failure(what, &source))?;
        response.encoded_len = body.len();
        Ok(response)
    }

    /// An incomplete response naming only `job`, for a job whose own response was lost.
    pub(super) fn naming(job: JobReference) -> Self {
        Self {
            job_reference: Some(job),
            ..Self::default()
        }
    }

    /// Confirms the job a `jobs.query` response names, if any, against the requested project and
    /// location, taking the location from the response or else the request. BigQuery generates the
    /// job ID, so only the project and location are checked.
    pub(super) fn confirm_submitted_job(&mut self, project_id: &str, location: Option<&str>) -> Result<()> {
        const RESPONSE: &str = "the BigQuery jobs.query response";
        let Some(returned) = self.job_reference.as_ref() else {
            return Ok(());
        };
        let requested = JobReference::new(project_id, location, returned.job_id.clone());
        let confirmed = requested
            .confirm(Some(returned), RESPONSE)?
            .with_location((!self.location.is_empty()).then_some(self.location.as_str()), RESPONSE)?;
        self.job_reference = Some(confirmed);
        Ok(())
    }

    /// Validates a `getQueryResults` response against the job being polled and returns the most
    /// specific canonical reference without ever discarding a previously known location.
    pub(super) fn confirm_polled_job(&self, expected: &JobReference) -> Result<JobReference> {
        const RESPONSE: &str = "the BigQuery jobs.getQueryResults response";
        let canonical = match self.job_reference.as_ref() {
            Some(returned) => expected.confirm(Some(returned), RESPONSE)?,
            None => expected.clone(),
        };
        canonical.with_location((!self.location.is_empty()).then_some(self.location.as_str()), RESPONSE)
    }

    /// Replaces this response with a `later` one, which keeps what only this one reported.
    pub(super) fn absorb(&mut self, later: Self) {
        let earlier = std::mem::replace(self, later);
        self.job_reference = self.job_reference.take().or(earlier.job_reference);
        self.schema = self.schema.take().or(earlier.schema);
        self.total_rows = self.total_rows.or(earlier.total_rows);
        self.total_bytes_processed = self.total_bytes_processed.or(earlier.total_bytes_processed);
        self.total_bytes_billed = self.total_bytes_billed.or(earlier.total_bytes_billed);
        self.total_slot_ms = self.total_slot_ms.or(earlier.total_slot_ms);
        self.num_dml_affected_rows = self.num_dml_affected_rows.or(earlier.num_dml_affected_rows);
        if self.query_id.is_empty() {
            self.query_id = earlier.query_id;
        }
        if self.statement_type.is_empty() {
            self.statement_type = earlier.statement_type;
        }
        if self.session_id().is_none() {
            self.session_info = earlier.session_info;
        }
        self.undeclared_query_parameters = earlier.undeclared_query_parameters;
        self.rows_exceed_rest = earlier.rows_exceed_rest;
        self.job = earlier.job;
    }

    /// Adds what the query's job resource says, which outranks the query responses.
    ///
    /// The statistics of a job that still runs are partial, so it adds only its statement type and
    /// session, which `jobs.getQueryResults` does not carry.
    pub(super) fn absorb_job(&mut self, mut job: JobResponse) {
        let finished = job.is_done() || self.job_complete;
        if let Some(statistics) = job.statistics.as_mut() {
            if statistics.session_info.as_ref().is_some_and(SessionInfo::is_named) {
                self.session_info = statistics.session_info.take();
            }
            if finished {
                update(&mut self.total_bytes_processed, statistics.total_bytes_processed);
                update(&mut self.total_slot_ms, statistics.total_slot_ms);
            }
            if let Some(query) = statistics.query.as_mut() {
                if !query.statement_type.is_empty() {
                    self.statement_type.clone_from(&query.statement_type);
                }
                if finished {
                    update(&mut self.schema, query.schema.take());
                    update(&mut self.total_bytes_processed, query.total_bytes_processed);
                    update(&mut self.total_bytes_billed, query.total_bytes_billed);
                    update(&mut self.total_slot_ms, query.total_slot_ms);
                    update(&mut self.num_dml_affected_rows, query.num_dml_affected_rows);
                    update(
                        &mut self.undeclared_query_parameters,
                        query.undeclared_query_parameters.take(),
                    );
                    // BigQuery omits this list when a dry run finds no parameters. Only missing
                    // query statistics mean parameter discovery is unavailable.
                    self.undeclared_query_parameters.get_or_insert_default();
                }
            }
        }
        if finished {
            self.job = Some(job);
        }
    }

    pub(super) fn session_id(&self) -> Option<&str> {
        let session = self.session_info.as_ref().filter(|session| session.is_named())?;
        Some(&session.session_id)
    }

    /// The result's Arrow schema. Only a `SELECT` must have one; the result of any other statement
    /// may have no columns.
    pub(super) fn result_schema(&self) -> Result<SchemaRef> {
        match &self.schema {
            Some(schema) => convert_schema(schema),
            None if self.statement_type == "SELECT" => {
                Err(invalid_data("a BigQuery SELECT completed without a result schema"))
            }
            None => Ok(Arc::new(Schema::empty())),
        }
    }

    /// [`Self::result_schema`] with the query's ID and the statistics BigQuery reported as schema
    /// metadata (see [`crate::metadata`]).
    pub(super) fn described_schema(&self) -> Result<SchemaRef> {
        let mut schema = self.result_schema()?;
        let entries = &mut Arc::make_mut(&mut schema).metadata;
        let job_id = self.job_reference.as_ref().map(|reference| &reference.job_id);
        if let Some(id) = job_id.into_iter().chain([&self.query_id]).find(|id| !id.is_empty()) {
            entries.insert(metadata::QUERY_ID, id.clone());
        }
        let count = |count: Option<i64>| count.map(|count| count.to_string());
        let processed = count(self.total_bytes_processed);
        for (key, legacy_key, value) in [
            (
                metadata::STATEMENT_TYPE,
                legacy::STATEMENT_TYPE,
                (!self.statement_type.is_empty()).then(|| self.statement_type.clone()),
            ),
            (
                metadata::TOTAL_BYTES_BILLED,
                legacy::TOTAL_BYTES_BILLED,
                count(self.total_bytes_billed),
            ),
            (
                metadata::TOTAL_BYTES_PROCESSED,
                legacy::TOTAL_BYTES_PROCESSED,
                processed.clone(),
            ),
            (
                metadata::JOB_TOTAL_BYTES_PROCESSED,
                legacy::JOB_TOTAL_BYTES_PROCESSED,
                processed,
            ),
            (metadata::SLOT_MILLIS, legacy::SLOT_MILLIS, count(self.total_slot_ms)),
            (
                metadata::NUM_DML_AFFECTED_ROWS,
                legacy::NUM_DML_AFFECTED_ROWS,
                count(self.num_dml_affected_rows),
            ),
        ] {
            if let Some(value) = value {
                entries.insert(legacy_key, value.clone());
                entries.insert(key, value);
            }
        }
        Ok(schema)
    }
}

/// Decodes the answer to a request for `results`.
///
/// Only an answer that may carry rows takes a driver-wide conversion permit, and only a large one
/// moves to the blocking pool. Cancellation interrupts both waits; abandoned blocking work holds its
/// permit until it ends.
pub(super) async fn decode_response(
    conversion_permits: &Arc<Semaphore>,
    results: ResultMode,
    body: Bytes,
    what: &'static str,
    operation: Option<&Operation>,
) -> Result<QueryResponse> {
    let check = || operation.map_or(Ok(()), Operation::check);
    let response = if results == ResultMode::Rows {
        let permit = conversion_permit(conversion_permits, operation).await?;
        if body.len() <= INLINE_RESULT_BYTES {
            let _permit = permit;
            QueryResponse::decode(&body, what)?
        } else {
            let decoding = run_bounded_result_work(permit, move || QueryResponse::decode(&body, what));
            gate(operation, decoding)
                .await?
                .map_err(|source| driver_defect(format_args!("the driver's task decoding {what} failed: {source}")))??
        }
    } else {
        check()?;
        QueryResponse::decode(&body, what)?
    };
    check()?;
    Ok(response)
}

/// A query job's resource, as `jobs.insert` and `jobs.get` return it. Load and copy jobs read
/// their own projection, `crate::dbt::jobs::LoadOrCopyJob`.
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct JobResponse {
    #[serde(default)]
    pub(super) job_reference: Option<JobReference>,
    #[serde(default)]
    pub(super) configuration: Option<JobConfiguration>,
    #[serde(default)]
    pub(super) statistics: Option<JobStatistics>,
    #[serde(default)]
    pub(super) status: Option<JobStatus>,
}

impl JobResponse {
    pub(super) fn is_done(&self) -> bool {
        self.status.as_ref().is_some_and(JobStatus::is_done)
    }

    /// The job resource's processed-byte count. Query-specific statistics win when both levels
    /// are present, as in [`QueryResponse::absorb_job`].
    pub(super) fn total_bytes_processed(&self) -> Option<i64> {
        self.statistics.as_ref().and_then(|statistics| {
            statistics
                .query
                .as_ref()
                .and_then(|query| query.total_bytes_processed)
                .or(statistics.total_bytes_processed)
        })
    }

    /// See [`JobStatus::take_terminal_errors`].
    pub(super) fn take_terminal_errors(&mut self) -> Option<Vec<ErrorProto>> {
        self.status.as_mut()?.take_terminal_errors()
    }

    /// The `statementType` this job resource names, empty where it carries no query
    /// statistics. It distinguishes a single statement from a multi-statement script.
    pub(super) fn statement_type(&self) -> &str {
        self.statistics
            .as_ref()
            .and_then(|statistics| statistics.query.as_ref())
            .map_or("", |query| query.statement_type.as_str())
    }

    pub(super) fn destination_table(&self) -> Option<&TableReference> {
        self.configuration
            .as_ref()
            .and_then(|configuration| configuration.query.as_ref())
            .and_then(|query| query.destination_table.as_ref())
    }

    /// When the job finished, which every `DONE` job reports, to the millisecond.
    pub(super) fn end_time(&self) -> Option<SystemTime> {
        let millis = u64::try_from(self.statistics.as_ref()?.end_time?).ok()?;
        UNIX_EPOCH.checked_add(Duration::from_millis(millis))
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct JobConfiguration {
    #[serde(default)]
    pub(super) query: Option<JobQueryConfiguration>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct JobQueryConfiguration {
    #[serde(default)]
    pub(super) destination_table: Option<TableReference>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct JobStatistics {
    #[serde(default, deserialize_with = "optional_json_int")]
    end_time: Option<i64>,
    #[serde(default, deserialize_with = "optional_json_int")]
    total_bytes_processed: Option<i64>,
    #[serde(default, deserialize_with = "optional_json_int")]
    total_slot_ms: Option<i64>,
    #[serde(default)]
    pub(super) query: Option<QueryStatistics>,
    #[serde(default)]
    session_info: Option<SessionInfo>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct QueryStatistics {
    #[serde(default, deserialize_with = "optional_json_int")]
    total_bytes_processed: Option<i64>,
    #[serde(default, deserialize_with = "optional_json_int")]
    total_bytes_billed: Option<i64>,
    #[serde(default, deserialize_with = "optional_json_int")]
    total_slot_ms: Option<i64>,
    #[serde(default, deserialize_with = "optional_json_int")]
    num_dml_affected_rows: Option<i64>,
    #[serde(default)]
    pub(super) statement_type: String,
    #[serde(default)]
    pub(super) schema: Option<TableSchema>,
    #[serde(default)]
    pub(super) undeclared_query_parameters: Option<Vec<QueryParameter>>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct SessionInfo {
    #[serde(default)]
    session_id: String,
}

impl SessionInfo {
    fn is_named(&self) -> bool {
        !self.session_id.is_empty()
    }
}

/// Overwrites `current` with a value that was reported.
fn update<T>(current: &mut Option<T>, reported: Option<T>) {
    if reported.is_some() {
        *current = reported;
    }
}

#[cfg(test)]
mod tests;
