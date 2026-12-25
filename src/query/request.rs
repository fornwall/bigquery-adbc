//! One resolved query, and the request bodies that submit it.
//!
//! A [`QueryPlan`] has everything that can change what BigQuery executes, including the identity by
//! which BigQuery recognizes a resent request. An HTTP retry resends the same bytes; running the
//! query again takes a fresh identity.
//!
//! The bodies borrow the plan and omit fields at BigQuery's default, except `useLegacySql: false`:
//! the REST API defaults to legacy SQL.

use adbc_core::error::Result;
use serde::Serialize;

use crate::error::invalid_state;
use crate::options::{CreateDisposition, ParameterMode, QueryPriority, WriteDisposition};
use crate::parameters::QueryParameters;
use crate::rest::jobs::{JobReference, JobRequest, next_identity};
use crate::rest::json::{JsonInt, encode_failure};
use crate::rest::metadata::{DatasetId, TableId};
use crate::rest::model::{JobOptions, QueryParameter};

use super::{ExecutionContext, QualifiedTableName, StatementQueryOptions};

/// What the caller takes from a completed query.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ResultMode {
    /// The result rows, the first page of which the completing response carries.
    Rows,
    /// Only what BigQuery reports about the execution, so no page is requested.
    Metadata,
    /// A job that outlives the request, for a partition descriptor to name. Requests no page.
    Job,
    /// A description of the query, which does not run.
    DryRun,
    /// Whether the statement succeeded, which a finished job says without a read of its results.
    Outcome,
    /// Nothing. A job that BigQuery has taken runs on by itself.
    Nothing,
}

impl ResultMode {
    /// How many rows to ask for, if a page is to hold `page_rows`.
    pub(super) const fn max_results(self, page_rows: u32) -> u32 {
        if matches!(self, Self::Rows) { page_rows } else { 0 }
    }

    /// Unless the caller needs a job, BigQuery may skip creating one for a query that completes
    /// within the submit request.
    const fn job_creation_mode(self) -> &'static str {
        if matches!(self, Self::Job) {
            "JOB_CREATION_REQUIRED"
        } else {
            "JOB_CREATION_OPTIONAL"
        }
    }
}

// Rows per REST page. BigQuery also ends a page at about 10 MB.
//
// BigQuery can take half a minute to write 100,000 rows as JSON, and that is wasted on a first page
// that does not hold the whole result, since Storage Read then reads it from the start. So first
// pages are small. A result that just misses the first page pays for setting up Storage Read, and
// with `jobs.query` also for a job that BigQuery would otherwise not create, so that page is the
// larger one. Further pages are read only without Storage Read, where every row counts and larger
// pages save round trips. docs/PERFORMANCE.md#first-page has the measurements.

/// Rows in the answer to `jobs.query`.
const QUERY_PAGE_ROWS: u32 = 10_000;
/// Rows in the first page read from a job that already exists.
pub(super) const FIRST_JOB_PAGE_ROWS: u32 = 1_000;
/// Rows in every further page.
pub(super) const FURTHER_PAGE_ROWS: u32 = 100_000;

/// How a query is submitted, and the ID that deduplicates its retries. The prefixes keep the two
/// kinds apart in a log or a console.
#[derive(Debug)]
pub(super) enum QueryIdentity {
    /// A `jobs.query` request ID. That route can return a complete result in one round trip.
    /// BigQuery may ignore the ID for a read-only query.
    Request(String),
    /// A `jobs.insert` job ID. Only that route takes a dry run, a destination or a priority.
    Job(String),
}

impl QueryIdentity {
    pub(super) fn request() -> Self {
        Self::Request(next_identity("req_"))
    }

    pub(super) fn job() -> Self {
        Self::Job(next_identity("job_"))
    }

    /// A default disposition or priority means the same as none, so it does not need
    /// `jobs.insert`.
    pub(super) fn new(options: &StatementQueryOptions, results: ResultMode) -> Self {
        if results == ResultMode::DryRun
            || options.destination_table.is_some()
            || options.create_disposition != CreateDisposition::default()
            || options.write_disposition != WriteDisposition::default()
            || options.priority != QueryPriority::default()
        {
            Self::job()
        } else {
            Self::request()
        }
    }
}

#[derive(Debug)]
pub(super) struct QueryPlan<'a> {
    pub(super) project_id: &'a str,
    pub(super) sql: &'a str,
    pub(super) default_dataset: Option<DatasetId<'a>>,
    pub(super) location: Option<&'a str>,
    pub(super) session_id: Option<&'a str>,
    pub(super) parameters: QueryParameters,
    /// The statement's options. `results` already says whether this is a dry run.
    pub(super) options: &'a StatementQueryOptions,
    pub(super) results: ResultMode,
    pub(super) identity: QueryIdentity,
}

impl<'a> QueryPlan<'a> {
    /// Plans `sql` without parameters, a session or a default dataset.
    pub(super) fn new(
        context: &'a ExecutionContext,
        sql: &'a str,
        options: &'a StatementQueryOptions,
        results: ResultMode,
    ) -> Result<Self> {
        let project_id = context.billing_project_id.as_ref().ok_or_else(|| {
            invalid_state(
                "a BigQuery project must be configured with the uri or bigquery.project_id database option before executing SQL",
            )
        })?;
        Ok(Self {
            project_id: project_id.as_str(),
            sql,
            default_dataset: None,
            location: context.location.as_deref(),
            session_id: None,
            parameters: QueryParameters::default(),
            options,
            results,
            identity: QueryIdentity::new(options, results),
        })
    }

    /// Takes a fresh identity, to run the SQL again.
    pub(super) fn reissue(&mut self) {
        self.identity = match self.identity {
            QueryIdentity::Request(_) => QueryIdentity::request(),
            QueryIdentity::Job(_) => QueryIdentity::job(),
        };
    }

    /// The `jobs.query` body.
    pub(super) fn query_request(&self, request_id: &str) -> Result<Vec<u8>> {
        // SQL dominates the body. Reserve it plus the usual envelope so growing the buffer does
        // not copy it again; escaping, labels and parameters can still grow it.
        let mut body = Vec::with_capacity(self.sql.len().saturating_add(512));
        let request = JobsQueryRequest {
            query: QueryFields::new(self),
            request_id,
            format_options: FormatOptions {
                use_int64_timestamp: true,
            },
            job_creation_mode: self.results.job_creation_mode(),
            // BigQuery's default completion wait, so short queries return inline. Remote
            // cancellation needs the job reference returned after this wait.
            timeout_ms: 10_000,
            max_results: self.results.max_results(QUERY_PAGE_ROWS),
            location: self.location,
            job: self.job_options(),
        };
        serde_json::to_writer(&mut body, &request)
            .map_err(|source| encode_failure("the BigQuery jobs.query request", &source))?;
        Ok(body)
    }

    /// The `jobs.insert` request.
    pub(super) fn job_request(&self, job_id: &str) -> Result<JobRequest> {
        let options = self.options;
        let destination = options.destination_table.as_ref();
        let configuration = JobConfiguration {
            query: QueryJob {
                query: QueryFields::new(self),
                destination_table: destination.map(QualifiedTableName::id),
                create_disposition: (options.create_disposition != CreateDisposition::default())
                    .then_some(options.create_disposition.as_str()),
                write_disposition: (options.write_disposition != WriteDisposition::default())
                    .then_some(options.write_disposition.as_str()),
                priority: (options.priority != QueryPriority::default()).then_some(options.priority.as_str()),
            },
            dry_run: self.results == ResultMode::DryRun,
            job: self.job_options(),
        };
        let request = JobRequest::new(
            JobReference::new(self.project_id, self.location, job_id.to_owned()),
            &configuration,
            "BigQuery query job request",
        )?;
        Ok(match destination {
            Some(destination) => request.writing(destination.id()),
            None => request,
        })
    }

    fn job_options(&self) -> JobOptions<'_> {
        JobOptions::new(
            self.options.job_timeout_ms,
            self.options.labels.as_deref(),
            self.options.reservation.as_deref(),
        )
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct JobsQueryRequest<'a> {
    #[serde(flatten)]
    query: QueryFields<'a>,
    request_id: &'a str,
    format_options: FormatOptions,
    job_creation_mode: &'static str,
    timeout_ms: u32,
    max_results: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    location: Option<&'a str>,
    #[serde(flatten)]
    job: JobOptions<'a>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct FormatOptions {
    use_int64_timestamp: bool,
}

/// The `configuration` of a `jobs.insert` query job.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct JobConfiguration<'a> {
    query: QueryJob<'a>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    dry_run: bool,
    #[serde(flatten)]
    job: JobOptions<'a>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct QueryJob<'a> {
    #[serde(flatten)]
    query: QueryFields<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    destination_table: Option<TableId<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    create_disposition: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    write_disposition: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    priority: Option<&'static str>,
}

/// The fields `jobs.query` and `configuration.query` in `jobs.insert` share.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct QueryFields<'a> {
    query: &'a str,
    use_legacy_sql: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    default_dataset: Option<DatasetId<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    connection_properties: Option<[ConnectionProperty<'a>; 1]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    parameter_mode: Option<&'a str>,
    #[serde(skip_serializing_if = "<[QueryParameter]>::is_empty")]
    query_parameters: &'a [QueryParameter],
    #[serde(skip_serializing_if = "Option::is_none")]
    maximum_bytes_billed: Option<JsonInt<i64>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    create_session: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    use_query_cache: Option<bool>,
}

impl<'a> QueryFields<'a> {
    fn new(plan: &'a QueryPlan<'_>) -> Self {
        let options = plan.options;
        Self {
            query: plan.sql,
            use_legacy_sql: false,
            default_dataset: plan.default_dataset,
            connection_properties: plan.session_id.map(|value| {
                [ConnectionProperty {
                    key: "session_id",
                    value,
                }]
            }),
            parameter_mode: plan.parameters.mode.map(ParameterMode::as_bigquery_value),
            query_parameters: &plan.parameters.values,
            maximum_bytes_billed: (options.maximum_bytes_billed != 0).then_some(JsonInt(options.maximum_bytes_billed)),
            create_session: options.create_session.then_some(true),
            use_query_cache: options.disable_query_cache.then_some(false),
        }
    }
}

#[derive(Serialize)]
struct ConnectionProperty<'a> {
    key: &'static str,
    value: &'a str,
}

#[cfg(test)]
mod tests;
