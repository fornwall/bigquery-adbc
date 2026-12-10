//! One resolved query, and the request bodies that submit it.
//!
//! A [`QueryPlan`] owns everything that can change what BigQuery executes, including the identity
//! by which BigQuery recognizes a resent request. An HTTP retry resends the same bytes; running the
//! query again takes a fresh identity.
//!
//! The bodies borrow the plan and omit fields at BigQuery's default, except `useLegacySql: false`:
//! the REST API defaults to legacy SQL.

use std::sync::Arc;

use adbc_core::error::Result;
use serde::Serialize;

use crate::clients::DatasetKey;
use crate::error::invalid_state;
use crate::identifiers::ProjectIdentifier;
use crate::options::{CreateDisposition, QueryPriority, WriteDisposition};
use crate::parameters::QueryParameters;
use crate::rest::jobs::{JobReference, JobRequest, next_identity};
use crate::rest::json::{JsonInt, encode_failure};
use crate::rest::metadata::{DatasetId, TableId};
use crate::rest::model::{JobOptions, QueryParameter};

use super::{QualifiedTableName, QueryScope, StatementQueryOptions};

/// What the caller takes from a completed query.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ResultMode {
    /// The result rows, the first page of which the completing response carries.
    Rows,
    /// Only what BigQuery reports about the execution, so no page is requested.
    Metadata,
    /// A job that outlives the request, for a partition descriptor to name. Requests no page.
    Job,
}

impl ResultMode {
    /// How many rows to ask for, if a page is to hold `page_rows`.
    pub(super) const fn max_results(self, page_rows: u32) -> u32 {
        match self {
            Self::Rows => page_rows,
            Self::Metadata | Self::Job => 0,
        }
    }

    /// Unless the caller needs a job, BigQuery may skip creating one for a query that completes
    /// within the submit request.
    const fn job_creation_mode(self) -> &'static str {
        match self {
            Self::Rows | Self::Metadata => "JOB_CREATION_OPTIONAL",
            Self::Job => "JOB_CREATION_REQUIRED",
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
    /// A default disposition or priority means the same as none, so it does not need
    /// `jobs.insert`.
    fn new(options: &StatementQueryOptions) -> Self {
        if options.dry_run
            || options.named_job
            || options.destination_table.is_some()
            || options.create_disposition != CreateDisposition::default()
            || options.write_disposition != WriteDisposition::default()
            || options.priority != QueryPriority::default()
        {
            Self::Job(next_identity("job_"))
        } else {
            Self::Request(next_identity("req_"))
        }
    }
}

#[derive(Debug)]
pub(super) struct QueryPlan {
    pub(super) project_id: ProjectIdentifier,
    pub(super) sql: Arc<str>,
    pub(super) default_dataset: Option<DatasetKey>,
    pub(super) location: Option<Arc<str>>,
    pub(super) session_id: Option<Arc<str>>,
    pub(super) parameters: Option<QueryParameters>,
    /// The statement's options; its default project and dataset are already resolved into
    /// `default_dataset`.
    pub(super) options: StatementQueryOptions,
    pub(super) results: ResultMode,
    pub(super) identity: QueryIdentity,
}

impl QueryPlan {
    /// `parameters` distinguishes no parameters from a parameter mode with no values: dry-run
    /// parameter discovery sends the mode and omits the empty `queryParameters`.
    pub(super) fn new(
        scope: QueryScope<'_>,
        sql: Arc<str>,
        parameters: Option<QueryParameters>,
        options: &StatementQueryOptions,
        results: ResultMode,
    ) -> Result<Self> {
        let project_id = scope.billing_project_id.cloned().ok_or_else(|| {
            invalid_state(
                "a BigQuery project must be configured with the uri or bigquery.project_id database option before executing SQL",
            )
        })?;
        let default_dataset = scope.defaults.db_schema.map(|dataset_id| {
            let project_id = scope.defaults.catalog.unwrap_or(&project_id).clone();
            (project_id, Arc::from(dataset_id))
        });
        Ok(Self {
            project_id,
            sql,
            default_dataset,
            location: scope.location.map(Arc::from),
            session_id: scope.session_id.map(Arc::from),
            parameters,
            options: options.clone(),
            results,
            identity: QueryIdentity::new(options),
        })
    }

    /// Takes a fresh identity, to run the SQL again.
    pub(super) fn reissue(&mut self) {
        self.identity = QueryIdentity::new(&self.options);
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
            location: self.location.as_deref(),
            job: self.job_options(),
        };
        serde_json::to_writer(&mut body, &request)
            .map_err(|source| encode_failure("the BigQuery jobs.query request", &source))?;
        Ok(body)
    }

    /// The `jobs.insert` request.
    pub(super) fn job_request(&self, job_id: &str) -> Result<JobRequest> {
        let options = &self.options;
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
            dry_run: options.dry_run,
            job: self.job_options(),
        };
        let request = JobRequest::new(
            JobReference::new(self.project_id.as_str(), self.location.as_deref(), job_id.to_owned()),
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
    fn new(plan: &'a QueryPlan) -> Self {
        let parameters = plan.parameters.as_ref();
        let options = &plan.options;
        Self {
            query: &plan.sql,
            use_legacy_sql: false,
            default_dataset: plan.default_dataset.as_ref().map(|(project_id, dataset_id)| DatasetId {
                project_id: project_id.as_str(),
                dataset_id,
            }),
            connection_properties: plan.session_id.as_deref().map(|value| {
                [ConnectionProperty {
                    key: "session_id",
                    value,
                }]
            }),
            parameter_mode: parameters.map(|p| p.mode.as_bigquery_value()),
            query_parameters: parameters.map_or(&[], |p| p.values.as_ref()),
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
