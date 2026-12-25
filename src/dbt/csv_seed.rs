//! The CSV seed load: one `jobs.insert` media upload of the file `adbc.bigquery.ingest.csv_filepath`
//! names, with the schema `adbc.bigquery.ingest.csv_schema` declares.
//!
//! The upload has no whole-request deadline; reconciliation, polling, and cancellation use the
//! normal JSON deadline.

use std::fs::{File, Metadata};
use std::path::Path;

use adbc_core::error::Result;
use reqwest::StatusCode;
use serde::Serialize;

use super::csv_schema::load_schema;
use super::jobs::{JobConfiguration, JobOperation, LoadOrCopyJob, in_job_location, wait_for_submitted};
use super::statement::Run;
use crate::cancellation::Operation;
use crate::config::document::open_regular_file;
use crate::error::{JobVerdict, invalid_state, job_name, unreadable_file, with_job_verdict};
use crate::options::BigQueryStatementOption as Key;
use crate::query::{QualifiedTableName, StatementQueryOptions};
use crate::rest::client::RestClient;
use crate::rest::escape_url_component;
use crate::rest::jobs::{JobReference, JobRequest, duplicate, submission_error};
use crate::rest::metadata::TableId;
use crate::rest::model::TableSchema;
use crate::rest::request::{Body, Request};
use crate::rest::upload::multipart_related_file;
use crate::statement::OptionOnlyOutcome;

/// Uploads the seed as one load job and waits for it, answering the rows it loaded and the job.
pub(crate) fn run(run: &Run<'_>) -> Result<OptionOnlyOutcome> {
    let destination = run.destination_table()?;
    let path = run.required(Key::CsvFilepath)?;
    let schema = run.options.csv_schema().ok_or_else(|| run.missing(Key::CsvSchema))?;
    let schema = load_schema(schema)?;
    // Report an unusable file before any request. Each upload opens it again, so that a resend
    // reads it from the start.
    let (_, first) = open_seed(path)?;
    // A dry run stops here, reading and sending nothing. Nothing is loaded, so the count is
    // unknown rather than 0.
    if run.query_options.dry_run {
        return Ok(OptionOnlyOutcome::rows(None));
    }
    let context = run.context;
    in_job_location(run, destination, "csv", |reference| {
        let delimiter = run.required(Key::CsvDelimiter)?;
        let request = build_load_request(run.query_options, destination, &schema, delimiter, reference)?
            .writing(destination.id());
        let configuration = context.state.configuration(&context.runtime)?;
        let endpoint = configuration.endpoints.bigquery();
        let url = format!(
            "{endpoint}/upload/bigquery/v2/projects/{}/jobs?uploadType=multipart",
            escape_url_component(&request.reference().project_id)
        );
        let boundary = format!("adbc_csv_boundary_{}", request.reference().job_id);
        let content_type = format!("multipart/related; boundary={boundary}");
        let open = || {
            let (file, now) = open_seed(path)?;
            // What is left of a truncated file would load as if it were the whole seed. A failure with
            // this status is not retried.
            if now.len() != first.len() || now.modified().ok() != first.modified().ok() {
                return Err(invalid_state(format!(
                    "BigQuery CSV seed file {path:?} changed during the upload"
                )));
            }
            Ok(multipart_related_file(&boundary, request.body(), file, now.len()))
        };
        let upload = Request::post_media(&url, &content_type, Body::Stream(&open)).replayable();
        let client = context.state.rest_client(&context.runtime)?;
        let loaded = context
            .runtime
            .block_on(submit_csv_load(run.operation, client, &upload, &request))?;
        Ok(OptionOnlyOutcome::job(
            loaded.rows(),
            request.reference().job_id.clone(),
        ))
    })
}

/// Opens the seed at `path` without reading it. The length in its metadata frames the streamed upload.
/// The bytes are sent unmodified; BigQuery owns CSV parsing (quoting, nulls, numbers, temporals,
/// malformed rows).
fn open_seed(path: &str) -> Result<(File, Metadata)> {
    let open = || {
        let file = open_regular_file(Path::new(path))?;
        let metadata = file.metadata()?;
        Ok((file, metadata))
    };
    open().map_err(|source| {
        let message = format!("failed to read BigQuery CSV seed file {path:?}: {source}");
        unreadable_file(message, &source)
    })
}

/// The job's name in the messages of [`submit_csv_load`].
const WHAT: &str = "CSV load";

/// Sends the media `jobs.insert` and waits for the load it submitted. A resent `upload` cannot load
/// the seed twice, since BigQuery refuses a second job with the same ID. If the submission fails
/// after an attempt that may have created the job, the job is fetched.
async fn submit_csv_load(
    operation: &Operation,
    client: &RestClient,
    upload: &Request<'_>,
    job: &JobRequest,
) -> Result<LoadOrCopyJob> {
    let requested = job.reference();
    let failure = match client.call(operation, upload, client.timing.service).await {
        Ok(body) => {
            operation.register_job(requested, false)?;
            return wait_for_submitted(client, operation, requested, &body, WHAT).await;
        }
        Err(failure) => failure,
    };
    // A 400 job failure may come from a job the upload created, which the resend's 409 then names.
    // A 409 that names no job creates none: BigQuery refuses a `WRITE_EMPTY` load into a table with
    // rows with `duplicate: Already Exists: Table`.
    let exists = failure
        .answered(StatusCode::CONFLICT)
        .is_some_and(|body| duplicate(body, requested).is_some());
    // Without a resend, since the file changed for example, only the job itself can tell.
    let unsent = failure.replayed && failure.rejection.is_none() && !operation.is_cancelled();
    let may_exist = failure.unsettled || exists || unsent;
    let failure = submission_error(
        failure,
        &job.named(format!("{WHAT} job {}", job_name(requested))),
        may_exist,
    );
    if !may_exist {
        return Err(with_job_verdict(failure, JobVerdict::NotCreated));
    }
    // A cancelled upload may still have created the job, which registering it then cancels.
    operation.register_job(requested, false)?;
    let recovered = client.recover_job(operation, requested, WHAT, failure).await?;
    wait_for_submitted(client, operation, requested, &recovered, WHAT).await
}

fn build_load_request(
    options: &StatementQueryOptions,
    destination: &QualifiedTableName,
    schema: &TableSchema,
    delimiter: &str,
    reference: JobReference,
) -> Result<JobRequest> {
    let configuration = JobConfiguration::new(
        options,
        JobOperation::Load(LoadConfiguration {
            schema,
            destination_table: destination.id(),
            create_disposition: options.create_disposition.as_str(),
            write_disposition: options.write_disposition.as_str(),
            field_delimiter: delimiter,
            skip_leading_rows: 1,
            allow_quoted_newlines: true,
            source_format: "CSV",
            autodetect: false,
        }),
    );
    JobRequest::new(reference, &configuration, "the BigQuery CSV load job")
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct LoadConfiguration<'a> {
    schema: &'a TableSchema,
    destination_table: TableId<'a>,
    create_disposition: &'static str,
    write_disposition: &'static str,
    field_delimiter: &'a str,
    skip_leading_rows: i32,
    allow_quoted_newlines: bool,
    source_format: &'static str,
    autodetect: bool,
}

#[cfg(test)]
mod tests;
