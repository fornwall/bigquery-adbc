//! Raw CSV media upload for dbt 2.0 seeds.
//!
//! The upload has no whole-request deadline; reconciliation, polling, and cancellation use the
//! normal JSON deadline.

use adbc_core::error::{Result, Status};
use serde::Serialize;

use super::csv_seed::CsvSeedFile;
use super::jobs::{
    JobConfiguration, JobOperation, LoadOrCopyJob, in_job_location, wait_for_submitted,
};
use crate::cancellation::{self, Operation};
use crate::diag::diag;
use crate::error::{job_name, with_job_verdict};
use crate::query::{ExecutionContext, QualifiedTableName, StatementQueryOptions};
use crate::rest::client::RestClient;
use crate::rest::jobs::{
    JobClient, JobReference, JobRequest, duplicate, existing_job, may_have_created, may_still_run,
    settle_submission,
};
use crate::rest::metadata::TableId;
use crate::rest::model::TableSchema;
use crate::rest::request::{Request, RequestStart, multipart_related_file, send};
use crate::rest::retry::{MAX_ATTEMPTS, RetryClass, RetryDelays, classify};
use crate::rest::url::escape_url_component;
use crate::statement::OptionOnlyOutcome;

/// The job's name in error messages.
const WHAT: &str = "CSV load";

pub(crate) fn execute_csv_load(
    execution: &ExecutionContext,
    options: &StatementQueryOptions,
    destination: &QualifiedTableName,
    operation: &Operation,
    csv: CsvSeedFile<'_>,
    schema: &TableSchema,
    delimiter: char,
) -> Result<OptionOnlyOutcome> {
    in_job_location(
        execution,
        operation,
        destination,
        "csv",
        WHAT,
        |reference| {
            let request = build_load_request(options, destination, schema, delimiter, reference)?;
            let configuration = execution.state.configuration(&execution.runtime)?;
            let endpoint = configuration.endpoints.bigquery();
            let url = format!(
                "{endpoint}/upload/bigquery/v2/projects/{}/jobs?uploadType=multipart",
                escape_url_component(&request.reference().project_id)
            );
            let boundary = format!("adbc_csv_boundary_{}", request.reference().job_id);
            let content_type = format!("multipart/related; boundary={boundary}");
            let job = format!(
                "CSV load job {} into {}",
                job_name(request.reference()),
                destination.id()
            );
            let context = format!("submit the BigQuery {job}");
            let path = csv.path;
            let mut opened = Some(csv);
            let mut upload_request = || {
                let csv = match opened.take() {
                    Some(csv) => csv,
                    None => CsvSeedFile::open(path)?,
                };
                let body = multipart_related_file(
                    &boundary,
                    request.body(),
                    csv.file,
                    csv.length,
                    "text/csv",
                )?;
                Ok(Request::post_media(&url, &content_type, body, &context))
            };

            let upload = execution.state.rest_client()?;
            let jobs = execution.state.rest_job_client(&execution.runtime)?;
            let loaded = execution.runtime.block_on(submit_csv_load(
                operation,
                &configuration.credentials,
                &upload,
                &jobs,
                &mut upload_request,
                request.reference(),
                &job,
                RetryDelays::SERVICE,
            ))?;
            Ok(OptionOnlyOutcome {
                rows_affected: loaded.output_rows(),
                job: Some(request.reference().job_id.clone()),
                rows: None,
            })
        },
    )
}

/// Sends the media `jobs.insert` and waits for the load it submitted.
///
/// A replay resends the whole seed, so `requested` carries a regional identity from
/// [`in_job_location`], and an outcome that may have created the job (a transport failure after
/// sending, a 5xx or a 408) is reconciled by fetching it. As `jobs.insert` does, an upload that
/// sent nothing (it could not connect or mint a token) or that BigQuery refused with a retryable
/// reason (a rate limit, or a 400 such as `jobInternalError`) is sent again under the same job
/// ID, each time from a fresh `upload_request`. A 400 job failure may come from a job it created,
/// which the resend's 409 then names. `job` names the job in a refusal's message, as `jobs.insert`
/// names it.
#[expect(
    clippy::too_many_arguments,
    reason = "tests substitute the clients, the uploads and the backoff"
)]
async fn submit_csv_load<'r>(
    operation: &Operation,
    credentials: &google_cloud_auth::credentials::Credentials,
    upload: &RestClient,
    jobs: &JobClient,
    upload_request: &mut dyn FnMut() -> Result<Request<'r>>,
    requested: &JobReference,
    job: &str,
    delays: RetryDelays,
) -> Result<LoadOrCopyJob> {
    // Register before the upload so cancellation can address the job if the response is lost or
    // the caller cancels mid-upload.
    operation.register_provisional_job(requested)?;
    let rejected = format!("BigQuery rejected the {job}");
    let mut attempt = 0;
    let (failure, may_exist) = loop {
        attempt += 1;
        let request = match upload_request() {
            Ok(request) => request,
            Err(failure) => break (failure, false),
        };
        let context = request.context;
        let start = RequestStart::default();
        let answer = send(
            Some(operation),
            credentials,
            upload,
            request.with_start_signal(&start),
        )
        .await;
        // A 409 naming this job says an earlier attempt created it. Any other creates no job:
        // BigQuery refuses a `WRITE_EMPTY` load into a table with rows with `duplicate: Already
        // Exists: Table` before creating one.
        let (existing, refused) = match &answer {
            Ok((reqwest::StatusCode::CONFLICT, body)) => {
                let existing = duplicate(body, requested).is_some();
                (existing, !existing)
            }
            _ => (false, false),
        };
        let may_exist = may_have_created(&start, &answer) && !refused;
        // A refusal is BigQuery's verdict on the job; an answer that may come from a job it
        // created is only a failure to submit.
        let failed = format!("failed to {context}");
        let (class, failure) = match answer {
            Ok((_, body)) if existing => (RetryClass::Final, existing_job(context, &body)),
            answer => match classify(answer, if may_exist { &failed } else { &rejected }) {
                Ok(body) => {
                    operation.register_job(requested)?;
                    return wait_for_submitted(jobs, operation, requested, &body, WHAT).await;
                }
                Err(rejected) => rejected,
            },
        };
        let resend = !may_exist
            && class != RetryClass::Final
            && failure.status != Status::Cancelled
            && attempt < MAX_ATTEMPTS;
        if !resend {
            break (failure, may_exist);
        }
        diag!(
            Debug,
            "resending a BigQuery CSV load upload that created no job after attempt {attempt} \
             ({:?})",
            failure.status
        );
        if let Err(cancelled) =
            cancellation::sleep(Some(operation), delays.delay(class, attempt)).await
        {
            break (cancelled, false);
        }
    };
    // Either the job cannot exist and no cancel should address it, or a cancel that raced its
    // visibility gets its post-confirm retry, during the recovery GET too.
    settle_submission(Some(operation), requested, may_exist);
    if failure.status == Status::Cancelled {
        return Err(failure);
    }
    if !may_exist {
        return Err(with_job_verdict(failure, "not_created"));
    }
    let recovered = jobs
        .reconcile_submission(Some(operation), requested, WHAT, Some(failure))
        .await
        .map_err(|failure| may_still_run(failure, requested, false))?;
    wait_for_submitted(jobs, operation, requested, &recovered, WHAT).await
}

fn build_load_request(
    options: &StatementQueryOptions,
    destination: &QualifiedTableName,
    schema: &TableSchema,
    delimiter: char,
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
    JobRequest::new(
        reference,
        false,
        &configuration,
        "the BigQuery CSV load job",
    )
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct LoadConfiguration<'a> {
    schema: &'a TableSchema,
    destination_table: TableId<'a>,
    create_disposition: &'static str,
    write_disposition: &'static str,
    field_delimiter: char,
    skip_leading_rows: i32,
    allow_quoted_newlines: bool,
    source_format: &'static str,
    autodetect: bool,
}

#[cfg(test)]
mod tests;
