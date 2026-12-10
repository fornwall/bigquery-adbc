//! The Cloud Storage object write: dbt uploads a python model's compiled source with it before
//! submitting the Dataproc or Vertex AI job that runs it.

use adbc_core::error::Result;

use super::lro::{Delivery, LroPoller, PollBackoff};
use super::python_model::{PythonModelOptions, resource_segment};
use crate::cancellation::Operation;
use crate::options::BigQueryStatementOption;
use crate::query::ExecutionContext;
use crate::rest::escape_url_component;
use crate::rest::jobs::next_identity;
use crate::rest::json::encode_json;
use crate::rest::request::Request;
use crate::rest::upload::multipart_related;
use crate::statement::OptionOnlyOutcome;

/// The operation's name in error messages.
const OPERATION: &str = "Cloud Storage object write";

impl PythonModelOptions {
    /// Uploads the configured content, resending after a transient failure: a multipart insert
    /// replaces the object atomically, and a replay writes the same bytes.
    ///
    /// Both the bucket and the object name are required: the job submitted next reads the object,
    /// so writing another one would silently run stale code.
    pub(crate) fn write_gcs_object(
        &self,
        context: &ExecutionContext,
        operation: &Operation,
    ) -> Result<OptionOnlyOutcome> {
        // The bucket is a path segment, which `.` or `..` would resolve away. The object name
        // travels in the query string, where no segment is resolved.
        let bucket = resource_segment(
            self.required(OPERATION, BigQueryStatementOption::WriteGcsBucket)?,
            BigQueryStatementOption::WriteGcsBucket,
        )?;
        let object_name = self.required(OPERATION, BigQueryStatementOption::WriteGcsObjectName)?;
        // Unset content writes a zero-byte object.
        let content = self.get(BigQueryStatementOption::WriteGcsContent).unwrap_or_default();

        let configuration = context.state.configuration(&context.runtime)?;
        let endpoint = configuration.endpoints.gcs();
        let url = format!(
            "{endpoint}/upload/storage/v1/b/{}/o?uploadType=multipart&name={}",
            escape_url_component(bucket),
            escape_url_component(object_name),
        );
        let metadata = encode_json(
            &serde_json::json!({"bucket": bucket, "name": object_name}),
            "the Cloud Storage object metadata",
        )?;
        let boundary = next_identity("adbc_gcs_");
        let body = bytes::Bytes::from(multipart_related(
            &boundary,
            &metadata,
            // Python source, or a notebook's JSON.
            content.as_bytes(),
            "text/plain; charset=utf-8",
        ));
        let content_type = format!("multipart/related; boundary={boundary}");
        let label = format!("write Cloud Storage object gs://{bucket}/{object_name}");
        let poller = LroPoller::new(
            operation,
            &configuration.credentials,
            context.state.rest_client()?,
            endpoint.to_owned(),
            OPERATION,
            PollBackoff::default(),
            context.state.timing,
        );
        // The object's size is whatever the model compiled to, so the request omits the normal
        // whole-request deadline.
        context
            .runtime
            .block_on(Box::pin(poller.request(Delivery::Idempotent, &|| {
                Request::post_media(&url, &content_type, body.clone(), &label)
            })))?;
        Ok(OptionOnlyOutcome::rows(None))
    }
}

#[cfg(test)]
mod tests;
