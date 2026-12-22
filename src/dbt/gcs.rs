//! The Cloud Storage object write: dbt uploads a python model's compiled source with it before
//! submitting the Dataproc or Vertex AI job that runs it.

use adbc_core::error::Result;

use super::lro::decode;
use super::resource::resource_segment;
use super::statement::Run;
use crate::options::BigQueryStatementOption as Key;
use crate::rest::escape_url_component;
use crate::rest::jobs::next_identity;
use crate::rest::json::encode_json;
use crate::rest::request::{Body, Request};
use crate::rest::upload::multipart_related;
use crate::statement::OptionOnlyOutcome;

/// Uploads the configured content, resending after a transient failure: a multipart insert replaces
/// the object atomically, and a replay writes the same bytes.
///
/// Both the bucket and the object name are required: the job submitted next reads the object, so
/// writing another one would silently run stale code.
pub(crate) fn run(run: &Run<'_>) -> Result<OptionOnlyOutcome> {
    // The bucket is a path segment, which `.` or `..` would resolve away. The object name travels
    // in the query string, where no segment is resolved.
    let bucket = resource_segment(run.required(Key::WriteGcsBucket)?, Key::WriteGcsBucket)?;
    let object_name = run.required(Key::WriteGcsObjectName)?;
    // Unset content writes a zero-byte object.
    let content = run.options.text(Key::WriteGcsContent).unwrap_or_default();

    let context = run.context;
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
    let body = multipart_related(
        &boundary,
        &metadata,
        // Python source, or a notebook's JSON.
        content.as_bytes(),
        "text/plain; charset=utf-8",
    );
    let content_type = format!("multipart/related; boundary={boundary}");
    // The object's size is whatever the model compiled to, so the request omits the normal
    // whole-request deadline.
    let request = Request::post_media(&url, &content_type, Body::Bytes(body.into())).replayable();
    let client = context.state.rest_client(&context.runtime)?;
    context
        .runtime
        .block_on(Box::pin(client.call(run.operation, &request, client.timing.service)))
        // A proxy that answers with a page of its own has not written the object.
        .and_then(|body| Ok(decode(&body)?))
        .map_err(|failure| {
            failure.into_error(&format!(
                "failed to write Cloud Storage object gs://{bucket}/{object_name}"
            ))
        })?;
    Ok(OptionOnlyOutcome::rows(None))
}

#[cfg(test)]
mod tests;
