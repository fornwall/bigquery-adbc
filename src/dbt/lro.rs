//! Polling, cancellation and error handling for Google long-running operations.

use std::fmt::Write as _;
use std::time::Duration;

use adbc_core::error::{Error, Result, Status};
use serde_json::Value as JsonValue;
use tokio::time::Instant;

use super::statement::Run;
use crate::cancellation::{Operation, UNCANCELLABLE};
use crate::error::{DETAIL_RPC_CODE, error, invalid_data, record_code, record_json_status_details, rpc_code_status};
use crate::options::BigQueryStatementOption;
use crate::rest::client::RestClient;
use crate::rest::escape_resource_path;
use crate::rest::json::decode_json;
use crate::rest::request::Request;
use crate::rest::retry::{Schedule, retryable_failure};

#[cfg(test)]
mod tests;

/// A cancellable wait for the work one regional service does.
pub(super) struct LroPoller<'a> {
    operation: &'a Operation,
    client: &'a RestClient,
    /// The regional host every URL is built on, without its trailing slash.
    pub(super) endpoint: String,
    /// Between polls, of which there were `polls`.
    delays: Schedule,
    polls: u32,
    /// `adbc.bigquery.dataproc.pooling_timeout` in seconds, and when it ends the wait, if it does.
    pooling_timeout: i64,
    deadline: Option<Instant>,
    /// What messages call the work: its kind, such as "Dataproc batch", and its resource name once
    /// the submission response tells it.
    pub(super) work: String,
}

impl<'a> LroPoller<'a> {
    /// The `pooling_timeout` starts here.
    pub(super) fn new(run: &Run<'a>, endpoint: String, delays: Schedule) -> Result<Self> {
        let pooling_timeout = run.options.pooling_timeout();
        Ok(Self {
            operation: run.operation,
            client: run.context.state.rest_client(&run.context.runtime)?,
            endpoint,
            delays,
            polls: 0,
            pooling_timeout,
            deadline: deadline(pooling_timeout),
            work: run.what.to_owned(),
        })
    }

    pub(super) fn resource_url(&self, name: &str, suffix: &str) -> String {
        resource_url(&self.endpoint, name, suffix)
    }

    fn expired(&self) -> bool {
        self.deadline.is_some_and(|deadline| Instant::now() >= deadline)
    }

    /// Only statement cancellation or an expired deadline justifies cancelling remote work.
    /// A gateway timeout also has [`Status::Timeout`], but may leave a healthy job running.
    fn abandoned(&self, failure: &Error) -> bool {
        match failure.status {
            Status::Cancelled => self.operation.is_cancelled(),
            Status::Timeout => self.expired(),
            _ => false,
        }
    }

    /// What an expired `pooling_timeout` reports; [`Self::cancel`] appends whether the work was
    /// stopped.
    fn timeout(&self) -> Error {
        error(
            format!(
                "the BigQuery {} did not complete within the {} option's {} s",
                self.work,
                BigQueryStatementOption::DataprocPoolingTimeout.as_str(),
                self.pooling_timeout
            ),
            Status::Timeout,
        )
    }

    /// Says that the work may still be running after `failure` ended the wait.
    pub(super) fn left_running(&self, mut failure: Error) -> Error {
        let _ = write!(failure.message, "; the BigQuery {} may still be running", self.work);
        failure
    }

    /// Says that the work may have started, when nothing names it.
    pub(super) fn may_have_started(&self, mut failure: Error) -> Error {
        let _ = write!(failure.message, "; the BigQuery {} may have started", self.work);
        failure
    }

    /// Sends `request` unless the deadline has passed, and answers its JSON object. The failure of a
    /// submission, a request that [runs to its answer](Request::run_to_answer), says that the work may
    /// have started if any attempt may have started it.
    pub(super) async fn request(&self, request: Request<'_>, context: &str) -> Result<JsonValue> {
        if self.expired() {
            return Err(self.timeout());
        }
        let request = request.until(self.deadline);
        let send = || Box::pin(self.client.call(self.operation, &request, self.client.timing.service));
        let mut answer = send().await.and_then(|body| Ok(decode(&body)?));
        // An answer that cannot be read may have been cut short, and a repeated submission is
        // answered with the work the first one started.
        if request.replayable
            && !self.expired()
            && matches!(&answer, Err(failure) if unreadable(&failure.error) && failure.rejection.is_none())
        {
            answer = send().await.and_then(|body| Ok(decode(&body)?));
            if let Err(failure) = &mut answer {
                failure.unsettled = true;
            }
        }
        answer.map_err(|failure| {
            let may_have_started = failure.unsettled && request.run_to_answer;
            let failure = failure.into_error(&format!("failed to {context}"));
            if may_have_started {
                self.may_have_started(failure)
            } else {
                failure
            }
        })
    }

    /// Polls until `done`, starting with the submission response to avoid polling completed work.
    /// An abandoned wait posts to `cancel_url` (see [`Self::cancel`]).
    pub(super) async fn wait_until_done(
        &mut self,
        url: &str,
        context: &str,
        mut latest: JsonValue,
        cancel_url: &str,
    ) -> Result<JsonValue> {
        let failure = loop {
            match latest.get("done") {
                Some(JsonValue::Bool(true)) => return Ok(latest),
                None | Some(JsonValue::Null | JsonValue::Bool(false)) => match self.poll(url, context).await {
                    Ok(polled) => latest = polled,
                    Err(failure) => break failure,
                },
                Some(_) => break invalid_data(format!("the response to {context} has a non-boolean done field")),
            }
        };
        Err(if self.abandoned(&failure) {
            Box::pin(self.cancel(cancel_url, failure)).await
        } else {
            self.left_running(failure)
        })
    }

    /// Reads `url` after the next delay. A failed read says nothing about the work, so reads go on
    /// until they have failed for [`Timing::outage`](crate::rest::retry::Timing::outage).
    pub(super) async fn poll(&mut self, url: &str, context: &str) -> Result<JsonValue> {
        let started = Instant::now();
        loop {
            self.polls += 1;
            let wake = Instant::now() + self.delays.limit(self.polls);
            let wake = self.deadline.map_or(wake, |deadline| wake.min(deadline));
            self.operation.wait(tokio::time::sleep_until(wake)).await?;
            if self.expired() {
                return Err(self.timeout());
            }
            let request = Request::get(url).until(self.deadline);
            let answer = Box::pin(self.client.call(self.operation, &request, self.client.timing.poll)).await;
            let failure = match answer.and_then(|body| Ok(decode(&body)?)) {
                Ok(polled) => return Ok(polled),
                Err(failure) => failure.into_error(&format!("failed to {context}")),
            };
            let passing = retryable_failure(failure.status) || unreadable(&failure);
            if !passing || started.elapsed() >= self.client.timing.outage {
                return Err(failure);
            }
        }
    }

    /// Attempts remote cancellation within [`REMOTE_CANCEL_TIMEOUT`], bypassing local
    /// cancellation and resending after transient failures. Appends the outcome without changing
    /// the original status: a failed cancellation may leave work running and billing.
    async fn cancel(&self, url: &str, mut abandoned: Error) -> Error {
        let what = &self.work;
        let context = format!("cancel the BigQuery {what}");
        let request = Request::post_json(url, &b"{}"[..]).replayable();
        let stop = self.client.call(&UNCANCELLABLE, &request, self.client.timing.prompt);
        let detail = match tokio::time::timeout(REMOTE_CANCEL_TIMEOUT, Box::pin(stop)).await {
            Ok(Ok(_)) => {
                let _ = write!(abandoned.message, "; the BigQuery {what} was asked to stop");
                return abandoned;
            }
            Ok(Err(failure)) => failure.error.message,
            Err(_) => format!("no answer within {} s", REMOTE_CANCEL_TIMEOUT.as_secs()),
        };
        let _ = write!(
            abandoned.message,
            "; {context} failed ({detail}), so it may keep running"
        );
        abandoned
    }
}

/// When a `pooling_timeout` of `seconds` ends. Zero never does, nor does an end the clock cannot
/// represent.
fn deadline(seconds: i64) -> Option<Instant> {
    let timeout = Duration::from_secs(seconds.unsigned_abs());
    (seconds != 0).then(|| Instant::now().checked_add(timeout)).flatten()
}

fn unreadable(failure: &Error) -> bool {
    failure.status == Status::InvalidData
}

pub(super) fn decode(body: &[u8]) -> Result<JsonValue> {
    let value: JsonValue = decode_json(body, "the response")?;
    if value.is_object() {
        Ok(value)
    } else {
        Err(invalid_data("the response is not a JSON object"))
    }
}

/// Builds a URL from a resource name validated at the option or response boundary.
pub(super) fn resource_url(endpoint: &str, name: &str, suffix: &str) -> String {
    format!("{endpoint}/v1/{}{suffix}", escape_resource_path(name))
}

/// Reads a resource name, rejecting segments that URL parsing would normalize away.
pub(super) fn resource_name(response: &JsonValue, what: &str) -> Result<String> {
    let name = text(response, "/name")
        .ok_or_else(|| invalid_data(format!("the BigQuery {what} response carries no resource name")))?;
    if name.split('/').any(|segment| matches!(segment, "" | "." | "..")) {
        return Err(invalid_data(format!(
            "the BigQuery {what} response carries an invalid resource name"
        )));
    }
    Ok(name.to_owned())
}

/// The nonempty string at `pointer`.
pub(super) fn text<'a>(document: &'a JsonValue, pointer: &str) -> Option<&'a str> {
    let text = document.pointer(pointer).and_then(JsonValue::as_str);
    text.filter(|text| !text.is_empty())
}

/// Bounds the extra wait for remote cancellation before returning the caller's error.
const REMOTE_CANCEL_TIMEOUT: Duration = Duration::from_secs(30);

/// Maps a `google.rpc.Status` and preserves its structured details.
pub(super) fn rpc_status_error(context: &str, status: Option<&JsonValue>, fallback: &str) -> Error {
    let detail = status.and_then(|status| text(status, "/message")).unwrap_or(fallback);
    let code = status
        .and_then(|status| status.get("code"))
        .and_then(JsonValue::as_i64)
        .and_then(|code| i32::try_from(code).ok());
    let mut failure = error(
        format!("{context}: {detail}"),
        code.map_or(Status::Unknown, |code| rpc_code_status(code.into())),
    );
    if let Some(code) = code {
        record_code(&mut failure, DETAIL_RPC_CODE, code);
    }
    if let Some(status) = status {
        record_json_status_details(&mut failure, status);
    }
    failure
}

/// Fails with a completed operation's error, which takes precedence over the resource's state.
pub(super) fn operation_failure(completed: &JsonValue, context: &str, fallback: &str) -> Result<()> {
    match completed.get("error") {
        Some(failure) if !failure.is_null() => Err(rpc_status_error(context, Some(failure), fallback)),
        _ => Ok(()),
    }
}
