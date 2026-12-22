//! Whether a statement in the driver's transaction session ended that transaction.
//!
//! A statement that failed left it open if its SQL cannot end one ([`may_end_transaction`]).
//!
//! When a statement succeeds, a lone `COMMIT TRANSACTION` or `ROLLBACK TRANSACTION` says so in its
//! statement type. A script or procedure reports `SCRIPT` or `CALL` whatever it ran, so its newest
//! child job decides: the transaction ended if that child committed or rolled back, or ran outside
//! any transaction (BigQuery reports `statistics.transactionInfo` on each child that ran inside
//! one). A script that began a new transaction after ending the driver's leaves one active, which
//! the driver's commit or rollback then ends.

use adbc_core::error::{Result, Status};
use serde::Deserialize;
use serde::de::IgnoredAny;

use crate::cancellation::Operation;
use crate::diag::diag;
use crate::error::{job_name, with_job_link};
use crate::rest::client::RestClient;
use crate::rest::jobs::JobReference;
use crate::rest::json::decode_json;

use super::response::QueryMetadata;

/// Whether `sql` could end the transaction it runs in, before it failed or by failing.
///
/// A transaction ends with `COMMIT`, `ROLLBACK` or its session. SQL without those words reaches them
/// only through a procedure (`CALL`, which `BQ.ABORT_SESSION` needs too) or `EXECUTE IMMEDIATE`.
///
/// A failure by itself ends nothing. Against BigQuery, the transaction outlived syntax errors,
/// missing tables, runtime errors, refused DDL, `LOAD` and `EXPORT`, scripts that failed inside and
/// outside `EXCEPTION` blocks, write conflicts ("Transaction is aborted"), the billing limit, job
/// timeouts and cancelled jobs: a later insert stayed invisible outside the session, and a rollback
/// undid it.
///
/// Taking an ended transaction for open would commit later statements one by one, so this does not
/// parse: the words count in comments, strings and quoted names too, and every character that is
/// not an ASCII letter, digit or underscore separates words.
pub(super) fn may_end_transaction(sql: &str) -> bool {
    sql.split(|character: char| !character.is_ascii_alphanumeric() && character != '_')
        .any(|word| {
            ["COMMIT", "ROLLBACK", "CALL", "EXECUTE"]
                .iter()
                .any(|keyword| word.eq_ignore_ascii_case(keyword))
        })
}

/// Whether the completed statement ended its transaction; `None` means unknown.
/// Only scripts and procedures need `jobs.list`. Inspection failures must not turn a completed
/// statement into a failed one that callers might replay; only cancellation propagates.
pub(super) async fn ended_transaction(
    client: &RestClient,
    operation: Option<&Operation>,
    metadata: &QueryMetadata,
) -> Result<Option<bool>> {
    match metadata.statement_type.as_str() {
        "COMMIT_TRANSACTION" | "ROLLBACK_TRANSACTION" => Ok(Some(true)),
        "" => Ok(None),
        "SCRIPT" | "CALL" => match &metadata.job_reference {
            Some(script) => script_ended_transaction(client, operation, script).await,
            None => Ok(None),
        },
        _ => Ok(Some(false)),
    }
}

async fn script_ended_transaction(
    client: &RestClient,
    operation: Option<&Operation>,
    script: &JobReference,
) -> Result<Option<bool>> {
    let children = client
        .latest_child_job(operation, script)
        .await
        .and_then(|body| decode_json::<ChildJobs>(&body, "the BigQuery jobs.list response"));
    match children {
        Ok(children) => Ok(children.jobs.first().and_then(ChildJob::ended_transaction)),
        Err(failure) if failure.status == Status::Cancelled => Err(with_job_link(failure, Some(script))),
        Err(failure) => {
            diag!(
                Warn,
                "BigQuery transaction state is unknown: could not tell whether script job {} \
                 ended it (status {:?}); further SQL requires an ADBC commit or rollback",
                job_name(script),
                failure.status
            );
            Ok(None)
        }
    }
}

/// A `jobs.list` page, newest job first.
#[derive(Deserialize)]
struct ChildJobs {
    #[serde(default)]
    jobs: Vec<ChildJob>,
}

#[derive(Deserialize)]
struct ChildJob {
    #[serde(default)]
    statistics: Option<ChildStatistics>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ChildStatistics {
    #[serde(default)]
    query: Option<ChildQueryStatistics>,
    #[serde(default)]
    transaction_info: Option<IgnoredAny>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ChildQueryStatistics {
    #[serde(default)]
    statement_type: String,
}

impl ChildJob {
    fn ended_transaction(&self) -> Option<bool> {
        let statistics = self.statistics.as_ref()?;
        let query = statistics.query.as_ref()?;
        if query.statement_type.is_empty() {
            return None;
        }
        Some(
            matches!(
                query.statement_type.as_str(),
                "COMMIT_TRANSACTION" | "ROLLBACK_TRANSACTION"
            ) || statistics.transaction_info.is_none(),
        )
    }
}

#[cfg(test)]
mod tests;
