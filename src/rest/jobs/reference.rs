//! The identity of a BigQuery job, in requests and in the service's answers.

use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::SystemTime;

use adbc_core::error::Result;

use crate::error::{invalid_data, job_name};
use crate::identifiers::ProjectIdentifier;
use crate::rest::json::messages;
use crate::rest::rejection::reason_message;

messages! {
    /// A BigQuery job identity chosen before submission.
    ///
    /// A caller-chosen ID lets a submission be retried after an ambiguous failure without
    /// duplicating the job. Each new execution needs a fresh ID from [`next_identity`]; only the
    /// caller knows when one begins.
    #[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize)]
    #[serde(rename_all = "camelCase")]
    pub(crate) struct JobReference {
        "projectId" => project_id: String,
        "jobId" => job_id: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        "location" => location: Option<String>,
    }
}

impl JobReference {
    pub(crate) fn new(project_id: &str, location: Option<&str>, job_id: String) -> Self {
        Self {
            project_id: project_id.to_owned(),
            job_id,
            location: location.filter(|location| !location.is_empty()).map(ToOwned::to_owned),
        }
    }

    /// Checks that `returned`, the job reference in `response`, names this job, and returns the
    /// canonical identity. Later requests use that identity, so a mismatch is caught here.
    pub(crate) fn confirm(&self, returned: Option<&Self>, response: &str) -> Result<Self> {
        let returned = returned.ok_or_else(|| invalid_data(format!("{response} contains no job reference")))?;
        if returned.project_id.is_empty() || returned.job_id.is_empty() {
            return Err(invalid_data(format!(
                "{response} contains an incomplete job reference {}",
                job_name(returned)
            )));
        }
        if !self.matches_identity(returned) {
            return Err(invalid_data(format!(
                "{response} names job {}, but the request was for job {}",
                job_name(returned),
                job_name(self)
            )));
        }
        let mut confirmed = self.clone();
        confirmed.project_id.clone_from(&returned.project_id);
        confirmed.with_location(returned.location.as_deref(), response)
    }

    /// Matches the project and job ID; locations are checked separately.
    pub(crate) fn matches_identity(&self, returned: &Self) -> bool {
        self.job_id == returned.job_id && matches_project(&self.project_id, &returned.project_id)
    }

    /// Adopts `location`, which `response` names for this job: a location BigQuery inferred is
    /// kept, and one that differs from this reference's only in case is the same one.
    pub(crate) fn with_location(mut self, location: Option<&str>, response: &str) -> Result<Self> {
        let Some(location) = location else {
            return Ok(self);
        };
        if location.is_empty() {
            return Err(invalid_data(format!(
                "{response} names an empty location for job {}",
                job_name(&self)
            )));
        }
        if let Some(requested) = self.location.as_deref()
            && !requested.eq_ignore_ascii_case(location)
        {
            return Err(invalid_data(format!(
                "{response} names location {location} for job {}, but the request was for \
                 location {requested}",
                job_name(&self)
            )));
        }
        self.location = Some(location.to_owned());
        Ok(self)
    }
}

/// An authenticated response can resolve a project number to its textual ID. Once resolved,
/// later responses must name that exact project; a different number is never an alias.
pub(super) fn matches_project(requested: &str, returned: &str) -> bool {
    let is_number = |value: &str| !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit());
    requested == returned
        || (is_number(requested) && !is_number(returned) && ProjectIdentifier::try_new(returned).is_some())
}

static ID_COUNTER: AtomicU64 = AtomicU64::new(0);

/// A unique request or job ID: `prefix` plus 32 hex digits. The counter half keeps IDs distinct
/// within a process. The other half is a hash that `RandomState` seeds per thread from the OS. A
/// copy of the process inherits the seed and the counter, so the hash takes the process ID, which
/// differs in a forked child, and the time, which differs between processes restored from one
/// snapshot: BigQuery takes a statement whose ID repeats for a retry, and does not run it.
pub(crate) fn next_identity(prefix: &str) -> String {
    let sequence = ID_COUNTER.fetch_add(1, Ordering::Relaxed);
    let hash = RandomState::new().hash_one((std::process::id(), SystemTime::now(), sequence));
    format!("{prefix}{hash:016x}{sequence:016x}")
}

/// The job in `project_id` a 409 says already exists, with its location.
///
/// BigQuery names it only in the message, as `Already Exists: Job project:location.job`, so any
/// other wording names no job.
pub(super) fn duplicate_in(body: &[u8], project_id: &str) -> Option<JobReference> {
    let message = reason_message(body, "duplicate")?;
    let (returned_project, job) = message.strip_prefix("Already Exists: Job ")?.rsplit_once(':')?;
    if !matches_project(project_id, returned_project) {
        return None;
    }
    let (location, job_id) = job.split_once('.')?;
    let valid = |part: &str, also: u8| {
        !part.is_empty()
            && part
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == also)
    };
    (valid(location, b'-') && valid(job_id, b'_'))
        .then(|| JobReference::new(returned_project, Some(location), job_id.to_owned()))
}

/// Whether a 409 may be about a job. One that clearly names something else, such as the table that a
/// statement would create, refuses the request like any other 4xx.
pub(super) fn may_name_job(body: &[u8]) -> bool {
    let message = reason_message(body, "duplicate").unwrap_or_default();
    let existing = message.strip_prefix("Already Exists: ");
    existing.is_none_or(|existing| existing.starts_with("Job"))
}

/// [`duplicate_in`], when the 409 names exactly `reference`'s job.
pub(crate) fn duplicate(body: &[u8], reference: &JobReference) -> Option<JobReference> {
    duplicate_in(body, &reference.project_id).filter(|job| job.job_id == reference.job_id)
}

#[cfg(test)]
mod tests {
    use adbc_core::error::Status;

    use super::JobReference;

    /// A response may resolve a project number to its ID, once.
    #[test]
    fn a_project_number_is_confirmed_once() {
        let requested = JobReference::new("123456789", Some("us"), "job-a".to_owned());
        let returned = JobReference::new("canonical-project", Some("US"), "job-a".to_owned());
        let canonical = requested.confirm(Some(&returned), "response").unwrap();
        assert_eq!(canonical, returned);

        let unexpected = |base: &JobReference, project: &str, location: &str, job: &str| {
            let returned = JobReference::new(project, Some(location), job.to_owned());
            let failure = base.confirm(Some(&returned), "response").unwrap_err();
            assert_eq!(failure.status, Status::InvalidData, "{base:?} {returned:?}");
        };
        unexpected(&requested, "987654321", "US", "job-a");
        unexpected(&requested, "canonical-project", "US", "other-job");
        unexpected(&requested, "canonical-project", "EU", "job-a");
        unexpected(&requested, "", "US", "job-a");
        for project in ["project/path", "project\\path", "project\n", ".", ".."] {
            unexpected(&requested, project, "US", "job-a");
        }
        // Once resolved, a project must stay the same; a number is never an alias.
        for project in ["other-project", "123456789"] {
            unexpected(&canonical, project, "US", "job-a");
        }
    }
}
