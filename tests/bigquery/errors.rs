//! The ADBC status and message of queries BigQuery refuses.

use std::ffi::c_char;

use adbc_core::Statement as _;
use adbc_core::error::Status;
use adbc_driver_bigquery::options::{
    AuthenticationType, BigQueryDatabaseOption, BigQueryStatementOption, QueryPriority,
};

use crate::support::{
    SCRATCH_DATASET, connect, connect_at_location, connect_with, db_option, execute_failure, outcome, prepare_query,
    project, set_option,
};

/// The status, SQLSTATE, details and `{reason}: ` message that dbt 2.0 and others branch on, for
/// refusals before a job exists, for a name that does not resolve, and at runtime.
#[test]
#[ignore = "requires Google Cloud ADC and access to the integration project"]
fn refused_query_has_sqlstate_and_details() {
    crate::backend::require_real_bigquery();
    let missing_table = format!("SELECT * FROM `{}.{SCRATCH_DATASET}.__missing_table__`", project());
    let syntax_error_or_access_rule_violation = b"42000".map(|byte| c_char::try_from(byte).unwrap());
    for (billing_project, sql, status, reason, http_status, sqlstate) in [
        (
            project(),
            "SELECT FROM WHERE",
            Status::InvalidArguments,
            "invalidQuery",
            400,
            syntax_error_or_access_rule_violation,
        ),
        (
            project(),
            "SELECT ERROR('boom')",
            Status::InvalidArguments,
            "invalidQuery",
            400,
            syntax_error_or_access_rule_violation,
        ),
        (project(), &missing_table, Status::NotFound, "notFound", 404, [0; 5]),
        // Nobody outside Google can create jobs in `bigquery-public-data`.
        (
            "bigquery-public-data",
            "SELECT 1",
            Status::Unauthorized,
            "accessDenied",
            403,
            syntax_error_or_access_rule_violation,
        ),
    ] {
        let mut connection = connect(billing_project);
        let failure = outcome(prepare_query(&mut connection, sql).execute()).unwrap_err();
        assert_eq!(failure.status, status, "{failure:?}");
        assert_eq!(failure.vendor_code, http_status, "{failure:?}");
        assert_eq!(failure.sqlstate, sqlstate, "{failure:?}");
        let message = format!("BigQuery rejected the query: {reason}: ");
        assert!(failure.message.starts_with(&message), "{failure:?}");
        let details = failure.details.as_deref().unwrap_or_default();
        for (key, value) in [
            ("bigquery.error.reason", reason.to_owned()),
            ("bigquery.error.http_status", http_status.to_string()),
        ] {
            assert!(details.contains(&(key.to_owned(), value.into_bytes())), "{failure:?}");
        }
        // A request refusal must not signal a failed job.
        let job_error = details.iter().find(|(key, _)| key == "adbc.bigquery.job.error_reason");
        assert_eq!(job_error, None, "{failure:?}");
    }
}

#[test]
#[ignore = "requires Google Cloud ADC and access to the integration project"]
fn a_failed_query_job_includes_its_console_link() {
    let mut connection = connect_at_location(project(), "US");
    let mut statement = prepare_query(&mut connection, "SELECT 1 / 0");
    // Batch priority uses jobs.insert, so the failure has a job. `jobs.query` can reject this SQL
    // without returning any job reference.
    set_option(&mut statement, BigQueryStatementOption::Priority, QueryPriority::Batch);
    let (status, message) = execute_failure(&mut statement);
    assert_eq!(status, Status::InvalidArguments, "{message}");
    assert!(message.contains("division by zero"), "{message}");
    let link = format!("https://console.cloud.google.com/bigquery?project={}&j=bq:", project());
    assert!(message.contains(&link), "{message}");
    assert!(message.ends_with("&page=queryresults)"), "{message}");
}

/// Google's front end refuses a query request over BigQuery's 10 MB cap before BigQuery reads it,
/// with an HTML 413 that names no cause, so the driver names the cap.
#[test]
#[ignore = "requires Google Cloud ADC and access to the integration project"]
fn a_query_request_over_the_size_cap_names_the_cap() {
    crate::backend::require_real_bigquery();
    let sql = format!("SELECT LENGTH('{}')", "x".repeat(11_000_000));
    let (status, message) = execute_failure(&mut prepare_query(&mut connect(project()), &sql));
    assert_eq!(status, Status::InvalidArguments, "{message}");
    let expected = "BigQuery rejected the query: Payload Too Large (HTTP 413); BigQuery accepts at most \
                    10 MB per query request";
    assert!(message.starts_with(expected), "{message}");
}

/// Static-token and anonymous credentials first fail at BigQuery's 401, so its message must name
/// the fix. BigQuery refuses both before creating a job.
#[test]
#[ignore = "requires network access to BigQuery"]
fn rejected_credentials_say_what_to_change() {
    crate::backend::require_real_bigquery();
    for (authentication, token, remedy) in [
        (
            AuthenticationType::TemporaryAccessToken,
            Some("ya29.not-a-real-token"),
            "the token set as bigquery.auth.access_token was rejected",
        ),
        (
            AuthenticationType::Anonymous,
            None,
            "bigquery.auth_type is \"anonymous\", which sends no credentials",
        ),
    ] {
        let options = [
            db_option(BigQueryDatabaseOption::ProjectId, project()),
            db_option(BigQueryDatabaseOption::AuthenticationType, authentication),
        ];
        let token = token.map(|token| db_option(BigQueryDatabaseOption::AuthenticationAccessToken, token));
        let mut connection = connect_with(options.into_iter().chain(token));
        let (status, message) = execute_failure(&mut prepare_query(&mut connection, "SELECT 1"));
        assert_eq!(status, Status::Unauthenticated, "{message}");
        assert!(message.contains(remedy), "{message}");
        assert!(!message.contains("not-a-real-token"), "{message}");
    }
}
