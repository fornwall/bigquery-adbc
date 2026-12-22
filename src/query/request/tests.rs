use std::sync::Arc;

use adbc_core::error::Status;
use serde_json::{Value, json};

use super::*;
use crate::options::ParameterMode;
use crate::query::QueryDefaults;
use crate::rest::model::{QueryParameterType, QueryParameterValue};
use crate::test_support::errors::assert_message_omits;
use crate::test_support::http::job_reference;

const SQL: &str = "SELECT @answer AS answer";

fn plan(options: &StatementQueryOptions, results: ResultMode, parameters: QueryParameters) -> QueryPlan<'_> {
    QueryPlan {
        project_id: "billing-project",
        sql: SQL,
        default_dataset: None,
        location: None,
        session_id: None,
        parameters,
        options,
        results,
        identity: QueryIdentity::new(options, results),
    }
}

/// `plan` with a default dataset, a location and a session.
fn scoped_plan(options: &StatementQueryOptions, results: ResultMode, parameters: QueryParameters) -> QueryPlan<'_> {
    QueryPlan {
        default_dataset: Some(DatasetId {
            project_id: "data-project",
            dataset_id: "data_dataset",
        }),
        location: Some("EU"),
        session_id: Some("session-123"),
        ..plan(options, results, parameters)
    }
}

fn identity<'a>(plan: &'a QueryPlan<'_>) -> &'a str {
    let (QueryIdentity::Request(id) | QueryIdentity::Job(id)) = &plan.identity;
    id
}

fn body(plan: &QueryPlan<'_>) -> Value {
    match &plan.identity {
        QueryIdentity::Request(id) => serde_json::from_slice(&plan.query_request(id).unwrap()).unwrap(),
        QueryIdentity::Job(id) => serde_json::from_slice(plan.job_request(id).unwrap().body()).unwrap(),
    }
}

/// Two job labels, whose request order is the sorted map's.
fn labels() -> Arc<std::collections::BTreeMap<String, String>> {
    let labels = [("invocation_id", "abc-123"), ("team", "analytics")];
    Arc::new(labels.map(|(key, value)| (key.to_owned(), value.to_owned())).into())
}

fn parameter(name: &str, value: &str) -> QueryParameter {
    QueryParameter {
        name: name.to_owned(),
        parameter_type: Some(QueryParameterType {
            r#type: "INT64".to_owned(),
            ..Default::default()
        }),
        parameter_value: Some(QueryParameterValue {
            value: Some(value.to_owned()),
            ..Default::default()
        }),
    }
}

#[test]
fn default_query_body() {
    let options = StatementQueryOptions::default();
    let plan = plan(&options, ResultMode::Rows, QueryParameters::default());
    assert_eq!(
        body(&plan),
        json!({
            "query": SQL,
            "useLegacySql": false,
            "requestId": identity(&plan),
            "formatOptions": {"useInt64Timestamp": true},
            "jobCreationMode": "JOB_CREATION_OPTIONAL",
            "timeoutMs": 10_000,
            "maxResults": 10_000
        })
    );
}

/// Explicitly set defaults stay out of the body and do not require `jobs.insert`.
#[test]
fn full_query_body() {
    let options = StatementQueryOptions {
        maximum_bytes_billed: 123,
        job_timeout_ms: 456,
        labels: Some(labels()),
        create_session: true,
        disable_query_cache: true,
        create_disposition: CreateDisposition::CreateIfNeeded,
        write_disposition: WriteDisposition::WriteEmpty,
        priority: QueryPriority::Interactive,
        ..StatementQueryOptions::default()
    };
    let sql = format!("SELECT '{}' AS value, @answer AS answer", "\"\\\n\t中".repeat(1024));
    let value = "parameter \"\\\n\t中".repeat(1024);
    let parameters = QueryParameters {
        mode: Some(ParameterMode::Named),
        values: vec![parameter("answer", &value)],
    };
    let mut plan = scoped_plan(&options, ResultMode::Job, parameters);
    plan.sql = &sql;
    assert_eq!(
        body(&plan),
        json!({
            "query": sql,
            "useLegacySql": false,
            "requestId": identity(&plan),
            "formatOptions": {"useInt64Timestamp": true},
            "jobCreationMode": "JOB_CREATION_REQUIRED",
            "timeoutMs": 10_000,
            "maxResults": 0,
            "defaultDataset": {"projectId": "data-project", "datasetId": "data_dataset"},
            "location": "EU",
            "connectionProperties": [{"key": "session_id", "value": "session-123"}],
            "parameterMode": "NAMED",
            "queryParameters": [{
                "name": "answer",
                "parameterType": {"type": "INT64"},
                "parameterValue": {"value": value}
            }],
            "maximumBytesBilled": "123",
            "jobTimeoutMs": "456",
            "labels": {"invocation_id": "abc-123", "team": "analytics"},
            "createSession": true,
            "useQueryCache": false
        })
    );
}

#[test]
fn full_job_body() {
    let options = StatementQueryOptions {
        destination_table: QueryDefaults::default()
            .table_option("destination", "other-project.other_dataset.table")
            .unwrap(),
        create_disposition: CreateDisposition::CreateNever,
        write_disposition: WriteDisposition::WriteAppend,
        maximum_bytes_billed: 123,
        job_timeout_ms: 456,
        labels: Some(labels()),
        priority: QueryPriority::Batch,
        create_session: true,
        disable_query_cache: true,
        ..StatementQueryOptions::default()
    };
    let parameters = QueryParameters {
        mode: Some(ParameterMode::Positional),
        values: vec![parameter("", "42")],
    };
    let plan = scoped_plan(&options, ResultMode::DryRun, parameters);
    assert_eq!(
        body(&plan),
        json!({
            "jobReference": job_reference("billing-project", identity(&plan)),
            "configuration": {
                "query": {
                    "query": SQL,
                    "useLegacySql": false,
                    "defaultDataset": {"projectId": "data-project", "datasetId": "data_dataset"},
                    "connectionProperties": [{"key": "session_id", "value": "session-123"}],
                    "parameterMode": "POSITIONAL",
                    "queryParameters": [{
                        "parameterType": {"type": "INT64"},
                        "parameterValue": {"value": "42"}
                    }],
                    "maximumBytesBilled": "123",
                    "destinationTable": {
                        "projectId": "other-project",
                        "datasetId": "other_dataset",
                        "tableId": "table"
                    },
                    "createDisposition": "CREATE_NEVER",
                    "writeDisposition": "WRITE_APPEND",
                    "priority": "BATCH",
                    "createSession": true,
                    "useQueryCache": false
                },
                "dryRun": true,
                "jobTimeoutMs": "456",
                "labels": {"invocation_id": "abc-123", "team": "analytics"}
            }
        })
    );
}

#[test]
fn options_that_need_jobs_insert() {
    let cases: [fn(&mut StatementQueryOptions); 4] = [
        |options| {
            options.destination_table = QueryDefaults::default()
                .table_option("destination", "project.dataset.table")
                .unwrap();
        },
        |options| options.create_disposition = CreateDisposition::CreateNever,
        |options| options.write_disposition = WriteDisposition::WriteAppend,
        |options| options.priority = QueryPriority::Batch,
    ];
    for set in cases {
        let mut options = StatementQueryOptions::default();
        set(&mut options);
        let plan = plan(&options, ResultMode::Rows, QueryParameters::default());
        assert!(matches!(plan.identity, QueryIdentity::Job(_)), "{options:?}");
    }
}

/// Parameter discovery sends a mode without values.
#[test]
fn empty_parameters_keep_their_mode() {
    for (mode, results, pointer) in [
        (ParameterMode::Named, ResultMode::Rows, ""),
        (ParameterMode::Positional, ResultMode::DryRun, "/configuration/query"),
    ] {
        let parameters = QueryParameters {
            mode: Some(mode),
            values: Vec::new(),
        };
        let body = body(&plan(&StatementQueryOptions::default(), results, parameters));
        let query = body.pointer(pointer).unwrap();
        assert_eq!(query["parameterMode"], mode.as_bigquery_value());
        assert!(query.get("queryParameters").is_none(), "{query}");
    }
}

#[test]
fn reissue_changes_only_the_identity() {
    for (priority, prefix, pointer) in [
        (QueryPriority::Interactive, "req_", "/requestId"),
        (QueryPriority::Batch, "job_", "/jobReference/jobId"),
    ] {
        let options = StatementQueryOptions {
            priority,
            ..Default::default()
        };
        let mut plan = plan(&options, ResultMode::Rows, QueryParameters::default());
        let mut expected = body(&plan);
        let first = expected.pointer_mut(pointer).unwrap();
        assert!(first.as_str().unwrap().starts_with(prefix));
        plan.reissue();
        assert!(identity(&plan).starts_with(prefix));
        assert_ne!(first, identity(&plan));
        *first = json!(identity(&plan));
        assert_eq!(body(&plan), expected);
    }
}

#[test]
fn a_query_needs_a_billing_project() {
    let secret = "SELECT 'sql-secret-sentinel'";
    let options = StatementQueryOptions::default();
    let context = ExecutionContext {
        billing_project_id: None,
        ..ExecutionContext::for_test(crate::test_support::UNREACHABLE_ENDPOINT)
    };
    let error = QueryPlan::new(&context, secret, &options, ResultMode::Rows).unwrap_err();
    assert_eq!(error.status, Status::InvalidState);
    assert_message_omits(&error, &[secret]);
}
