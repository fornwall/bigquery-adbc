use std::sync::Arc;

use adbc_core::error::Status;
use serde_json::{Value, json};

use super::{JobsQueryRequest, QueryResultMode};

use crate::parameters::{ParameterMode, QueryParameters};
use crate::rest::model::{QueryParameter, QueryParameterType, QueryParameterValue};
use crate::{BigQueryCreateDisposition, BigQueryQueryPriority, BigQueryWriteDisposition};

use super::super::plan::{QueryIdentity, QueryJobCreation, QueryPlan};
use crate::query::{QualifiedTableName, QueryDefaults, StatementQueryOptions};
use crate::test_support::errors::assert_message_omits;
use crate::test_support::http::job_reference;
use crate::test_support::identifiers::project;

fn plan(
    options: &StatementQueryOptions,
    defaults: QueryDefaults<'_>,
    location: Option<&str>,
    session_id: Option<&str>,
    parameters: Option<QueryParameters>,
    job_creation: QueryJobCreation,
) -> QueryPlan {
    QueryPlan::new(
        Some(&project("billing-project")),
        defaults,
        location,
        session_id,
        "SELECT @answer AS answer".into(),
        parameters,
        options,
        job_creation,
    )
    .unwrap()
}

/// The plan the option-free cases use: no defaults, location, session or parameters.
fn simple_plan(options: &StatementQueryOptions) -> QueryPlan {
    plan(
        options,
        QueryDefaults::default(),
        None,
        None,
        None,
        QueryJobCreation::Optional,
    )
}

fn request_body(plan: &QueryPlan) -> Value {
    match &plan.identity {
        QueryIdentity::Request(id) => {
            let request = JobsQueryRequest::new(plan, id, QueryResultMode::Rows);
            serde_json::from_slice(&request.encode().unwrap()).unwrap()
        }
        QueryIdentity::Job(id) => {
            serde_json::from_slice(plan.job_request(id).unwrap().body()).unwrap()
        }
    }
}

fn parameter(name: Option<&str>, value: &str) -> QueryParameter {
    QueryParameter {
        name: name.unwrap_or_default().to_owned(),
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
fn default_query_is_the_exact_compact_jobs_query_body() {
    let plan = simple_plan(&StatementQueryOptions::default());
    assert!(!plan.inserts_job());
    assert_eq!(
        request_body(&plan),
        json!({
            "query": "SELECT @answer AS answer",
            "useLegacySql": false,
            "requestId": plan.identity.as_str(),
            "formatOptions": {"useInt64Timestamp": true},
            "jobCreationMode": "JOB_CREATION_OPTIONAL",
            "timeoutMs": 10_000,
            "maxResults": 100_000
        })
    );
}

#[test]
fn jobs_query_preserves_every_shared_option_and_required_job_mode() {
    let billing = project("billing-project");
    let data = project("data-project");
    let labels = Arc::new(
        [
            ("dbt_invocation_id".to_owned(), "abc-123".to_owned()),
            ("team".to_owned(), "analytics".to_owned()),
        ]
        .into_iter()
        .collect(),
    );
    let options = StatementQueryOptions {
        maximum_bytes_billed: 123,
        job_timeout_ms: 456,
        labels: Some(labels),
        create_session: true,
        disable_query_cache: true,
        // These explicit semantic defaults must remain absent and must not force jobs.insert.
        create_disposition: BigQueryCreateDisposition::CreateIfNeeded,
        write_disposition: BigQueryWriteDisposition::WriteEmpty,
        priority: BigQueryQueryPriority::Interactive,
        ..StatementQueryOptions::default()
    };
    let sql = format!(
        "SELECT '{}' AS value, @answer AS answer",
        "\"\\\n\t中".repeat(1024)
    );
    let value = "parameter \"\\\n\t中".repeat(1024);
    let plan = QueryPlan::new(
        Some(&billing),
        QueryDefaults {
            catalog: Some(&data),
            db_schema: Some("data_dataset"),
        },
        Some("EU"),
        Some("session-123"),
        sql.as_str().into(),
        Some(QueryParameters {
            mode: ParameterMode::Named,
            values: vec![parameter(Some("answer"), &value)],
        }),
        &options,
        QueryJobCreation::Required,
    )
    .unwrap();
    assert!(!plan.inserts_job());
    assert_eq!(
        request_body(&plan),
        json!({
            "query": sql,
            "useLegacySql": false,
            "requestId": plan.identity.as_str(),
            "formatOptions": {"useInt64Timestamp": true},
            "jobCreationMode": "JOB_CREATION_REQUIRED",
            "timeoutMs": 10_000,
            "maxResults": 100_000,
            "defaultDataset": {
                "projectId": "data-project",
                "datasetId": "data_dataset"
            },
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
            "labels": {
                "dbt_invocation_id": "abc-123",
                "team": "analytics"
            },
            "createSession": true,
            "useQueryCache": false
        })
    );
}

#[test]
fn each_job_only_option_selects_jobs_insert() {
    let destination = QualifiedTableName::parse_option(
        crate::BigQueryStatementOption::DestinationTable.as_str(),
        "destination-project.destination_dataset.destination_table",
        None,
        None,
    )
    .unwrap();
    let forcing_options = [
        StatementQueryOptions {
            dry_run: true,
            ..StatementQueryOptions::default()
        },
        StatementQueryOptions {
            destination_table: Some(destination),
            ..StatementQueryOptions::default()
        },
        StatementQueryOptions {
            create_disposition: BigQueryCreateDisposition::CreateNever,
            ..StatementQueryOptions::default()
        },
        StatementQueryOptions {
            write_disposition: BigQueryWriteDisposition::WriteAppend,
            ..StatementQueryOptions::default()
        },
        StatementQueryOptions {
            priority: BigQueryQueryPriority::Batch,
            ..StatementQueryOptions::default()
        },
    ];
    for options in &forcing_options {
        assert!(simple_plan(options).inserts_job(), "{options:?}");
    }
}

/// Domain-scoped projects and BigLake `catalog.namespace` datasets reach the destination
/// `TableReference` intact.
#[test]
fn qualified_destinations_reach_the_job_configuration() {
    for (value, project_id, dataset_id) in [
        (
            "analytics.example.com:project.dataset.table$20240101",
            "analytics.example.com:project",
            "dataset",
        ),
        (
            "data-project.my_catalog.my_namespace.table$20240101",
            "data-project",
            "my_catalog.my_namespace",
        ),
        (
            "example.com:project.my_catalog.my_namespace.table$20240101",
            "example.com:project",
            "my_catalog.my_namespace",
        ),
    ] {
        let options = StatementQueryOptions {
            destination_table: Some(
                QualifiedTableName::parse_option(
                    crate::BigQueryStatementOption::DestinationTable.as_str(),
                    value,
                    None,
                    None,
                )
                .unwrap(),
            ),
            ..StatementQueryOptions::default()
        };
        let job = request_body(&simple_plan(&options));
        assert_eq!(job["jobReference"]["projectId"], "billing-project");
        assert_eq!(
            job["configuration"]["query"]["destinationTable"],
            json!({
                "projectId": project_id,
                "datasetId": dataset_id,
                "tableId": "table$20240101",
            }),
            "{value}"
        );
    }
}

#[test]
fn jobs_insert_is_the_exact_compact_job_envelope() {
    let options = StatementQueryOptions {
        destination_table: Some(
            QualifiedTableName::parse_option(
                crate::BigQueryStatementOption::DestinationTable.as_str(),
                "destination-project.destination_dataset.destination_table",
                None,
                None,
            )
            .unwrap(),
        ),
        create_disposition: BigQueryCreateDisposition::CreateNever,
        write_disposition: BigQueryWriteDisposition::WriteAppend,
        maximum_bytes_billed: 123,
        job_timeout_ms: 456,
        labels: Some(Arc::new(
            [
                ("dbt_invocation_id".to_owned(), "abc-123".to_owned()),
                ("team".to_owned(), "analytics".to_owned()),
            ]
            .into_iter()
            .collect(),
        )),
        priority: BigQueryQueryPriority::Batch,
        create_session: true,
        disable_query_cache: true,
        dry_run: true,
        ..StatementQueryOptions::default()
    };
    let data = project("data-project");
    let plan = plan(
        &options,
        QueryDefaults {
            catalog: Some(&data),
            db_schema: Some("data_dataset"),
        },
        Some("EU"),
        Some("session-123"),
        Some(QueryParameters {
            mode: ParameterMode::Positional,
            values: vec![parameter(None, "42")],
        }),
        QueryJobCreation::Required,
    );
    assert!(plan.inserts_job());
    let body = request_body(&plan);
    let expected = json!({
        "jobReference": job_reference("billing-project", plan.job_id().unwrap()),
        "configuration": {
            "query": {
                "query": "SELECT @answer AS answer",
                "useLegacySql": false,
                "defaultDataset": {
                    "projectId": "data-project",
                    "datasetId": "data_dataset"
                },
                "connectionProperties": [{"key": "session_id", "value": "session-123"}],
                "parameterMode": "POSITIONAL",
                "queryParameters": [{
                    "parameterType": {"type": "INT64"},
                    "parameterValue": {"value": "42"}
                }],
                "maximumBytesBilled": "123",
                "destinationTable": {
                    "projectId": "destination-project",
                    "datasetId": "destination_dataset",
                    "tableId": "destination_table"
                },
                "createDisposition": "CREATE_NEVER",
                "writeDisposition": "WRITE_APPEND",
                "priority": "BATCH",
                "createSession": true,
                "useQueryCache": false
            },
            "dryRun": true,
            "jobTimeoutMs": "456",
            "labels": {
                "dbt_invocation_id": "abc-123",
                "team": "analytics"
            }
        }
    });
    assert_eq!(body, expected);
}

#[test]
fn empty_parameter_sets_keep_the_mode_but_omit_the_empty_array() {
    for (mode, options) in [
        (ParameterMode::Named, StatementQueryOptions::default()),
        (
            ParameterMode::Positional,
            StatementQueryOptions {
                dry_run: true,
                ..StatementQueryOptions::default()
            },
        ),
    ] {
        let plan = plan(
            &options,
            QueryDefaults::default(),
            None,
            None,
            Some(QueryParameters {
                mode,
                values: Vec::new(),
            }),
            QueryJobCreation::Optional,
        );
        let value = request_body(&plan);
        let query = if plan.inserts_job() {
            &value["configuration"]["query"]
        } else {
            &value
        };
        assert_eq!(query["parameterMode"], mode.as_bigquery_value());
        assert!(query.get("queryParameters").is_none(), "{query}");
    }
}

#[test]
fn reissues_change_only_the_submission_identity() {
    for (priority, prefix, pointer) in [
        (BigQueryQueryPriority::Interactive, "req_", "/requestId"),
        (BigQueryQueryPriority::Batch, "job_", "/jobReference/jobId"),
    ] {
        let options = StatementQueryOptions {
            priority,
            ..Default::default()
        };
        let mut plan = simple_plan(&options);
        let mut expected = request_body(&plan);
        let first = expected.pointer_mut(pointer).unwrap();
        assert!(first.as_str().unwrap().starts_with(prefix));
        plan.reissue();
        let id = plan.identity.as_str();
        assert!(id.starts_with(prefix));
        assert_eq!(id.len(), 36);
        assert_ne!(first, id);
        *first = json!(id);
        assert_eq!(request_body(&plan), expected);
    }
}

#[test]
fn planning_requires_a_billing_project_without_exposing_the_sql() {
    let secret = "SELECT 'sql-secret-sentinel'";
    let error = QueryPlan::new(
        None,
        QueryDefaults::default(),
        None,
        None,
        secret.into(),
        None,
        &StatementQueryOptions::default(),
        QueryJobCreation::Optional,
    )
    .unwrap_err();
    assert_eq!(error.status, Status::InvalidState);
    assert_message_omits(&error, &[secret]);
}
