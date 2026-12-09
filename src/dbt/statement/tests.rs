use adbc_core::error::Status;
use adbc_core::options::{OptionConnection, OptionStatement};
use adbc_core::{Connection as _, Optionable as _, Statement as _};

use crate::options::{BigQueryDatabaseOption as Database, BigQueryStatementOption as Key};
use crate::test_support::driver::{test_connection_with, test_statement};
use crate::test_support::errors::assert_failure;
use crate::test_support::http::capture_requests;
use crate::test_support::options::{assert_string_option, set_option};

const AUTHORIZATION: &str = r#"{"data-project.analytics.granted_view":[{"project":"data-project","dataset":"raw"}]}"#;
const LOCATION: &str = r#"{"project":"data-project","dataset":"raw"}"#;

/// Every dbt execution mode and a bulk ingest replace one another, whichever is set first.
#[test]
fn each_dbt_operation_replaces_every_other_execution_mode() {
    let modes: [(OptionStatement, &str); 6] = [
        (Key::AuthorizeViewToDatasets.into(), AUTHORIZATION),
        (Key::GetDatasetLocation.into(), LOCATION),
        (Key::CsvFilepath.into(), "/tmp/seed.csv"),
        (Key::CopyTableSource.into(), "data-project.analytics.source"),
        (Key::CreateBatchParent.into(), "projects/data-project/locations/eu"),
        (OptionStatement::TargetTable, "ingested"),
    ];
    for (first, first_value) in &modes {
        for (second, second_value) in &modes {
            if first == second {
                continue;
            }
            // A copy has two options, and leaving it clears both.
            let copy = *first == Key::CopyTableSource.into();
            let destination = OptionStatement::from(Key::CopyTableDestination);
            let mut statement = test_statement();
            set_option(&mut statement, first.clone(), *first_value);
            if copy {
                set_option(&mut statement, destination.clone(), "analytics.copy");
            }
            set_option(&mut statement, second.clone(), *second_value);
            assert_string_option(&statement, first.clone(), None);
            if copy {
                assert_string_option(&statement, destination, None);
            }
            assert!(statement.get_option_string(second.clone()).is_ok());
        }
    }
}

#[test]
fn dbt_dataset_operations_discard_placeholders_and_yield_to_real_sql() {
    for (option, value) in [
        (Key::AuthorizeViewToDatasets, AUTHORIZATION),
        (Key::GetDatasetLocation, LOCATION),
    ] {
        let mut statement = test_statement();
        for query in [
            "",
            "-- comment only",
            "NONE",
            "none#hash",
            "/* before */ none /* middle */; # after",
        ] {
            set_option(&mut statement, option, value);
            statement.set_sql_query(query).unwrap();
            assert!(statement.get_option_string(option.into()).is_ok(), "{query:?}");
            set_option(&mut statement, option, "");
            assert_failure(
                &statement.execute_update().unwrap_err(),
                Status::InvalidState,
                &["without a SQL query"],
            );
        }
        for query in [
            "SELECT 1",
            "nonesuch",
            "none of your business",
            "none; /* comment */ SELECT 2",
        ] {
            set_option(&mut statement, option, value);
            statement.set_sql_query(query).unwrap();
            assert_string_option(&statement, option, None);
            statement.prepare().unwrap();
        }
        set_option(&mut statement, option, value);
        assert_eq!(statement.prepare().unwrap_err().status, Status::InvalidState);
    }
}

/// A dry run validates without executing, and a transaction's rollback would appear to undo the
/// change. Each operation that changes something is refused under either, before it sends a request.
#[test]
fn an_operation_that_changes_something_refuses_dry_runs_and_transactions() {
    const REGION: (Key, &str) = (Key::DataprocComputeRegion, "us-central1");
    const PARENT: &str = "projects/exec-project/locations/us-central1";
    let operations: [(&str, &[(Key, &str)]); 8] = [
        (
            "table copy",
            &[
                (Key::CopyTableSource, "data-project.analytics.source"),
                (Key::CopyTableDestination, "data-project.analytics.copy"),
            ],
        ),
        (
            "authorized-view update",
            &[(Key::AuthorizeViewToDatasets, AUTHORIZATION)],
        ),
        (
            "table metadata update",
            &[
                (Key::DestinationTable, "data-project.analytics.documented"),
                (Key::UpdateDescription, "A documented table."),
            ],
        ),
        (
            "Cloud Storage object write",
            &[
                (Key::WriteGcsBucket, "dbt-python"),
                (Key::WriteGcsObjectName, "analytics/model.py"),
            ],
        ),
        (
            "Dataproc batch submission",
            &[
                REGION,
                (Key::CreateBatchParent, PARENT),
                (Key::CreateBatchBatchYml, "pyspark_batch: {}"),
            ],
        ),
        (
            "Dataproc job submission",
            &[
                REGION,
                (Key::DataprocProject, "exec-project"),
                (Key::DataprocSubmitJobClusterName, "dbt-cluster"),
                (Key::DataprocSubmitJobGcsPath, "gs://dbt-python/model.py"),
            ],
        ),
        (
            "Vertex AI notebook execution",
            &[
                (Key::CreateBatchBatchId, "notebook-run"),
                (Key::NotebookExecuteJobParent, PARENT),
                (Key::NotebookExecuteJobGscPath, "gs://dbt-python/model.py"),
                (Key::NotebookExecuteJobGscBucket, "dbt-python"),
                (Key::NotebookExecuteJobModelFileName, "analytics/model.py"),
                (Key::NotebookExecuteJobProject, "exec-project"),
                (Key::NotebookExecuteJobRegion, "us-central1"),
                (Key::NotebookExecuteJobTemplateId, "1234"),
            ],
        ),
        ("CSV seed", &[(Key::CsvFilepath, "/tmp/seed.csv")]),
    ];
    for ((subject, options), dry_run) in operations
        .into_iter()
        .flat_map(|operation| [(operation, true), (operation, false)])
    {
        // A seed's dry run checks its schema instead.
        if dry_run && subject == "CSV seed" {
            continue;
        }
        // Every service is the mock, which expects no request at all.
        let (endpoint, server) = capture_requests(Vec::new());
        let services = [
            Database::GcsEndpoint,
            Database::DataprocEndpoint,
            Database::VertexEndpoint,
        ];
        let mut connection = test_connection_with(
            &endpoint,
            services.map(|service| (service.into(), endpoint.clone().into())),
        );
        if !dry_run {
            set_option(&mut connection, OptionConnection::AutoCommit, "false");
        }
        let mut statement = connection.new_statement().unwrap();
        for (option, value) in options {
            set_option(&mut statement, *option, *value);
        }
        set_option(&mut statement, Key::DryRun, dry_run);
        // dbt's statement finalization, which every one of these keeps.
        statement.set_sql_query("").unwrap();

        let refused = statement.execute_update().unwrap_err();
        let (status, option) = if dry_run {
            (Status::NotImplemented, Key::DryRun.as_str())
        } else {
            (Status::InvalidState, "adbc.connection.autocommit")
        };
        assert_failure(&refused, status, &[subject, option]);
        assert!(server.join().unwrap().is_empty(), "{subject}");
    }
}

/// A seed without its destination table or schema names the missing option before any request.
#[test]
fn a_seed_missing_its_destination_or_schema_names_the_option() {
    let mut statement = test_statement();
    set_option(&mut statement, Key::CsvFilepath, "/tmp/seed.csv");
    for missing in [Key::DestinationTable, Key::CsvSchema] {
        let error = statement.execute_update().unwrap_err();
        assert_failure(
            &error,
            Status::InvalidState,
            &[&format!(
                "BigQuery option {} is required by the BigQuery CSV seed load",
                missing.as_str()
            )],
        );
        set_option(&mut statement, Key::DestinationTable, "data-project.analytics.seed");
    }
}
