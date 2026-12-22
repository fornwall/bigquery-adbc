use adbc_core::error::Status;
use adbc_core::options::{OptionConnection, OptionStatement};
use adbc_core::{Connection as _, Statement as _};

use crate::options::BigQueryStatementOption as Key;
use crate::test_support::driver::{test_connection, test_statement};
use crate::test_support::errors::{assert_failure, assert_message};
use crate::test_support::options::{assert_string_option, set_option};

const AUTHORIZATION: &str = r#"{"data-project.analytics.granted_view":[{"dataset":"raw","project":"data-project"}]}"#;
const PARENT: &str = "projects/data-project/locations/eu";

/// An option that selects each exclusive operation, a value of it, and the operation's name.
const OPERATIONS: [(Key, &str, &str); 8] = [
    (Key::AuthorizeViewToDatasets, AUTHORIZATION, "authorized-view update"),
    (
        Key::GetDatasetLocation,
        r#"{"project":"data-project","dataset":"raw"}"#,
        "dataset location lookup",
    ),
    (Key::CsvFilepath, "/tmp/seed.csv", "CSV load"),
    (Key::CopyTableSource, "data-project.analytics.source", "table copy"),
    // The operations that run a python model, in the order that decides which of several runs.
    (Key::CreateBatchParent, PARENT, "Dataproc batch"),
    (Key::DataprocSubmitJobClusterName, "dbt-cluster", "Dataproc job"),
    (
        Key::NotebookExecuteJobParent,
        PARENT,
        "Vertex AI notebook execution job",
    ),
    (Key::WriteGcsBucket, "dbt-python", "Cloud Storage object write"),
];

fn runs_python_model(option: Key) -> bool {
    OPERATIONS[4..].iter().any(|(selector, ..)| *selector == option)
}

/// Every exclusive operation and a bulk ingest replace one another, whichever is set first. Only
/// the python-model operations, which share options, keep each other's.
#[test]
fn each_operation_replaces_every_other_one() {
    for (first, first_value, _) in OPERATIONS {
        for (second, second_value, _) in OPERATIONS {
            if first == second {
                continue;
            }
            let mut statement = test_statement();
            set_option(&mut statement, first, first_value);
            set_option(&mut statement, second, second_value);
            let shared = runs_python_model(first) && runs_python_model(second);
            assert_string_option(&statement, first, shared.then_some(first_value));
            assert_string_option(&statement, second, Some(second_value));
        }
        let mut statement = test_statement();
        set_option(&mut statement, first, first_value);
        set_option(&mut statement, OptionStatement::TargetTable, "ingested");
        assert_string_option(&statement, first, None);
        set_option(&mut statement, first, first_value);
        assert_string_option(&statement, OptionStatement::TargetTable, None);
    }
}

/// dbt finalizes a statement with a placeholder: a comment or nothing, `none` for the dataset
/// operations, or `select 1` for the python-model ones. It is dropped rather than stored, so that
/// it never reaches BigQuery. Any other statement replaces the operation.
#[test]
fn only_real_sql_replaces_an_operation() {
    let comments = [
        "",
        "-- only a comment\n",
        "/* bigquery-adbc: model.project.name */",
        "/* unterminated",
    ];
    let none = ["NONE", "none#hash", "/* before */ none /* middle */; # after"];
    let select = [
        "  Select   1  ",
        "/* bigquery-adbc: model.project.py_model */ select 1",
        "select 1 -- a trailing node comment",
        "select 1; # a trailing node comment",
        "select 1 /* before terminator */; /* after terminator */",
    ];
    let real = [
        "select 2",
        "select1",
        "select 1, 2",
        "select 1; /* another statement */ select 2",
        "nonesuch",
        "none of your business",
        "none; /* comment */ select 2",
    ];
    for (index, (option, value, _)) in OPERATIONS.into_iter().enumerate() {
        let (placeholders, other): (&[&str], &[&str]) = match index {
            0 | 1 => (&none, &select),
            2 | 3 => (&[], &["none", "select 1"]),
            _ => (&select, &none),
        };
        let mut statement = test_statement();
        for query in comments.iter().chain(placeholders) {
            set_option(&mut statement, option, value);
            statement.set_sql_query(query).unwrap();
            assert_string_option(&statement, option, Some(value));
            set_option(&mut statement, option, "");
            let failure = statement.execute_update().unwrap_err();
            assert_failure(&failure, Status::InvalidState, &["without a SQL query"]);
        }
        for query in real.iter().chain(other) {
            set_option(&mut statement, option, value);
            statement.set_sql_query(query).unwrap();
            assert_string_option(&statement, option, None);
            statement.prepare().unwrap();
        }
        set_option(&mut statement, option, value);
        assert_eq!(statement.prepare().unwrap_err().status, Status::InvalidState);
    }
}

/// Setter order does not decide which of several python-model operations runs.
#[test]
fn python_model_operations_have_a_precedence() {
    let mut statement = test_statement();
    for (option, value, _) in OPERATIONS[4..].iter().rev() {
        set_option(&mut statement, *option, *value);
    }
    for (option, _, operation) in &OPERATIONS[4..] {
        let failure = statement.execute_update().unwrap_err();
        assert_failure(&failure, Status::InvalidState, &["is required by", operation]);
        set_option(&mut statement, *option, "");
    }
    assert_message(&statement.execute_update().unwrap_err(), &["without a SQL query"]);
}

#[test]
fn shared_python_model_options_select_no_operation() {
    let mut statement = test_statement();
    for (option, value) in [
        (Key::CreateBatchBatchId, "batch-0001"),
        (Key::DataprocPoolingTimeout, "86400"),
        (Key::DataprocComputeRegion, "europe-west1"),
        (Key::DataprocProject, "compute-project"),
    ] {
        set_option(&mut statement, option, value);
    }
    let failure = statement.execute_update().unwrap_err();
    assert_failure(&failure, Status::InvalidState, &["without a SQL query"]);
    // Nor do they discard a real query.
    statement.set_sql_query("select 1").unwrap();
    statement.prepare().unwrap();
    assert_string_option(&statement, Key::CreateBatchBatchId, None);
}

/// A table metadata update neither clears nor is cleared by another operation or a query, so the
/// pair is refused at execution, whichever was set first.
#[test]
fn a_metadata_update_excludes_everything_else() {
    let ingest = (OptionStatement::TargetTable, "events");
    let operations = OPERATIONS.map(|(option, value, _)| (option.into(), value));
    for update in [
        (Key::UpdateDescription, "a described table"),
        (Key::UpdateColumnsDescription, r#"{"id":"Required identifier."}"#),
    ] {
        for (option, value) in operations.iter().chain([&ingest]) {
            for update_first in [true, false] {
                let mut statement = test_statement();
                if update_first {
                    set_option(&mut statement, update.0, update.1);
                }
                set_option(&mut statement, option.clone(), *value);
                if !update_first {
                    set_option(&mut statement, update.0, update.1);
                }
                let failure = statement.execute_update().unwrap_err();
                assert_failure(
                    &failure,
                    Status::InvalidState,
                    &["cannot be combined with", update.0.as_str()],
                );
            }
        }
        let mut statement = test_statement();
        set_option(&mut statement, update.0, update.1);
        statement.set_sql_query("SELECT 1").unwrap();
        let failure = statement.execute_update().unwrap_err();
        assert_failure(
            &failure,
            Status::InvalidState,
            &["a SQL query cannot be combined with", update.0.as_str()],
        );
        // A placeholder is no query, so the update runs, and finds its destination missing.
        statement
            .set_sql_query("-- bigquery-adbc: model.project.table\n")
            .unwrap();
        let failure = statement.execute_update().unwrap_err();
        assert_failure(
            &failure,
            Status::InvalidState,
            &[Key::DestinationTable.as_str(), "is required"],
        );
    }
}

/// A dry run validates without executing, and a transaction's rollback would appear to undo the
/// change. Each operation that changes something is refused under either before it looks at its
/// options, and so before it sends a request.
#[test]
fn changes_refuse_dry_runs_and_transactions() {
    let update = (Key::UpdateDescription, "A described table.", "table metadata update");
    for (option, value, operation) in OPERATIONS.into_iter().chain([update]) {
        if option == Key::GetDatasetLocation {
            continue;
        }
        let mut connection = test_connection();
        let mut statement = connection.new_statement().unwrap();
        set_option(&mut statement, option, value);
        set_option(&mut statement, Key::DryRun, "true");
        let failure = statement.execute_update().unwrap_err();
        if option == Key::CsvFilepath {
            // A seed's dry run checks its options, file and schema.
            assert_failure(&failure, Status::InvalidState, &[Key::DestinationTable.as_str()]);
        } else {
            assert_failure(&failure, Status::NotImplemented, &[operation, Key::DryRun.as_str()]);
        }

        set_option(&mut connection, OptionConnection::AutoCommit, "false");
        let failure = statement.execute_update().unwrap_err();
        assert_failure(
            &failure,
            Status::InvalidState,
            &[operation, "adbc.connection.autocommit"],
        );
    }
}

/// A half-configured operation stays selected, so that executing it names the option it is missing
/// rather than a missing query.
#[test]
fn an_operation_names_the_option_it_is_missing() {
    for (configured, missing) in [
        (&[Key::CsvFilepath][..], Key::DestinationTable),
        (&[Key::CsvFilepath, Key::DestinationTable], Key::CsvSchema),
        (&[Key::CopyTableSource], Key::CopyTableDestination),
        (&[Key::CopyTableDestination], Key::CopyTableSource),
        (&[Key::CreateBatchParent], Key::CreateBatchBatchYml),
        (&[Key::CreateBatchBatchYml], Key::CreateBatchParent),
        (&[Key::DataprocSubmitJobClusterName], Key::DataprocSubmitJobGcsPath),
        (&[Key::DataprocSubmitJobGcsPath], Key::DataprocSubmitJobClusterName),
        (
            &[Key::DataprocSubmitJobClusterName, Key::DataprocSubmitJobGcsPath],
            Key::DataprocComputeRegion,
        ),
        (&[Key::WriteGcsContent], Key::WriteGcsBucket),
        (&[Key::WriteGcsContent, Key::WriteGcsBucket], Key::WriteGcsObjectName),
        (&[Key::NotebookExecuteJobParent], Key::NotebookExecuteJobGscPath),
        (
            &[
                Key::NotebookExecuteJobParent,
                Key::NotebookExecuteJobGscPath,
                Key::NotebookExecuteJobGscBucket,
                Key::NotebookExecuteJobModelFileName,
                Key::NotebookExecuteJobProject,
                Key::NotebookExecuteJobRegion,
            ],
            Key::CreateBatchBatchId,
        ),
    ] {
        let mut statement = test_statement();
        set_option(&mut statement, Key::DefaultDatasetId, "analytics");
        for &option in configured {
            set_option(&mut statement, option, "configured");
        }
        let failure = statement.execute_update().unwrap_err();
        let expected = format!("BigQuery option {} is required by the BigQuery", missing.as_str());
        assert_failure(&failure, Status::InvalidState, &[&expected]);
    }
}

/// The lookup is the only option-only operation with rows to describe, which it does without a
/// request, and those rows have no job for a partition to read back.
#[test]
fn only_the_lookup_has_a_result_schema() {
    for (option, value, _) in OPERATIONS {
        let mut statement = test_statement();
        set_option(&mut statement, option, value);
        let schema = statement.execute_schema();
        if option != Key::GetDatasetLocation {
            assert_eq!(schema.unwrap_err().status, Status::InvalidState, "{}", option.as_str());
            continue;
        }
        let schema = schema.unwrap();
        assert_eq!(schema.fields().len(), 1);
        assert_eq!(schema.field(0).name(), "location");
        assert_eq!(schema.field(0).data_type(), &arrow_schema::DataType::Utf8);
        let failure = statement.execute_partitions().unwrap_err();
        assert_failure(
            &failure,
            Status::InvalidState,
            &["creates no job to partition", option.as_str()],
        );
    }
}
