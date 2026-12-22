//! Statement options: what each one round-trips through, what it rejects, and what an error is
//! allowed to say about a rejected value.

use super::*;
use crate::dbt::statement::DbtOperation;
use crate::options::StringEnum as _;

#[test]
fn option_errors_do_not_disclose_payloads() {
    const SECRET: &str = "object-option-payload-secret-sentinel";
    let bytes = || OptionValue::Bytes(SECRET.as_bytes().to_vec());

    let mut connection = test_connection();
    for (key, value) in [
        (OptionConnection::AutoCommit, SECRET.into()),
        (BigQueryConnectionOption::BulkIngestMethod.into(), SECRET.into()),
        (BigQueryConnectionOption::PrefetchConcurrency.into(), bytes()),
    ] {
        let rendered = format!("{value:?}");
        let error = set_option_error(&mut connection, key, value);
        assert_eq!(error.status, Status::InvalidArguments);
        assert_message_omits(&error, &[SECRET, &rendered]);
    }

    let mut statement = connection.new_statement().unwrap();
    for (key, value) in [
        (OptionStatement::IngestMode, SECRET.into()),
        (BqOption::Priority.into(), SECRET.into()),
        (BqOption::CreateSession.into(), SECRET.into()),
        (BqOption::MaximumBytesBilled.into(), bytes()),
        (
            BqOption::DestinationTable.into(),
            format!("{SECRET}/path.dataset.table").into(),
        ),
        // Job labels must be a JSON object of strings.
        (BqOption::Labels.into(), format!("[\"{SECRET}\"]").into()),
        (
            BqOption::Labels.into(),
            format!("{{\"key\":42,\"other\":\"{SECRET}\"}}").into(),
        ),
        (BqOption::Labels.into(), format!("not json {SECRET}").into()),
    ] {
        let rendered = format!("{value:?}");
        let error = set_option_error(&mut statement, key, value);
        assert_eq!(error.status, Status::InvalidArguments);
        assert_message_omits(&error, &[SECRET, &rendered]);
    }
}

/// The standard boolean options whose spec default is all the driver does: `false` is a no-op
/// that reads back, `true` is `NOT_IMPLEMENTED`.
#[test]
fn standard_options_accept_only_their_default() {
    let mut connection = test_connection();
    let key = OptionConnection::ReadOnly;
    set_option(&mut connection, key.clone(), ADBC_OPTION_VALUE_DISABLED);
    let error = set_option_error(&mut connection, key.clone(), ADBC_OPTION_VALUE_ENABLED);
    assert_eq!(error.status, Status::NotImplemented);
    assert_eq!(option_string(&connection, key), ADBC_OPTION_VALUE_DISABLED);

    let mut statement = connection.new_statement().unwrap();
    for key in [OptionStatement::Incremental, OptionStatement::Temporary] {
        set_option(&mut statement, key.clone(), ADBC_OPTION_VALUE_DISABLED);
        let error = set_option_error(&mut statement, key.clone(), ADBC_OPTION_VALUE_ENABLED);
        assert_eq!(error.status, Status::NotImplemented, "{key:?}");
        assert_eq!(option_string(&statement, key), ADBC_OPTION_VALUE_DISABLED);
    }
}

#[test]
fn both_scopes_take_only_the_storage_write_method() {
    fn check<O: Optionable>(target: &mut O, key: impl Into<O::Option> + Copy) {
        assert_eq!(option_string(target, key), "storage_write");
        set_option(target, key, "Storage_Write");
        assert_eq!(option_string(target, key), "storage_write");

        let load = set_option_error(target, key, "LoAd");
        assert_failure(&load, Status::NotImplemented, &["storage_write"]);
        for value in [OptionValue::from("unknown"), "".into(), 1.into()] {
            let error = set_option_error(target, key, value);
            assert_failure(&error, Status::InvalidArguments, &["bigquery.bulk_ingest.method"]);
            assert_message_omits(&error, &["unknown"]);
        }
        assert_eq!(target.get_option_int(key.into()).unwrap_err().status, Status::NotFound);
    }

    let mut connection = test_connection();
    check(&mut connection, BigQueryConnectionOption::BulkIngestMethod);
    check(&mut connection.new_statement().unwrap(), BqOption::BulkIngestMethod);
}

/// A statement takes the connection's value when it is created. Either scope keeps its value when
/// it refuses another.
#[test]
fn a_statement_inherits_the_prefetch_concurrency() {
    let connection_option = BigQueryConnectionOption::PrefetchConcurrency;
    let statement_option = BqOption::PrefetchConcurrency;
    let mut connection = test_connection();
    assert_eq!(
        option_int(&connection, connection_option),
        crate::pipeline::QueryResultOptions::default().prefetch_concurrency
    );

    set_option(&mut connection, connection_option, 3);
    let mut statement = connection.new_statement().unwrap();
    set_option(&mut connection, connection_option, 11);
    assert_eq!(option_int(&statement, statement_option), 3);

    for value in [OptionValue::Int(0), "five".into()] {
        for error in [
            set_option_error(&mut connection, connection_option, value.clone()),
            set_option_error(&mut statement, statement_option, value),
        ] {
            assert_eq!(error.status, Status::InvalidArguments);
        }
    }
    assert_eq!(option_int(&connection, connection_option), 11);
    assert_eq!(option_int(&statement, statement_option), 3);
}

/// Exhaustive so a new option must supply a round-trip sample.
fn option_sample(option: BqOption) -> OptionValue {
    match option {
        BqOption::AuthorizeViewToDatasets => {
            r#"{"fixture-project.analytics.model":[{"project":"fixture-project","dataset":"raw"}]}"#.into()
        }
        BqOption::BulkIngestMethod => "storage_write".into(),
        BqOption::CopyTableDestination => "data_set.copy_out".into(),
        BqOption::CopyTableSource => "data_set.copy_in".into(),
        BqOption::CopyTableWriteDisposition => WriteDisposition::WriteTruncate.into(),
        BqOption::CreateBatchBatchId => "batch-id".into(),
        BqOption::CreateBatchBatchYml => "runtimeConfig: {}".into(),
        BqOption::CreateBatchParent => "projects/fixture-project/locations/eu".into(),
        BqOption::GetDatasetLocation => r#"{"project":"fixture-project","dataset":"raw"}"#.into(),
        BqOption::CsvDelimiter => ";".into(),
        BqOption::CsvFilepath => "/tmp/seed.csv".into(),
        BqOption::CsvSchema => ipc_schema(&Schema::new(vec![Field::new("id", DataType::Int64, true)])).into(),
        BqOption::DataprocComputeRegion | BqOption::NotebookExecuteJobRegion => "europe-west1".into(),
        BqOption::DataprocPoolingTimeout => 30.into(),
        BqOption::DataprocProject => "dataproc-project".into(),
        BqOption::DataprocSubmitJobClusterName => "cluster".into(),
        BqOption::DataprocSubmitJobGcsPath => "gs://bucket/job.py".into(),
        BqOption::CreateDisposition => CreateDisposition::CreateNever.into(),
        BqOption::CreateSession
        | BqOption::DisableQueryCache
        | BqOption::DryRun
        | BqOption::LinkFailedJob
        | BqOption::UnorderedRead
        | BqOption::UseStorageApiDisabledClient => true.into(),
        BqOption::DefaultDatasetId => "data_set".into(),
        BqOption::DefaultProjectId => "data-project".into(),
        BqOption::DestinationTable => "data_set.result".into(),
        BqOption::JobTimeout => 12_345.into(),
        BqOption::Reservation => "none".into(),
        BqOption::Labels => r#"{"team":"data"}"#.into(),
        BqOption::MaximumBillingTier => 1.into(),
        BqOption::MaximumBytesBilled => 1_000_000.into(),
        BqOption::NotebookExecuteJobGscBucket => "notebook-bucket".into(),
        BqOption::NotebookExecuteJobGscPath => "models/model.ipynb".into(),
        BqOption::NotebookExecuteJobModelFileName => "model.ipynb".into(),
        BqOption::NotebookExecuteJobModelName => "model".into(),
        BqOption::NotebookExecuteJobParent => "projects/fixture-project/locations/europe-west1".into(),
        BqOption::NotebookExecuteJobProject => "notebook-project".into(),
        BqOption::NotebookExecuteJobServiceAccount => "runner@fixture-project.iam.gserviceaccount.com".into(),
        BqOption::NotebookExecuteJobTemplateId => "template-id".into(),
        BqOption::ParameterMode => ParameterMode::Named.as_str().into(),
        BqOption::UpdateColumnsDescription => r#"{"a":"first"}"#.into(),
        BqOption::UpdateColumnsPolicyTags => r#"{"a":["projects/p/locations/eu/taxonomies/t/policyTags/x"]}"#.into(),
        BqOption::UpdateDescription => "the model table".into(),
        BqOption::PrefetchConcurrency => 4.into(),
        BqOption::Priority => QueryPriority::Batch.into(),
        BqOption::WriteDisposition => WriteDisposition::WriteAppend.into(),
        BqOption::WriteGcsBucket => "dbt-python".into(),
        BqOption::WriteGcsContent => "print(1)".into(),
        BqOption::WriteGcsObjectName => "models/model.py".into(),
    }
}

/// Each option gets its own statement because setters can switch execution modes.
#[test]
fn every_statement_option_round_trips() {
    use crate::options::{OptionKind, STATEMENT};

    let mut connection = test_connection();
    for &option in BqOption::ALL {
        let mut statement = connection.new_statement().unwrap();
        let name = option.as_str();
        let value = option_sample(option);
        // Deprecated by Google; recognized but refused in both directions.
        if option == BqOption::MaximumBillingTier {
            assert_eq!(
                set_option_error(&mut statement, option, value).status,
                Status::NotImplemented,
                "{name}"
            );
            continue;
        }
        set_option(&mut statement, option, value.clone());
        match value {
            OptionValue::String(value) => {
                let expected = match option {
                    BqOption::AuthorizeViewToDatasets => {
                        r#"{"fixture-project.analytics.model":[{"dataset":"raw","project":"fixture-project"}]}"#
                    }
                    BqOption::CopyTableSource => "fixture-project.data_set.copy_in",
                    BqOption::CopyTableDestination => "fixture-project.data_set.copy_out",
                    BqOption::DestinationTable => "fixture-project.data_set.result",
                    _ => &value,
                };
                assert_eq!(STATEMENT.option_kind(name).unwrap(), OptionKind::String, "{name}");
                assert_eq!(option_string(&statement, option), expected, "{name}");
            }
            OptionValue::Int(value) => {
                assert_eq!(STATEMENT.option_kind(name).unwrap(), OptionKind::Int, "{name}");
                assert_eq!(option_int(&statement, option), value, "{name}");
            }
            OptionValue::Bytes(value) => {
                assert_eq!(STATEMENT.option_kind(name).unwrap(), OptionKind::Bytes, "{name}");
                assert_eq!(statement.get_option_bytes(option.into()).unwrap(), value);
            }
            other => panic!("unexpected sample for {name}: {other:?}"),
        }
    }
}

#[test]
fn adbc_statement_options_round_trip() {
    let bind_by_name = || OptionStatement::Other(crate::options::OPTION_BIND_BY_NAME.to_owned());
    let mut statement = test_statement();
    for (option, default, value) in [
        (bind_by_name(), Some("false"), "true"),
        (
            OptionStatement::IngestMode,
            Some("adbc.ingest.mode.create"),
            "adbc.ingest.mode.append",
        ),
        (OptionStatement::TargetTable, None, "events"),
        (OptionStatement::TargetCatalog, None, "data-project"),
        (OptionStatement::TargetDbSchema, None, "data_set"),
    ] {
        assert_string_option(&statement, option.clone(), default);
        set_option(&mut statement, option.clone(), value);
        assert_string_option(&statement, option, Some(value));
    }

    // These two options are one setting.
    assert_eq!(option_string(&statement, BqOption::ParameterMode), "named");
    set_option(&mut statement, bind_by_name(), "false");
    assert_eq!(option_string(&statement, BqOption::ParameterMode), "positional");
}

#[test]
fn statement_options_clear_to_their_defaults() {
    let mut statement = test_statement();
    assert_eq!(statement.context.location.as_deref(), Some("EU"));

    for (option, default) in [
        (BqOption::DisableQueryCache, Some("false")),
        (BqOption::UnorderedRead, Some("false")),
        (BqOption::UseStorageApiDisabledClient, Some("false")),
        (BqOption::LinkFailedJob, Some("false")),
        (BqOption::Labels, None),
        (BqOption::Reservation, None),
        (BqOption::Priority, Some(QueryPriority::Interactive.as_str())),
        (
            BqOption::CreateDisposition,
            Some(CreateDisposition::CreateIfNeeded.as_str()),
        ),
        (BqOption::WriteDisposition, Some(WriteDisposition::WriteEmpty.as_str())),
        (BqOption::CreateSession, Some("false")),
        (BqOption::DryRun, Some("false")),
        (BqOption::DefaultProjectId, Some("fixture-project")),
        (BqOption::DefaultDatasetId, None),
        (BqOption::DestinationTable, None),
        (BqOption::WriteGcsBucket, None),
        (BqOption::CreateBatchParent, None),
    ] {
        assert_string_option(&statement, option, default);
    }

    // A destination table resolves against whatever project and dataset the statement carries
    // when it is set, so these three are applied in order.
    for (option, value) in [
        (BqOption::DefaultProjectId, "data-project"),
        (BqOption::DefaultDatasetId, "data_set"),
        (BqOption::DestinationTable, "result_table"),
        (BqOption::CreateSession, "true"),
        (BqOption::DryRun, "true"),
        (BqOption::WriteGcsBucket, "dbt-python"),
        (BqOption::CreateBatchParent, "projects/data-project/locations/eu"),
    ] {
        set_option(&mut statement, option, value);
    }
    assert_string_option(
        &statement,
        BqOption::DestinationTable,
        Some("data-project.data_set.result_table"),
    );

    // An integer option defaults to zero, and zero sets it back, so a getter's value is always
    // one the setter takes.
    for option in [BqOption::MaximumBytesBilled, BqOption::JobTimeout] {
        assert_eq!(option_int(&statement, option), 0);
        set_option(&mut statement, option, OptionValue::Int(1_000_000));
        set_option(&mut statement, option, OptionValue::Int(0));
        assert_eq!(option_int(&statement, option), 0, "{}", option.as_str());
    }

    for (option, clear_value, cleared) in [
        (BqOption::CreateSession, "false", Some("false")),
        (BqOption::DryRun, "false", Some("false")),
        (BqOption::DestinationTable, "", None),
        (BqOption::DefaultProjectId, "", Some("fixture-project")),
        (BqOption::DefaultDatasetId, "", None),
        (BqOption::WriteGcsBucket, "", None),
        (BqOption::CreateBatchParent, "", None),
    ] {
        set_option(&mut statement, option, clear_value.to_owned());
        assert_string_option(&statement, option, cleared);
    }
}

/// A refused value, including one of the wrong type, leaves the option as it was.
#[test]
fn statement_options_reject_invalid_values() {
    let mut statement = test_statement();
    set_option(&mut statement, BqOption::Reservation, "none");
    let rows: [(BqOption, OptionValue); 25] = [
        (BqOption::Reservation, OptionValue::Int(1)),
        (BqOption::Reservation, OptionValue::Bytes(vec![])),
        (BqOption::Reservation, OptionValue::Double(1.0)),
        (BqOption::CsvFilepath, OptionValue::Bytes(Vec::new())),
        (BqOption::CsvDelimiter, OptionValue::Bytes(Vec::new())),
        (BqOption::CsvSchema, OptionValue::String(String::new())),
        (BqOption::MaximumBytesBilled, OptionValue::Int(-1)),
        (BqOption::JobTimeout, OptionValue::Int(-1)),
        (BqOption::Priority, "batch_mode".into()),
        (BqOption::DisableQueryCache, OptionValue::Int(1)),
        (BqOption::UnorderedRead, "fast".into()),
        (BqOption::UnorderedRead, OptionValue::Int(1)),
        (BqOption::UseStorageApiDisabledClient, "invalid".into()),
        (BqOption::UseStorageApiDisabledClient, OptionValue::Int(1)),
        (BqOption::CreateSession, OptionValue::Int(1)),
        (BqOption::DryRun, OptionValue::Int(1)),
        (BqOption::CreateDisposition, "CREATE_SOMETIMES".into()),
        (BqOption::WriteDisposition, "WRITE_TRUNCATE_DATA".into()),
        (BqOption::DestinationTable, "table.".into()),
        (BqOption::DestinationTable, ".table".into()),
        (BqOption::DestinationTable, "a..table".into()),
        (BqOption::DestinationTable, "a/b.dataset.table".into()),
        (BqOption::CopyTableSource, "a/b.dataset.table".into()),
        (BqOption::CopyTableWriteDisposition, "WRITE_SOMETIMES".into()),
        (BqOption::WriteGcsBucket, OptionValue::Int(1)),
    ];
    for (option, value) in rows {
        assert_eq!(
            set_option_error(&mut statement, option, value).status,
            Status::InvalidArguments,
            "{}",
            option.as_str()
        );
    }
    // No rejection mutated the statement.
    for option in [
        BqOption::DestinationTable,
        BqOption::CopyTableSource,
        BqOption::CopyTableDestination,
        BqOption::WriteGcsBucket,
        BqOption::CsvFilepath,
    ] {
        assert_string_option(&statement, option, None);
    }
    assert_string_option(&statement, BqOption::Reservation, Some("none"));
    assert!(statement.dbt.csv_seed.encoded_schema().is_none());
}

// Keep dbt's literal key spellings here, including its `gsc` spelling for GCS.
#[test]
fn python_model_options_clear_under_dbt_spellings() {
    let keys = [
        "adbc.bigquery.write_gcs.bucket",
        "adbc.bigquery.write_gcs.object_name",
        "adbc.bigquery.write_gcs.content",
        "adbc.bigquery.dataproc.compute_region",
        "adbc.bigquery.dataproc.project",
        "adbc.bigquery.dataproc.submit_job.cluster_name",
        "adbc.bigquery.dataproc.submit_job.gcs_path",
        "adbc.bigquery.create_batch.parent",
        "adbc.bigquery.create_batch.batch_yml",
        "adbc.bigquery.create_batch.batch_id",
        "adbc.bigquery.notebook_execute_job.gsc_path",
        "adbc.bigquery.notebook_execute_job.gsc_bucket",
        "adbc.bigquery.notebook_execute_job.model_file_name",
        "adbc.bigquery.notebook_execute_job.model_name",
        "adbc.bigquery.notebook_execute_job.parent",
        "adbc.bigquery.notebook_execute_job.project",
        "adbc.bigquery.notebook_execute_job.region",
        "adbc.bigquery.notebook_execute_job.service_account",
        "adbc.bigquery.notebook_execute_job.template_id",
    ];

    let mut statement = test_statement();
    for key in keys {
        let option = BqOption::from_name(key).unwrap();
        assert_eq!(option.as_str(), key);
        assert_eq!(BqOption::DEFINITIONS[option as usize].names, [key]);
        assert_string_option(&statement, option, None);
        set_option(&mut statement, option, option_sample(option));
    }
    for key in keys {
        let key = OptionStatement::Other(key.to_owned());
        set_option(&mut statement, key.clone(), "");
        assert_string_option(&statement, key, None);
    }
    let error = statement.execute_update().unwrap_err();
    assert_failure(&error, Status::InvalidState, &["without a SQL query"]);
}

#[test]
fn a_zero_or_empty_pooling_timeout_clears_it() {
    let key = BqOption::DataprocPoolingTimeout;
    assert_eq!(key.as_str(), "adbc.bigquery.dataproc.pooling_timeout");
    let mut statement = test_statement();
    set_option(&mut statement, key, "3600");
    assert_eq!(option_int(&statement, key), 3600);
    assert_string_option(&statement, key, None);

    for value in [
        OptionValue::from("timeout-secret"),
        "1.5".into(),
        "-1".into(),
        (-30).into(),
        1.5.into(),
    ] {
        let error = set_option_error(&mut statement, key, value);
        assert_eq!(error.status, Status::InvalidArguments);
        assert_message_omits(&error, &["timeout-secret"]);
    }
    assert_eq!(option_int(&statement, key), 3600);
    for clearing in [OptionValue::Int(0), "0".into(), "".into()] {
        set_option(&mut statement, key, 3600);
        set_option(&mut statement, key, clearing);
        assert_eq!(option_int(&statement, key), 0);
    }
}

#[test]
fn labels_are_sorted_and_can_be_cleared() {
    let mut statement = test_statement();
    for cleared in ["", "{}"] {
        set_option(&mut statement, BqOption::Labels, r#"{"team":"analytics","cost":"abc"}"#);
        assert_eq!(
            option_string(&statement, BqOption::Labels),
            r#"{"cost":"abc","team":"analytics"}"#
        );
        set_option(&mut statement, BqOption::Labels, cleared);
        assert_string_option(&statement, BqOption::Labels, None);
    }
}

#[test]
fn a_query_replaces_a_csv_seed() {
    let mut statement = test_statement();
    for option in [BqOption::CsvSchema, BqOption::CsvFilepath] {
        set_option(&mut statement, option, option_sample(option));
    }
    statement.set_sql_query("").unwrap();
    assert_eq!(statement.dbt.active_operation(), Some(DbtOperation::CsvSeed));

    statement.set_sql_query("SELECT 1").unwrap();
    assert_string_option(&statement, BqOption::CsvFilepath, None);
    assert!(statement.dbt.csv_seed.encoded_schema().is_none());
}

#[test]
fn project_options_take_one_resource_segment() {
    let mut statement = test_statement();
    for option in [BqOption::DefaultProjectId.into(), OptionStatement::TargetCatalog] {
        for value in ["123456789012", "example.com:project", "INVALID", "abc_def", "x"] {
            set_option(&mut statement, option.clone(), value);
            assert_eq!(option_string(&statement, option.clone()), value);
        }
    }
    for (option, value) in [
        (BqOption::DefaultProjectId.into(), "SECRET/path"),
        (OptionStatement::TargetCatalog, "SECRET\\path"),
    ] {
        let error = set_option_error(&mut statement, option, value);
        assert_eq!(error.status, Status::InvalidArguments, "accepted {value:?}");
        assert_message_omits(&error, &["SECRET"]);
    }

    let mut connection = test_connection();
    assert_eq!(
        set_option_error(&mut connection, OptionConnection::CurrentCatalog, "unsafe/path").status,
        Status::InvalidArguments,
    );
}

/// These options run the same dataset and table validators as `adbc.connection.db_schema` and
/// `bigquery.dataset_id`, when set, under the option's own name.
#[test]
fn names_are_validated_when_they_are_set() {
    let mut statement = test_statement();
    for (option, value, expected) in [
        (
            OptionStatement::TargetDbSchema,
            "not-a-dataset",
            "BigQuery option adbc.ingest.target_db_schema may contain only ASCII letters, digits, \
             and underscores",
        ),
        (
            OptionStatement::TargetTable,
            "events/rollup",
            "BigQuery option adbc.ingest.target_table cannot contain slashes or control characters",
        ),
        (
            BqOption::DefaultDatasetId.into(),
            "bad-dataset",
            "BigQuery option bigquery.query.default_dataset_id may contain only ASCII letters, \
             digits, and underscores",
        ),
    ] {
        let error = set_option_error(&mut statement, option, value);
        assert_eq!(error.status, Status::InvalidArguments, "{value:?}");
        assert_eq!(error.message, expected);
    }
    assert!(statement.ingest.target_db_schema.is_none());
    assert!(statement.ingest.target_table.is_none());
    assert!(statement.query_options.default_dataset_id.is_none());
}

/// A refusal names the key the caller set, alias spellings included, and a removed option is
/// refused whatever its value, before the value is parsed.
#[test]
fn option_refusals_name_the_key_the_caller_used() {
    let alias = |name: &str| OptionStatement::Other(format!("adbc.bigquery.sql.query.{name}"));
    let mut statement = test_statement();
    let error = set_option_error(&mut statement, alias("default_project_id"), "unsafe/path");
    assert_failure(
        &error,
        Status::InvalidArguments,
        &["the adbc.bigquery.sql.query.default_project_id option"],
    );
    let error = set_option_error(&mut statement, alias("destination_table"), "a/b.dataset.table");
    assert_failure(
        &error,
        Status::InvalidArguments,
        &["adbc.bigquery.sql.query.destination_table"],
    );
    for value in [OptionValue::Int(1), "abc".into()] {
        let error = set_option_error(&mut statement, alias("max_billing_tier"), value);
        assert_failure(
            &error,
            Status::NotImplemented,
            &["adbc.bigquery.sql.query.max_billing_tier is deprecated"],
        );
    }
    let error = statement.get_option_int(alias("max_billing_tier")).unwrap_err();
    assert_failure(
        &error,
        Status::NotFound,
        &["adbc.bigquery.sql.query.max_billing_tier is deprecated"],
    );

    let mut statement = statement_without_a_project();
    let error = set_option_error(&mut statement, alias("default_dataset_id"), "some_dataset");
    assert_failure(
        &error,
        Status::InvalidState,
        &["setting the statement option adbc.bigquery.sql.query.default_dataset_id;"],
    );
}

/// A statement with no project anywhere: no database `bigquery.project_id` and no connection
/// catalog, so nothing can qualify a dataset name.
fn statement_without_a_project() -> BigQueryStatement {
    let project = (crate::options::BigQueryDatabaseOption::ProjectId.into(), "".into());
    crate::test_support::driver::test_connection_with("http://127.0.0.1:1", [project])
        .new_statement()
        .unwrap()
}

/// A dataset without a project gets the same status and message at both scopes; the connection
/// counterpart is
/// `connection::tests::options::a_schema_without_a_project_names_the_options`.
#[test]
fn a_default_dataset_needs_a_project() {
    let mut statement = statement_without_a_project();
    let error = set_option_error(&mut statement, BqOption::DefaultDatasetId, "some_dataset");
    assert_eq!(error.status, Status::InvalidState);
    assert_eq!(
        error.message,
        "a BigQuery project must be available before setting the statement option \
         bigquery.query.default_dataset_id; set the statement option \
         bigquery.query.default_project_id, the connection option adbc.connection.catalog, or the \
         database option bigquery.project_id"
    );

    // Clearing the statement project a default dataset depends on is the same condition.
    for (option, value) in [
        (BqOption::DefaultProjectId, "some-project"),
        (BqOption::DefaultDatasetId, "some_dataset"),
    ] {
        set_option(&mut statement, option, value);
    }
    let error = set_option_error(&mut statement, BqOption::DefaultProjectId, "");
    assert_eq!(error.status, Status::InvalidState);
    assert_eq!(
        error.message,
        "BigQuery option bigquery.query.default_project_id cannot be cleared while the statement \
         option bigquery.query.default_dataset_id is set and no other project is configured; \
         clear bigquery.query.default_dataset_id first, or set the connection option \
         adbc.connection.catalog or the database option bigquery.project_id"
    );
}

/// Unset, write-only, and incorrectly typed options must name the requested key in their errors.
/// See `src/driver/tests/options.rs` for the corresponding database-option test.
#[test]
fn unreadable_options_are_reported_by_their_key() {
    let statement = test_statement();
    let standard: [OptionStatement; 7] = [
        OptionStatement::TargetTable,
        OptionStatement::TargetCatalog,
        OptionStatement::TargetDbSchema,
        OptionStatement::Temporary,
        OptionStatement::Incremental,
        // The two double-typed keys, which every other getter has to refuse by name.
        OptionStatement::Progress,
        OptionStatement::MaxProgress,
    ];
    let keys = BqOption::ALL
        .iter()
        .map(|option| (option.as_str(), OptionStatement::from(*option)))
        .chain(standard.iter().map(|key| (key.as_ref(), key.clone())));

    for (name, key) in keys {
        for failure in [
            statement.get_option_string(key.clone()).err(),
            statement.get_option_bytes(key.clone()).err(),
            statement.get_option_int(key.clone()).err(),
            statement.get_option_double(key).err(),
        ]
        .into_iter()
        .flatten()
        {
            assert_eq!(failure.status, Status::NotFound, "{name}: {}", failure.message);
            assert!(failure.message.contains(name), "{name}: {}", failure.message);
        }
    }
    assert_eq!(
        statement.get_option_int(OptionStatement::Progress).unwrap_err().message,
        "BigQuery option adbc.statement.exec.progress has type double, not integer"
    );
}
