//! Statement options: what each one round-trips through, what it rejects, and what an error is
//! allowed to say about a rejected value.

use super::*;
use crate::options::StringEnum as _;

/// A refused value, including one of the wrong type, leaves the option as it was, and the error does
/// not repeat it.
#[test]
fn a_refused_value_is_neither_kept_nor_repeated() {
    const SECRET: &str = "object-option-payload-secret-sentinel";
    fn refuse<O: Optionable>(target: &mut O, key: O::Option, value: OptionValue)
    where
        O::Option: Clone + AsRef<str>,
    {
        let read = |target: &O| {
            let key = || key.clone();
            (
                target.get_option_string(key()).ok(),
                target.get_option_int(key()).ok(),
                target.get_option_bytes(key()).ok(),
            )
        };
        let before = read(target);
        let context = format!("{} = {value:?}", key.as_ref());
        let rendered = format!("{value:?}");
        let error = set_option_error(target, key.clone(), value);
        assert_eq!(error.status, Status::InvalidArguments, "{context}");
        assert_message_omits(&error, &[SECRET, &rendered]);
        assert_eq!(read(target), before, "{context}");
    }

    let secret = || OptionValue::from(SECRET);
    let bytes = || OptionValue::Bytes(SECRET.as_bytes().to_vec());
    let mut connection = test_connection();
    for (key, value) in [
        (OptionConnection::AutoCommit, secret()),
        (BigQueryConnectionOption::BulkIngestMethod.into(), secret()),
        (BigQueryConnectionOption::PrefetchConcurrency.into(), bytes()),
    ] {
        refuse(&mut connection, key, value);
    }

    let mut statement = connection.new_statement().unwrap();
    set_option(&mut statement, BqOption::Reservation, "none");
    set_option(&mut statement, BqOption::MaximumBytesBilled, 7);
    refuse(&mut statement, OptionStatement::IngestMode, secret());
    refuse(
        &mut statement,
        OptionStatement::TargetCatalog,
        format!("{SECRET}\\path").into(),
    );
    for (option, value) in [
        (BqOption::Reservation, OptionValue::Int(1)),
        (BqOption::Reservation, bytes()),
        (BqOption::Reservation, OptionValue::Double(1.0)),
        (BqOption::CsvFilepath, bytes()),
        (BqOption::CsvDelimiter, secret()),
        (BqOption::CsvSchema, secret()),
        (BqOption::MaximumBytesBilled, bytes()),
        (BqOption::MaximumBytesBilled, OptionValue::Int(-1)),
        (BqOption::JobTimeout, OptionValue::Int(-1)),
        (BqOption::Priority, secret()),
        (BqOption::UnorderedRead, secret()),
        (BqOption::UseStorageApiDisabledClient, OptionValue::Int(1)),
        (BqOption::CreateDisposition, secret()),
        (BqOption::WriteDisposition, "WRITE_TRUNCATE_DATA".into()),
        (BqOption::DefaultProjectId, format!("{SECRET}/path").into()),
        (
            BqOption::DestinationTable,
            format!("{SECRET}/path.dataset.table").into(),
        ),
        (BqOption::CopyTableSource, format!("{SECRET}/path.dataset.table").into()),
        (BqOption::CopyTableWriteDisposition, secret()),
        (BqOption::WriteGcsBucket, OptionValue::Int(1)),
        // Job labels must be a JSON object of strings.
        (BqOption::Labels, format!("[\"{SECRET}\"]").into()),
        (
            BqOption::Labels,
            format!("{{\"key\":42,\"other\":\"{SECRET}\"}}").into(),
        ),
        (BqOption::Labels, format!("not json {SECRET}").into()),
    ] {
        refuse(&mut statement, option.into(), value);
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
        BqOption::Labels => r#"{"team":"data","cost":"abc"}"#.into(),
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

/// Asserts that `option` reads back as `expected`, where empty means unset, by its type's getter.
#[track_caller]
fn assert_reads(statement: &BigQueryStatement, option: BqOption, expected: &OptionValue) {
    let actual: OptionValue = match expected {
        OptionValue::Int(_) => option_int(statement, option).into(),
        OptionValue::Bytes(_) => statement.get_option_bytes(option.into()).unwrap_or_default().into(),
        _ => statement.get_option_string(option.into()).unwrap_or_default().into(),
    };
    assert_eq!(format!("{actual:?}"), format!("{expected:?}"), "{}", option.as_str());
}

/// Every option starts at its default, keeps what it is set to, and goes back when it is set to its
/// default, or to the empty value if it has none. Each gets its own statement because setters can
/// switch execution modes.
#[test]
fn every_statement_option_round_trips() {
    use crate::options::{OptionKind, STATEMENT};

    let mut connection = test_connection();
    for &option in BqOption::ALL {
        let mut statement = connection.new_statement().unwrap();
        let name = option.as_str();
        let sample = option_sample(option);
        // Deprecated by Google; recognized but refused in both directions.
        if option == BqOption::MaximumBillingTier {
            let refusal = set_option_error(&mut statement, option, sample);
            assert_eq!(refusal.status, Status::NotImplemented);
            continue;
        }
        let (kind, empty) = match &sample {
            OptionValue::Int(_) => (OptionKind::Int, 0.into()),
            OptionValue::Bytes(_) => (OptionKind::Bytes, OptionValue::Bytes(Vec::new())),
            OptionValue::String(text) if text == "true" => (OptionKind::String, "false".into()),
            _ => (OptionKind::String, "".into()),
        };
        assert_eq!(STATEMENT.option_kind(name).unwrap(), kind, "{name}");
        let default = match option {
            BqOption::BulkIngestMethod => "storage_write".into(),
            BqOption::CreateDisposition => "CREATE_IF_NEEDED".into(),
            BqOption::CsvDelimiter => ",".into(),
            BqOption::DefaultProjectId => "fixture-project".into(),
            BqOption::ParameterMode => "positional".into(),
            BqOption::PrefetchConcurrency => 10.into(),
            BqOption::Priority => "INTERACTIVE".into(),
            BqOption::WriteDisposition | BqOption::CopyTableWriteDisposition => "WRITE_EMPTY".into(),
            _ => empty,
        };
        let expected = match option {
            BqOption::AuthorizeViewToDatasets => {
                r#"{"fixture-project.analytics.model":[{"dataset":"raw","project":"fixture-project"}]}"#.into()
            }
            BqOption::CopyTableSource => "fixture-project.data_set.copy_in".into(),
            BqOption::CopyTableDestination => "fixture-project.data_set.copy_out".into(),
            BqOption::DestinationTable => "fixture-project.data_set.result".into(),
            BqOption::Labels => r#"{"cost":"abc","team":"data"}"#.into(),
            _ => sample.clone(),
        };
        assert_reads(&statement, option, &default);
        set_option(&mut statement, option, sample);
        assert_reads(&statement, option, &expected);
        set_option(&mut statement, option, default.clone());
        assert_reads(&statement, option, &default);
    }
}

/// A destination table resolves against the project and dataset the statement has when it is set.
/// Clearing the statement's project brings back the connection's.
#[test]
fn a_destination_table_resolves_when_it_is_set() {
    let mut statement = test_statement();
    for (option, value, destination) in [
        (BqOption::DefaultProjectId, "data-project", None),
        (BqOption::DefaultDatasetId, "data_set", None),
        (
            BqOption::DestinationTable,
            "result",
            Some("data-project.data_set.result"),
        ),
        (BqOption::DefaultProjectId, "", Some("data-project.data_set.result")),
        (
            BqOption::DestinationTable,
            "result",
            Some("fixture-project.data_set.result"),
        ),
    ] {
        set_option(&mut statement, option, value);
        assert_string_option(&statement, BqOption::DestinationTable, destination);
    }
    assert_eq!(option_string(&statement, BqOption::DefaultProjectId), "fixture-project");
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

/// dbt sends these names as they are, its `gsc` for GCS included.
#[test]
fn python_model_options_have_dbts_names() {
    let names = "write_gcs.bucket write_gcs.object_name write_gcs.content dataproc.compute_region \
                 dataproc.project dataproc.submit_job.cluster_name dataproc.submit_job.gcs_path \
                 create_batch.parent create_batch.batch_yml create_batch.batch_id \
                 notebook_execute_job.gsc_path notebook_execute_job.gsc_bucket \
                 notebook_execute_job.model_file_name notebook_execute_job.model_name \
                 notebook_execute_job.parent notebook_execute_job.project notebook_execute_job.region \
                 notebook_execute_job.service_account notebook_execute_job.template_id";
    for name in names.split(' ') {
        let name = format!("adbc.bigquery.{name}");
        assert_eq!(BqOption::from_name(&name).expect(&name).as_str(), name);
    }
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

/// These options run the same validators as the connection's catalog and schema, when set, under
/// the option's own name.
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
        (
            BqOption::DefaultProjectId.into(),
            "a/path",
            "the bigquery.query.default_project_id option must be nonempty, cannot contain slashes",
        ),
        (
            OptionStatement::TargetCatalog,
            "a\\path",
            "the adbc.ingest.target_catalog option must be nonempty, cannot contain slashes",
        ),
    ] {
        let error = set_option_error(&mut statement, option, value);
        assert_failure(&error, Status::InvalidArguments, &[expected]);
    }
    assert!(statement.ingest.target_db_schema.is_none());
    assert!(statement.ingest.target_table.is_none());
    assert!(statement.ingest.target_catalog.is_none());
    assert_eq!(statement.defaults, crate::connection::Namespace::default());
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
