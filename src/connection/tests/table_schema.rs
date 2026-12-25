//! `table_schema.rs`: `get_table_schema`, the metadata keys it populates, and the table reference
//! its three components resolve to.

use super::*;
use arrow_schema::Metadata;

/// A dry run's and a completed job's account of a query with the result `schema`.
fn query_answers(schema: &serde_json::Value) -> [(u16, serde_json::Value); 2] {
    let query = json!({"statementType": "SELECT", "schema": schema});
    let mut completed = query.clone();
    completed["jobComplete"] = json!(true);
    completed["jobReference"] = json!({"projectId": "test-project", "jobId": "job"});
    let described = json!({"status": {"state": "DONE"}, "statistics": {"query": query}});
    [ok(described), ok(completed)]
}

#[test]
fn a_query_has_the_fields_of_its_table() {
    let temporal = json!([{"name": "ts", "type": "TIMESTAMP"}, {"name": "dt", "type": "DATETIME"}]);
    let schema = json!({"fields": [
        temporal[0],
        temporal[1],
        {"name": "rec", "type": "RECORD", "fields": temporal},
        {"name": "recs", "type": "RECORD", "mode": "REPEATED", "fields": temporal}
    ]});
    let mut responses = vec![ok(json!({"type": "TABLE", "schema": schema}))];
    responses.extend(query_answers(&schema));
    answering(responses, |connection| {
        let table = connection.get_table_schema(None, Some("dataset"), "events").unwrap();
        assert_eq!(table.fields().len(), 4);
        let mut statement = connection.new_statement().unwrap();
        statement.set_sql_query("SELECT * FROM dataset.events").unwrap();
        assert_eq!(statement.execute_schema().unwrap().fields(), table.fields());
        assert_eq!(statement.execute().unwrap().schema().fields(), table.fields());
    });
}

/// dbt 2.0 tells a missing table by the text `404 Not Found:`, not by the status. Only BigQuery's
/// `invalid` reason says that a name cannot be a table ID. Any other 400 is a request the driver got
/// wrong, which must not read as a missing table.
#[test]
fn only_a_missing_table_is_not_found() {
    for (code, reason, status, explanation) in [
        (404, "notFound", Status::NotFound, "404 Not Found: notFound"),
        (
            400,
            "invalid",
            Status::NotFound,
            "404 Not Found: BigQuery rejected the dataset or table ID: invalid",
        ),
        (400, "invalidParameter", Status::InvalidArguments, "invalidParameter"),
        (403, "accessDenied", Status::Unauthorized, "accessDenied"),
    ] {
        let (described, _) = answering(vec![(code, error_body(reason, "refused"))], |connection| {
            connection.get_table_schema(None, Some("dataset"), "events")
        });
        let failure = described.unwrap_err();
        let context = "failed to get BigQuery table metadata for test-project.dataset.events";
        assert_eq!(
            failure.message,
            format!("{context}: {explanation}: refused (HTTP {code})")
        );
        assert_eq!(failure.status, status);
        assert_eq!(crate::error::failure_reason(&failure), Some(reason));
    }
}

/// `tables.get` omits `schema` for a table created without columns, which has an empty schema. A
/// view omits it when its SQL no longer compiles, which is reported rather than hidden.
#[test]
fn only_a_broken_view_lacks_a_schema() {
    for table_type in ["TABLE", "VIEW", "MATERIALIZED_VIEW"] {
        let (described, _) = answering(vec![ok(json!({"type": table_type}))], |connection| {
            connection.get_table_schema(None, Some("dataset"), "events")
        });
        if table_type == "TABLE" {
            assert!(described.unwrap().fields().is_empty());
        } else {
            let failure = described.unwrap_err();
            assert_failure(&failure, Status::InvalidData, &["test-project.dataset.events"]);
        }
    }
}

/// The exact key spellings and value formats from which dbt 2.0 reconstructs a relation's
/// configuration.
#[test]
fn table_schema_metadata_has_the_keys_dbt_reads() {
    for (table, expected) in [
        (
            json!({
                "type": "MATERIALIZED_VIEW",
                "description": "test table",
                "labels": {"env": "dev", "app": "reports"},
                "resourceTags": {"tagKeys/1": "tagValues/2"},
                "clustering": {"fields": ["id", "day"]},
                "timePartitioning": {"type": "DAY", "field": "day", "expirationMs": "604800000"},
                "expirationTime": "1767225600000",
                "encryptionConfiguration": {"kmsKeyName": "projects/p/cryptoKeys/k"},
                "requirePartitionFilter": true,
                "materializedView": {
                    "query": "SELECT 1",
                    "enableRefresh": true,
                    "refreshIntervalMs": "1800000",
                    "allowNonIncrementalDefinition": false
                },
                "maxStaleness": "0-0 0 8:0:0"
            }),
            Metadata::from([
                ("Type", "MATERIALIZED_VIEW"),
                ("Description", "test table"),
                ("Labels", r#"{"app":"reports","env":"dev"}"#),
                ("ResourceTags", r#"{"tagKeys/1":"tagValues/2"}"#),
                ("Clustering.Fields", r#"["id","day"]"#),
                ("TimePartitioning.Type", "DAY"),
                ("TimePartitioning.Field", "day"),
                ("TimePartitioning.Expiration", "168h0m0s"),
                ("RequirePartitionFilter", "true"),
                ("ExpirationTime", "2026-01-01T00:00:00Z"),
                ("EncryptionConfig.KMSKeyName", "projects/p/cryptoKeys/k"),
                ("MaterializedView.Query", "SELECT 1"),
                ("MaterializedView.EnableRefresh", "true"),
                ("MaterializedView.AllowNonIncrementalDefinition", "false"),
                ("MaterializedView.RefreshInterval", "30m0s"),
                ("MaterializedView.MaxStaleness", "0-0 0 8:0:0"),
            ]),
        ),
        (
            // Only a materialized view reports its staleness.
            json!({
                "rangePartitioning": {"field": "bucket", "range": {"start": "0", "end": "1000", "interval": "10"}},
                "maxStaleness": "0-0 0 8:0:0"
            }),
            Metadata::from([
                ("Type", "TABLE"),
                ("RangePartitioning.Field", "bucket"),
                ("RangePartitioning.Range.Start", "0"),
                ("RangePartitioning.Range.End", "1000"),
                ("RangePartitioning.Range.Interval", "10"),
            ]),
        ),
        (
            json!({"type": "VIEW", "view": {"query": "SELECT 1 AS x", "useLegacySql": false}}),
            Metadata::from([
                ("Type", "VIEW"),
                ("ViewQuery", "SELECT 1 AS x"),
                ("UseLegacySQL", "false"),
            ]),
        ),
        (
            json!({"type": "EXTERNAL", "externalDataConfiguration": {
                "sourceFormat": "CSV",
                "sourceUris": ["gs://bucket/a.csv", "gs://bucket/b.csv"],
                "autodetect": true,
                "compression": "GZIP",
                "ignoreUnknownValues": false,
                "maxBadRecords": 5,
                "hivePartitioningOptions": {
                    "mode": "AUTO",
                    "sourceUriPrefix": "gs://bucket/",
                    "requirePartitionFilter": true
                },
                "decimalTargetTypes": ["NUMERIC", "STRING"],
                "connectionId": "project.region.connection",
                "referenceFileSchemaUri": "gs://bucket/schema.parquet",
                "metadataCacheMode": "AUTOMATIC"
            }}),
            Metadata::from([
                ("Type", "EXTERNAL"),
                ("ExternalDataConfig.SourceFormat", "CSV"),
                (
                    "ExternalDataConfig.SourceURIs",
                    r#"["gs://bucket/a.csv","gs://bucket/b.csv"]"#,
                ),
                ("ExternalDataConfig.AutoDetect", "true"),
                ("ExternalDataConfig.Compression", "GZIP"),
                ("ExternalDataConfig.IgnoreUnknownValues", "false"),
                ("ExternalDataConfig.MaxBadRecords", "5"),
                ("ExternalDataConfig.HivePartitioningOptions.Mode", "AUTO"),
                (
                    "ExternalDataConfig.HivePartitioningOptions.SourceURIPrefix",
                    "gs://bucket/",
                ),
                (
                    "ExternalDataConfig.HivePartitioningOptions.RequirePartitionFilter",
                    "true",
                ),
                ("ExternalDataConfig.DecimalTargetTypes", r#"["NUMERIC","STRING"]"#),
                ("ExternalDataConfig.ConnectionID", "project.region.connection"),
                (
                    "ExternalDataConfig.ReferenceFileSchemaURI",
                    "gs://bucket/schema.parquet",
                ),
                ("ExternalDataConfig.MetadataCacheMode", "AUTOMATIC"),
            ]),
        ),
        (
            // Empty and zero values are left out.
            json!({
                "type": "EXTERNAL",
                "description": "{}",
                "labels": {},
                "clustering": {"fields": []},
                "timePartitioning": {"type": "", "field": null, "expirationMs": "0"},
                "expirationTime": "0",
                "externalDataConfiguration": {},
                "view": null
            }),
            Metadata::from([("Type", "EXTERNAL"), ("Description", "{}")]),
        ),
    ] {
        let table: Table = decode_message(table.to_string().as_bytes(), "the table").unwrap();
        assert_eq!(table_schema_metadata(table), expected);
    }
}

/// Only statistics take BigQuery's separate lookup of the storage they describe.
#[test]
fn schema_and_statistics_request_their_own_fields() {
    let table = json!({"type": "TABLE", "description": "all of them", "numRows": "42"});
    let ((schema, statistics), paths) = answering(vec![ok(table); 2], |connection| {
        (
            connection.get_table_schema(None, Some("dataset"), "events").unwrap(),
            listing(connection, None, None, Some("dataset"), Some("events")),
        )
    });
    assert_eq!(
        schema.metadata(),
        &Metadata::from([("Type", "TABLE"), ("Description", "all of them")])
    );
    assert_eq!(statistics, "test-project[dataset[events]]");
    for (path, view, others) in [
        (&paths[0], "view=BASIC&", "numRows"),
        (&paths[1], "view=STORAGE_STATS&", "description"),
    ] {
        assert!(path.starts_with("test-project/datasets/dataset/tables/events?"));
        assert!(path.contains(view) && !path.contains(others), "{path}");
    }
}

/// Each component comes from the argument when it is given and from the connection or database default
/// when it is not. A bad argument is `INVALID_ARGUMENTS`; an absent component is `INVALID_STATE`, as an
/// unset ingest target or query project is, and the message names the options that would supply it.
#[test]
fn table_references_take_configured_components() {
    answering_with_defaults((Some("configured"), Some("defaults")), Vec::new(), |connection| {
        for (catalog, db_schema, expected) in [
            (Some("explicit"), Some("dataset"), "explicit.dataset.table"),
            (None, Some("dataset"), "configured.dataset.table"),
            (None, None, "configured.defaults.table"),
        ] {
            let resolved = connection.table_id(catalog, db_schema, "table").unwrap();
            assert_eq!(resolved.to_string(), expected);
        }
        for (catalog, db_schema, table, fragment) in [
            // An empty component names no object rather than the configured one.
            (
                None,
                Some(""),
                "table",
                "db_schema argument must not be empty; pass NULL",
            ),
            (Some(""), None, "table", "catalog argument must not be empty; pass NULL"),
            (Some("path/segment"), None, "table", "the catalog argument"),
            (None, None, "", "table name must not be empty"),
        ] {
            let error = connection.table_id(catalog, db_schema, table).unwrap_err();
            assert_failure(&error, Status::InvalidArguments, &[fragment]);
        }
    });
    answering_with_defaults((None, None), Vec::new(), |connection| {
        for (catalog, db_schema, options) in [
            (
                None,
                Some("dataset"),
                ["adbc.connection.catalog", "bigquery.project_id"],
            ),
            (
                Some("project"),
                None,
                ["adbc.connection.db_schema", "bigquery.dataset_id"],
            ),
        ] {
            let error = connection.table_id(catalog, db_schema, "table").unwrap_err();
            assert_failure(&error, Status::InvalidState, &options);
        }
    });
}

/// Converting a schema recurses over it, and a stack overflow would abort the host process. The
/// JSON parser must therefore refuse a schema that is nested far deeper than BigQuery's 15 levels.
#[test]
fn a_schema_nested_too_deeply_is_an_error() {
    let nested = |levels: usize| {
        let field = (0..levels).fold(
            json!({"name": "leaf", "type": "STRING"}),
            |field, _| json!({"name": "level", "type": "RECORD", "fields": [field]}),
        );
        json!({"fields": [field]})
    };
    let table = |levels| ok(json!({"type": "TABLE", "schema": nested(levels)}));
    let [accepted, refused] = [20, 200].map(|levels| query_answers(&nested(levels))[0].clone());
    answering(vec![table(20), table(200), accepted, refused], |connection| {
        connection.get_table_schema(None, Some("dataset"), "events").unwrap();
        let failure = connection
            .get_table_schema(None, Some("dataset"), "events")
            .unwrap_err();
        assert_failure(&failure, Status::InvalidData, &["failed to decode"]);

        let mut statement = connection.new_statement().unwrap();
        statement.set_sql_query("SELECT * FROM dataset.events").unwrap();
        statement.execute_schema().unwrap();
        let failure = statement.execute_schema().unwrap_err();
        assert_failure(&failure, Status::InvalidData, &["failed to decode"]);
    });
}
