use super::{Dataset, DatasetPage, Table};
use crate::rest::json::decode_message;

/// Every field `get_table_schema`, `get_objects`, and `get_statistics` report, decoded from the
/// spellings BigQuery sends (int64s as JSON strings).
#[test]
fn a_table_decodes_every_field_the_driver_reports() {
    let table = decode_message::<Table>(
        br#"{
            "kind": "bigquery#table",
            "etag": "table-etag",
            "type": "MATERIALIZED_VIEW",
            "description": "test table",
            "labels": {"env": "dev"},
            "resourceTags": {"tagKeys/1": "tagValues/2"},
            "clustering": {"fields": ["id"]},
            "schema": {"fields": [{"name": "id", "type": "INTEGER"}]},
            "timePartitioning": {"type": "DAY", "field": "event_date"},
            "rangePartitioning": {"field": "bucket", "range": {"start": "0", "end": "9"}},
            "materializedView": {"enableRefresh": true, "refreshIntervalMs": "1800000"},
            "encryptionConfiguration": {"kmsKeyName": "projects/p/cryptoKeys/k"},
            "tableConstraints": {"primaryKey": {"columns": ["id"]}},
            "maxStaleness": "0-0 0 8:0:0",
            "expirationTime": "1767225600000",
            "lastModifiedTime": "1756382400123",
            "numRows": "42",
            "numBytes": "1024",
            "numPhysicalBytes": "2048",
            "numLongTermBytes": "8",
            "numTotalLogicalBytes": "4096",
            "numActiveLogicalBytes": "512",
            "numLongTermLogicalBytes": "256",
            "numTotalPhysicalBytes": "8192",
            "numTimeTravelPhysicalBytes": "64",
            "numPartitions": "3",
            "requirePartitionFilter": true,
            "tableReference": {"projectId": "p", "datasetId": "d", "tableId": "events"},
            "aFieldBigQueryAddedLater": {"nested": ["anything"]}
        }"#,
        "it",
    )
    .unwrap();

    assert_eq!(table.table_type, "MATERIALIZED_VIEW");
    let reference = table.table_reference.unwrap();
    assert_eq!(
        (reference.dataset_id.as_str(), reference.table_id.as_str()),
        ("d", "events")
    );
    assert_eq!(table.require_partition_filter, Some(true));
    assert_eq!(table.description, "test table");
    assert_eq!(table.labels.get("env").map(String::as_str), Some("dev"));
    assert_eq!(
        table.resource_tags.get("tagKeys/1").map(String::as_str),
        Some("tagValues/2")
    );
    assert_eq!(
        table.clustering.map(|clustering| clustering.fields),
        Some(vec!["id".to_owned()])
    );
    assert_eq!(table.schema.map(|schema| schema.fields.len()), Some(1));
    let time_partitioning = table.time_partitioning.unwrap();
    assert_eq!(time_partitioning.r#type, "DAY");
    assert_eq!(time_partitioning.field.as_deref(), Some("event_date"));
    let range = table.range_partitioning.unwrap().range.unwrap();
    assert_eq!((range.start.as_str(), range.end.as_str()), ("0", "9"));
    let materialized_view = table.materialized_view.unwrap();
    assert_eq!(materialized_view.enable_refresh, Some(true));
    assert_eq!(materialized_view.refresh_interval_ms, Some(1_800_000));
    assert_eq!(
        table
            .encryption_configuration
            .and_then(|configuration| configuration.kms_key_name)
            .as_deref(),
        Some("projects/p/cryptoKeys/k")
    );
    assert_eq!(
        table
            .table_constraints
            .and_then(|constraints| constraints.primary_key)
            .map(|key| key.columns),
        Some(vec!["id".to_owned()])
    );
    assert_eq!(table.max_staleness, "0-0 0 8:0:0");
    assert_eq!(table.expiration_time, Some(1_767_225_600_000));
    assert_eq!(table.last_modified_time, 1_756_382_400_123);
    assert_eq!(table.num_rows, Some(42));
    assert_eq!(table.num_bytes, Some(1_024));
    assert_eq!(table.num_physical_bytes, Some(2_048));
    assert_eq!(table.num_long_term_bytes, Some(8));
    assert_eq!(table.num_total_logical_bytes, Some(4_096));
    assert_eq!(table.num_active_logical_bytes, Some(512));
    assert_eq!(table.num_long_term_logical_bytes, Some(256));
    assert_eq!(table.num_total_physical_bytes, Some(8_192));
    assert_eq!(table.num_time_travel_physical_bytes, Some(64));
    assert_eq!(table.num_partitions, Some(3));
}

/// A malformed listing must not look like an empty or a complete one.
#[test]
fn a_listing_has_entries_and_a_token() {
    let decode = |json: &str| decode_message::<DatasetPage>(json.as_bytes(), "it");
    // The last page of an empty project has neither.
    for json in ["{}", r#"{"datasets": null, "nextPageToken": null}"#] {
        let page = decode(json).unwrap();
        assert!(page.datasets.is_empty() && page.next_page_token.is_empty(), "{json}");
    }
    for (json, field) in [
        (r#"{"datasets": {"first": {}}}"#, "datasets"),
        (r#"{"datasets": [], "nextPageToken": 42}"#, "nextPageToken"),
    ] {
        let failure = decode(json).unwrap_err();
        assert_eq!(
            failure.message,
            format!("failed to decode it: unexpected JSON structure in {field}")
        );
    }
}

/// The access list is read-modify-written, so an entry BigQuery describes with a field this
/// driver has never heard of must survive the patch that adds an authorized view beside it.
#[test]
fn unknown_access_entry_fields_round_trip() {
    let dataset = decode_message::<Dataset>(
        br#"{
            "etag": "dataset-etag",
            "kind": "bigquery#dataset",
            "access": [
                {"role": "READER", "userByEmail": "a@example.com", "futureGrant": {"x": 1}}
            ]
        }"#,
        "it",
    )
    .unwrap();
    assert_eq!(dataset.etag, "dataset-etag");
    assert_eq!(dataset.access.len(), 1);

    let patched = serde_json::to_string(&serde_json::json!({"access": dataset.access})).unwrap();
    assert!(patched.contains(r#""role":"READER""#), "{patched}");
    assert!(patched.contains(r#""userByEmail":"a@example.com""#), "{patched}");
    assert!(
        patched.contains(r#""futureGrant":{"x":1}"#),
        "a blind rewrite of the access list must not drop an entry's unknown fields: {patched}"
    );
}
