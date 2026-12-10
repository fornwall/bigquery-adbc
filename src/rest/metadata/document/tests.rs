use adbc_core::error::Status;

use super::{Dataset, Page, Table};

/// Decodes a dataset listing without reading its entries.
fn dataset_page(body: &[u8]) -> adbc_core::error::Result<Page<String>> {
    Page::decode(body, "BigQuery dataset listing", "datasets", |_| Ok(String::new()))
}

/// Every field `get_table_schema`, `get_objects`, and `get_statistics` report, decoded from the
/// spellings BigQuery sends (int64s as JSON strings).
#[test]
fn a_table_decodes_every_field_the_driver_reports() {
    let table = Table::decode(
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
    assert_eq!(
        table.schema.map(|schema| schema.fields.len()),
        Some(1),
        "the generated TableSchema keeps the type mapping the driver converts columns with"
    );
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

/// A table described by its type alone (a view, a new table) decodes rather than failing, and an
/// explicit `null` reads as absent for a scalar, a nested document, and a listing array.
#[test]
fn absent_and_null_fields_decode_as_absent() {
    let table = Table::decode(br#"{"type": "VIEW"}"#).unwrap();
    assert_eq!(table.table_type, "VIEW");
    assert!(table.schema.is_none());
    assert!(table.table_reference.is_none());
    assert_eq!(table.last_modified_time, 0);
    assert_eq!(table.num_rows, None);

    let table = Table::decode(
        br#"{"type": null, "schema": null, "numRows": null,
            "labels": null, "requirePartitionFilter": null}"#,
    )
    .unwrap();
    assert!(table.table_type.is_empty());
    assert!(table.schema.is_none());
    assert_eq!(table.num_rows, None);
    assert!(table.labels.is_empty());
    assert_eq!(table.require_partition_filter, None);

    for body in [
        br#"{"datasets": null, "nextPageToken": null}"#.as_slice(),
        // The last page of an empty project carries neither an array nor a token.
        b"{}",
    ] {
        let page = dataset_page(body).unwrap();
        assert!(page.items.is_empty());
        assert!(page.next_page_token.is_empty());
    }
}

/// A wrong-typed field is a malformed document, never absent metadata: a listing whose entries
/// are not an array would look like an empty dataset, and a malformed continuation token would
/// truncate the listing.
#[test]
fn malformed_documents_are_rejected() {
    for body in [
        b"[]".as_slice(),
        b"7",
        b"not json",
        br#"{"type": false}"#,
        br#"{"description": []}"#,
        br#"{"maxStaleness": {}}"#,
        br#"{"requirePartitionFilter": "false"}"#,
    ] {
        assert_eq!(Table::decode(body).unwrap_err().status, Status::InvalidData);
    }
    assert_eq!(
        Dataset::decode(br#"{"etag": false}"#).unwrap_err().status,
        Status::InvalidData
    );
    for token in ["false", "42", "[]", "{}"] {
        let body = format!(r#"{{"datasets": [], "nextPageToken": {token}}}"#);
        let failure = dataset_page(body.as_bytes()).err().unwrap();
        assert_eq!(failure.status, Status::InvalidData, "{token}");
    }
    let failure = dataset_page(br#"{"datasets": {"first": {}}}"#).err().unwrap();
    assert_eq!(failure.status, Status::InvalidData);
    assert!(failure.message.contains("is not an array"), "{failure:?}");
}

/// Integer fields decode from strings or numbers; anything else is a malformed document, not an
/// absent statistic.
#[test]
fn integers_decode_from_strings_and_numbers() {
    let table = Table::decode(br#"{"numRows": 42, "numBytes": 1024}"#).unwrap();
    assert_eq!(table.num_rows, Some(42));
    assert_eq!(table.num_bytes, Some(1_024));

    for body in [
        br#"{"numRows": "not a number"}"#.as_slice(),
        br#"{"numRows": true}"#.as_slice(),
        br#"{"numRows": -1}"#.as_slice(),
        br#"{"numBytes": "12.5"}"#.as_slice(),
    ] {
        let failure = Table::decode(body).unwrap_err();
        assert_eq!(failure.status, Status::InvalidData, "{failure:?}");
        assert!(failure.message.contains("non-integer"), "{failure:?}");
    }
}

/// Field names are borrowed from the body, but one spelled with a JSON escape is the same field.
#[test]
fn an_escaped_field_name_is_the_field_it_spells() {
    let table = Table::decode(br#"{"typ\u0065": "VIEW", "numRows": "7"}"#).unwrap();
    assert_eq!(table.table_type, "VIEW");
    assert_eq!(table.num_rows, Some(7));

    let document = super::Document::decode(br#"{"plain": 1, "\u0065scaped": 2}"#, "it").unwrap();
    let borrowed = |name: &str| {
        let (key, _) = document.fields.get_key_value(name).unwrap();
        matches!(key.0, std::borrow::Cow::Borrowed(_))
    };
    assert!(borrowed("plain"));
    assert!(!borrowed("escaped"));
}

/// The access list is read-modify-written, so an entry BigQuery describes with a field this
/// driver has never heard of must survive the patch that adds an authorized view beside it.
#[test]
fn unknown_access_entry_fields_round_trip() {
    let dataset = Dataset::decode(
        br#"{
            "etag": "dataset-etag",
            "kind": "bigquery#dataset",
            "access": [
                {"role": "READER", "userByEmail": "a@example.com", "futureGrant": {"x": 1}}
            ]
        }"#,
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
