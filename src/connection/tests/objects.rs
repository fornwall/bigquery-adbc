//! `objects.rs`: `get_objects` depth truncation, the exact-lookup fast paths, the column filter,
//! and what an unmatched catalog answers.

use super::*;

/// The option changes constraint discovery only at table depth, including exact lookups.
#[test]
fn table_depth_describes_tables_only_on_request() {
    use crate::options::BigQueryConnectionOption;
    use crate::test_support::options::set_option;

    for skip in [true, false] {
        for depth in [ObjectDepth::Tables, ObjectDepth::Columns, ObjectDepth::All] {
            for exact in [true, false] {
                let describe = depth != ObjectDepth::Tables || !skip;
                let mut responses = Vec::new();
                if !exact {
                    responses.push(ok(
                        json!({"tables": [listed_table("events"), listed_table("excluded")]}),
                    ));
                }
                if exact || describe {
                    responses.push((
                        200,
                        json!({
                            "type": "TABLE",
                            "schema": {"fields": [{"name": "id", "type": "INTEGER"}]},
                            "tableConstraints": {"primaryKey": {"columns": ["id"]}}
                        }),
                    ));
                }
                let count = responses.len();
                let (endpoint, requests) = capture_requests(responses);
                let mut connection = anonymous_connection_at(&endpoint);
                set_option(
                    &mut connection,
                    BigQueryConnectionOption::GetObjectsSkipTableMetadata,
                    if skip { "true" } else { "false" },
                );
                let batch = objects_batch(
                    &connection,
                    depth,
                    Some("dataset"),
                    Some(if exact { "events" } else { "events%" }),
                    Some(vec!["TABLE"]),
                );
                let schemas = child_structs(batch.column(1));
                assert_eq!(strings(schemas.column(0)), ["dataset"]);
                let tables = child_structs(schemas.column(1));
                assert_eq!(tables.len(), 1);
                assert_eq!(string_at(tables.column(0), 0), "events");
                if depth == ObjectDepth::Tables {
                    assert!(list(tables.column(2)).is_null(0));
                } else {
                    assert_eq!(child_structs(tables.column(2)).len(), 1);
                }
                assert_eq!(list(tables.column(3)).is_null(0), !describe);
                if describe {
                    let constraints = child_structs(tables.column(3));
                    assert_eq!(constraints.len(), 1);
                    assert_eq!(string_at(constraints.column(1), 0), "PRIMARY KEY");
                }
                // An exact table proves its dataset exists, so no dataset request goes out.
                let requests = requests.served(count);
                if exact {
                    assert!(requests[0].path().contains("/datasets/dataset/tables/events"));
                }
                if exact || describe {
                    let fields = if depth != ObjectDepth::Tables {
                        "schema%2CtableConstraints%2CtableReference%28datasetId%2CtableId%29%2Ctype"
                    } else if skip {
                        "tableReference%28datasetId%2CtableId%29%2Ctype"
                    } else {
                        "tableConstraints%2CtableReference%28datasetId%2CtableId%29%2Ctype"
                    };
                    assert!(
                        requests
                            .last()
                            .unwrap()
                            .path()
                            .ends_with(&format!("view=BASIC&fields={fields}"))
                    );
                }
            }
        }
    }
}

#[test]
fn a_described_table_type_supersedes_its_listing_type() {
    for (depth, table_types) in [
        (Some(ObjectDepth::Columns), None),
        (Some(ObjectDepth::Columns), Some(vec!["TABLE"])),
        (None, None),
    ] {
        let (endpoint, requests) = capture_requests(vec![
            (200, json!({"tables": [listed_table("events")]})),
            (
                200,
                json!({
                    "type": "VIEW",
                    "schema": {"fields": [{"name": "id", "type": "INTEGER"}]},
                    "numRows": "0"
                }),
            ),
        ]);
        let connection = anonymous_connection_at(&endpoint);
        let batch = match depth {
            Some(depth) => objects_batch(&connection, depth, Some("dataset"), None, table_types.clone()),
            None => only_batch(connection.get_statistics(None, Some("dataset"), None, false)),
        };
        let tables = child_structs(child_structs(batch.column(1)).column(1));
        if depth.is_some() && table_types.is_none() {
            assert_eq!(tables.len(), 1);
            assert_eq!(string_at(tables.column(1), 0), "VIEW");
        } else {
            assert!(tables.is_empty());
        }
        requests.served(2);
    }
}

/// The partial-response selector that asks `tables.get` and `tables.list` for the names BigQuery
/// resolved, percent-encoded as in a request path.
const TABLE_REFERENCE_FIELDS: &str = "tableReference%28datasetId%2CtableId%29";

/// How a dataset created with `isCaseInsensitive` names `DATASET.EVENTS`: as `dataset.events`.
fn resolved_table_reference() -> serde_json::Value {
    json!({"projectId": "test-project", "datasetId": "dataset", "tableId": "events"})
}

fn resolved_dataset() -> serde_json::Value {
    json!({"datasetReference": {"projectId": "test-project", "datasetId": "dataset"}})
}

/// A `tables.get` answer for any view, naming the table BigQuery resolved.
fn resolved_table() -> serde_json::Value {
    json!({
        "tableReference": resolved_table_reference(),
        "type": "TABLE",
        "schema": {"fields": [{"name": "id", "type": "INTEGER"}]},
        "numRows": "42"
    })
}

fn resolved_listing() -> serde_json::Value {
    json!({"tables": [{"tableReference": resolved_table_reference(), "type": "TABLE"}]})
}

/// Serves `count` metadata requests as a case-insensitive dataset answers them.
fn case_insensitive_dataset(count: usize) -> (String, CapturedServer) {
    crate::test_support::http::capture_requests_responding(count, |request| {
        let path = request.path();
        let answer = if path.contains("/tables/") {
            resolved_table()
        } else if path.contains("/tables?") {
            resolved_listing()
        } else if path.contains("/datasets?") {
            json!({"datasets": [resolved_dataset()]})
        } else {
            resolved_dataset()
        };
        Some((200, answer))
    })
}

fn names(dataset: &str, tables: &[&str]) -> Vec<(String, Vec<String>)> {
    vec![(
        dataset.to_owned(),
        tables.iter().map(|table| (*table).to_owned()).collect(),
    )]
}

/// In a case-insensitive dataset BigQuery resolves `DATASET.EVENTS` to `dataset.events`. Both
/// listings report the resolved names, not the filters' spelling, at every depth that reports
/// names, and each lookup asks for the reference that carries them. A response without one leaves
/// the filter's spelling.
#[test]
fn an_exact_lookup_reports_resolved_names() {
    use crate::options::BigQueryConnectionOption;
    use crate::test_support::options::set_option;

    let (endpoint, requests) = case_insensitive_dataset(1);
    let connection = anonymous_connection_at(&endpoint);
    let batch = objects_batch(&connection, ObjectDepth::Schemas, Some("DATASET"), None, None);
    assert_eq!(reported_names(&batch), names("dataset", &[]));
    assert_eq!(
        requests.join().unwrap()[0].path(),
        "/bigquery/v2/projects/test-project/datasets/DATASET?fields=datasetReference%28datasetId%29"
    );

    // Each view a table is described with, two of them at table depth.
    for (depth, skip_table_metadata) in [
        (Some(ObjectDepth::Tables), "true"),
        (Some(ObjectDepth::Tables), "false"),
        (Some(ObjectDepth::Columns), "true"),
        (Some(ObjectDepth::All), "true"),
        (None, "true"),
    ] {
        let case = format!("{depth:?} skip={skip_table_metadata}");
        let (endpoint, requests) = case_insensitive_dataset(1);
        let mut connection = anonymous_connection_at(&endpoint);
        set_option(
            &mut connection,
            BigQueryConnectionOption::GetObjectsSkipTableMetadata,
            skip_table_metadata,
        );
        let batch = only_batch(discover_metadata(
            &connection,
            depth,
            None,
            Some("DATASET"),
            Some("EVENTS"),
        ));
        assert_eq!(reported_names(&batch), names("dataset", &["events"]), "{case}");
        if matches!(depth, Some(ObjectDepth::Columns | ObjectDepth::All)) {
            let tables = child_structs(child_structs(batch.column(1)).column(1));
            assert_eq!(strings(child_structs(tables.column(2)).column(0)), ["id"]);
        }
        let requests = requests.join().unwrap();
        assert_eq!(requests.len(), 1, "{case}");
        let path = requests[0].path();
        assert!(path.contains("/datasets/DATASET/tables/EVENTS?"), "{path}");
        assert!(path.contains(TABLE_REFERENCE_FIELDS), "{path}");
    }

    // A table the type filter excludes still names its dataset.
    let (endpoint, requests) = case_insensitive_dataset(1);
    let connection = anonymous_connection_at(&endpoint);
    let batch = objects_batch(
        &connection,
        ObjectDepth::Tables,
        Some("DATASET"),
        Some("EVENTS"),
        Some(vec!["VIEW"]),
    );
    assert_eq!(reported_names(&batch), names("dataset", &[]));
    requests.served(1);

    // Answers that name nothing.
    let (endpoint, requests) = capture_requests(vec![(200, json!({})), (200, described_table())]);
    let connection = anonymous_connection_at(&endpoint);
    let batch = objects_batch(&connection, ObjectDepth::Schemas, Some("DATASET"), None, None);
    assert_eq!(reported_names(&batch), names("DATASET", &[]));
    let batch = objects_batch(&connection, ObjectDepth::Columns, Some("DATASET"), Some("EVENTS"), None);
    assert_eq!(reported_names(&batch), names("DATASET", &["EVENTS"]));
    requests.served(2);
}

/// An exact table filter is looked up in each listed dataset, and reports the name BigQuery
/// resolved it to there.
#[test]
fn an_exact_table_in_a_listed_dataset_is_resolved() {
    for depth in [Some(ObjectDepth::Tables), Some(ObjectDepth::Columns), None] {
        let (endpoint, requests) = case_insensitive_dataset(2);
        let connection = anonymous_connection_at(&endpoint);
        let batch = only_batch(discover_metadata(
            &connection,
            depth,
            None,
            Some("data%"),
            Some("EVENTS"),
        ));
        assert_eq!(reported_names(&batch), names("dataset", &["events"]), "{depth:?}");
        let requests = requests.join().unwrap();
        let path = requests[1].path();
        assert!(path.contains("/datasets/dataset/tables/EVENTS?"), "{path}");
        assert!(path.contains(TABLE_REFERENCE_FIELDS), "{path}");
    }
}

/// An exact dataset filter at table depth is answered by the dataset's tables: their references
/// name the dataset as BigQuery resolved it. When no table answers, because the dataset is empty
/// or the exact table is missing, `datasets.get` names it instead.
#[test]
fn an_exact_dataset_reports_its_resolved_name() {
    for depth in [Some(ObjectDepth::Tables), None] {
        for (case, (table_name, mut responses, tables)) in [
            ("ev%", vec![(200, resolved_listing())], &["events"][..]),
            ("ev%", vec![(200, json!({})), (200, resolved_dataset())], &[]),
            (
                "EVENTS",
                vec![(404, not_found_response()), (200, resolved_dataset())],
                &[],
            ),
        ]
        .into_iter()
        .enumerate()
        {
            let case = format!("{depth:?} case {case}");
            // Statistics describe each listed table.
            if depth.is_none() && responses.len() == 1 {
                responses.push((200, resolved_table()));
            }
            let count = responses.len();
            let (endpoint, requests) = capture_requests(responses);
            let connection = anonymous_connection_at(&endpoint);
            let batch = only_batch(discover_metadata(
                &connection,
                depth,
                None,
                Some("DATASET"),
                Some(table_name),
            ));
            assert_eq!(reported_names(&batch), names("dataset", tables), "{case}");
            let requests = requests.join().unwrap();
            assert_eq!(requests.len(), count, "{case}");
            if table_name == "ev%" {
                let path = requests[0].path();
                assert!(path.contains("/datasets/DATASET/tables?"), "{path}");
                assert!(path.contains(TABLE_REFERENCE_FIELDS), "{path}");
            }
            if count == 2 && tables.is_empty() {
                assert!(
                    requests[1]
                        .path()
                        .ends_with("/datasets/DATASET?fields=datasetReference%28datasetId%29"),
                    "{case}"
                );
            }
        }
    }
}

/// A caller-supplied name that spells a URL dot segment is never asked for directly.
///
/// URL parsing resolves `.` and `..` segments away, so `tables.get` for `..` would describe the
/// dataset as a table. Such a name takes the listing path, where it matches nothing.
#[test]
fn a_dot_segment_name_is_looked_up_by_listing() {
    // A dataset named outright is listed for tables directly, and the dot-segment table filter
    // matches nothing listed; a dot-segment dataset falls back to the dataset listing, which
    // cannot report it, and the walk ends there.
    for (db_schema, table_name) in [("dataset", ".."), ("dataset", "."), ("..", "events")] {
        let responses = if db_schema == "dataset" {
            vec![(200, json!({"tables": [listed_table("events")]}))]
        } else {
            vec![ok(
                json!({"datasets": [{"datasetReference": {"datasetId": "dataset"}}]}),
            )]
        };
        let (endpoint, requests) = capture_requests(responses);
        let connection = anonymous_connection_at(&endpoint);

        let batch = objects_batch(
            &connection,
            ObjectDepth::Tables,
            Some(db_schema),
            Some(table_name),
            None,
        );
        let schemas = child_structs(batch.column(1));
        assert_eq!(schemas.len(), usize::from(db_schema == "dataset"));
        if !schemas.is_empty() {
            assert_eq!(child_structs(schemas.column(1)).len(), 0);
        }

        for request in requests.join().unwrap() {
            assert!(!request.path().contains("/tables/"), "{}", request.line);
            assert!(!request.path().contains(".."), "{}", request.line);
        }
    }
}

/// `get_table_schema` names one table outright, so a dot segment cannot fall back to a listing
/// the way `get_objects` does; it is rejected before any request goes out.
#[test]
fn get_table_schema_rejects_a_dot_segment_name() {
    for (db_schema, table_name) in [("dataset", ".."), ("dataset", "."), ("..", "events")] {
        let (endpoint, requests) = capture_requests(Vec::new());
        let connection = anonymous_connection_at(&endpoint);

        let error = connection
            .get_table_schema(None, Some(db_schema), table_name)
            .unwrap_err();
        assert_eq!(error.status, Status::InvalidArguments, "{error}");
        assert_message(&error, &["\"..\""]);
        assert!(requests.join().unwrap().is_empty());
    }
}

/// Only BigQuery's `invalid` reason says a name cannot be a table ID. Any other 400 is a request
/// the driver got wrong, which must not read as a missing table.
#[test]
fn other_bad_requests_stay_errors() {
    let malformed = error_body("invalidParameter", "Invalid field selection nonsense");
    let (endpoint, requests) = capture_requests(vec![(400, malformed)]);
    let connection = anonymous_connection_at(&endpoint);
    let error = connection
        .get_objects(ObjectDepth::Tables, None, Some("dataset"), Some("table"), None, None)
        .err()
        .unwrap();
    assert_eq!(error.status, Status::InvalidArguments);
    requests.served(1);
}

/// `tables.get` resolves a partition (`$`) or snapshot (`@`) decorator to a table description
/// (verified live, including a partition that holds no rows), but a table ID can contain neither,
/// so an exact filter carrying one matches no table, as the listing would. Only the dataset is
/// looked up.
#[test]
fn a_table_decorator_matches_no_table() {
    for depth in [Some(ObjectDepth::Tables), None] {
        for name in ["events$20260101", "events$2026", "events@0", "events@-3600000"] {
            let (endpoint, requests) = crate::test_support::http::capture_requests_responding(1, |request| {
                Some(if request.path().contains("/tables/") {
                    (200, json!({"type": "TABLE", "numRows": "0"}))
                } else {
                    (200, json!({}))
                })
            });
            let connection = anonymous_connection_at(&endpoint);

            let batch = only_batch(discover_metadata(&connection, depth, None, Some("dataset"), Some(name)));
            let schemas = child_structs(batch.column(1));
            assert_eq!(schemas.len(), 1, "{name}");
            assert_eq!(child_structs(schemas.column(1)).len(), 0, "{name}");

            let requests = requests.join().unwrap();
            assert_eq!(
                requests[0].path(),
                "/bigquery/v2/projects/test-project/datasets/dataset?fields=datasetReference%28datasetId%29",
                "{name}"
            );
        }
    }
}

/// `tables.list` answers a name that cannot be a dataset ID with 400 `invalid` (verified live:
/// `a b` and `sq_scratch@0`), where `datasets.get` answers 404. An exact dataset filter naming one
/// matches no dataset at table depth, as it does at schema depth and with a wildcard appended.
#[test]
fn an_invalid_dataset_id_matches_no_dataset() {
    let invalid = error_body("invalid", "Invalid dataset ID \"a b\".");
    for depth in [Some(ObjectDepth::Tables), None] {
        let (endpoint, requests) = capture_requests(vec![(400, invalid.clone())]);
        let connection = anonymous_connection_at(&endpoint);

        let batch = only_batch(discover_metadata(&connection, depth, None, Some("a b"), None));
        assert_eq!(child_structs(batch.column(1)).len(), 0, "{depth:?}");

        let requests = requests.served(1);
        assert!(requests[0].path().contains("/datasets/a%20b/tables"));
    }
}

/// The filter combinations that must never reach a `tables.list`, and the one that must.
///
/// Each case names an exact dataset, so the walk is one `datasets.get` unless the table filter
/// needs a listing: schema depth stops above tables, and an empty table-type, dataset or table
/// filter matches nothing. A wildcard table pattern cannot be resolved by name, so it lists, and
/// an empty listing leaves the `datasets.get` to name the dataset.
#[test]
fn unmatched_filters_send_few_requests() {
    /// What the one listed dataset carries, when there is one at all.
    #[derive(Debug, PartialEq)]
    enum Expected {
        NoDbSchema,
        NullTables,
        NoTables,
    }
    let lookups = [
        "/bigquery/v2/projects/test-project/datasets/dataset?fields=datasetReference%28datasetId%29",
        "/bigquery/v2/projects/test-project/datasets/dataset/tables?maxResults=1000&fields=nextPageToken%2Ctables%28tableReference%28datasetId%2CtableId%29%2Ctype%29",
        "/bigquery/v2/projects/test-project/datasets/dataset?fields=datasetReference%28datasetId%29",
    ];
    for (depth, db_schema, table_name, table_types, requests, expected) in [
        (
            ObjectDepth::Schemas,
            "dataset",
            "events",
            None,
            &lookups[..1],
            Expected::NullTables,
        ),
        (
            ObjectDepth::Tables,
            "dataset",
            "events",
            Some(Vec::new()),
            &lookups[..1],
            Expected::NoTables,
        ),
        (ObjectDepth::Tables, "", "events", None, &[], Expected::NoDbSchema),
        (
            ObjectDepth::Tables,
            "dataset",
            "",
            None,
            &lookups[..1],
            Expected::NoTables,
        ),
        (
            ObjectDepth::Tables,
            "dataset",
            "event%",
            None,
            &lookups[1..],
            Expected::NoTables,
        ),
    ] {
        let (endpoint, captured) = capture_requests(std::iter::repeat_n((200, json!({})), requests.len()).collect());
        let connection = anonymous_connection_at(&endpoint);
        let batch = objects_batch(&connection, depth, Some(db_schema), Some(table_name), table_types);

        let case = format!("{depth:?} {db_schema:?}.{table_name:?}");
        let db_schemas = child_structs(batch.column(1));
        assert_eq!(
            db_schemas.len(),
            usize::from(expected != Expected::NoDbSchema),
            "{case}"
        );
        match expected {
            Expected::NoDbSchema => {}
            Expected::NullTables => assert!(list(db_schemas.column(1)).is_null(0), "{case}"),
            Expected::NoTables => {
                assert_eq!(child_structs(db_schemas.column(1)).len(), 0, "{case}");
            }
        }
        assert_eq!(paths(&captured.join().unwrap()), requests, "{case}");
    }
}

/// Depth truncation nulls the level below the requested one (adbc.h) and keeps every level
/// above, and no request goes out for an unreported level. At table depth both table children,
/// columns and constraints, are null, as in the C++ driver framework.
#[test]
fn each_object_depth_stops_at_its_level() {
    for (depth, requests) in [
        (ObjectDepth::Catalogs, 0),
        (ObjectDepth::Schemas, 1),
        (ObjectDepth::Tables, 2),
        (ObjectDepth::Columns, 3),
        (ObjectDepth::All, 3),
    ] {
        let walk = [
            json!({"datasets": [{"datasetReference": {"datasetId": "dataset"}}]}),
            json!({"tables": [listed_table("events")]}),
            described_table(),
        ];
        let (endpoint, captured) = capture_requests(
            walk.into_iter()
                .take(requests)
                .map(|response| (200, response))
                .collect(),
        );
        let connection = anonymous_connection_at(&endpoint);
        let batch = objects_batch(&connection, depth, None, None, None);

        assert_eq!(string_at(batch.column(0), 0), "test-project", "{depth:?}");
        if depth == ObjectDepth::Catalogs {
            assert!(list(batch.column(1)).is_null(0), "{depth:?}");
        } else {
            let db_schemas = child_structs(batch.column(1));
            assert_eq!(string_at(db_schemas.column(0), 0), "dataset", "{depth:?}");
            if depth == ObjectDepth::Schemas {
                assert!(list(db_schemas.column(1)).is_null(0), "{depth:?}");
            } else {
                let tables = child_structs(db_schemas.column(1));
                assert_eq!(string_at(tables.column(0), 0), "events", "{depth:?}");
                assert_eq!(string_at(tables.column(1), 0), "TABLE", "{depth:?}");
                let columns = list(tables.column(2));
                let constraints = list(tables.column(3));
                if depth == ObjectDepth::Tables {
                    assert!(columns.is_null(0) && constraints.is_null(0), "{depth:?}");
                } else {
                    assert_eq!(child_structs(tables.column(2)).len(), 1, "{depth:?}");
                    assert!(!constraints.is_null(0), "{depth:?}");
                }
            }
        }
        assert_eq!(captured.join().unwrap().len(), requests, "{depth:?}");
    }
}

/// adbc.h: ordinal_position is "The column's ordinal position in the table (starting from 1)",
/// so a column filter must not renumber the columns it keeps. A view whose SQL no longer compiles
/// is described without a schema; get_objects has no per-object failure, so it lists no columns.
#[test]
fn column_ordinals_count_filtered_out_columns() {
    let listed = |metadata: &[u8], column_name| {
        let table = ScannedTable {
            name: "events".to_owned(),
            table_type: "TABLE",
            metadata: Some(Table::decode(metadata).unwrap()),
        };
        object_table(table, true, column_name)
            .unwrap()
            .columns
            .expect("a described table lists its columns")
            .into_iter()
            .map(|column| (column.field.name, column.ordinal_position))
            .collect::<Vec<_>>()
    };
    let metadata = br#"{"schema": {"fields": [
        {"name": "id", "type": "INT64"},
        {"name": "label", "type": "STRING"},
        {"name": "labelled_at", "type": "TIMESTAMP"}
    ]}}"#;
    assert_eq!(
        listed(metadata, None),
        [
            ("id".to_owned(), 1),
            ("label".to_owned(), 2),
            ("labelled_at".to_owned(), 3)
        ]
    );
    assert_eq!(
        listed(metadata, Some(SqlPattern::new("label%"))),
        [("label".to_owned(), 2), ("labelled_at".to_owned(), 3)]
    );
    assert_eq!(listed(b"{}", None), []);
}

/// Listing visible projects would need the Resource Manager API, so with no current project, or
/// a wildcard filter that does not match it, the listing is empty rather than an error, and no
/// request is sent. A filter naming one project is the next test's case.
#[test]
fn an_unmatched_catalog_lists_nothing() {
    for (configured_project, catalog) in [(None, None), (Some("test-project"), Some("other%project"))] {
        let (endpoint, requests) = capture_requests(Vec::new());
        let connection = anonymous_connection_at_with_defaults(&endpoint, configured_project, None);
        for depth in [ObjectDepth::Catalogs, ObjectDepth::Schemas, ObjectDepth::All] {
            let objects = connection.get_objects(depth, catalog, None, None, None, None);
            assert_eq!(only_batch(objects).num_rows(), 0, "{depth:?}");
        }
        let statistics = connection.get_statistics(catalog, None, None, false);
        assert_eq!(only_batch(statistics).num_rows(), 0);
        assert!(requests.join().unwrap().is_empty());
    }
}

/// A catalog filter naming one project enumerates it, even a foreign one: `datasets.list` takes
/// the project in its URL, and refusing would cost dbt 2.0 a billed
/// `INFORMATION_SCHEMA.TABLES` query per schema. The connection's own project need not exist.
/// The listing itself proves that the project exists, so no probe precedes it.
#[test]
fn an_exactly_named_foreign_catalog_is_listed() {
    for configured_project in [Some("test-project"), None] {
        for (catalog, encoded_catalog) in [
            ("other-project", "other-project"),
            ("123456789012", "123456789012"),
            ("example.com:project", "example.com%3Aproject"),
        ] {
            for listed in [
                json!({"datasets": [{"datasetReference": {"datasetId": "analytics"}}]}),
                json!({}),
            ] {
                let (endpoint, requests) = capture_requests(vec![ok(listed.clone())]);
                let connection = anonymous_connection_at_with_defaults(&endpoint, configured_project, None);
                let batch =
                    only_batch(connection.get_objects(ObjectDepth::Schemas, Some(catalog), None, None, None, None));
                assert_eq!(string_at(batch.column(0), 0), catalog);
                let schemas = child_structs(batch.column(1));
                if listed == json!({}) {
                    assert_eq!(schemas.len(), 0);
                } else {
                    assert_eq!(strings(schemas.column(0)), ["analytics"]);
                }

                let requests = requests.served(1);
                assert!(
                    requests[0].path().starts_with(&format!(
                        "/bigquery/v2/projects/{encoded_catalog}/datasets?maxResults=1000&"
                    )),
                    "{}",
                    requests[0].path()
                );
            }
        }
    }
}

/// A foreign catalog's probe runs only when the walk could not prove that the project exists:
/// any dataset it finds does, so an exact dataset or table costs its own lookups alone. Each case
/// is answered as an existing dataset with one table.
#[test]
fn a_foreign_catalog_with_results_is_not_probed() {
    let table = json!({
        "type": "TABLE",
        "tableReference": {"datasetId": "dataset", "tableId": "events"},
        "schema": {"fields": [{"name": "id", "type": "INTEGER"}]},
        "numRows": "42"
    });
    let dataset = json!({"datasetReference": {"datasetId": "dataset"}});
    let listing = json!({"tables": [{
        "tableReference": {"datasetId": "dataset", "tableId": "events"},
        "type": "TABLE"
    }]});
    for depth in [
        Some(ObjectDepth::Schemas),
        Some(ObjectDepth::Tables),
        Some(ObjectDepth::All),
        None,
    ] {
        for table_name in [None, Some("events")] {
            let mut responses = match (depth, table_name) {
                (Some(ObjectDepth::Schemas), _) => vec![ok(dataset.clone())],
                (_, Some(_)) => Vec::new(),
                (_, None) => vec![ok(listing.clone())],
            };
            if depth != Some(ObjectDepth::Schemas) && (table_name.is_some() || depth != Some(ObjectDepth::Tables)) {
                responses.push(ok(table.clone()));
            }
            let count = responses.len();
            let (endpoint, requests) = capture_requests(responses);
            let connection = anonymous_connection_at(&endpoint);
            let batch = only_batch(discover_metadata(
                &connection,
                depth,
                FOREIGN,
                Some("dataset"),
                table_name,
            ));
            assert_eq!(strings(batch.column(0)), ["other-project"]);
            assert_eq!(strings(child_structs(batch.column(1)).column(0)), ["dataset"]);
            let requests = requests.served(count);
            assert!(
                requests.iter().all(|request| !request.path().contains("/datasets?")),
                "{depth:?} {table_name:?}"
            );
        }
    }
}

const FOREIGN: Option<&str> = Some("other-project");

/// Missing descendants must not manufacture a foreign catalog, and catalog-depth discovery
/// must establish existence even though it never fetches any descendants.
///
/// BigQuery answers every lookup in a missing project with 404, so a walk that found nothing
/// ends with the probe that tells a missing project from an empty one: after the dataset listing
/// or lookup, or after an exact table's `tables.get` and the `datasets.get` it falls back to.
#[test]
fn an_absent_foreign_catalog_lists_nothing() {
    for configured_project in [Some("test-project"), None] {
        for depth in [
            Some(ObjectDepth::Catalogs),
            Some(ObjectDepth::Schemas),
            Some(ObjectDepth::Tables),
            Some(ObjectDepth::Columns),
            Some(ObjectDepth::All),
            None,
        ] {
            for (schema, table) in [(None, None), (Some("dataset"), None), (Some("dataset"), Some("events"))] {
                let count = match (depth, schema, table) {
                    (Some(ObjectDepth::Catalogs), ..) => 1,
                    (Some(ObjectDepth::Schemas), ..) | (_, _, None) => 2,
                    (_, _, Some(_)) => 3,
                };
                let (endpoint, requests) = capture_requests(vec![(404, not_found_response()); count]);
                let connection = anonymous_connection_at_with_defaults(&endpoint, configured_project, None);
                let batch = only_batch(discover_metadata(&connection, depth, FOREIGN, schema, table));
                assert_eq!(batch.num_rows(), 0, "{depth:?}");
                let requests = requests.served(count);
                assert!(
                    requests[count - 1]
                        .path()
                        .contains("/other-project/datasets?maxResults=1&")
                );
            }
        }
    }
}

#[test]
fn a_foreign_catalog_can_match_no_schemas() {
    for depth in [Some(ObjectDepth::Catalogs), Some(ObjectDepth::Schemas), None] {
        // The missing dataset's `datasets.get` or `tables.list`, then the probe.
        let mut responses = Vec::new();
        if depth != Some(ObjectDepth::Catalogs) {
            responses.push((404, not_found_response()));
        }
        responses.push((200, json!({})));
        let (endpoint, requests) = capture_requests(responses);
        let connection = anonymous_connection_at(&endpoint);
        let batch = only_batch(discover_metadata(&connection, depth, FOREIGN, Some("missing"), None));
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(string_at(batch.column(0), 0), "other-project");
        if depth == Some(ObjectDepth::Catalogs) {
            assert!(batch.column(1).is_null(0));
        } else {
            assert_eq!(child_structs(batch.column(1)).len(), 0);
        }
        let requests = requests.join().unwrap();
        let probe = requests.last().unwrap().path();
        assert!(probe.contains("/other-project/datasets?maxResults=1&"), "{probe}");
        assert_eq!(requests.len(), if depth == Some(ObjectDepth::Catalogs) { 1 } else { 2 });
    }
}

/// The probe of a foreign catalog reports a failure that leaves its existence unknown, rather
/// than calling the catalog missing. At catalog depth the probe is the only request; deeper, it
/// runs once the walk found nothing (here a missing dataset), and the walk's own failures that
/// cannot mean a missing project (403, 5xx) are reported without one.
#[test]
fn a_foreign_catalog_probe_reports_service_errors() {
    let refusals = [
        (400, "invalid", Status::InvalidArguments),
        (403, "accessDenied", Status::Unauthorized),
        (403, "quotaExceeded", Status::IO),
        (500, "backendError", Status::IO),
    ];
    let refusal = |code: u16, reason: &str| {
        (
            code,
            json!({"error": {"code": code, "message": "Refused", "errors": [{"reason": reason}]}}),
        )
    };
    for depth in [Some(ObjectDepth::Catalogs), Some(ObjectDepth::All), None] {
        for (code, reason, status) in refusals {
            // One answer per attempt the retry policy can make; a final failure is answered once.
            let mut responses = Vec::new();
            if depth != Some(ObjectDepth::Catalogs) {
                responses.push((404, not_found_response()));
            }
            responses.extend(std::iter::repeat_n(
                refusal(code, reason),
                crate::rest::retry::MAX_ATTEMPTS as usize,
            ));
            let (endpoint, server) = crate::test_support::http::capture_requests_until_stopped(responses);
            let connection = anonymous_connection_at(&endpoint);
            let failure = discover_metadata(&connection, depth, FOREIGN, Some("dataset"), None)
                .err()
                .expect("only a missing project produces empty metadata");
            assert_eq!(failure.status, status, "{depth:?} {reason}");
            assert_message(&failure, &["catalog filter other-project", reason]);
            let requests = server.stop();
            let probes = usize::from(depth != Some(ObjectDepth::Catalogs))..requests.len();
            assert!(!probes.is_empty());
            assert!(requests[probes].iter().all(|request| {
                request
                    .path()
                    .starts_with("/bigquery/v2/projects/other-project/datasets?maxResults=1&")
            }));
        }
    }

    for depth in [Some(ObjectDepth::All), None] {
        for (code, reason, status) in &refusals[1..] {
            let (endpoint, server) =
                crate::test_support::http::capture_requests_until_stopped(vec![
                    refusal(*code, reason);
                    crate::rest::retry::MAX_ATTEMPTS
                        as usize
                ]);
            let connection = anonymous_connection_at(&endpoint);
            let failure = discover_metadata(&connection, depth, FOREIGN, Some("dataset"), None)
                .err()
                .expect("a refused table listing is reported");
            assert_eq!(failure.status, *status, "{depth:?} {reason}");
            assert_message(&failure, &["other-project.dataset", reason]);
            let requests = server.stop();
            assert!(!requests.is_empty());
            assert!(
                requests
                    .iter()
                    .all(|request| request.path().contains("/datasets/dataset")),
                "{depth:?} {reason}"
            );
        }
    }
}

#[test]
fn the_current_project_is_not_probed() {
    let (endpoint, requests) = capture_requests(Vec::new());
    let connection = anonymous_connection_at(&endpoint);
    for filter in [None, Some("test-project"), Some("test-%")] {
        let batch = only_batch(connection.get_objects(ObjectDepth::Catalogs, filter, None, None, None, None));
        assert_eq!(string_at(batch.column(0), 0), "test-project");
    }
    assert!(!connection.context.state.initialized_clients().metadata);
    assert!(requests.join().unwrap().is_empty());
}

#[test]
fn a_foreign_catalog_probe_can_be_cancelled() {
    use std::sync::mpsc;
    use std::time::Duration;

    use crate::test_support::http::capture_requests_gated;

    let (seen, received) = mpsc::channel();
    let (release, released) = mpsc::channel();
    let (endpoint, requests) = capture_requests_gated(vec![(200, json!({}))], move || {
        seen.send(()).unwrap();
        released.recv().unwrap();
        false
    });
    let connection = anonymous_connection_at(&endpoint);
    let cancel = connection.get_cancel_handle();
    let (finished, result) = mpsc::channel();
    let worker = thread::spawn(move || {
        finished
            .send(discover_metadata(
                &connection,
                Some(ObjectDepth::Catalogs),
                FOREIGN,
                None,
                None,
            ))
            .unwrap();
    });
    received.recv_timeout(Duration::from_secs(10)).unwrap();
    cancel.try_cancel().unwrap();
    let result = result.recv_timeout(Duration::from_secs(10));
    release.send(()).unwrap();
    let failure = result.unwrap().err().expect("metadata lookup must be cancelled");
    assert_eq!(failure.status, Status::Cancelled);
    worker.join().unwrap();
    requests.served(1);
}

/// BigQuery rejects malformed project spellings with 400. An exact catalog filter still matches
/// nothing, as the ADBC validation suite requires for "this catalog does not exist".
#[test]
fn an_invalid_project_id_lists_nothing() {
    for (catalog, encoded_catalog) in [
        ("Nope", "Nope"),
        ("this catalog does not exist", "this%20catalog%20does%20not%20exist"),
    ] {
        let rejection = json!({"error": {
            "code": 400,
            "errors": [{
                "reason": "invalid",
                "message": format!("Invalid project ID '{catalog}'.")
            }]
        }});
        // Each call's dataset listing, then the probe that tells a malformed project from a
        // failed listing.
        let (endpoint, requests) = capture_requests(vec![(400, rejection); 4]);
        let connection = anonymous_connection_at(&endpoint);
        let objects = connection.get_objects(ObjectDepth::All, Some(catalog), None, None, None, None);
        assert_eq!(only_batch(objects).num_rows(), 0, "{catalog}");
        let statistics = connection.get_statistics(Some(catalog), None, None, false);
        assert_eq!(only_batch(statistics).num_rows(), 0, "{catalog}");
        let requests = requests.served(4);
        for (request, page_size) in requests.iter().zip([1000, 1, 1000, 1]) {
            assert!(
                request.path().starts_with(&format!(
                    "/bigquery/v2/projects/{encoded_catalog}/datasets?maxResults={page_size}&"
                )),
                "{}",
                request.path()
            );
        }
    }
}

/// adbc.h calls the table-type filter values "table types [that] can be fetched from
/// GetTableTypes", and dbt cannot list relations of an unknown type.
///
/// Checked on returned rows, not on `reported_table_type` alone, because the `tables.list` entry
/// and the `tables.get` description each carry their own `type`. The type filter is checked too,
/// since it runs on the normalized type.
#[test]
fn objects_report_advertised_table_types() {
    use crate::connection::info::TABLE_TYPES;

    for depth in [ObjectDepth::Tables, ObjectDepth::Columns, ObjectDepth::All] {
        for (reported, expected) in [
            ("", "TABLE"),
            ("TABLE", "TABLE"),
            ("VIEW", "VIEW"),
            ("EXTERNAL", "EXTERNAL"),
            ("MATERIALIZED_VIEW", "MATERIALIZED VIEW"),
            ("SNAPSHOT", "SNAPSHOT"),
            // The sixth type the REST API has not grown yet; `Table.type` is a free-form
            // string in the discovery document, not an enum.
            ("SEMANTIC_VIEW", "TABLE"),
        ] {
            let mut described = described_table();
            described["type"] = json!(reported);
            let mut listed = listed_table("events");
            listed["type"] = json!(reported);

            // Both routes to a table row: the dataset listing, and the exact-name `tables.get`
            // that skips it.
            for exact in [false, true] {
                let mut responses = if exact {
                    Vec::new()
                } else {
                    vec![(200, json!({"tables": [listed.clone()]}))]
                };
                if exact || depth != ObjectDepth::Tables {
                    responses.push((200, described.clone()));
                }
                let expected_requests = responses.len();
                let (endpoint, requests) = capture_requests(responses);
                let connection = anonymous_connection_at(&endpoint);

                let batch = objects_batch(
                    &connection,
                    depth,
                    Some("dataset"),
                    exact.then_some("events"),
                    Some(vec![expected]),
                );
                let tables = child_structs(child_structs(batch.column(1)).column(1));
                let context = format!("{depth:?} {reported:?} exact={exact}");
                assert_eq!(tables.len(), 1, "{context}");
                let row_type = string_at(tables.column(1), 0);
                assert_eq!(row_type, expected, "{context}");
                assert!(
                    TABLE_TYPES.contains(&row_type),
                    "{context}: {row_type:?} is not advertised by GetTableTypes"
                );
                assert_eq!(requests.join().unwrap().len(), expected_requests, "{context}");
            }
        }
    }
}

/// A type filter may name a table as `INFORMATION_SCHEMA.TABLES` does, and a materialized view in
/// the REST spelling that earlier releases reported. Rows still carry the advertised spelling.
#[test]
fn objects_filter_by_other_table_type_spellings() {
    let mut materialized = listed_table("summary");
    materialized["type"] = json!("MATERIALIZED_VIEW");
    let listing = json!({"tables": [listed_table("events"), materialized]});
    for (filter, expected) in [
        (vec!["MATERIALIZED_VIEW"], vec![("summary", "MATERIALIZED VIEW")]),
        (vec!["MATERIALIZED VIEW"], vec![("summary", "MATERIALIZED VIEW")]),
        (vec!["BASE TABLE"], vec![("events", "TABLE")]),
        (
            vec!["BASE TABLE", "MATERIALIZED_VIEW"],
            vec![("events", "TABLE"), ("summary", "MATERIALIZED VIEW")],
        ),
    ] {
        let (endpoint, requests) = capture_requests(vec![(200, listing.clone())]);
        let connection = anonymous_connection_at(&endpoint);
        let batch = objects_batch(
            &connection,
            ObjectDepth::Tables,
            Some("dataset"),
            None,
            Some(filter.clone()),
        );
        let tables = child_structs(child_structs(batch.column(1)).column(1));
        let rows: Vec<_> = strings(tables.column(0))
            .into_iter()
            .zip(strings(tables.column(1)))
            .collect();
        assert_eq!(rows, expected, "{filter:?}");
        assert_eq!(requests.join().unwrap().len(), 1, "{filter:?}");
    }
}

/// `xdbc_type_name` spells a column's type as `get_table_schema`'s `BIGQUERY:type` does. The
/// REST spelling (`INTEGER`, `FLOAT`, `BOOLEAN`, `RECORD`) is not GoogleSQL and drops
/// repeatedness, which no other `COLUMN_SCHEMA` field carries.
#[test]
fn xdbc_type_names_match_get_table_schema() {
    let schema = json!({"fields": [
        {"name": "count", "type": "INTEGER"},
        {"name": "ratio", "type": "FLOAT"},
        {"name": "flag", "type": "BOOLEAN"},
        {"name": "nested", "type": "RECORD", "fields": [{"name": "inner", "type": "INTEGER"}]},
        {"name": "tags", "type": "STRING", "mode": "REPEATED"},
        {"name": "label", "type": "STRING"},
    ]});
    let described = json!({"type": "TABLE", "schema": schema});
    let (endpoint, requests) = capture_requests(vec![
        // get_objects: one exact `tables.get`, then get_table_schema's own.
        (200, described.clone()),
        (200, described),
    ]);
    let connection = anonymous_connection_at(&endpoint);

    let batch = objects_batch(&connection, ObjectDepth::Columns, Some("dataset"), Some("events"), None);
    let columns = child_structs(child_structs(child_structs(batch.column(1)).column(1)).column(2));
    let reported = strings(columns.column(4));
    assert_eq!(
        reported,
        [
            "INT64",
            "FLOAT64",
            "BOOL",
            "STRUCT<`inner` INT64>",
            "ARRAY<STRING>",
            "STRING",
        ]
    );

    let arrow = connection.get_table_schema(None, Some("dataset"), "events").unwrap();
    for (index, field) in arrow.fields().iter().enumerate() {
        assert_eq!(
            field.metadata().get(crate::metadata::TYPE),
            Some(&reported[index].to_owned()),
            "{} disagrees between get_objects and get_table_schema",
            field.name()
        );
    }
    requests.served(2);
}

/// A column of a type the driver cannot convert keeps its REST spelling rather than failing the
/// listing, since `get_objects` has no per-object failure; `get_table_schema` refuses the table.
/// The table's other columns keep their GoogleSQL spellings.
#[test]
fn an_unknown_column_type_keeps_its_rest_name() {
    let described = json!({
        "type": "TABLE",
        "schema": {"fields": [
            {"name": "count", "type": "INTEGER"},
            {"name": "mystery", "type": "FOREIGN"},
        ]}
    });
    let (endpoint, requests) = capture_requests(vec![(200, described.clone()), (200, described)]);
    let connection = anonymous_connection_at(&endpoint);

    let batch = objects_batch(&connection, ObjectDepth::Columns, Some("dataset"), Some("events"), None);
    let columns = child_structs(child_structs(child_structs(batch.column(1)).column(1)).column(2));
    assert_eq!(strings(columns.column(4)), ["INT64", "FOREIGN"]);

    let failure = connection
        .get_table_schema(None, Some("dataset"), "events")
        .unwrap_err();
    assert_eq!(failure.status, Status::NotImplemented);
    requests.served(2);
}
