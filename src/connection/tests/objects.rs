//! `get_objects`: what each depth and filter requests, the names and types it reports, and which
//! catalogs it lists.

use super::*;
use crate::options::BigQueryConnectionOption;
use crate::test_support::options::set_option;

/// The partial-response selector that asks `tables.get` and `tables.list` for the names BigQuery
/// resolved, percent-encoded as in a request path.
const TABLE_REFERENCE_FIELDS: &str = "tableReference%28datasetId%2CtableId%29";

/// The option changes constraint discovery only at table depth, including exact lookups. An exact
/// table proves its dataset exists, so no dataset request goes out.
#[test]
fn table_depth_describes_tables_only_on_request() {
    let mut table = described_table();
    table["tableConstraints"] = json!({"primaryKey": {"columns": ["id"]}});
    let tables = json!({"tables": [listed_table("events"), listed_table("excluded")]});
    for (depth, skip, described) in [
        (ObjectDepth::Tables, true, None),
        (ObjectDepth::Tables, false, Some("tableConstraints%2C")),
        (ObjectDepth::Columns, true, Some("schema%2CtableConstraints%2C")),
        (ObjectDepth::All, false, Some("schema%2CtableConstraints%2C")),
    ] {
        for (table_name, mut responses) in [("events", Vec::new()), ("events%", vec![ok(tables.clone())])] {
            let requests_table = responses.is_empty() || described.is_some();
            if requests_table {
                responses.push(ok(table.clone()));
            }
            let (batch, paths) = answering(responses, |connection| {
                set_option(connection, BigQueryConnectionOption::GetObjectsSkipTableMetadata, skip);
                let table_types = Some(vec!["TABLE"]);
                objects_batch(connection, depth, Some("dataset"), Some(table_name), table_types)
            });
            assert_eq!(outline(&batch), "test-project[dataset[events]]");
            let tables = listed_tables(&batch);
            assert_eq!(list(tables.column(2)).is_null(0), depth == ObjectDepth::Tables);
            assert_eq!(list(tables.column(3)).is_null(0), described.is_none());
            if described.is_some() {
                assert_eq!(strings(child_structs(tables.column(3)).column(1)), ["PRIMARY KEY"]);
            }
            if requests_table {
                let fields = format!("{}{TABLE_REFERENCE_FIELDS}%2Ctype", described.unwrap_or_default());
                let lookup = format!("test-project/datasets/dataset/tables/events?view=BASIC&fields={fields}");
                assert_eq!(paths.last(), Some(&lookup));
            }
        }
    }
}

#[test]
fn a_described_table_type_supersedes_its_listing_type() {
    let mut view = described_table();
    view["type"] = json!("VIEW");
    for (depth, table_types, expected) in [
        (Some(ObjectDepth::Columns), None, "test-project[dataset[events]]"),
        (
            Some(ObjectDepth::Columns),
            Some(vec!["TABLE"]),
            "test-project[dataset[]]",
        ),
        (None, None, "test-project[dataset[]]"),
    ] {
        let responses = vec![ok(json!({"tables": [listed_table("events")]})), ok(view.clone())];
        let (batch, _) = answering(responses, |connection| match depth {
            Some(depth) => objects_batch(connection, depth, Some("dataset"), None, table_types),
            None => only_batch(connection.get_statistics(None, Some("dataset"), None, false)),
        });
        assert_eq!(outline(&batch), expected);
        if expected.contains("events") {
            assert_eq!(strings(listed_tables(&batch).column(1)), ["VIEW"]);
        }
    }
}

/// What a dataset created with `isCaseInsensitive` answers any request for `DATASET.EVENTS` with:
/// the names it was created with. Every resource and listing is in the one document.
fn resolved() -> (u16, serde_json::Value) {
    let table_reference = json!({"projectId": "test-project", "datasetId": "dataset", "tableId": "events"});
    let mut answer = described_table();
    answer["numRows"] = json!("42");
    answer["tableReference"] = table_reference.clone();
    answer["tables"] = json!([{"tableReference": table_reference, "type": "TABLE"}]);
    answer["datasetReference"] = dataset("dataset")["datasetReference"].clone();
    answer["datasets"] = json!([dataset("dataset")]);
    ok(answer)
}

/// Listings report the names BigQuery resolved an exact filter to. They come with the tables of a
/// dataset, and from `datasets.get` only if there are none. An answer without them leaves the filter's
/// spelling.
#[test]
fn an_exact_lookup_reports_resolved_names() {
    let (named, unnamed) = (resolved(), ok(json!({"type": "TABLE", "numRows": "42"})));
    let missing = (404, not_found_response());
    let (schemas, tables) = (Some(ObjectDepth::Schemas), Some(ObjectDepth::Tables));
    let (dataset, listed_tables, exact) = ("/DATASET?", "/DATASET/tables?", "/DATASET/tables/EVENTS?");
    for (depth, filter, answers, expected, last_request) in [
        (schemas, "DATASET.", vec![&named], "dataset", dataset),
        (schemas, "DATASET.", vec![&unnamed], "DATASET", dataset),
        (tables, "DATASET.EVENTS", vec![&named], "dataset[events]", exact),
        (tables, "DATASET.EVENTS", vec![&unnamed], "DATASET[EVENTS]", exact),
        (None, "DATASET.EVENTS", vec![&named], "dataset[events]", exact),
        (None, "DATASET.EVENTS", vec![&unnamed], "DATASET[EVENTS]", exact),
        (tables, "DATASET.EVENTS", vec![&missing, &named], "dataset[]", dataset),
        (tables, "DATASET.ev%", vec![&named], "dataset[events]", listed_tables),
        (tables, "DATASET.ev%", vec![&unnamed, &named], "dataset[]", dataset),
        (
            tables,
            "data%.EVENTS",
            vec![&named, &named],
            "dataset[events]",
            "/dataset/tables/EVENTS?",
        ),
    ] {
        let (listed, paths) = answering(answers.into_iter().cloned().collect(), |connection| {
            let (db_schema, table_name) = filter.split_once('.').unwrap();
            listing(connection, depth, None, Some(db_schema), Some(table_name))
        });
        assert_eq!(listed, format!("test-project[{expected}]"), "{filter}");
        let path = paths.last().unwrap();
        assert!(
            path.starts_with(&format!("test-project/datasets{last_request}")),
            "{path}"
        );
    }

    // A table that the type filter excludes still names its dataset.
    let (batch, _) = answering(vec![named], |connection| {
        let (dataset, table) = (Some("DATASET"), Some("EVENTS"));
        objects_batch(connection, ObjectDepth::Tables, dataset, table, Some(vec!["VIEW"]))
    });
    assert_eq!(outline(&batch), "test-project[dataset[]]");
}

/// A URL parser resolves `.` and `..` away, so `tables.get` for `..` would describe the dataset as a
/// table. Such a name is matched against a listing instead, and `get_table_schema` refuses it.
#[test]
fn a_dot_segment_name_is_never_requested() {
    for (db_schema, table_name, expected, request) in [
        ("dataset", "..", "test-project[dataset[]]", "/dataset/tables?"),
        ("dataset", ".", "test-project[dataset[]]", "/dataset/tables?"),
        ("..", "events", "test-project[]", "?"),
    ] {
        let ((listed, described), paths) = answering(vec![resolved()], |connection| {
            let depth = Some(ObjectDepth::Tables);
            (
                listing(connection, depth, None, Some(db_schema), Some(table_name)),
                connection.get_table_schema(None, Some(db_schema), table_name),
            )
        });
        assert_eq!(listed, expected);
        let path = &paths[0];
        assert!(path.starts_with(&format!("test-project/datasets{request}")), "{path}");
        assert_failure(&described.unwrap_err(), Status::InvalidArguments, &["\"..\""]);
    }
}

/// A filter that can match no table asks only whether its dataset exists. `tables.get` resolves a
/// partition (`$`) or snapshot (`@`) decorator to a description of the table (verified live, also for
/// a partition without rows), but a table ID can contain neither.
#[test]
fn unmatched_filters_send_few_requests() {
    let lookup = "test-project/datasets/dataset?fields=datasetReference%28datasetId%29".to_owned();
    let tables = format!(
        "test-project/datasets/dataset/tables?maxResults=1000&\
         fields=nextPageToken%2Ctables%28{TABLE_REFERENCE_FIELDS}%2Ctype%29"
    );
    let none = Some(Vec::new());
    for (db_schema, table_name, table_types, expected, requests) in [
        ("", "events", None, "", vec![]),
        ("dataset", "events", none, "dataset[]", vec![&lookup]),
        ("dataset", "", None, "dataset[]", vec![&lookup]),
        ("dataset", "events$20260101", None, "dataset[]", vec![&lookup]),
        ("dataset", "events@0", None, "dataset[]", vec![&lookup]),
        ("dataset", "event%", None, "dataset[]", vec![&tables, &lookup]),
    ] {
        let (batch, paths) = answering(vec![ok(json!({})); requests.len()], |connection| {
            let (dataset, table) = (Some(db_schema), Some(table_name));
            objects_batch(connection, ObjectDepth::Tables, dataset, table, table_types)
        });
        assert_eq!(outline(&batch), format!("test-project[{expected}]"), "{table_name}");
        assert_eq!(paths.iter().collect::<Vec<_>>(), requests, "{table_name}");
    }
}

/// `tables.list` answers 400 `invalid` for what cannot be a dataset ID (verified live: `a b` and
/// `sq_scratch@0`), where `datasets.get` answers 404. Neither names a dataset.
#[test]
fn an_invalid_dataset_id_matches_no_dataset() {
    let invalid = (400, error_body("invalid", "Invalid dataset ID \"a b\"."));
    let (listed, paths) = answering(vec![invalid], |connection| {
        listing(connection, Some(ObjectDepth::Tables), None, Some("a b"), None)
    });
    assert_eq!(listed, "test-project[]");
    assert!(paths[0].starts_with("test-project/datasets/a%20b/tables?"));
}

/// Depth truncation nulls the level below the requested one (adbc.h) and keeps every level
/// above, and no request goes out for an unreported level.
#[test]
fn each_object_depth_stops_at_its_level() {
    for (depth, requests, expected) in [
        (ObjectDepth::Catalogs, 0, "test-project"),
        (ObjectDepth::Schemas, 1, "test-project[dataset]"),
        (ObjectDepth::Tables, 2, "test-project[dataset[events]]"),
        (ObjectDepth::Columns, 3, "test-project[dataset[events]]"),
        (ObjectDepth::All, 3, "test-project[dataset[events]]"),
    ] {
        let (listed, _) = answering(vec![resolved(); requests], |connection| {
            listing(connection, Some(depth), None, None, None)
        });
        assert_eq!(listed, expected, "{depth:?}");
    }
}

/// Listing the visible projects would need the Resource Manager API, so without an exact name only
/// the current one is considered. It is not asked about, and with no match nothing is.
#[test]
fn a_catalog_pattern_matches_only_the_current_project() {
    let catalogs = Some(ObjectDepth::Catalogs);
    for (project, depth, catalog, expected) in [
        (Some("test-project"), catalogs, Some("test-project"), "test-project"),
        (Some("test-project"), catalogs, Some("test-%"), "test-project"),
        (Some("test-project"), catalogs, Some("other%project"), ""),
        (Some("test-project"), Some(ObjectDepth::All), Some("other%project"), ""),
        (None, catalogs, None, ""),
        (None, None, None, ""),
    ] {
        let (listed, _) = answering_with_defaults((project, None), Vec::new(), |connection| {
            listing(connection, depth, catalog, None, None)
        });
        assert_eq!(listed, expected, "{catalog:?}");
    }
}

const OTHER: &str = "other-project";
const DATASET: Option<&str> = Some("dataset");
/// The request that tells whether [`OTHER`] exists.
const PROBE: &str = "other-project/datasets?maxResults=1&";

/// An exact catalog filter lists any project, even without one of the connection's own. Refusing
/// would cost dbt 2.0 a billed `INFORMATION_SCHEMA.TABLES` query per schema. A dataset listing, or any
/// dataset found, proves that the project exists, so no other request does.
#[test]
fn an_exactly_named_foreign_catalog_is_listed() {
    let (schemas, tables) = (Some(ObjectDepth::Schemas), Some(ObjectDepth::Tables));
    for project in [Some("test-project"), None] {
        for (catalog, depth, db_schema, table_name, answer, expected) in [
            ("example.com:project", schemas, None, None, resolved(), "dataset"),
            ("123456789012", schemas, None, None, ok(json!({})), ""),
            (OTHER, tables, DATASET, None, resolved(), "dataset[events]"),
            (OTHER, None, DATASET, Some("events"), resolved(), "dataset[events]"),
        ] {
            let (listed, paths) = answering_with_defaults((project, None), vec![answer], |connection| {
                listing(connection, depth, Some(catalog), db_schema, table_name)
            });
            assert_eq!(listed, format!("{catalog}[{expected}]"));
            let datasets = format!("{}/datasets", catalog.replace(':', "%3A"));
            assert!(
                paths[0].starts_with(&datasets) && !paths[0].starts_with(PROBE),
                "{paths:?}"
            );
        }
    }
}

/// BigQuery answers every lookup in a missing project with 404. A walk that found nothing therefore
/// ends with a probe that tells a missing project from an empty one, as catalog depth starts with.
#[test]
fn a_foreign_catalog_is_listed_only_if_it_exists() {
    let missing = || (404, not_found_response());
    let (catalogs, schemas) = (Some(ObjectDepth::Catalogs), Some(ObjectDepth::Schemas));
    let (tables, all) = (Some(ObjectDepth::Tables), Some(ObjectDepth::All));
    for (depth, db_schema, table_name, lookups, empty) in [
        (catalogs, None, None, 0, Some("other-project")),
        // Listing the datasets of an empty project succeeds, which needs no probe.
        (schemas, None, None, 1, None),
        (None, None, None, 1, None),
        (schemas, DATASET, None, 1, Some("other-project[]")),
        (tables, DATASET, None, 1, Some("other-project[]")),
        (all, DATASET, Some("events"), 2, Some("other-project[]")),
        (None, DATASET, Some("events"), 2, Some("other-project[]")),
    ] {
        let found = empty.map(|empty| (ok(json!({})), empty));
        for (probed, expected) in [Some((missing(), "")), found].into_iter().flatten() {
            let mut responses = vec![missing(); lookups];
            responses.push(probed);
            let (listed, paths) = answering(responses, |connection| {
                listing(connection, depth, Some(OTHER), db_schema, table_name)
            });
            assert_eq!(listed, expected, "{depth:?}");
            assert!(paths[lookups].starts_with(PROBE), "{paths:?}");
        }
    }
}

/// A failure that leaves open whether the project exists is reported: the probe's, or one of the walk
/// that cannot mean a missing project, after which there is no probe.
#[test]
fn a_foreign_catalog_probe_reports_service_errors() {
    let probe = ("catalog filter other-project", PROBE);
    let walk = ("other-project.dataset", "other-project/datasets/dataset");
    let (catalogs, all) = (Some(ObjectDepth::Catalogs), Some(ObjectDepth::All));
    for (depth, missing, (context, path), (code, reason, status)) in [
        (catalogs, 0, probe, (400, "invalid", Status::InvalidArguments)),
        (catalogs, 0, probe, (403, "accessDenied", Status::Unauthorized)),
        (all, 1, probe, (500, "backendError", Status::IO)),
        (None, 1, probe, (403, "accessDenied", Status::Unauthorized)),
        (all, 0, walk, (500, "backendError", Status::IO)),
        (None, 0, walk, (403, "accessDenied", Status::Unauthorized)),
    ] {
        // One answer per attempt the retry policy can make; a final failure is answered once.
        let mut responses = vec![(404, not_found_response()); missing];
        let refusal = (code, error_body(reason, "Refused"));
        responses.extend(vec![refusal; crate::rest::retry::MAX_ATTEMPTS as usize]);
        let (failure, paths) = asking(capture_requests(responses), |connection| {
            discover_metadata(connection, depth, Some(OTHER), DATASET, None).err()
        });
        assert_failure(&failure.unwrap(), status, &[context, reason]);
        assert!(paths.len() > missing);
        assert!(
            paths[missing..].iter().all(|asked| asked.starts_with(path)),
            "{paths:?}"
        );
    }
}

/// BigQuery answers 400 for a malformed project ID. Such a catalog does not exist, as the ADBC
/// validation suite requires, which the probe tells from a dataset listing that failed otherwise.
#[test]
fn an_invalid_project_id_lists_nothing() {
    let rejection = (400, error_body("invalid", "Invalid project ID 'no such catalog'."));
    for depth in [Some(ObjectDepth::All), None] {
        let (listed, paths) = answering(vec![rejection.clone(); 2], |connection| {
            listing(connection, depth, Some("no such catalog"), None, None)
        });
        assert_eq!(listed, "");
        for (path, page_size) in paths.iter().zip([1000, 1]) {
            let prefix = format!("no%20such%20catalog/datasets?maxResults={page_size}&");
            assert!(path.starts_with(&prefix), "{path}");
        }
    }
}

/// adbc.h calls the table-type filter values "table types [that] can be fetched from
/// GetTableTypes". A `tables.list` entry and a `tables.get` description each carry a `type`, and
/// the filter runs on what is reported. It may also name a table as `INFORMATION_SCHEMA.TABLES`
/// does, and a materialized view in the REST spelling that earlier releases reported.
#[test]
fn objects_report_and_filter_advertised_table_types() {
    let of_type = |mut table: serde_json::Value, table_type: &str| {
        table["type"] = json!(table_type);
        table
    };
    let reported = |answer, depth, table_name: Option<&str>, table_type: Option<&str>| {
        let (batch, _) = answering(vec![ok(answer)], |connection| {
            let table_types = table_type.map(|table_type| vec!["EXTERNAL", table_type]);
            objects_batch(connection, depth, Some("dataset"), table_name, table_types)
        });
        strings(listed_tables(&batch).column(1)).join(", ")
    };
    let tables = json!({"tables": [
        of_type(listed_table("events"), "TABLE"),
        of_type(listed_table("summary"), "MATERIALIZED_VIEW"),
        of_type(listed_table("unknown"), "SEMANTIC_VIEW"),
    ]});
    for (filter, expected) in [
        (None, "TABLE, MATERIALIZED VIEW, TABLE"),
        (Some("MATERIALIZED_VIEW"), "MATERIALIZED VIEW"),
        (Some("MATERIALIZED VIEW"), "MATERIALIZED VIEW"),
        (Some("BASE TABLE"), "TABLE, TABLE"),
        (Some("VIEW"), ""),
    ] {
        let types = reported(tables.clone(), ObjectDepth::Tables, None, filter);
        assert_eq!(types, expected, "{filter:?}");
    }
    for (rest_type, filter, expected) in [
        ("MATERIALIZED_VIEW", "MATERIALIZED VIEW", "MATERIALIZED VIEW"),
        ("SEMANTIC_VIEW", "BASE TABLE", "TABLE"),
    ] {
        for depth in [ObjectDepth::Tables, ObjectDepth::All] {
            let table = of_type(described_table(), rest_type);
            let types = reported(table, depth, Some("events"), Some(filter));
            assert_eq!(types, expected, "{depth:?}");
        }
    }
}

/// `xdbc_type_name` is a column's GoogleSQL type, as in `get_table_schema`. Unlike there, a type the
/// driver cannot convert keeps its REST name rather than failing every other object's listing.
#[test]
fn xdbc_type_names_are_googlesql_types() {
    let fields = json!([
        {"name": "count", "type": "INTEGER"},
        {"name": "nested", "type": "RECORD", "fields": [{"name": "inner", "type": "FLOAT"}]},
        {"name": "tags", "type": "STRING", "mode": "REPEATED"},
        {"name": "mystery", "type": "FOREIGN"}
    ]);
    let described = ok(json!({"type": "TABLE", "schema": {"fields": fields}}));
    let ((batch, schema), _) = answering(vec![described; 2], |connection| {
        (
            objects_batch(connection, ObjectDepth::Columns, Some("dataset"), Some("events"), None),
            connection.get_table_schema(None, Some("dataset"), "events"),
        )
    });
    let columns = child_structs(listed_tables(&batch).column(2));
    assert_eq!(
        strings(columns.column(4)),
        ["INT64", "STRUCT<`inner` FLOAT64>", "ARRAY<STRING>", "FOREIGN"]
    );
    assert_eq!(schema.unwrap_err().status, Status::NotImplemented);
}
