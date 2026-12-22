//! `objects.rs`: `get_objects` depth truncation, the exact-lookup fast paths, the column filter,
//! and what an unmatched catalog answers.

use super::*;
use crate::options::BigQueryConnectionOption;
use crate::test_support::options::set_option;

/// The option changes constraint discovery only at table depth, including exact lookups. An exact
/// table proves its dataset exists, so no dataset request goes out.
#[test]
fn table_depth_describes_tables_only_on_request() {
    for (depth, skip, described) in [
        (ObjectDepth::Tables, "true", None),
        (ObjectDepth::Tables, "false", Some("tableConstraints%2C")),
        (ObjectDepth::Columns, "true", Some("schema%2CtableConstraints%2C")),
        (ObjectDepth::All, "false", Some("schema%2CtableConstraints%2C")),
    ] {
        for exact in [true, false] {
            let mut responses = Vec::new();
            if !exact {
                responses.push(ok(
                    json!({"tables": [listed_table("events"), listed_table("excluded")]}),
                ));
            }
            if exact || described.is_some() {
                let mut table = described_table();
                table["tableConstraints"] = json!({"primaryKey": {"columns": ["id"]}});
                responses.push(ok(table));
            }
            let table_name = if exact { "events" } else { "events%" };
            let (batch, paths) = answering(responses, |connection| {
                set_option(connection, BigQueryConnectionOption::GetObjectsSkipTableMetadata, skip);
                objects_batch(
                    connection,
                    depth,
                    Some("dataset"),
                    Some(table_name),
                    Some(vec!["TABLE"]),
                )
            });
            assert_eq!(outline(&batch), "test-project[dataset[events]]");
            let tables = listed_tables(&batch);
            assert_eq!(list(tables.column(2)).is_null(0), depth == ObjectDepth::Tables);
            assert_eq!(list(tables.column(3)).is_null(0), described.is_none());
            if described.is_some() {
                assert_eq!(strings(child_structs(tables.column(3)).column(1)), ["PRIMARY KEY"]);
            }
            if exact || described.is_some() {
                let path = paths.last().unwrap();
                assert!(
                    path.starts_with("test-project/datasets/dataset/tables/events?"),
                    "{path}"
                );
                let described = described.unwrap_or_default();
                let fields = format!("view=BASIC&fields={described}{TABLE_REFERENCE_FIELDS}%2Ctype");
                assert!(path.ends_with(&fields), "{path}");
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

/// The partial-response selector that asks `tables.get` and `tables.list` for the names BigQuery
/// resolved, percent-encoded as in a request path.
const TABLE_REFERENCE_FIELDS: &str = "tableReference%28datasetId%2CtableId%29";

/// The `datasets.get` that tells whether `dataset` exists, and how BigQuery spells it.
fn dataset_lookup(dataset: &str) -> String {
    format!("test-project/datasets/{dataset}?fields=datasetReference%28datasetId%29")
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

/// In a case-insensitive dataset BigQuery resolves `DATASET.EVENTS` to `dataset.events`. Both
/// listings report the resolved names, not the filters' spelling, at every depth that reports
/// names, and each lookup asks for the reference that carries them. A response without one leaves
/// the filter's spelling.
#[test]
fn an_exact_lookup_reports_resolved_names() {
    let schemas = Some(ObjectDepth::Schemas);
    for (answer, expected) in [(resolved(), "dataset"), (ok(json!({})), "DATASET")] {
        let (listed, paths) = answering(vec![answer], |c| listing(c, schemas, None, Some("DATASET"), None));
        assert_eq!(listed, format!("test-project[{expected}]"));
        assert_eq!(paths, [dataset_lookup("DATASET")]);
    }

    // Each view a table is described with, two of them at table depth.
    for (depth, skip_table_metadata) in [
        (Some(ObjectDepth::Tables), "true"),
        (Some(ObjectDepth::Tables), "false"),
        (Some(ObjectDepth::Columns), "true"),
        (Some(ObjectDepth::All), "true"),
        (None, "true"),
    ] {
        for (answer, expected) in [
            (resolved(), "test-project[dataset[events]]"),
            (
                ok(json!({"type": "TABLE", "numRows": "42"})),
                "test-project[DATASET[EVENTS]]",
            ),
        ] {
            let (listed, paths) = answering(vec![answer], |connection| {
                let option = BigQueryConnectionOption::GetObjectsSkipTableMetadata;
                set_option(connection, option, skip_table_metadata);
                listing(connection, depth, None, Some("DATASET"), Some("EVENTS"))
            });
            assert_eq!(listed, expected, "{depth:?} skip={skip_table_metadata}");
            let path = &paths[0];
            assert!(path.contains("/datasets/DATASET/tables/EVENTS?"), "{path}");
            assert!(path.contains(TABLE_REFERENCE_FIELDS), "{path}");
        }
    }

    // A table the type filter excludes still names its dataset.
    let (batch, _) = answering(vec![resolved()], |connection| {
        let (dataset, table) = (Some("DATASET"), Some("EVENTS"));
        objects_batch(connection, ObjectDepth::Tables, dataset, table, Some(vec!["VIEW"]))
    });
    assert_eq!(outline(&batch), "test-project[dataset[]]");
}

/// An exact table filter is looked up in each listed dataset, and reports the name BigQuery
/// resolved it to there.
#[test]
fn an_exact_table_in_a_listed_dataset_is_resolved() {
    for depth in [Some(ObjectDepth::Tables), Some(ObjectDepth::Columns), None] {
        let (listed, paths) = answering(vec![resolved(); 2], |connection| {
            listing(connection, depth, None, Some("data%"), Some("EVENTS"))
        });
        assert_eq!(listed, "test-project[dataset[events]]", "{depth:?}");
        assert!(paths[1].contains("/datasets/dataset/tables/EVENTS?"), "{}", paths[1]);
        assert!(paths[1].contains(TABLE_REFERENCE_FIELDS), "{}", paths[1]);
    }
}

/// An exact dataset filter at table depth is answered by the dataset's tables: their references
/// name the dataset as BigQuery resolved it. When no table answers, because the dataset is empty
/// or the exact table is missing, `datasets.get` names it instead.
#[test]
fn an_exact_dataset_reports_its_resolved_name() {
    for depth in [Some(ObjectDepth::Tables), None] {
        // Statistics describe each listed table.
        let requests = if depth.is_none() { 2 } else { 1 };
        let (listed, paths) = answering(vec![resolved(); requests], |connection| {
            listing(connection, depth, None, Some("DATASET"), Some("ev%"))
        });
        assert_eq!(listed, "test-project[dataset[events]]", "{depth:?}");
        assert!(
            paths[0].starts_with("test-project/datasets/DATASET/tables?"),
            "{}",
            paths[0]
        );
        assert!(paths[0].contains(TABLE_REFERENCE_FIELDS), "{}", paths[0]);

        for (table_name, answer) in [("ev%", ok(json!({}))), ("EVENTS", (404, not_found_response()))] {
            let (listed, paths) = answering(vec![answer, resolved()], |connection| {
                listing(connection, depth, None, Some("DATASET"), Some(table_name))
            });
            assert_eq!(listed, "test-project[dataset[]]", "{depth:?} {table_name}");
            assert_eq!(paths[1], dataset_lookup("DATASET"));
        }
    }
}

/// A caller-supplied name that spells a URL dot segment is never asked for directly.
///
/// URL parsing resolves `.` and `..` segments away, so `tables.get` for `..` would describe the
/// dataset as a table. Such a name takes the listing path, where it matches nothing. A table to
/// describe is named outright, so there it is refused before any request goes out.
#[test]
fn a_dot_segment_name_is_never_requested() {
    for (db_schema, table_name, expected) in [
        ("dataset", "..", "test-project[dataset[]]"),
        ("dataset", ".", "test-project[dataset[]]"),
        ("..", "events", "test-project[]"),
    ] {
        let (listed, paths) = answering(vec![resolved()], |connection| {
            let depth = Some(ObjectDepth::Tables);
            listing(connection, depth, None, Some(db_schema), Some(table_name))
        });
        assert_eq!(listed, expected);
        assert!(
            !paths[0].contains("/tables/") && !paths[0].contains(".."),
            "{}",
            paths[0]
        );

        let (described, _) = answering(Vec::new(), |connection| {
            connection.get_table_schema(None, Some(db_schema), table_name)
        });
        assert_failure(&described.unwrap_err(), Status::InvalidArguments, &["\"..\""]);
    }
}

/// Only BigQuery's `invalid` reason says a name cannot be a table ID. Any other 400 is a request
/// the driver got wrong, which must not read as a missing table.
#[test]
fn other_bad_requests_stay_errors() {
    let malformed = error_body("invalidParameter", "Invalid field selection nonsense");
    let (result, _) = answering(vec![(400, malformed)], |connection| {
        let depth = Some(ObjectDepth::Tables);
        discover_metadata(connection, depth, None, Some("dataset"), Some("table")).err()
    });
    assert_eq!(result.unwrap().status, Status::InvalidArguments);
}

/// `tables.get` resolves a partition (`$`) or snapshot (`@`) decorator to a table description
/// (verified live, including a partition that holds no rows), but a table ID can contain neither,
/// so an exact filter carrying one matches no table, as the listing would. Only the dataset is
/// looked up.
#[test]
fn a_table_decorator_matches_no_table() {
    for depth in [Some(ObjectDepth::Tables), None] {
        for name in ["events$20260101", "events$2026", "events@0", "events@-3600000"] {
            let (listed, paths) = answering(vec![resolved()], |connection| {
                listing(connection, depth, None, Some("dataset"), Some(name))
            });
            assert_eq!(listed, "test-project[dataset[]]", "{name}");
            assert_eq!(paths, [dataset_lookup("dataset")], "{name}");
        }
    }
}

/// `tables.list` answers a name that cannot be a dataset ID with 400 `invalid` (verified live:
/// `a b` and `sq_scratch@0`), where `datasets.get` answers 404. An exact dataset filter naming one
/// matches no dataset at table depth, as it does at schema depth and with a wildcard appended.
#[test]
fn an_invalid_dataset_id_matches_no_dataset() {
    for depth in [Some(ObjectDepth::Tables), None] {
        let invalid = error_body("invalid", "Invalid dataset ID \"a b\".");
        let (listed, paths) = answering(vec![(400, invalid)], |c| listing(c, depth, None, Some("a b"), None));
        assert_eq!(listed, "test-project[]", "{depth:?}");
        assert!(paths[0].contains("/datasets/a%20b/tables"));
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
    let lookup = dataset_lookup("dataset");
    let tables = format!(
        "test-project/datasets/dataset/tables?maxResults=1000&\
         fields=nextPageToken%2Ctables%28{TABLE_REFERENCE_FIELDS}%2Ctype%29"
    );
    let (schemas, all) = (ObjectDepth::Schemas, ObjectDepth::Tables);
    for (depth, db_schema, table_name, table_types, expected, requests) in [
        (
            schemas,
            "dataset",
            "events",
            None,
            "test-project[dataset]",
            vec![&lookup],
        ),
        (
            all,
            "dataset",
            "events",
            Some(Vec::new()),
            "test-project[dataset[]]",
            vec![&lookup],
        ),
        (all, "", "events", None, "test-project[]", Vec::new()),
        (all, "dataset", "", None, "test-project[dataset[]]", vec![&lookup]),
        (
            all,
            "dataset",
            "event%",
            None,
            "test-project[dataset[]]",
            vec![&tables, &lookup],
        ),
    ] {
        let (batch, paths) = answering(vec![ok(json!({})); requests.len()], |connection| {
            objects_batch(connection, depth, Some(db_schema), Some(table_name), table_types)
        });
        assert_eq!(outline(&batch), expected, "{db_schema:?}.{table_name:?}");
        assert_eq!(
            paths.iter().collect::<Vec<_>>(),
            requests,
            "{db_schema:?}.{table_name:?}"
        );
    }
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

/// Listing visible projects would need the Resource Manager API, so with no current project, or
/// a wildcard filter that does not match it, the listing is empty rather than an error, and no
/// request is sent. A filter naming one project is the next test's case.
#[test]
fn an_unmatched_catalog_lists_nothing() {
    for (project, catalog) in [(None, None), (Some("test-project"), Some("other%project"))] {
        for depth in [
            Some(ObjectDepth::Catalogs),
            Some(ObjectDepth::Schemas),
            Some(ObjectDepth::All),
            None,
        ] {
            let (listed, paths) = asking(capture_requests(Vec::new()), project, |connection| {
                listing(connection, depth, catalog, None, None)
            });
            assert_eq!((listed.as_str(), paths.len()), ("", 0), "{depth:?}");
        }
    }
}

/// A catalog filter naming one project enumerates it, even a foreign one: `datasets.list` takes
/// the project in its URL, and refusing would cost dbt 2.0 a billed
/// `INFORMATION_SCHEMA.TABLES` query per schema. The connection's own project need not exist.
/// The listing itself proves that the project exists, so no probe precedes it.
#[test]
fn an_exactly_named_foreign_catalog_is_listed() {
    for project in [Some("test-project"), None] {
        for (catalog, encoded) in [
            ("other-project", "other-project"),
            ("123456789012", "123456789012"),
            ("example.com:project", "example.com%3Aproject"),
        ] {
            for (answer, expected) in [
                (json!({"datasets": [dataset("analytics")]}), "analytics"),
                (json!({}), ""),
            ] {
                let (listed, paths) = asking(capture_requests(vec![ok(answer)]), project, |connection| {
                    listing(connection, Some(ObjectDepth::Schemas), Some(catalog), None, None)
                });
                assert_eq!(listed, format!("{catalog}[{expected}]"));
                assert_eq!(paths.len(), 1);
                let prefix = format!("{encoded}/datasets?maxResults=1000&");
                assert!(paths[0].starts_with(&prefix), "{}", paths[0]);
            }
        }
    }
}

const FOREIGN: Option<&str> = Some("other-project");
const PROBE: &str = "other-project/datasets?maxResults=1&";

/// A foreign catalog's probe runs only when the walk could not prove that the project exists:
/// any dataset it finds does, so an exact dataset or table costs its own lookups alone.
#[test]
fn a_foreign_catalog_with_results_is_not_probed() {
    for (depth, table_name, requests) in [
        (Some(ObjectDepth::Schemas), None, 1),
        (Some(ObjectDepth::Tables), None, 1),
        (Some(ObjectDepth::All), None, 2),
        (None, None, 2),
        (Some(ObjectDepth::Tables), Some("events"), 1),
        (Some(ObjectDepth::All), Some("events"), 1),
        (None, Some("events"), 1),
    ] {
        let (listed, paths) = answering(vec![resolved(); requests], |connection| {
            listing(connection, depth, FOREIGN, Some("dataset"), table_name)
        });
        assert!(listed.starts_with("other-project[dataset"), "{listed}");
        assert!(paths.iter().all(|path| !path.contains("/datasets?")), "{paths:?}");
    }
}

/// Missing descendants must not manufacture a foreign catalog, and catalog-depth discovery
/// must establish existence even though it never fetches any descendants.
///
/// BigQuery answers every lookup in a missing project with 404, so a walk that found nothing
/// ends with the probe that tells a missing project from an empty one: after the dataset listing
/// or lookup, or after an exact table's `tables.get` and the `datasets.get` it falls back to.
#[test]
fn a_foreign_catalog_is_listed_only_if_it_exists() {
    for project in [Some("test-project"), None] {
        for depth in [
            Some(ObjectDepth::Catalogs),
            Some(ObjectDepth::Schemas),
            Some(ObjectDepth::Tables),
            Some(ObjectDepth::Columns),
            Some(ObjectDepth::All),
            None,
        ] {
            for (schema, table) in [(None, None), (Some("dataset"), None), (Some("dataset"), Some("events"))] {
                let (lookups, empty) = match (depth, table) {
                    (Some(ObjectDepth::Catalogs), _) => (0, "other-project"),
                    (Some(ObjectDepth::Schemas), _) | (_, None) => (1, "other-project[]"),
                    (_, Some(_)) => (2, "other-project[]"),
                };
                for (probed, expected) in [((404, not_found_response()), ""), (ok(json!({})), empty)] {
                    // Listing the datasets of an empty project succeeds, which needs no probe.
                    if probed.0 == 200 && schema.is_none() && lookups != 0 {
                        continue;
                    }
                    let mut responses = vec![(404, not_found_response()); lookups];
                    responses.push(probed);
                    let (listed, paths) = asking(capture_requests(responses), project, |connection| {
                        listing(connection, depth, FOREIGN, schema, table)
                    });
                    assert_eq!(listed, expected, "{depth:?}");
                    assert_eq!(paths.len(), lookups + 1, "{paths:?}");
                    assert!(paths[lookups].starts_with(PROBE), "{paths:?}");
                }
            }
        }
    }
}

/// The probe of a foreign catalog reports a failure that leaves its existence unknown, rather
/// than calling the catalog missing. At catalog depth the probe is the only request; deeper, it
/// runs once the walk found nothing (here a missing dataset), and the walk's own failures that
/// cannot mean a missing project (403, 5xx) are reported without one.
#[test]
fn a_foreign_catalog_probe_reports_service_errors() {
    let probe = ("catalog filter other-project", PROBE);
    let walk = ("other-project.dataset", "other-project/datasets/dataset");
    for (depth, missing, (context, path)) in [
        (Some(ObjectDepth::Catalogs), 0, probe),
        (Some(ObjectDepth::All), 1, probe),
        (None, 1, probe),
        (Some(ObjectDepth::All), 0, walk),
        (None, 0, walk),
    ] {
        for (code, reason, status) in [
            (400, "invalid", Status::InvalidArguments),
            (403, "accessDenied", Status::Unauthorized),
            (403, "quotaExceeded", Status::IO),
            (500, "backendError", Status::IO),
        ] {
            // A dataset ID BigQuery calls invalid names no dataset.
            if code == 400 && context == walk.0 {
                continue;
            }
            // One answer per attempt the retry policy can make; a final failure is answered once.
            let mut responses = vec![(404, not_found_response()); missing];
            let refusal = (code, error_body(reason, "Refused"));
            responses.extend(vec![refusal; crate::rest::retry::MAX_ATTEMPTS as usize]);
            let (failure, paths) = asking(capture_requests(responses), Some("test-project"), |connection| {
                discover_metadata(connection, depth, FOREIGN, Some("dataset"), None).err()
            });
            let failure = failure.expect("only a missing project produces empty metadata");
            assert_failure(&failure, status, &[context, reason]);
            assert!(paths.len() > missing);
            assert!(
                paths[missing..].iter().all(|asked| asked.starts_with(path)),
                "{paths:?}"
            );
        }
    }
}

#[test]
fn the_current_project_is_not_probed() {
    for filter in [None, Some("test-project"), Some("test-%")] {
        let depth = Some(ObjectDepth::Catalogs);
        let (listed, _) = answering(Vec::new(), |c| listing(c, depth, filter, None, None));
        assert_eq!(listed, "test-project");
    }
}

/// BigQuery rejects malformed project spellings with 400. An exact catalog filter still matches
/// nothing, as the ADBC validation suite requires for "this catalog does not exist". The dataset
/// listing's refusal is followed by the probe that tells a malformed project from a failed
/// listing.
#[test]
fn an_invalid_project_id_lists_nothing() {
    for (catalog, encoded) in [
        ("Nope", "Nope"),
        ("this catalog does not exist", "this%20catalog%20does%20not%20exist"),
    ] {
        for depth in [Some(ObjectDepth::All), None] {
            let rejection = (400, error_body("invalid", &format!("Invalid project ID '{catalog}'.")));
            let (listed, paths) = answering(vec![rejection; 2], |connection| {
                listing(connection, depth, Some(catalog), None, None)
            });
            assert_eq!(listed, "", "{catalog}");
            for (path, page_size) in paths.iter().zip([1000, 1]) {
                let prefix = format!("{encoded}/datasets?maxResults={page_size}&");
                assert!(path.starts_with(&prefix), "{path}");
            }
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
    let types = |batch: &arrow_array::RecordBatch| strings(listed_tables(batch).column(1)).join(", ");
    let tables = [
        of_type(listed_table("events"), "TABLE"),
        of_type(listed_table("summary"), "MATERIALIZED_VIEW"),
        of_type(listed_table("unknown"), "SEMANTIC_VIEW"),
    ];
    for (filter, expected) in [
        (None, "TABLE, MATERIALIZED VIEW, TABLE"),
        (Some(vec!["MATERIALIZED_VIEW"]), "MATERIALIZED VIEW"),
        (Some(vec!["MATERIALIZED VIEW"]), "MATERIALIZED VIEW"),
        (Some(vec!["BASE TABLE"]), "TABLE, TABLE"),
        (
            Some(vec!["TABLE", "MATERIALIZED_VIEW"]),
            "TABLE, MATERIALIZED VIEW, TABLE",
        ),
        (Some(vec!["VIEW"]), ""),
    ] {
        let responses = vec![ok(json!({ "tables": tables }))];
        let (batch, _) = answering(responses, |connection| {
            objects_batch(connection, ObjectDepth::Tables, Some("dataset"), None, filter.clone())
        });
        assert_eq!(types(&batch), expected, "{filter:?}");
    }
    for depth in [ObjectDepth::Tables, ObjectDepth::All] {
        for (rest_type, filter, expected) in [
            ("MATERIALIZED_VIEW", "MATERIALIZED VIEW", "MATERIALIZED VIEW"),
            ("SEMANTIC_VIEW", "BASE TABLE", "TABLE"),
        ] {
            let responses = vec![ok(of_type(described_table(), rest_type))];
            let (batch, _) = answering(responses, |connection| {
                objects_batch(connection, depth, Some("dataset"), Some("events"), Some(vec![filter]))
            });
            assert_eq!(types(&batch), expected, "{depth:?}");
        }
    }
}

/// `xdbc_type_name` spells a column's type as `get_table_schema`'s `BIGQUERY:type` does. The
/// REST spelling (`INTEGER`, `FLOAT`, `BOOLEAN`, `RECORD`) is not GoogleSQL and drops
/// repeatedness, which no other `COLUMN_SCHEMA` field carries.
///
/// A column of a type the driver cannot convert keeps its REST spelling rather than failing the
/// listing, since `get_objects` has no per-object failure; `get_table_schema` refuses the table.
#[test]
fn xdbc_type_names_match_get_table_schema() {
    let mut fields = vec![
        json!({"name": "count", "type": "INTEGER"}),
        json!({"name": "ratio", "type": "FLOAT"}),
        json!({"name": "flag", "type": "BOOLEAN"}),
        json!({"name": "nested", "type": "RECORD", "fields": [{"name": "inner", "type": "INTEGER"}]}),
        json!({"name": "tags", "type": "STRING", "mode": "REPEATED"}),
        json!({"name": "label", "type": "STRING"}),
    ];
    let mut expected = vec![
        "INT64",
        "FLOAT64",
        "BOOL",
        "STRUCT<`inner` INT64>",
        "ARRAY<STRING>",
        "STRING",
    ];
    for convertible in [true, false] {
        if !convertible {
            fields.push(json!({"name": "mystery", "type": "FOREIGN"}));
            expected.push("FOREIGN");
        }
        let described = ok(json!({"type": "TABLE", "schema": {"fields": fields}}));
        let ((batch, schema), _) = answering(vec![described; 2], |connection| {
            (
                objects_batch(connection, ObjectDepth::Columns, Some("dataset"), Some("events"), None),
                connection.get_table_schema(None, Some("dataset"), "events"),
            )
        });
        let columns = child_structs(listed_tables(&batch).column(2));
        assert_eq!(strings(columns.column(4)), expected);
        if convertible {
            let schema = schema.unwrap();
            let types = schema.fields().iter();
            let types = types.map(|field| field.metadata()[crate::metadata::TYPE].as_str());
            assert_eq!(types.collect::<Vec<_>>(), expected);
        } else {
            assert_eq!(schema.unwrap_err().status, Status::NotImplemented);
        }
    }
}
