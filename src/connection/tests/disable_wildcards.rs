//! `bigquery.get_objects.disable_wildcards`: literal GetObjects filters and their direct lookups.

use super::*;
use crate::options::BigQueryConnectionOption;
use crate::test_support::options::set_option;

const OPTION: BigQueryConnectionOption = BigQueryConnectionOption::GetObjectsDisableWildcards;

/// Changing the option on an existing connection switches between the ADBC pattern walk and
/// a single dataset lookup, including for names with underscores.
#[test]
fn literal_schema_filters_use_exact_lookups() {
    let datasets = json!({"datasets": [dataset("a_b"), dataset("axb"), dataset("A_B")]});
    let (listed, paths) = answering(vec![ok(json!({})), ok(datasets), ok(json!({}))], |connection| {
        ["true", "false", "true"].map(|enabled| {
            set_option(connection, OPTION, enabled);
            listing(connection, Some(ObjectDepth::Schemas), None, Some("a_b"), None)
        })
    });
    assert_eq!(
        listed,
        ["test-project[a_b]", "test-project[a_b, axb]", "test-project[a_b]"]
    );
    let lookup = "test-project/datasets/a_b?fields=datasetReference%28datasetId%29";
    assert_eq!([&paths[0], &paths[2]], [lookup; 2]);
    assert!(paths[1].starts_with("test-project/datasets?maxResults=1000"));
}

/// The literal mode reaches all levels, and an exact table still proves that its dataset exists, so
/// neither a dataset nor a table listing is needed.
#[test]
fn literal_filters_work_at_every_depth() {
    let columns = ["column_%", "column_x", "COLUMN_%", r"column\_%"];
    let fields = columns.map(|name| json!({"name": name, "type": "INTEGER"}));
    for depth in [ObjectDepth::Tables, ObjectDepth::Columns, ObjectDepth::All] {
        for column_filter in [Some("column_%"), Some(r"column\_%"), None] {
            let described = ok(json!({"type": "TABLE", "schema": {"fields": fields}}));
            let (batch, paths) = answering(vec![described], |connection| {
                set_option(connection, OPTION, "true");
                only_batch(connection.get_objects(
                    depth,
                    Some("test-project"),
                    Some("a_b"),
                    Some("events_2026"),
                    Some(vec!["TABLE"]),
                    column_filter,
                ))
            });
            assert_eq!(outline(&batch), "test-project[a_b[events_2026]]");
            assert!(paths[0].starts_with("test-project/datasets/a_b/tables/events_2026?"));
            if depth != ObjectDepth::Tables {
                let listed = child_structs(listed_tables(&batch).column(2));
                let expected = column_filter.map_or_else(|| columns.to_vec(), |name| vec![name]);
                assert_eq!(strings(listed.column(0)), expected);
            }
        }
    }
}

#[test]
fn literal_catalog_filters_do_not_expand_wildcards() {
    for (filter, asked) in [
        (None, None),
        (Some("test-project"), None),
        (Some(""), None),
        (Some("%"), Some("%25/")),
        (Some("test-%"), Some("test-%25/")),
        (Some("test_project"), Some("test_project/")),
        (Some("TEST-PROJECT"), Some("TEST-PROJECT/")),
    ] {
        let refusal = (400, error_body("invalid", "Invalid project ID supplied"));
        let (listed, paths) = answering(asked.map(|_| refusal).into_iter().collect(), |connection| {
            set_option(connection, OPTION, "true");
            listing(connection, Some(ObjectDepth::Catalogs), filter, None, None)
        });
        let current = matches!(filter, None | Some("test-project"));
        assert_eq!(listed, if current { "test-project" } else { "" }, "{filter:?}");
        assert!(paths.iter().all(|path| path.starts_with(asked.unwrap())), "{paths:?}");
    }
}

#[test]
fn literal_filters_keep_unfiltered_listings() {
    let answer = json!({"datasets": [dataset("a_b")], "tables": [listed_table("events_2026"), listed_table("other")]});
    for (db_schema, requested) in [
        (
            None,
            &["test-project/datasets?", "test-project/datasets/a_b/tables?"][..],
        ),
        (Some("a_b"), &["test-project/datasets/a_b/tables?"]),
    ] {
        let (listed, paths) = answering(vec![ok(answer.clone()); requested.len()], |connection| {
            set_option(connection, OPTION, "true");
            listing(connection, Some(ObjectDepth::Tables), None, db_schema, None)
        });
        assert_eq!(listed, "test-project[a_b[events_2026, other]]");
        assert!(
            paths
                .iter()
                .zip(requested)
                .all(|(path, requested)| path.starts_with(requested))
        );
    }
}

/// Literal misses retain discovery's empty-result semantics, while permission failures remain
/// errors. Percent signs in direct request paths must be encoded rather than reinterpreted.
#[test]
fn literal_dataset_filters_keep_each_outcome() {
    for (name, code) in [("", None), ("a_b%", Some(404)), ("a_b", Some(403))] {
        let responses = code.map(|code| (code, not_found_response())).into_iter().collect();
        let (result, paths) = answering(responses, |connection| {
            set_option(connection, OPTION, "true");
            discover_metadata(connection, Some(ObjectDepth::Schemas), None, Some(name), None)
        });
        if code == Some(403) {
            assert_failure(&result.err().unwrap(), Status::Unauthorized, &["test-project.a_b"]);
        } else {
            assert_eq!(outline(&only_batch(result)), "test-project[]");
            assert!(paths.iter().all(|path| path.contains("/datasets/a_b%25?")));
        }
    }
}

/// Statistics shares the catalog, dataset and table walkers, but does not opt into this option.
#[test]
fn statistics_filters_stay_patterns() {
    let answer =
        json!({"datasets": [dataset("axb")], "tables": [listed_table("t123")], "type": "TABLE", "numRows": "42"});
    let (listed, _) = answering(vec![ok(answer); 3], |connection| {
        set_option(connection, OPTION, "true");
        listing(connection, None, Some("test-%"), Some("a_b"), Some("t_%"))
    });
    assert_eq!(listed, "test-project[axb[t123]]");
}
