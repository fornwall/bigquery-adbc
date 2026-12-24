//! `bigquery.get_objects.disable_wildcards`: literal GetObjects filters and their direct lookups.

use super::*;
use crate::options::BigQueryConnectionOption;
use crate::test_support::options::set_option;

const OPTION: BigQueryConnectionOption = BigQueryConnectionOption::GetObjectsDisableWildcards;

/// Changing the option on a connection switches between the ADBC pattern walk and the lookup of one
/// dataset, whose name can have an underscore.
#[test]
fn literal_schema_filters_use_exact_lookups() {
    let datasets = json!({"datasets": [dataset("a_b"), dataset("axb"), dataset("A_B")]});
    let responses = vec![ok(json!({})), ok(datasets), (404, not_found_response())];
    let (listed, paths) = answering(responses, |connection| {
        [(true, "a_b"), (false, "a_b"), (true, "a_b%")].map(|(literal, db_schema)| {
            set_option(connection, OPTION, literal);
            listing(connection, Some(ObjectDepth::Schemas), None, Some(db_schema), None)
        })
    });
    assert_eq!(
        listed,
        ["test-project[a_b]", "test-project[a_b, axb]", "test-project[]"]
    );
    for (path, request) in paths.iter().zip(["/a_b?", "?maxResults=1000&", "/a_b%25?"]) {
        assert!(path.starts_with(&format!("test-project/datasets{request}")), "{path}");
    }
}

/// The literal mode reaches all levels, and an exact table still proves that its dataset exists, so
/// neither a dataset nor a table listing is needed.
#[test]
fn literal_filters_work_at_every_level() {
    let columns = ["column_%", "column_x", "COLUMN_%", r"column\_%"];
    let fields = columns.map(|name| json!({"name": name, "type": "INTEGER"}));
    for column in [Some("column_%"), Some(r"column\_%"), None] {
        let described = ok(json!({"type": "TABLE", "schema": {"fields": fields}}));
        let (batch, paths) = answering(vec![described], |connection| {
            set_option(connection, OPTION, true);
            let (catalog, db_schema, table) = (Some("test-project"), Some("a_b"), Some("events_2026"));
            only_batch(connection.get_objects(ObjectDepth::Columns, catalog, db_schema, table, None, column))
        });
        assert_eq!(outline(&batch), "test-project[a_b[events_2026]]");
        assert!(paths[0].starts_with("test-project/datasets/a_b/tables/events_2026?"));
        let listed = child_structs(listed_tables(&batch).column(2));
        let expected = column.map_or_else(|| columns.to_vec(), |name| vec![name]);
        assert_eq!(strings(listed.column(0)), expected);
    }
}

#[test]
fn literal_catalog_filters_do_not_expand_wildcards() {
    for (filter, asked) in [
        (None, None),
        (Some("test-project"), None),
        (Some(""), None),
        (Some("test-%"), Some("test-%25/")),
        (Some("test_project"), Some("test_project/")),
        (Some("TEST-PROJECT"), Some("TEST-PROJECT/")),
    ] {
        let refusal = (400, error_body("invalid", "Invalid project ID supplied"));
        let (listed, paths) = answering(asked.map(|_| refusal).into_iter().collect(), |connection| {
            set_option(connection, OPTION, true);
            listing(connection, Some(ObjectDepth::Catalogs), filter, None, None)
        });
        let current = matches!(filter, None | Some("test-project"));
        assert_eq!(listed, if current { "test-project" } else { "" }, "{filter:?}");
        assert!(paths.iter().all(|path| path.starts_with(asked.unwrap())), "{paths:?}");
    }
}

/// Statistics shares the catalog, dataset and table walkers, but does not opt into this option.
#[test]
fn statistics_filters_stay_patterns() {
    let answer =
        json!({"datasets": [dataset("axb")], "tables": [listed_table("t123")], "type": "TABLE", "numRows": "42"});
    let (listed, _) = answering(vec![ok(answer); 3], |connection| {
        set_option(connection, OPTION, true);
        listing(connection, None, Some("test-%"), Some("a_b"), Some("t_%"))
    });
    assert_eq!(listed, "test-project[axb[t123]]");
}
