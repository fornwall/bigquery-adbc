use adbc_core::error::{Result, Status};

use super::QualifiedTableName;
use crate::connection::Namespace;
use crate::options::BigQueryStatementOption;
use crate::test_support::errors::{assert_failure, assert_message_omits};
use crate::test_support::identifiers::project;

/// Parses `value` as the destination table option, with the default project and dataset given.
fn parse(value: &str, defaults: (Option<&str>, Option<&str>)) -> Result<QualifiedTableName> {
    let defaults = Namespace {
        catalog: defaults.0.map(project),
        schema: defaults.1.map(std::sync::Arc::from),
    };
    QualifiedTableName::parse_option(BigQueryStatementOption::DestinationTable.as_str(), value, &defaults)
}

/// Whether a project exists is for BigQuery to say, so it keeps its spelling, and a partition
/// decorator is part of the table ID.
///
/// `project.catalog.namespace.table` names a BigLake Iceberg table, which BigQuery addresses with
/// the dataset ID `catalog.namespace`. A dotted project needs the colon of a domain-scoped ID, as
/// BigQuery refuses any other.
#[test]
fn a_table_name_is_completed_from_the_defaults() {
    let defaults = (Some("example.com:default"), Some("default_dataset"));
    for (value, defaults, parts) in [
        ("table", defaults, ["example.com:default", "default_dataset", "table"]),
        (
            "d.table$20240101",
            defaults,
            ["example.com:default", "d", "table$20240101"],
        ),
        ("d.table", (Some("INVALID"), None), ["INVALID", "d", "table"]),
        ("p.d.table", defaults, ["p", "d", "table"]),
        ("123456789012.d.table", (None, None), ["123456789012", "d", "table"]),
        (
            "a.example.com:p.d.table",
            (None, None),
            ["a.example.com:p", "d", "table"],
        ),
        ("p.my-catalog.my-ns.table", defaults, ["p", "my-catalog.my-ns", "table"]),
        (
            "example.com:p.c.n.table",
            (None, None),
            ["example.com:p", "c.n", "table"],
        ),
    ] {
        let table = parse(value, defaults).unwrap();
        let id = table.id();
        assert_eq!([id.project_id, id.dataset_id, id.table_id], parts, "{value}");
        assert_eq!(table.as_option_value(), parts.join("."));
    }
}

/// The error names the option and either the rule a part breaks, the accepted forms, or the options
/// that would supply a missing default, but does not repeat the value.
#[test]
fn a_bad_table_name_says_what_to_change() {
    const FORMS: &str = "expected table, dataset.table, project.dataset.table, or project.catalog.namespace.table";
    const DATASET: &str = "may contain only ASCII letters, digits, and underscores";
    const SEGMENT: &str = "cannot contain slashes or control characters";
    let long = "t".repeat(1_025);
    let (long_dataset, long_table) = (format!("{long}.table"), format!("dataset.{long}"));
    let project = (Some("default-project"), None);
    let none = (None, None);
    for (value, defaults, expected) in [
        ("secret..table", none, &[FORMS][..]),
        (".dataset.table", none, &[FORMS]),
        ("project.dataset.", none, &[FORMS]),
        ("project.catalog.namespace.nested.table", none, &[FORMS]),
        ("example.com:project.catalog.namespace.nested.table", none, &[FORMS]),
        ("project.catalog..table", none, &[FORMS]),
        ("project..namespace.table", none, &[FORMS]),
        (".catalog.namespace.table", none, &[FORMS]),
        ("project.catalog.namespace.", none, &[FORMS]),
        ("example.com:project.table", none, &[]),
        (
            "table",
            project,
            &[
                "names no dataset",
                "write it as dataset.table",
                "default_dataset_id",
                "bigquery.dataset_id",
            ],
        ),
        (
            "dataset.table",
            (None, Some("dataset")),
            &[
                "names no project",
                "write it as project.dataset.table",
                "default_project_id",
                "bigquery.project_id",
            ],
        ),
        ("bad-dataset.table", project, &["the dataset ID in", DATASET]),
        // Three parts name a dataset, not a catalog, whose ID could have the dash.
        ("project.my-catalog.table", none, &["the dataset ID in", DATASET]),
        (
            &long_dataset,
            project,
            &["1025 characters long; it cannot exceed 1,024 characters"],
        ),
        ("dataset.path/segment", project, &["the table ID in", SEGMENT]),
        (
            &long_table,
            project,
            &["1025 bytes long in UTF-8; it cannot exceed 1,024 bytes"],
        ),
        ("project.cat/alog.namespace.table", none, &["the catalog in", SEGMENT]),
        (
            "project.catalog.name\nspace.table",
            none,
            &["the namespace in", SEGMENT],
        ),
    ] {
        let failure = parse(value, defaults).unwrap_err();
        assert_failure(&failure, Status::InvalidArguments, expected);
        assert_failure(
            &failure,
            Status::InvalidArguments,
            &["bigquery.query.destination_table"],
        );
        assert_message_omits(&failure, &["secret", "cat/alog", &long]);
    }
}
