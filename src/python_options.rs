//! Generates the Python option enums from the Rust ones, so names, values and documentation have one
//! source. Normal builds leave this module out.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use adbc_core::options::{OptionConnection, OptionDatabase, OptionStatement};

use crate::options::{
    AuthenticationType, BigQueryConnectionOption, BigQueryDatabaseOption, BigQueryStatementOption, CreateDisposition,
    CredentialsType, OPTION_BIND_BY_NAME, ParameterMode, QueryPriority, WriteDisposition,
};

const GENERATED_PATH: &str = "python/src/bigquery_adbc/_options.py";

/// The width documentation comments are wrapped to.
const DOC_LINE_WIDTH: usize = 96;

/// A `string_enum!` value's Rust name, canonical spelling and documentation.
type Declared = (&'static str, &'static str, &'static str);

struct Member {
    name: String,
    /// Rendered as a `#:` comment, which Sphinx and IDEs show.
    doc: &'static str,
    value: String,
}

struct PythonEnum {
    name: &'static str,
    doc: &'static str,
    members: Vec<Member>,
}

/// Python spells a Rust variant's name in screaming snake case.
fn screaming_snake(variant: &str) -> String {
    let mut name = String::new();
    for character in variant.chars() {
        if character.is_ascii_uppercase() && !name.is_empty() {
            name.push('_');
        }
        name.push(character.to_ascii_uppercase());
    }
    name
}

/// An enum of standard ADBC options followed by the driver's own. Only dbt 2.0 sets the
/// `adbc.bigquery.*` operations and the dataset location lookup, so Python names neither.
fn options<K: AsRef<str>>(
    name: &'static str,
    doc: &'static str,
    standard: impl IntoIterator<Item = (&'static str, &'static str, K)>,
    declared: &[Declared],
) -> PythonEnum {
    let standard = standard.into_iter().map(|(name, doc, key)| Member {
        name: name.to_owned(),
        doc,
        value: key.as_ref().to_owned(),
    });
    let exposed = declared
        .iter()
        .filter(|(_, value, _)| {
            !value.starts_with("adbc.bigquery.") && *value != BigQueryStatementOption::GetDatasetLocation.as_str()
        })
        .map(|&(variant, value, doc)| {
            let prefix = if value.starts_with("bigquery.query.") {
                "QUERY_"
            } else {
                ""
            };
            Member {
                name: format!("{prefix}{}", screaming_snake(variant)),
                doc,
                value: value.to_owned(),
            }
        });
    PythonEnum {
        name,
        doc,
        members: standard.chain(exposed).collect(),
    }
}

/// An enum of option values, each named without the `redundant` prefix its enum's name implies.
fn values(name: &'static str, doc: &'static str, declared: &[Declared], redundant: &str) -> PythonEnum {
    let members = declared
        .iter()
        .map(|&(variant, value, doc)| Member {
            name: screaming_snake(variant).trim_prefix(redundant).to_owned(),
            doc,
            value: value.to_owned(),
        })
        .collect();
    PythonEnum { name, doc, members }
}

fn python_enums() -> Vec<PythonEnum> {
    vec![
        options(
            "DatabaseOptions",
            "Options of a database, for the `db_kwargs` of `connect`.",
            [(
                "URI",
                "The connection URI, such as `bigquery:///my-project?DatasetId=my_dataset`. Other \
                 options override its settings.",
                OptionDatabase::Uri,
            )],
            BigQueryDatabaseOption::DECLARED,
        ),
        options(
            "ConnectionOptions",
            "Options of a connection, for the `conn_kwargs` of `dbapi.connect`.",
            [
                (
                    "AUTOCOMMIT",
                    "Whether each statement commits on its own, instead of joining a transaction \
                     that lasts until a commit or rollback. Default `true`.",
                    OptionConnection::AutoCommit,
                ),
                (
                    "CURRENT_CATALOG",
                    "The project unqualified names resolve in. The default is the database's \
                     `bigquery.project_id`.",
                    OptionConnection::CurrentCatalog,
                ),
                (
                    "CURRENT_DB_SCHEMA",
                    "The dataset unqualified names resolve in. The default is the database's \
                     `bigquery.dataset_id`.",
                    OptionConnection::CurrentSchema,
                ),
                (
                    "READ_ONLY",
                    "Only `false` is supported. Use IAM permissions to restrict writes.",
                    OptionConnection::ReadOnly,
                ),
                (
                    "ISOLATION_LEVEL",
                    "The isolation level of transactions. BigQuery has only \
                     `adbc.connection.transaction.isolation.snapshot`, which \
                     `adbc.connection.transaction.isolation.default` also selects.",
                    OptionConnection::IsolationLevel,
                ),
            ],
            BigQueryConnectionOption::DECLARED,
        ),
        options(
            "StatementOptions",
            "Options of a statement, for `cursor.adbc_statement.set_options`.",
            [
                (
                    "BIND_BY_NAME",
                    "Whether parameters match `@name` placeholders by field name, instead of `?` \
                     placeholders in order. The standard ADBC form of \
                     `bigquery.query.parameter_mode`. Default `false`.",
                    OptionStatement::Other(OPTION_BIND_BY_NAME.to_owned()),
                ),
                (
                    "INGEST_MODE",
                    "Whether bulk ingest creates the table, appends to it, replaces it, or creates \
                     it if missing and appends.",
                    OptionStatement::IngestMode,
                ),
                (
                    "INGEST_TARGET_TABLE",
                    "The table bulk ingest writes to.",
                    OptionStatement::TargetTable,
                ),
                (
                    "INGEST_TARGET_CATALOG",
                    "The project of the table bulk ingest writes to. The default is the \
                     connection's current catalog.",
                    OptionStatement::TargetCatalog,
                ),
                (
                    "INGEST_TARGET_DB_SCHEMA",
                    "The dataset of the table bulk ingest writes to. The default is the \
                     connection's current schema.",
                    OptionStatement::TargetDbSchema,
                ),
                (
                    "INGEST_TEMPORARY",
                    "Only `false` is supported: bulk ingest cannot write to a temporary table.",
                    OptionStatement::Temporary,
                ),
                (
                    "INCREMENTAL",
                    "Only `false` is supported: a partitioned execution returns all partitions \
                     together.",
                    OptionStatement::Incremental,
                ),
                (
                    "PROGRESS",
                    "The bytes processed so far. Read it with `get_option_float`.",
                    OptionStatement::Progress,
                ),
                (
                    "MAX_PROGRESS",
                    "The bytes processed once finished, or zero until then. Read it with \
                     `get_option_float`.",
                    OptionStatement::MaxProgress,
                ),
            ],
            BigQueryStatementOption::DECLARED,
        ),
        values(
            "ParameterMode",
            "How bound parameters match the placeholders in the SQL.",
            ParameterMode::DECLARED,
            "",
        ),
        values(
            "AuthenticationType",
            "How the driver authenticates.",
            AuthenticationType::DECLARED,
            "",
        ),
        values(
            "CredentialsType",
            "The type JSON credentials must have.",
            CredentialsType::DECLARED,
            "",
        ),
        values(
            "QueryPriority",
            "When BigQuery runs a query.",
            QueryPriority::DECLARED,
            "",
        ),
        values(
            "CreateDisposition",
            "Whether a query creates a missing destination table.",
            CreateDisposition::DECLARED,
            "CREATE_",
        ),
        values(
            "WriteDisposition",
            "What a query does with a destination table's existing rows.",
            WriteDisposition::DECLARED,
            "WRITE_",
        ),
    ]
}

/// A Python string literal. Rust's `Debug` escapes differ from Python's, so only characters that
/// neither escapes are allowed, which every option name and value satisfies.
fn python_literal(value: &str) -> String {
    assert!(
        !value.is_empty()
            && value
                .chars()
                .all(|character| character.is_ascii_alphanumeric() || character == '.' || character == '_'),
        "{value:?} cannot be rendered as a Python string literal with Rust's Debug escaping"
    );
    format!("{value:?}")
}

/// Wraps documentation into `#:` comment lines. A word longer than a line, such as a URL, stays whole.
fn doc_comment_lines(doc: &str, indent: &str) -> Vec<String> {
    let prefix = format!("{indent}#: ");
    let budget = DOC_LINE_WIDTH.saturating_sub(prefix.len());
    let mut lines = Vec::new();
    let mut current = String::new();
    for word in doc.split_whitespace() {
        if current.is_empty() {
            current.push_str(word);
        } else if current.chars().count() + 1 + word.chars().count() <= budget {
            current.push(' ');
            current.push_str(word);
        } else {
            lines.push(format!("{prefix}{current}"));
            current = word.to_owned();
        }
    }
    if !current.is_empty() {
        lines.push(format!("{prefix}{current}"));
    }
    lines
}

/// The source of the Python module.
pub fn render() -> String {
    let enumerations = python_enums();
    let mut output = String::from(
        r#""""The option names and values of the BigQuery driver.

Every member is a string, so it can be used wherever an option name or value is expected.

Generated from the Rust option definitions. Do not edit this file. After changing a definition, run
``cargo run --locked --features python-option-codegen --bin generate-python-options``.
"""

from __future__ import annotations

import enum

"#,
    );

    for enumeration in &enumerations {
        writeln!(
            output,
            "\nclass {}(enum.StrEnum):\n    \"\"\"{}\"\"\"",
            enumeration.name, enumeration.doc
        )
        .expect("writing to a String is infallible");
        for Member { name, doc, value } in &enumeration.members {
            output.push('\n');
            for line in doc_comment_lines(doc, "    ") {
                writeln!(output, "{line}").expect("writing to a String is infallible");
            }
            writeln!(output, "    {name} = {}", python_literal(value)).expect("writing to a String is infallible");
        }
        output.push('\n');
    }

    let mut exported = enumerations
        .iter()
        .map(|enumeration| enumeration.name)
        .collect::<Vec<_>>();
    exported.sort_unstable();
    output.push_str("\n__all__ = [\n");
    for name in exported {
        writeln!(output, "    {},", python_literal(name)).expect("writing to a String is infallible");
    }
    output.push_str("]\n");
    output
}

/// Where the Python module is checked in.
pub fn generated_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join(GENERATED_PATH)
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::{Member, generated_path, python_enums, render};

    #[test]
    fn checked_python_options_match_compiled_rust_metadata() {
        let path = generated_path();
        let checked = fs::read_to_string(&path).unwrap();
        assert_eq!(
            checked,
            render(),
            "{} is stale; run `cargo run --locked --features python-option-codegen --bin generate-python-options`",
            path.display()
        );
    }

    /// Exposed members share their Rust documentation, so it must exist and must not lean on
    /// rustdoc links, which Python would show as raw markup.
    #[test]
    fn python_members_are_unique_and_documented_in_plain_text() {
        for enumeration in python_enums() {
            let mut names = std::collections::HashSet::new();
            let mut values = std::collections::HashSet::new();
            for Member { name, doc, value } in &enumeration.members {
                let member = format!("{}.{name}", enumeration.name);
                assert!(names.insert(name), "{member}");
                assert!(values.insert(value), "{member}");
                assert!(!doc.trim().is_empty(), "{member} has no documentation");
                assert!(!doc.contains("[`"), "{member} has a rustdoc link: {doc}");
            }
        }
    }
}
