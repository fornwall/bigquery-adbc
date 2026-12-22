//! Switching between a query and a bulk ingest. `src/dbt/statement/tests.rs` covers the other
//! option-only operations.

use super::*;

/// A target left behind by an earlier ingest would silently redirect the next one.
#[test]
fn a_query_and_an_ingest_target_replace_each_other() {
    let mut statement = test_statement();
    statement.set_sql_query("SELECT 1").unwrap();
    set_option(&mut statement, OptionStatement::TargetTable, "");
    assert_eq!(statement.sql.as_deref(), Some("SELECT 1"));

    set_option(&mut statement, OptionStatement::TargetTable, "events");
    set_option(&mut statement, OptionStatement::TargetCatalog, "fixture-project");
    set_option(&mut statement, OptionStatement::TargetDbSchema, "dataset");
    assert!(statement.sql.is_none());

    statement.set_sql_query("SELECT 1").unwrap();
    assert!(statement.ingest.target_table.is_none());
    assert!(statement.ingest.target_catalog.is_none());
    assert!(statement.ingest.target_db_schema.is_none());
}

#[test]
fn strips_trailing_statement_terminators() {
    assert_eq!(normalize_sql("SELECT 1;;;"), "SELECT 1");
    assert_eq!(normalize_sql("SELECT 1; ;  "), "SELECT 1");
    assert_eq!(normalize_sql("SELECT ';'"), "SELECT ';'");
    assert_eq!(normalize_sql("SELECT 1"), "SELECT 1");
}

/// GoogleSQL ends a line comment at a carriage return too, so a statement after one must reach
/// BigQuery rather than be refused as comment-only text.
#[test]
fn a_line_comment_ends_at_either_line_break() {
    for query in ["-- c\rSELECT 1", "# c\rSELECT 1", "-- c\r\nSELECT 1", "# c\nSELECT 1"] {
        assert_eq!(skip_comments(query), "SELECT 1", "{query:?}");
    }
    assert_eq!(skip_comments("-- only a comment\r"), "");
}
