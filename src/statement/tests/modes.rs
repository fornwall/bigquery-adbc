//! Switching between a query and a bulk ingest. `src/dbt/statement/tests.rs` covers the other
//! option-only operations.

use super::*;

#[test]
fn clearing_the_ingest_target_keeps_the_sql_query() {
    let mut statement = test_statement();
    statement.set_sql_query("SELECT 1").unwrap();
    set_option(&mut statement, OptionStatement::TargetTable, String::new());

    assert_eq!(statement.sql.as_deref(), Some("SELECT 1"));
    assert!(statement.ingest.target_table.is_none());

    // A non-empty target still switches the statement to ingest mode.
    set_option(&mut statement, OptionStatement::TargetTable, "events");
    assert!(statement.sql.is_none());
    assert_eq!(statement.ingest.target_table.as_deref(), Some("events"));
}

#[test]
fn a_query_clears_the_whole_ingest_target() {
    let mut statement = test_statement();
    set_option(&mut statement, OptionStatement::TargetTable, "events");
    set_option(&mut statement, OptionStatement::TargetCatalog, "fixture-project");
    set_option(&mut statement, OptionStatement::TargetDbSchema, "dataset");

    statement.set_sql_query("SELECT 1").unwrap();

    assert!(statement.ingest.target_table.is_none());
    assert!(
        statement.ingest.target_catalog.is_none(),
        "a stale target catalog would silently redirect the next ingest"
    );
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
