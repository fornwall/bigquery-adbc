use std::collections::BTreeMap;
use std::sync::Arc;

use adbc_core::Statement as _;
use adbc_core::error::Status;
use adbc_core::options::OptionValue;
use serde_json::{Value as JsonValue, json};

use crate::options::BigQueryStatementOption as Key;
use crate::rest::model::{TableFieldSchema, TableSchema};
use crate::test_support::driver::{execute_option_only, test_statement, test_statement_at};
use crate::test_support::errors::assert_message_omits;
use crate::test_support::http::{capture_requests, error_body, ok};
use crate::test_support::options::{assert_string_option, option_string, set_option, set_option_error};

#[test]
fn table_metadata_options_are_sorted_and_checked() {
    const SECRET: &str = "column-description-secret-sentinel";
    let mut statement = test_statement();

    set_option(
        &mut statement,
        Key::UpdateColumnsDescription,
        r#"{"z":"last","a":"first"}"#,
    );
    assert_eq!(
        option_string(&statement, Key::UpdateColumnsDescription),
        r#"{"a":"first","z":"last"}"#
    );
    set_option(
        &mut statement,
        Key::UpdateColumnsPolicyTags,
        r#"{"a":["projects/p/locations/eu/taxonomies/t/policyTags/x"]}"#,
    );

    let error = set_option_error(
        &mut statement,
        Key::UpdateColumnsDescription,
        format!(r#"{{"a":42,"secret":"{SECRET}"}}"#),
    );
    assert_eq!(error.status, Status::InvalidArguments);
    assert_message_omits(&error, &[SECRET]);
    assert_eq!(
        option_string(&statement, Key::UpdateColumnsDescription),
        r#"{"a":"first","z":"last"}"#,
        "a rejected payload must not replace the previous value"
    );
    assert_eq!(
        set_option_error(&mut statement, Key::UpdateColumnsPolicyTags, r#"{"a":"not-an-array"}"#).status,
        Status::InvalidArguments
    );

    // The empty string clears the option, so no update can clear a table's description.
    set_option(&mut statement, Key::UpdateDescription, "A documented relation.");
    set_option(&mut statement, Key::UpdateDescription, "");
    assert_string_option(&statement, Key::UpdateDescription, None);
    assert_eq!(
        set_option_error(&mut statement, Key::UpdateDescription, OptionValue::Int(42)).status,
        Status::InvalidArguments
    );
}

/// The patch carries the whole schema: named fields change, and everything else is sent back as
/// fetched. Paths match in any case and unknown ones are ignored, an empty description clears the
/// old one by omitting it, and a RECORD keeps its policy tags, since only leaf columns take them.
#[test]
fn a_column_update_keeps_the_rest_of_the_schema() {
    let schema = |id: JsonValue, array: &str, amount: JsonValue, sku: JsonValue, note: JsonValue, email: JsonValue| {
        json!({"schema": {"fields": [
            id,
            {"name": "my_array", "type": "RECORD", "mode": "REPEATED", "description": array,
                "policyTags": {"names": ["record-tag"]},
                "fields": [
                    amount,
                    {"name": "detail", "type": "RECORD", "mode": "NULLABLE", "description": "old detail",
                        "policyTags": {"names": ["detail-tag"]}, "fields": [sku, note]},
                ]},
            {"name": "Customer", "type": "RECORD", "mode": "NULLABLE", "fields": [email]},
        ]}})
    };
    let mut fetched = schema(
        json!({"name": "id", "type": "INTEGER", "mode": "REQUIRED", "description": "old id",
            "policyTags": {"names": ["old-id-tag"]}}),
        "old array",
        json!({"name": "amount", "type": "NUMERIC", "mode": "REQUIRED", "description": "old amount",
            "precision": "20", "scale": "4"}),
        json!({"name": "sku", "type": "STRING", "mode": "NULLABLE", "description": "old sku"}),
        json!({"name": "note", "type": "STRING", "mode": "NULLABLE", "description": "old note"}),
        json!({"name": "Email", "type": "STRING", "mode": "NULLABLE", "description": "old email"}),
    );
    fetched["etag"] = "must-not-be-sent-back".into();
    let patched = schema(
        json!({"name": "id", "type": "INTEGER", "mode": "REQUIRED", "description": "new id",
            "policyTags": {"names": ["id-tag"]}}),
        "new array",
        json!({"name": "amount", "type": "NUMERIC", "mode": "REQUIRED", "description": "new amount",
            "precision": "20", "scale": "4", "policyTags": {"names": ["amount-tag"]}}),
        json!({"name": "sku", "type": "STRING", "mode": "NULLABLE", "description": "new sku",
            "policyTags": {"names": ["sku-tag"]}}),
        json!({"name": "note", "type": "STRING", "mode": "NULLABLE"}),
        json!({"name": "Email", "type": "STRING", "mode": "NULLABLE", "description": "new email",
            "policyTags": {"names": ["email-tag"]}}),
    );
    let descriptions = json!({
        "id": "new id", "missing": "ignored", "my_array": "new array", "my_array.absent": "ignored",
        "my_array.amount": "new amount", "my_array.detail.sku": "new sku", "my_array.detail.note": "",
        "customer.email": "new email",
    });
    let policy_tags = json!({
        "id": ["id-tag"], "my_array": ["ignored"], "my_array.amount": ["amount-tag"],
        "my_array.detail": ["ignored"], "my_array.detail.sku": ["sku-tag"], "CUSTOMER.email": ["email-tag"],
    });
    let (endpoint, captured) = capture_requests(vec![ok(fetched), ok(json!({}))]);
    let mut statement = test_statement_at(&endpoint);
    statement
        .set_sql_query("-- adapter.update_columns via BigQuery REST API on `data-project.docs.model_array`")
        .unwrap();
    set_option(&mut statement, Key::DestinationTable, "data-project.docs.model_array");
    set_option(&mut statement, Key::UpdateColumnsDescription, descriptions.to_string());
    set_option(&mut statement, Key::UpdateColumnsPolicyTags, policy_tags.to_string());

    assert_eq!(execute_option_only(&mut statement), (0, None));

    let requests = captured.served(2);
    let table = "/bigquery/v2/projects/data-project/datasets/docs/tables/model_array";
    assert_eq!(requests[0].path(), format!("{table}?view=BASIC&fields=schema"));
    assert_eq!(requests[1].line, format!("PATCH {table}?fields=etag HTTP/1.1"));
    assert_eq!(requests[1].body, patched);
}

/// Payload paths name the column BigQuery would resolve them to, under its full-uppercase
/// comparison: sibling columns it keeps distinct get their own descriptions, and a spelling it
/// folds onto a column describes that column.
#[test]
fn column_names_match_as_bigquery_folds_case() {
    // (column, the payload path naming it)
    let cases = [
        ("\u{df}", "SS"),                                                 // ß, which BigQuery treats as SS
        ("\u{1e9e}", "\u{1e9e}"),                                         // ẞ, distinct from ß
        ("k", "K"),                                                       // Latin k
        ("\u{212a}", "\u{212a}"),                                         // the Kelvin sign, distinct from k
        ("\u{131}", "I"),                                                 // dotless ı, which BigQuery treats as I
        ("\u{39f}\u{394}\u{39f}\u{3a3}", "\u{3bf}\u{3b4}\u{3bf}\u{3c2}"), // ΟΔΟΣ named with a final sigma
    ];
    let mut schema = TableSchema {
        fields: cases
            .iter()
            .map(|(column, _)| TableFieldSchema {
                name: (*column).to_owned(),
                r#type: "STRING".to_owned(),
                ..TableFieldSchema::default()
            })
            .collect(),
        ..TableSchema::default()
    };
    let descriptions: BTreeMap<String, String> = cases
        .iter()
        .map(|(column, path)| ((*path).to_owned(), format!("Column {column}.")))
        .collect();
    super::apply_column_metadata(&mut schema, &Some(Arc::new(descriptions)), &None);
    for (field, (column, _)) in schema.fields.iter().zip(cases) {
        assert_eq!(
            field.description.as_deref(),
            Some(format!("Column {column}.").as_str()),
            "{column:?}"
        );
    }
}

/// One patch updates the description and the columns, if any. It has no precondition, which a
/// materialized view's initial refresh can fail: it changes the ETag while reads still return the old
/// one. So replaying the same bytes after a 503 that may have applied leaves the same table, and a
/// rate limit applied nothing. The schema is read once.
#[test]
fn a_failed_table_patch_is_resent_with_the_same_body() {
    for (columns, failure) in [
        (
            r#"{"id":"Required identifier."}"#,
            (403, error_body("rateLimitExceeded", "too many table updates")),
        ),
        ("", (503, error_body("backendError", "Backend error."))),
    ] {
        let mut responses = vec![failure, ok(json!({}))];
        let mut patched = json!({"description": "A documented relation."});
        if !columns.is_empty() {
            let mut schema = json!({"fields": [{"name": "id", "type": "INTEGER"}]});
            responses.insert(0, ok(json!({"schema": schema})));
            schema["fields"][0]["description"] = "Required identifier.".into();
            patched["schema"] = schema;
        }
        let sent = responses.len();
        let (endpoint, captured) = capture_requests(responses);
        let mut statement = test_statement_at(&endpoint);
        for (option, value) in [
            (Key::DestinationTable, "data-project.docs.documented_model"),
            (Key::UpdateColumnsDescription, columns),
            (Key::UpdateDescription, "A documented relation."),
        ] {
            set_option(&mut statement, option, value);
        }

        assert_eq!(statement.execute_update().unwrap(), Some(0));

        let requests = captured.served(sent);
        let patches = &requests[sent - 2..];
        for patch in patches {
            assert!(patch.line.starts_with("PATCH "), "{}", patch.line);
            assert_eq!(patch.header("If-Match"), None);
            assert_eq!(patch.body, patched);
        }
        assert_eq!(patches[0].raw_body, patches[1].raw_body);
    }
}
