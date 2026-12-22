//! Round-trip tests for the driver's own REST message shapes.

use super::*;
use crate::rest::json::decode_message;
use crate::test_support::schema::{decimal, field, field_mode, record, table_schema};

/// The exact JSON is the `tables.insert` and `tables.patch` contract: defaulted fields are
/// omitted, and the three integer constraints are decimal strings.
#[test]
fn a_schema_omits_its_defaulted_fields() {
    let schema = table_schema([
        field_mode("id", "INTEGER", "REQUIRED"),
        TableFieldSchema {
            description: Some(String::new()),
            max_length: 64,
            ..field_mode("label", "STRING", "NULLABLE")
        },
        decimal(field("amount", "NUMERIC"), 38, 9),
        TableFieldSchema {
            range_element_type: Some(FieldElementType {
                r#type: "DATETIME".to_owned(),
            }),
            ..field("span", "RANGE")
        },
        TableFieldSchema {
            policy_tags: Some(PolicyTagList {
                names: vec!["projects/p/policyTags/1".to_owned()],
            }),
            ..record("nested", "RECORD", [field("inner", "STRING")])
        },
    ]);
    assert_eq!(
        serde_json::to_string(&schema).unwrap(),
        r#"{"fields":[{"name":"id","type":"INTEGER","mode":"REQUIRED"},{"name":"label","type":"STRING","mode":"NULLABLE","description":"","maxLength":"64"},{"name":"amount","type":"NUMERIC","precision":"38","scale":"9"},{"name":"span","type":"RANGE","rangeElementType":{"type":"DATETIME"}},{"name":"nested","type":"RECORD","fields":[{"name":"inner","type":"STRING"}],"policyTags":{"names":["projects/p/policyTags/1"]}}]}"#
    );
}

/// `tables.patch` replaces the whole schema, so a column or schema property the driver never
/// inspects, including one BigQuery adds later, has to survive the read-modify-write
/// `persist_docs` performs.
#[test]
fn unknown_column_properties_round_trip() {
    let body = r#"{"fields":[{"name":"c","type":"STRING","collation":"und:ci","roundingMode":"ROUND_HALF_EVEN","defaultValueExpression":"'x'","timestampPrecision":"12","dataPolicies":[{"name":"p"}],"dataPolicyList":{"dataPolicies":[]},"dataGovernanceTagsInfo":{"tags":[]},"foreignTypeDefinition":"d","generatedColumn":{"expression":"1"},"somethingNew":{"a":1}}],"foreignTypeInfo":{"typeSystem":"HIVE"},"newTop":1}"#;
    let mut schema: TableSchema = decode_message(body.as_bytes(), "it").unwrap();
    // What `persist_docs` does between the get and the patch.
    schema.fields[0].description = Some("Documented.".to_owned());
    let mut expected = serde_json::from_str::<serde_json::Value>(body).unwrap();
    expected["fields"][0]["description"] = serde_json::json!("Documented.");
    // Field order is the struct's, not the response's, so the documents are compared as values.
    assert_eq!(serde_json::to_value(&schema).unwrap(), expected);
}

/// The `queryParameters` rendering contract: a positional parameter has no name, and a `NULL`
/// one has an empty value object rather than none.
#[test]
fn a_null_parameter_has_an_empty_value() {
    let parameter = QueryParameter {
        name: String::new(),
        parameter_type: Some(QueryParameterType {
            r#type: "INT64".into(),
            ..Default::default()
        }),
        parameter_value: Some(QueryParameterValue::default()),
    };
    assert_eq!(
        serde_json::to_string(&parameter).unwrap(),
        r#"{"parameterType":{"type":"INT64"},"parameterValue":{}}"#
    );
}

/// The parameter types BigQuery infers for an undeclared parameter come back on the response,
/// with `timestampPrecision` spelled as a decimal string.
#[test]
fn inferred_parameter_types_decode_from_a_response() {
    let parameters: Vec<QueryParameter> = decode_message(
        br#"[{"name":"t","parameterType":{"type":"TIMESTAMP","timestampPrecision":"12"}},
            {"parameterType":{"type":"ARRAY","arrayType":{"type":"STRING"}},"parameterValue":null}]"#,
        "it",
    )
    .unwrap();
    assert_eq!(parameters[0].name, "t");
    let inferred = parameters[0].parameter_type.as_ref().unwrap();
    assert_eq!(inferred.r#type, "TIMESTAMP");
    assert_eq!(inferred.timestamp_precision, Some(12));
    assert_eq!(
        parameters[1]
            .parameter_type
            .as_ref()
            .unwrap()
            .array_type
            .as_deref()
            .unwrap()
            .r#type,
        "STRING"
    );
    assert_eq!(parameters[1].parameter_value, None);
}
