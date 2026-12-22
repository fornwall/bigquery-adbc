//! The parameter type a bound Arrow field maps to, and the field metadata that refines it.

use super::*;

#[test]
fn nested_arrays_require_a_struct_between_them() {
    let lists = |element| {
        let item = Arc::new(Field::new("item", element, true));
        [
            DataType::List(item.clone()),
            DataType::LargeList(item.clone()),
            DataType::ListView(item.clone()),
            DataType::LargeListView(item.clone()),
            DataType::FixedSizeList(item, 1),
        ]
    };
    for inner in lists(DataType::Int64) {
        for inner in [
            inner.clone(),
            DataType::Dictionary(Box::new(DataType::Int8), Box::new(inner)),
        ] {
            for outer in lists(inner.clone()) {
                let schema = Schema::new(vec![Field::new("matrix", outer, true)]);
                for mode in [ParameterMode::Named, ParameterMode::Positional] {
                    let failure = parameters_for_schema(&schema, mode).unwrap_err();
                    assert_failure(&failure, Status::NotImplemented, &["parameter 0", "matrix", "STRUCT"]);
                }
            }

            let record = DataType::Struct(vec![Field::new("values", inner, true)].into());
            for outer in lists(record) {
                let schema = Schema::new(vec![Field::new("matrix", outer, true)]);
                let parameters = parameters_for_schema(&schema, ParameterMode::Named).unwrap();
                let record = element(ptype(&parameters[0]));
                assert_eq!(record.r#type, "STRUCT");
                assert_eq!(record.struct_types[0].r#type.as_ref().unwrap().r#type, "ARRAY");
            }
        }
    }
}

/// A decimal of any width binds as the narrowest type that holds it, or as the one its metadata names.
#[test]
fn a_decimal_binds_as_the_type_that_holds_it() {
    for (array, rich_type, expected_type, expected_value) in [
        (
            decimal_array(Decimal32Array::from(vec![123]), 3, 2),
            None,
            "NUMERIC",
            "1.23",
        ),
        (
            decimal_array(Decimal64Array::from(vec![-12]), 2, -3),
            None,
            "NUMERIC",
            "-12000",
        ),
        (decimal256(123, 38, 9), None, "NUMERIC", "0.000000123"),
        (decimal256(12_345, 5, 2), None, "NUMERIC", "123.45"),
        (decimal128(123, 38, 20), None, "BIGNUMERIC", "0.00000000000000000123"),
        (decimal256(123, 38, 9), Some("BIGNUMERIC"), "BIGNUMERIC", "0.000000123"),
    ] {
        let mut field = Field::new("value", array.data_type().clone(), true);
        if let Some(rich_type) = rich_type {
            field = bigquery_typed(field, rich_type);
        }
        let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![array]).unwrap();
        let parameters = parameters_for_row(&batch, 0, ParameterMode::Named).unwrap();
        let rendered = (ptype(&parameters[0]).r#type.as_str(), value_of(&parameters[0]));
        assert_eq!(rendered, (expected_type, Some(expected_value)));
    }
}

/// `Duration` and `Null` are the two Arrow types `inferred_scalar_type` does not map, so this
/// module supplies their BigQuery type. A duration resolves `BIGQUERY:type` metadata like every
/// other type: annotated `STRING`, it is refused, as the same annotation on an `Int64` is. A `Null`
/// array holds only NULLs, which every scalar type has, so any scalar annotation types it: binding
/// `None` to an `INT64` column needs no typed array.
#[test]
fn durations_and_nulls_take_their_annotated_type() {
    // Unannotated, each keeps the type its Arrow type implies.
    for (data_type, expected) in [
        (DataType::Duration(TimeUnit::Second), "INTERVAL"),
        (DataType::Null, "STRING"),
    ] {
        let field = Field::new("value", data_type.clone(), true);
        assert_eq!(parameter_type(&field).unwrap().r#type, expected);
        // An annotation agreeing with it, as a query result carries, is honored.
        assert_eq!(
            parameter_type(&annotated(data_type, expected)).unwrap().r#type,
            expected
        );
    }
    for rich_type in ["INT64", "DATE", "NUMERIC", "JSON", "TIMESTAMP", "INTERVAL"] {
        let parameter = parameter_type(&annotated(DataType::Null, rich_type)).unwrap();
        assert_eq!(parameter.r#type, rich_type);
    }

    // A contradicting annotation is refused, not ignored, and a composite name is no scalar type.
    for (data_type, rich_type) in [
        (DataType::Duration(TimeUnit::Second), "STRING"),
        (DataType::Duration(TimeUnit::Nanosecond), "INT64"),
        (DataType::Null, "STRUCT"),
        (DataType::Null, "RANGE"),
    ] {
        let failure = parameter_type(&annotated(data_type, rich_type)).unwrap_err();
        assert_eq!(failure.status, Status::InvalidArguments, "{rich_type}");
        assert_message(&failure, &["is incompatible with Arrow field"]);
    }

    // A composite NULL is a parameter BigQuery takes, but only from a null List or Struct field:
    // a Null field reads no composite type out of its metadata. That is the driver's limit, as
    // ingest's refusal of every Null column it would create is, so the status stays
    // NOT_IMPLEMENTED, but the message must not claim the type itself is unimplemented.
    for rich_type in ["ARRAY<INT64>", "STRUCT<`a` INT64>", "RANGE<DATE>"] {
        let failure = parameter_type(&annotated(DataType::Null, rich_type)).unwrap_err();
        assert_failure(
            &failure,
            Status::NotImplemented,
            &[
                &format!("has type Null, which binds only a scalar BigQuery type, not {rich_type:?}"),
                "bind a null List or Struct field",
            ],
        );
    }

    // A name no BigQuery type spells is still unimplemented rather than incompatible, and a REST
    // spelling still points at its GoogleSQL name.
    assert_eq!(
        parameter_type(&annotated(DataType::Null, "NOT_A_TYPE"))
            .unwrap_err()
            .status,
        Status::NotImplemented
    );
    let rest_spelling = parameter_type(&annotated(DataType::Null, "INTEGER")).unwrap_err();
    assert_message(&rest_spelling, &["INT64"]);
}

/// A query result annotates its fields with GoogleSQL names, and binding it back must keep working.
/// A REST name is refused with its GoogleSQL name, and so is a type that the field cannot be.
#[test]
fn annotations_take_only_googlesql_type_names() {
    for (data_type, rich_type) in [(DataType::Int64, "INT64"), (DataType::Binary, "BYTES")] {
        let parameter = parameter_type(&annotated(data_type, rich_type)).unwrap();
        assert_eq!(parameter.r#type, rich_type);
    }
    let list = DataType::List(Arc::new(Field::new("item", DataType::Int64, true)));
    let record = DataType::Struct(vec![Field::new("child", DataType::Int64, true)].into());
    for (data_type, rich_type, fragment) in [
        (DataType::Int64, "INTEGER", "use \"INT64\""),
        (DataType::Boolean, "BOOLEAN", "use \"BOOL\""),
        (DataType::Int64, "STRING", "\"STRING\" is incompatible"),
        (DataType::Int64, "STRUCT", "\"STRUCT\" is incompatible"),
        (DataType::Int64, "ARRAY<INT64>", "\"ARRAY<INT64>\" is incompatible"),
        (DataType::Int64, "RANGE<DATE>", "\"RANGE<DATE>\" is incompatible"),
        (list, "INT64", "\"INT64\" is incompatible"),
        (record, "INT64", "\"INT64\" is incompatible"),
    ] {
        let failure = parameter_type(&annotated(data_type, rich_type)).unwrap_err();
        assert_failure(&failure, Status::InvalidArguments, &[fragment, "\"value\""]);
    }
}

/// The item's Arrow type cannot imply the element types RANGE, JSON and GEOGRAPHY, so the list's
/// `ARRAY<X>` metadata names them, for a table that an ingest creates as for a bound parameter.
///
/// An item that names its own type keeps it, but the list's metadata overrides the item's Arrow
/// extension. Nothing parses the fields of an `ARRAY<STRUCT<...>>`, whose item describes itself.
#[test]
fn ingest_and_binding_read_array_annotations_alike() {
    let strings = |item| list_of(item, col(StringArray::from(vec!["{}"])));
    let text = || Field::new("item", DataType::Utf8, true);
    let json_text = text().with_metadata(HashMap::from([(
        "ARROW:extension:name".to_owned(),
        "arrow.json".to_owned(),
    )]));
    let (range_item, range) = date_range_item();
    let members: arrow_schema::Fields = vec![Field::new("a", DataType::Int64, true)].into();
    let record_item = Field::new("item", DataType::Struct(members.clone()), true);
    let record = StructArray::new(members, vec![col(Int64Array::from(vec![1]))], None);

    for (list, rich_type, expected) in [
        (strings(text()), "ARRAY<STRUCT<a INT64>>", "STRING"),
        (strings(text()), "ARRAY<JSON>", "JSON"),
        (strings(text()), "ARRAY<GEOGRAPHY>", "GEOGRAPHY"),
        (strings(json_text), "ARRAY<STRING>", "STRING"),
        (strings(bigquery_typed(text(), "STRING")), "ARRAY<JSON>", "STRING"),
        (list_of(range_item, range), "ARRAY<RANGE<DATE>>", "RANGE"),
        (list_of(record_item, col(record)), "ARRAY<STRUCT<a INT64>>", "STRUCT"),
    ] {
        let schema = Schema::new(vec![annotated_column("values", &list, rich_type)]);
        let ingest = arrow_schema_to_bigquery(&normalize_schema(&schema).unwrap()).unwrap();
        let column = &ingest.fields[0];
        assert_eq!(column.mode, "REPEATED", "{rich_type}");
        assert_eq!(BigQueryType::from_rest(&column.r#type).unwrap().sql(), expected);

        let batch = RecordBatch::try_new(Arc::new(schema), vec![col(list)]).unwrap();
        let parameters = parameters_for_row(&batch, 0, ParameterMode::Named).unwrap();
        let element = element(ptype(&parameters[0]));
        assert_eq!(element.r#type, expected, "{rich_type}");
        if expected == "RANGE" {
            assert_eq!(column.range_element_type.as_ref().unwrap().r#type, "DATE");
            assert_eq!(element.range_element_type.as_ref().unwrap().r#type, "DATE");
            assert_eq!(
                json!(value(&parameters[0])),
                json!({"arrayValues": [{"rangeValue": {
                    "start": {"value": "1970-01-01"}, "end": {"value": "1970-01-03"}
                }}]})
            );
        }
    }

    // A refusal names the column that the caller annotated and not its `item` child.
    let counts = list_of(
        Field::new("item", DataType::Int64, true),
        col(Int64Array::from(vec![1])),
    );
    let schema = Schema::new(vec![annotated_column("counts", &counts, "ARRAY<DATE>")]);
    let refusal = "BigQuery type metadata \"DATE\" is incompatible with Arrow field \"counts\" of \
                   type Int64";
    let failure = parameters_for_schema(&schema, ParameterMode::Positional).unwrap_err();
    assert_eq!(failure.status, Status::InvalidArguments);
    assert_eq!(failure.message, format!("bound BigQuery parameter 0: {refusal}"));
    let failure = arrow_schema_to_bigquery(&normalize_schema(&schema).unwrap()).unwrap_err();
    assert_eq!(failure.status, Status::InvalidArguments);
    assert_eq!(failure.message, refusal);
}

/// A struct parameter's field names are sent to BigQuery, so they must be unique (as
/// `validates_named_parameter_field_names` checks for top-level names), in positional mode too.
#[test]
fn rejects_duplicate_struct_fields() {
    let record = |first: &str, second: &str| {
        let members = vec![
            Field::new(first, DataType::Int64, false),
            Field::new(second, DataType::Utf8, false),
        ];
        let field = Field::new("record", DataType::Struct(members.into()), false);
        Schema::new(vec![field])
    };
    let failure = parameters_for_schema(&record("same", "same"), ParameterMode::Positional).unwrap_err();
    assert_eq!(failure.status, Status::InvalidArguments);
    assert_eq!(
        failure.message,
        "bound BigQuery parameter 0: Arrow struct parameter field \"record\" has more than one \
         child named \"same\"; BigQuery struct field names are case-insensitive and must be \
         unique"
    );
    let failure = parameters_for_schema(&record("Same", "sAME"), ParameterMode::Positional).unwrap_err();
    assert_failure(
        &failure,
        Status::InvalidArguments,
        &["children named \"Same\" and \"sAME\""],
    );
    // Unlike parameter names, struct fields fold beyond ASCII: BigQuery refuses `é` and `É` as
    // "Duplicate field name", and fails `ß` and `SS` with an internal error (observed).
    for (first, second) in [("\u{e9}", "\u{c9}"), ("\u{df}", "SS")] {
        let failure = parameters_for_schema(&record(first, second), ParameterMode::Named).unwrap_err();
        assert_failure(
            &failure,
            Status::InvalidArguments,
            &[&format!("children named {first:?} and {second:?}")],
        );
    }
}

/// A type no BigQuery parameter covers is refused by the field that carries it, which inside a
/// struct is not the bound parameter's own.
#[test]
fn an_unsupported_nested_type_names_its_field() {
    let schema = Schema::new(vec![Field::new(
        "record",
        DataType::Struct(
            vec![Arc::new(Field::new(
                "tags",
                DataType::Union(arrow_schema::UnionFields::empty(), arrow_schema::UnionMode::Dense),
                true,
            ))]
            .into(),
        ),
        true,
    )]);
    let failure = parameters_for_schema(&schema, ParameterMode::Positional).unwrap_err();
    assert_eq!(failure.status, Status::NotImplemented);
    assert_eq!(
        failure.message,
        "bound BigQuery parameter 0: Arrow field \"tags\" has type Union(Dense), which no \
         BigQuery query parameter type covers"
    );
}
