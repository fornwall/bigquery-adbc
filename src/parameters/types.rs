//! The BigQuery parameter type of a bound Arrow field, derived once per binding.

use adbc_core::error::Result;
use arrow_schema::{DataType, Field, Fields};

use crate::error::{invalid_argument, not_implemented};
use crate::metadata;
use crate::rest::model::{QueryParameterStructType, QueryParameterType};
use crate::types::{
    BigQueryType, PARAMETER_FIELD, array_item_field, case_duplicate, folded_name, is_composite_literal, metadata_type,
    nested_array_error, range_field_element, scalar_arrow_field_type,
};

pub(super) fn parameter_type(field: &Field) -> Result<QueryParameterType> {
    parameter_type_for(field.data_type(), field)
}

fn named(name: &str) -> QueryParameterType {
    QueryParameterType {
        r#type: name.to_owned(),
        ..Default::default()
    }
}

/// The type of a `Null` or `Duration` field, which [`scalar_arrow_field_type`] leaves to this module.
///
/// A `Null` array holds only NULLs, which every scalar type has, so its metadata may name any
/// scalar type: a typed NULL needs no typed array. Unannotated, it binds as a `STRING` NULL. Bulk
/// ingest stores a duration as an INTERVAL, so one must bind as that to be compared with it.
fn implied_scalar_type(field: &Field, data_type: &DataType) -> Result<BigQueryType> {
    let is_null = data_type == &DataType::Null;
    let Some(name) = field.metadata().get(metadata::TYPE) else {
        return Ok(if is_null {
            BigQueryType::String
        } else {
            BigQueryType::Interval
        });
    };
    // BigQuery takes a NULL of a composite type, but nothing parses one out of metadata; a null
    // List or Struct field carries its shape instead.
    if is_null && is_composite_literal(name) {
        return Err(not_implemented(format!(
            "Arrow parameter field {:?} has type Null, which binds only a scalar BigQuery type, \
             not {name:?}; bind a null List or Struct field of that type instead",
            field.name()
        )));
    }
    let implied = if is_null {
        BigQueryType::from_sql(name)
    } else {
        Some(BigQueryType::Interval)
    };
    metadata_type(field, name, implied, PARAMETER_FIELD)
}

fn parameter_type_for(data_type: &DataType, field: &Field) -> Result<QueryParameterType> {
    if let Some(kind) = scalar_arrow_field_type(data_type, field, PARAMETER_FIELD)? {
        return Ok(named(kind.sql()));
    }
    match data_type {
        DataType::Null | DataType::Duration(_) => Ok(named(implied_scalar_type(field, data_type)?.sql())),
        DataType::List(item)
        | DataType::ListView(item)
        | DataType::FixedSizeList(item, _)
        | DataType::LargeList(item)
        | DataType::LargeListView(item) => {
            let item = array_item_field(field, item)?;
            let element_type = parameter_type(&item)?;
            if element_type.r#type == "ARRAY" {
                return Err(nested_array_error(field));
            }
            Ok(QueryParameterType {
                array_type: Some(Box::new(element_type)),
                ..named("ARRAY")
            })
        }
        DataType::Dictionary(_, value_type) => parameter_type_for(value_type, field),
        DataType::Struct(fields) => match range_field_element(field, fields, PARAMETER_FIELD)? {
            Some(element) => Ok(QueryParameterType {
                range_element_type: Some(Box::new(named(element.sql()))),
                ..named(BigQueryType::Range.sql())
            }),
            None => struct_parameter_type(field, fields),
        },
        data_type => Err(not_implemented(format!(
            "Arrow field {:?} has type {data_type}, which no BigQuery query parameter type covers",
            field.name()
        ))),
    }
}

fn struct_parameter_type(parent: &Field, fields: &Fields) -> Result<QueryParameterType> {
    if fields.iter().any(|field| field.name().is_empty()) {
        return Err(invalid_argument(format!(
            "Arrow struct parameter field {:?} has a child with an empty name; BigQuery struct \
             fields must be named",
            parent.name()
        )));
    }
    if let Some(((_, first), (_, duplicate))) = case_duplicate(fields, folded_name) {
        let named = if first == duplicate {
            format!("more than one child named {first:?}")
        } else {
            format!("children named {first:?} and {duplicate:?}")
        };
        return Err(invalid_argument(format!(
            "Arrow struct parameter field {:?} has {named}; BigQuery struct field names are \
             case-insensitive and must be unique",
            parent.name()
        )));
    }
    let struct_types = fields
        .iter()
        .map(|field| {
            Ok(QueryParameterStructType {
                name: field.name().clone(),
                r#type: Some(Box::new(parameter_type(field)?)),
            })
        })
        .collect::<Result<_>>()?;
    Ok(QueryParameterType {
        struct_types,
        ..named("STRUCT")
    })
}
