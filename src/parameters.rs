//! Arrow-to-BigQuery query parameter conversion.
//!
//! A [`ParameterPlan`] derives each bound field's BigQuery type once per binding ([`types`]) and
//! renders every row against it ([`values`]); [`inferred`] maps the parameters a dry run infers
//! back to Arrow.

mod inferred;
mod types;
mod values;

use adbc_core::error::{Error, Result, Status};
use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Fields, Schema};

use crate::error::{invalid_argument, invalid_data, with_remedy};
use crate::metadata;
use crate::options::ParameterMode;
use crate::rest::model::{QueryParameter, QueryParameterType, QueryParameterValue};
use crate::types::{case_duplicate, validate_schema_nesting};

pub(crate) use inferred::parameter_schema;
use types::parameter_type;
use values::parameter_value;

#[derive(Debug, Default)]
pub(crate) struct QueryParameters {
    /// `None` when the query is sent without parameters. With a mode and no values, a dry run
    /// infers the type of each placeholder.
    pub(crate) mode: Option<ParameterMode>,
    pub(crate) values: Vec<QueryParameter>,
}

impl ParameterMode {
    pub(crate) const fn as_bigquery_value(self) -> &'static str {
        match self {
            Self::Named => "NAMED",
            Self::Positional => "POSITIONAL",
        }
    }

    /// The name a parameter bound from `field` is sent under; a positional one has none.
    fn name_of(self, field: &Field) -> String {
        match self {
            Self::Named => field.name().clone(),
            Self::Positional => String::new(),
        }
    }

    /// Says what to change when BigQuery refused the placeholders of a query whose parameters were
    /// `sent` in this mode, or without parameters.
    ///
    /// BigQuery only says that "Named parameters are not supported", or positional ones, which it
    /// also says of a `?` in a query without parameters. If its wording changes, the hint is lost
    /// but not the error.
    pub(crate) fn explain_refusal(sent: Option<Self>, mut failure: Error) -> Error {
        let (refusal, remedy) = match sent {
            Some(Self::Positional) => ("Named parameters are not supported", Some(Self::Named)),
            Some(Self::Named) => ("Positional parameters are not supported", Some(Self::Positional)),
            None => ("Positional parameters are not supported", None),
        };
        if failure.message.contains(refusal) {
            let remedy = match remedy {
                Some(remedy) => format!(
                    "set {} to \"{}\"",
                    crate::options::BigQueryStatementOption::ParameterMode.as_str(),
                    remedy.as_str()
                ),
                None => "no parameters are bound to the statement: bind a value for each ? \
                         placeholder with AdbcStatementBind or AdbcStatementBindStream"
                    .to_owned(),
            };
            failure = with_remedy(failure, &remedy);
        }
        failure
    }
}

/// The parameter types of a bound schema, derived once and reused for every row of its stream.
pub(crate) struct ParameterPlan {
    mode: ParameterMode,
    types: Vec<QueryParameterType>,
}

impl ParameterPlan {
    pub(crate) fn try_new(schema: &Schema, mode: ParameterMode) -> Result<Self> {
        // Bound the nesting depth before `parameter_type` and `parameter_value` recurse into the
        // caller-supplied schema; a stack overflow would abort the host process.
        validate_schema_nesting(schema.fields(), "bound BigQuery parameter")?;
        validate_parameter_fields(schema.fields(), mode)?;
        let types = schema
            .fields()
            .iter()
            .enumerate()
            // The refusals name the Arrow field; only this knows which bound parameter it is,
            // the only handle a positional binding has.
            .map(|(index, field)| {
                parameter_type(field).map_err(|mut failure| {
                    failure.message = format!("bound BigQuery parameter {index}: {}", failure.message);
                    failure
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Self { mode, types })
    }

    /// The parameters of `batch`'s row `row`, which must exist, with `batch` carrying the schema
    /// the plan was built from. `stream_row` is the row's position in the whole bound stream,
    /// which is what an error names.
    pub(crate) fn row(&self, batch: &RecordBatch, row: usize, stream_row: usize) -> Result<Vec<QueryParameter>> {
        batch
            .schema_ref()
            .fields()
            .iter()
            .zip(batch.columns())
            .zip(&self.types)
            .enumerate()
            .map(|(index, ((field, array), parameter_type))| {
                let value = parameter_value(parameter_type, array, row).map_err(|failure| {
                    invalid_data(format!(
                        "bound BigQuery parameter {index} {:?} at row {stream_row}{failure}",
                        field.name()
                    ))
                })?;
                Ok(QueryParameter {
                    name: self.mode.name_of(field),
                    parameter_type: Some(parameter_type.clone()),
                    parameter_value: Some(value),
                })
            })
            .collect()
    }
}

/// Typed null parameters for a dry run, which reads no bound row.
pub(crate) fn parameters_for_schema(schema: &Schema, mode: ParameterMode) -> Result<Vec<QueryParameter>> {
    let ParameterPlan { mode, types } = ParameterPlan::try_new(schema, mode)?;
    Ok(schema
        .fields()
        .iter()
        .zip(types)
        .map(|(field, parameter_type)| QueryParameter {
            name: mode.name_of(field),
            parameter_type: Some(parameter_type),
            parameter_value: Some(QueryParameterValue::default()),
        })
        .collect())
}

/// Names the bound fields that a STRING NULL can have come from when BigQuery refused a STRING.
///
/// An unannotated Arrow `Null` field, which pyarrow infers for `None`, binds as one, and BigQuery
/// coerces a STRING parameter to few other types. Its message identifies the refused parameter only
/// by its place in the SQL, so every such field is named.
pub(crate) fn explain_untyped_null(schema: &Schema, failure: Error) -> Error {
    if failure.status != Status::InvalidArguments || !failure.message.contains("STRING") {
        return failure;
    }
    let untyped: Vec<String> = schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, field)| field.data_type() == &DataType::Null && !field.metadata().contains_key(metadata::TYPE))
        .map(|(index, field)| format!("{index} {:?}", field.name()))
        .collect();
    let remedy = match untyped.as_slice() {
        [] => return failure,
        [field] => format!(
            "bound parameter {field} is an Arrow Null field, which binds as a STRING NULL: where \
             the query needs another type, CAST its placeholder to that type or give the field \
             BIGQUERY:type metadata"
        ),
        fields => format!(
            "bound parameters {} are Arrow Null fields, which bind as STRING NULLs: where the \
             query needs another type, CAST their placeholders to that type or give the fields \
             BIGQUERY:type metadata",
            fields.join(", ")
        ),
    };
    with_remedy(failure, &remedy)
}

/// The longest parameter name that BigQuery accepts, in UTF-16 code units (observed, not
/// documented). Any character is allowed, since the SQL can quote the name: `` @`my param` ``.
const MAX_PARAMETER_NAME_CHARACTERS: usize = 127;

fn validate_parameter_fields(fields: &Fields, mode: ParameterMode) -> Result<()> {
    if mode != ParameterMode::Named {
        return Ok(());
    }

    for (index, field) in fields.iter().enumerate() {
        if field.name().is_empty() {
            return Err(invalid_argument(format!(
                "bound BigQuery parameter {index} has an empty field name; name the field after \
                 the @parameter it binds"
            )));
        }
        let characters = field.name().encode_utf16().count();
        if characters > MAX_PARAMETER_NAME_CHARACTERS {
            return Err(invalid_argument(format!(
                "named BigQuery parameter field {:?} is {characters} characters long; it cannot exceed \
                 {MAX_PARAMETER_NAME_CHARACTERS} characters, counting each beyond U+FFFF as two",
                field.name()
            )));
        }
    }
    if let Some(((first, first_name), (duplicate, duplicate_name))) = case_duplicate(fields, str::to_ascii_uppercase) {
        return Err(invalid_argument(format!(
            "named BigQuery parameter field {duplicate_name:?} at parameter {duplicate} \
             duplicates {first_name:?} at parameter {first}; BigQuery compares parameter names \
             ignoring ASCII case, and they must be unique"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
