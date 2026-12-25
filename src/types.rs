//! BigQuery's types, and the Arrow types and fields they map to.
//!
//! BigQuery names most types twice. Its REST API reports `INTEGER`, `FLOAT`, `BOOLEAN` and `RECORD`
//! for what GoogleSQL calls `INT64`, `FLOAT64`, `BOOL` and `STRUCT`, and GoogleSQL accepts neither
//! `FLOAT` nor `RECORD`. `BIGQUERY:type` field metadata is a GoogleSQL type literal, so a caller can
//! cast to it, repeat it in DDL, or nest it in an `ARRAY<...>` or `STRUCT<...>`.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::ops::Range;

use adbc_core::error::{Error, Result};
use arrow_array::cast::AsArray as _;
use arrow_array::{Array, ArrayRef, OffsetSizeTrait, downcast_dictionary_array, downcast_primitive_array};
use arrow_buffer::{ArrowNativeType, Buffer};
use arrow_schema::{DataType, Field, Fields, IntervalUnit, Metadata, TimeUnit};

use crate::error::{invalid_argument, not_implemented};
use crate::metadata;

pub(crate) mod cast;
pub(crate) mod decimal;
pub(crate) mod schema;
pub(crate) mod temporal;

use decimal::{BIGNUMERIC_PRECISION, BIGNUMERIC_SCALE, NUMERIC_PRECISION, NUMERIC_SCALE, decimal_mapping};

/// The deepest schema that the driver accepts from a caller or in Arrow IPC. BigQuery caps STRUCT
/// nesting at 15 levels, so any real schema fits; the bound exists because a stack overflow aborts
/// the host process instead of unwinding through the FFI `catch_unwind` guard.
///
/// What BigQuery sends as JSON is bounded by the JSON instead. serde_json refuses more than 128
/// levels, which a schema of 63 levels reaches. The row scanner has no schema to go by, so it has a
/// limit of its own, `MAX_DEPTH`: enough for each of those levels to be an array of records.
pub(crate) const MAX_SCHEMA_NESTING_DEPTH: usize = 32;

/// A field's position in its field list, and its name.
pub(crate) type NamedField<'a> = (usize, &'a str);

/// A column or STRUCT field name as BigQuery compares names case-insensitively: by full Unicode
/// uppercase mapping (observed, not documented). `é` and `É`, `ı` and `I`, `ß` and `SS`, and `ﬁ`
/// and `FI` collide, while `ß` and `ẞ`, `k` and the Kelvin sign `K`, and `İ` and `i` stay
/// distinct, which lowercasing would get wrong in both directions.
///
/// A query parameter's own name folds only ASCII case (see [`str::to_ascii_uppercase`]): `é` and
/// `É` are two parameters, and `@É` does not reference one named `é` (observed).
pub(crate) fn folded_name(name: &str) -> String {
    name.to_uppercase()
}

/// The first field, in field order, whose name equals an earlier field's under `fold`, either
/// [`folded_name`] or ASCII uppercasing, paired with the earliest such field: what a left-to-right
/// scan would report.
pub(crate) fn case_duplicate(fields: &Fields, fold: fn(&str) -> String) -> Option<(NamedField<'_>, NamedField<'_>)> {
    let mut seen = HashMap::with_capacity(fields.len());
    fields
        .iter()
        .map(|field| field.name().as_str())
        .enumerate()
        .find_map(|named| match seen.entry(fold(named.1)) {
            Entry::Occupied(first) => Some((*first.get(), named)),
            Entry::Vacant(slot) => {
                slot.insert(named);
                None
            }
        })
}

/// Rejects schemas nested deeper than [`MAX_SCHEMA_NESTING_DEPTH`], iteratively, before a
/// recursive converter sees a caller-supplied schema.
pub(crate) fn validate_schema_nesting(fields: &Fields, context: &str) -> Result<()> {
    let mut stack: Vec<(&str, &DataType, usize)> = fields
        .iter()
        .map(|field| (field.name().as_str(), field.data_type(), 1))
        .collect();
    while let Some((name, data_type, depth)) = stack.pop() {
        if depth > MAX_SCHEMA_NESTING_DEPTH {
            return Err(invalid_argument(format!(
                "{context} field {name:?} is nested {depth} levels deep; the maximum is \
                 {MAX_SCHEMA_NESTING_DEPTH}"
            )));
        }
        // A dictionary adds no BigQuery nesting, but the recursive converters still descend into its
        // values.
        if let DataType::Dictionary(_, values) = data_type {
            stack.push((name, values, depth + 1));
        }
        for child in child_fields(data_type) {
            stack.push((child.name().as_str(), child.data_type(), depth + 1));
        }
    }
    Ok(())
}

/// The fields of the child arrays of `data_type`. A dictionary's values are not a child.
pub(crate) fn child_fields(data_type: &DataType) -> Vec<&Field> {
    match data_type {
        DataType::Struct(fields) => fields.iter().map(AsRef::as_ref).collect(),
        DataType::Union(fields, _) => fields.iter().map(|(_, field)| field.as_ref()).collect(),
        DataType::List(item)
        | DataType::LargeList(item)
        | DataType::ListView(item)
        | DataType::LargeListView(item)
        | DataType::FixedSizeList(item, _)
        | DataType::Map(item, _) => vec![item],
        DataType::RunEndEncoded(run_ends, values) => vec![run_ends, values],
        _ => vec![],
    }
}

/// The values of a primitive `array` of any type. `Array::to_data` has them too, but costs as much as
/// a small batch does.
pub(crate) fn values_buffer(array: &dyn Array) -> &Buffer {
    downcast_primitive_array!(
        array => array.values().inner(),
        data_type => unreachable!("{data_type} is not a primitive type"),
    )
}

/// Where a list has its values: the range of them that belongs to each row.
pub(crate) type Entries<'a> = Box<dyn Fn(usize) -> Range<usize> + 'a>;

/// The values of a list `column` of any layout, and which of them each row has. A NULL list can
/// have values too.
pub(crate) fn list_entries(column: &dyn Array) -> Option<(&ArrayRef, Entries<'_>)> {
    fn list<O: OffsetSizeTrait>(column: &dyn Array) -> (&ArrayRef, Entries<'_>) {
        let list = column.as_list::<O>();
        #[expect(clippy::indexing_slicing, reason = "a list has an offset more than rows")]
        let entry = move |row: usize| list.value_offsets()[row].as_usize()..list.value_offsets()[row + 1].as_usize();
        (list.values(), Box::new(entry))
    }
    fn view<O: OffsetSizeTrait>(column: &dyn Array) -> (&ArrayRef, Entries<'_>) {
        let list = column.as_list_view::<O>();
        let entry = move |row| {
            let start = list.value_offset(row).as_usize();
            start..start + list.value_size(row).as_usize()
        };
        (list.values(), Box::new(entry))
    }
    Some(match column.data_type() {
        DataType::List(_) => list::<i32>(column),
        DataType::LargeList(_) => list::<i64>(column),
        DataType::ListView(_) => view::<i32>(column),
        DataType::LargeListView(_) => view::<i64>(column),
        DataType::FixedSizeList(_, size) => {
            let size = size.as_usize();
            let values = column.as_fixed_size_list().values();
            (values, Box::new(move |row| row * size..(row + 1) * size))
        }
        _ => return None,
    })
}

/// Which of the values of a dictionary each row has that is not NULL.
pub(crate) type Keys<'a> = Box<dyn Fn(usize) -> usize + 'a>;

/// The values of a dictionary `column`, and which of them each row has.
pub(crate) fn dictionary_keys(column: &dyn Array) -> Option<(&ArrayRef, Keys<'_>)> {
    Some(downcast_dictionary_array!(
        column => {
            let keys: &[_] = column.keys().values();
            #[expect(clippy::indexing_slicing, reason = "each row has a key, if only a hidden one")]
            let key = move |row: usize| keys[row].as_usize();
            (column.values(), Box::new(key))
        },
        _ => return None,
    ))
}

/// The Arrow extension-type metadata keys defined by the Arrow specification.
pub(crate) const ARROW_EXTENSION_NAME_KEY: &str = "ARROW:extension:name";
/// See [`ARROW_EXTENSION_NAME_KEY`].
pub(crate) const ARROW_EXTENSION_METADATA_KEY: &str = "ARROW:extension:metadata";

const JSON_EXTENSION_NAME: &str = "arrow.json";
const GEOGRAPHY_EXTENSION_NAME: &str = "geoarrow.wkt";
const GEOGRAPHY_EXTENSION_METADATA: &str = r#"{"crs":"EPSG:4326","crs_type":"authority_code","edges":"spherical"}"#;

/// Inserts the Arrow extension type of a GEOGRAPHY or JSON column; no other type has one.
pub(crate) fn insert_extension_metadata(kind: BigQueryType, metadata: &mut Metadata) {
    let name = match kind {
        BigQueryType::Geography => {
            metadata.insert(ARROW_EXTENSION_METADATA_KEY, GEOGRAPHY_EXTENSION_METADATA);
            GEOGRAPHY_EXTENSION_NAME
        }
        BigQueryType::Json => JSON_EXTENSION_NAME,
        _ => return,
    };
    metadata.insert(ARROW_EXTENSION_NAME_KEY, name);
}

/// Whether a field's `BIGQUERY:type` metadata names a type other than the one its Arrow extension
/// implies. The metadata decides the field's type (see [`scalar_arrow_field_type`]).
pub(crate) fn extension_overridden_by_metadata(field: &Field) -> bool {
    extension_type(field).is_some_and(|kind| {
        field
            .metadata()
            .get(metadata::TYPE)
            .is_some_and(|name| BigQueryType::from_sql(name) != Some(kind))
    })
}

/// The BigQuery type a field's Arrow extension name implies; the inverse of
/// [`insert_extension_metadata`].
pub(crate) fn extension_type(field: &Field) -> Option<BigQueryType> {
    match field.metadata().get(ARROW_EXTENSION_NAME_KEY)?.as_str() {
        JSON_EXTENSION_NAME => Some(BigQueryType::Json),
        GEOGRAPHY_EXTENSION_NAME => Some(BigQueryType::Geography),
        _ => None,
    }
}

/// Names the input surface a rejected `BIGQUERY:type` value came from.
pub(crate) const INGEST_FIELD: &str = "bulk ingest field";
/// The parameter-binding counterpart of [`INGEST_FIELD`].
pub(crate) const PARAMETER_FIELD: &str = "query parameter field";

macro_rules! bigquery_types {
    ($($variant:ident => $sql:literal, $rest:literal, $alias:literal;)+) => {
        /// A BigQuery type, independent of how the current namespace spells it.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub(crate) enum BigQueryType {
            $($variant,)+
        }

        impl BigQueryType {
            const ALL: &'static [Self] = &[$(Self::$variant,)+];

            /// The GoogleSQL name, the REST name, and a REST spelling that BigQuery accepts but
            /// never reports.
            const fn names(self) -> [&'static str; 3] {
                match self {
                    $(Self::$variant => [$sql, $rest, $alias],)+
                }
            }
        }
    };
}

bigquery_types! {
    String     => "STRING",     "STRING",     "STRING";
    Bytes      => "BYTES",      "BYTES",      "BYTES";
    Int64      => "INT64",      "INTEGER",    "INTEGER";
    Float64    => "FLOAT64",    "FLOAT",      "FLOAT";
    Bool       => "BOOL",       "BOOLEAN",    "BOOLEAN";
    Timestamp  => "TIMESTAMP",  "TIMESTAMP",  "TIMESTAMP";
    Date       => "DATE",       "DATE",       "DATE";
    Time       => "TIME",       "TIME",       "TIME";
    DateTime   => "DATETIME",   "DATETIME",   "DATETIME";
    Numeric    => "NUMERIC",    "NUMERIC",    "DECIMAL";
    BigNumeric => "BIGNUMERIC", "BIGNUMERIC", "BIGDECIMAL";
    Interval   => "INTERVAL",   "INTERVAL",   "INTERVAL";
    Geography  => "GEOGRAPHY",  "GEOGRAPHY",  "GEOGRAPHY";
    Json       => "JSON",       "JSON",       "JSON";
    Struct     => "STRUCT",     "RECORD",     "RECORD";
    Range      => "RANGE",      "RANGE",      "RANGE";
}

impl BigQueryType {
    /// The GoogleSQL name, which is what `BIGQUERY:type` metadata carries. For a composite type
    /// this is only the head: the metadata spells out `STRUCT<...>` or `RANGE<...>`.
    pub(crate) const fn sql(self) -> &'static str {
        let [sql, ..] = self.names();
        sql
    }

    /// The REST `TableFieldSchema.type` name, which is what BigQuery's JSON API uses.
    pub(crate) const fn rest(self) -> &'static str {
        let [_, rest, _] = self.names();
        rest
    }

    /// Whether the type is complete on its own, rather than parameterized by element types.
    pub(crate) const fn is_scalar(self) -> bool {
        !matches!(self, Self::Struct | Self::Range)
    }

    pub(crate) const fn is_decimal(self) -> bool {
        matches!(self, Self::Numeric | Self::BigNumeric)
    }

    /// The canonical Arrow type for a scalar BigQuery type: what a query result decodes into and
    /// what an inferred query parameter is built from. `None` for the composite types, whose
    /// Arrow shape is parameterized.
    pub(crate) fn canonical_data_type(self) -> Option<DataType> {
        Some(match self {
            Self::String | Self::Geography | Self::Json => DataType::Utf8,
            Self::Bytes => DataType::Binary,
            Self::Int64 => DataType::Int64,
            Self::Float64 => DataType::Float64,
            Self::Bool => DataType::Boolean,
            Self::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            Self::Date => DataType::Date32,
            Self::Time => DataType::Time64(TimeUnit::Microsecond),
            Self::DateTime => DataType::Timestamp(TimeUnit::Microsecond, None),
            Self::Numeric => DataType::Decimal128(NUMERIC_PRECISION, NUMERIC_SCALE),
            Self::BigNumeric => DataType::Decimal256(BIGNUMERIC_PRECISION, BIGNUMERIC_SCALE),
            Self::Interval => DataType::Interval(IntervalUnit::MonthDayNano),
            Self::Struct | Self::Range => return None,
        })
    }

    /// The type whose canonical Arrow type is `data_type`; `STRING` for the three that share one.
    pub(crate) fn of_canonical(data_type: &DataType) -> Option<Self> {
        Self::ALL
            .iter()
            .copied()
            .find(|kind| kind.canonical_data_type().as_ref() == Some(data_type))
    }

    /// Parses a GoogleSQL type name: the only spelling the driver emits, and therefore the only
    /// one it accepts in caller-supplied `BIGQUERY:type` metadata.
    pub(crate) fn from_sql(name: &str) -> Option<Self> {
        Self::ALL.iter().copied().find(|kind| kind.sql() == name)
    }

    /// Parses a type name from a BigQuery REST response, which may use either namespace: the API
    /// reports the legacy names but accepts and echoes the GoogleSQL ones.
    pub(crate) fn from_rest(name: &str) -> Option<Self> {
        Self::ALL.iter().copied().find(|kind| kind.names().contains(&name))
    }

    /// Parses the element type of a RANGE, which BigQuery supports only over these three. They
    /// have the same name in both namespaces.
    pub(crate) fn range_element(name: &str) -> Option<Self> {
        Self::from_rest(name).filter(|kind| matches!(kind, Self::Date | Self::DateTime | Self::Timestamp))
    }

    /// Whether metadata naming this type may annotate an Arrow field the driver inferred as
    /// `inferred`. A BigQuery `JSON` or `GEOGRAPHY` column is an Arrow string.
    pub(crate) fn annotates(self, inferred: Self) -> bool {
        self == inferred || (matches!(self, Self::Json | Self::Geography) && inferred == Self::String)
    }
}

/// The type that `BIGQUERY:type` metadata gives a field whose Arrow type implies `inferred`.
///
/// Only the GoogleSQL names that query results have are accepted. `subject` names the kind of field
/// in errors.
pub(crate) fn metadata_type(
    field: &Field,
    name: &str,
    inferred: Option<BigQueryType>,
    subject: &str,
) -> Result<BigQueryType> {
    let Some(kind) = BigQueryType::from_sql(name) else {
        // A composite on a scalar field, bare or parameterized, is a mismatch like `STRING` on an
        // `Int64`, not an unimplemented type; composites are resolved by their own converters.
        if is_composite_literal(name) {
            return Err(incompatible_metadata_error(field, name));
        }
        return Err(match BigQueryType::from_rest(name) {
            Some(kind) => invalid_argument(format!(
                "BigQuery type metadata {name:?} for {subject} {:?} is not a GoogleSQL type name; use \
                 {:?}",
                field.name(),
                kind.sql()
            )),
            None => not_implemented(format!(
                "BigQuery type {name:?} is not implemented for {subject} {:?}",
                field.name()
            )),
        });
    };
    if !kind.is_scalar() || !inferred.is_some_and(|inferred| kind.annotates(inferred)) {
        return Err(incompatible_metadata_error(field, name));
    }
    Ok(kind)
}

/// Whether `name` spells a parameterized `ARRAY<...>`, `STRUCT<...>` or `RANGE<...>` type.
pub(crate) fn is_composite_literal(name: &str) -> bool {
    ["ARRAY<", "STRUCT<", "RANGE<"]
        .iter()
        .any(|head| name.starts_with(head))
}

/// The item field of an Arrow list as the type converters read it: under the list's name, which
/// errors can then give, and with the element type of the list's `ARRAY<X>` metadata if the item has
/// none of its own. Other metadata of the list is refused.
///
/// Nothing parses the fields of an `ARRAY<STRUCT<...>>`, so the item's Arrow type describes it.
pub(crate) fn array_item_field(list: &Field, item: &Field) -> Result<Field> {
    let element = match list.metadata().get(metadata::TYPE) {
        Some(rich_type) => Some(
            rich_type
                .strip_prefix("ARRAY<")
                .and_then(|element| element.strip_suffix('>'))
                .ok_or_else(|| incompatible_metadata_error(list, rich_type))?,
        ),
        None => None,
    };
    let mut item = item.clone().with_name(list.name());
    if let Some(element) = element.filter(|element| !element.starts_with("STRUCT<"))
        && !item.metadata().contains_key(metadata::TYPE)
    {
        item.metadata_mut()
            .insert(metadata::TYPE.to_owned(), element.to_owned());
    }
    Ok(item)
}

/// The refusal for an Arrow list whose items convert to arrays, which BigQuery has no type for.
pub(crate) fn nested_array_error(list: &Field) -> Error {
    not_implemented(format!(
        "Arrow field {:?} is a list of lists, but a BigQuery array cannot contain arrays \
         directly; wrap each inner list in a STRUCT",
        list.name()
    ))
}

/// A field's `BIGQUERY:type` metadata when it names a parameterized RANGE. Matching the opening
/// angle bracket keeps a future type named `RANGEx` from being read as a range.
pub(crate) fn range_metadata(field: &Field) -> Option<&str> {
    field
        .metadata()
        .get(metadata::TYPE)
        .map(String::as_str)
        .filter(|rich_type| rich_type.starts_with("RANGE<"))
}

/// The element type of a struct field with `RANGE<...>` metadata, or `None` for a STRUCT.
///
/// Refuses other metadata, and a RANGE whose fields are not exactly `start` and `end`, of Arrow
/// types that map to the element type. The caller converts their values.
pub(crate) fn range_field_element(field: &Field, fields: &Fields, subject: &str) -> Result<Option<BigQueryType>> {
    let Some(rich_type) = field.metadata().get(metadata::TYPE) else {
        return Ok(None);
    };
    // Looser than [`range_metadata`], so malformed range metadata such as `RANGE` or `RANGE<DATE`
    // is reported as a bad range rather than treated as some other type.
    if !rich_type.starts_with("RANGE") {
        return if rich_type.starts_with("STRUCT<") {
            Ok(None)
        } else {
            Err(incompatible_metadata_error(field, rich_type))
        };
    }
    let Some(name) = rich_type
        .strip_prefix("RANGE<")
        .and_then(|value| value.strip_suffix('>'))
    else {
        return Err(invalid_argument(format!(
            "BigQuery RANGE type metadata {rich_type:?} is invalid for {subject} {:?}",
            field.name()
        )));
    };
    let Some(element) = BigQueryType::range_element(name) else {
        return Err(invalid_argument(format!(
            "BigQuery RANGE element type {name:?} is invalid for {subject} {:?}; use DATE, DATETIME, or TIMESTAMP",
            field.name()
        )));
    };
    let is_bound =
        |bound: &Field, name| bound.name() == name && inferred_scalar_type(bound.data_type()) == Some(element);
    if !matches!(&fields[..], [start, end] if is_bound(start, "start") && is_bound(end, "end")) {
        return Err(invalid_argument(format!(
            "BigQuery RANGE<{element}> {subject} {:?} must be an Arrow struct of exactly two \
             fields, start and end, each of an Arrow {element} type such as {}",
            field.name(),
            element.canonical_data_type().unwrap_or(DataType::Null),
            element = element.sql(),
        )));
    }
    Ok(Some(element))
}

/// The BigQuery type of a field with a scalar Arrow type, which `BIGQUERY:type` or Arrow extension
/// metadata can refine. `None` for composites, which their callers resolve.
///
/// Query parameters, bulk ingest and CSV seeds share this mapping and the rules for composites in
/// this module. They differ only where a parameter is one value and a column a declared domain:
///
/// - `UInt64` is INT64 here. A parameter checks that its value fits, while ingest refuses the
///   column.
/// - `Null` is a typed NULL as a parameter, `STRING` unless annotated. An appended column takes the
///   type of the table's column, and any other is refused.
/// - `Duration` is INTERVAL for parameters and ingest. A CSV seed refuses it unannotated, since
///   BigQuery, not the driver, parses a seed's values.
pub(crate) fn scalar_arrow_field_type(
    data_type: &DataType,
    field: &Field,
    subject: &str,
) -> Result<Option<BigQueryType>> {
    if data_type.is_decimal() {
        return Ok(Some(match decimal_field_mapping(data_type, field, subject)? {
            DataType::Decimal128(..) => BigQueryType::Numeric,
            _ => BigQueryType::BigNumeric,
        }));
    }
    let Some(inferred) = inferred_scalar_type(data_type) else {
        return Ok(None);
    };
    // Only an Arrow string can carry a BigQuery type its physical type does not imply, and only
    // when no `BIGQUERY:type` metadata already says what it is.
    if inferred == BigQueryType::String
        && !field.metadata().contains_key(metadata::TYPE)
        && let Some(kind) = extension_type(field)
    {
        return Ok(Some(kind));
    }
    match field.metadata().get(metadata::TYPE) {
        Some(name) => metadata_type(field, name, Some(inferred), subject).map(Some),
        None => Ok(Some(inferred)),
    }
}

/// The BigQuery type that an Arrow type implies without metadata. `None` for decimals, whose
/// precision and scale decide, for composites, and for types that BigQuery does not have.
fn inferred_scalar_type(data_type: &DataType) -> Option<BigQueryType> {
    Some(match data_type {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => BigQueryType::String,
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::FixedSizeBinary(_) => {
            BigQueryType::Bytes
        }
        DataType::Boolean => BigQueryType::Bool,
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => BigQueryType::Int64,
        DataType::Float16 | DataType::Float32 | DataType::Float64 => BigQueryType::Float64,
        DataType::Date32 | DataType::Date64 => BigQueryType::Date,
        // Arrow defines `Time32` only in seconds and milliseconds and `Time64` only in micro- and
        // nanoseconds. Another unit is an invalid type, refused here rather than per value.
        DataType::Time32(TimeUnit::Second | TimeUnit::Millisecond)
        | DataType::Time64(TimeUnit::Microsecond | TimeUnit::Nanosecond) => BigQueryType::Time,
        DataType::Timestamp(_, timezone) => {
            if timestamp_is_zoned(timezone.as_deref()) {
                BigQueryType::Timestamp
            } else {
                BigQueryType::DateTime
            }
        }
        DataType::Interval(_) => BigQueryType::Interval,
        _ => return None,
    })
}

/// Whether an Arrow timestamp with this timezone is a TIMESTAMP and not a DATETIME. An empty one is
/// no timezone.
pub(crate) fn timestamp_is_zoned(timezone: Option<&str>) -> bool {
    timezone.is_some_and(|timezone| !timezone.is_empty())
}

/// The Arrow layout a scalar column is normalized to: the canonical layout of the BigQuery type
/// its physical Arrow type implies, which is also the layout a query result decodes into.
pub(crate) fn canonical_scalar_data_type(data_type: &DataType) -> Option<DataType> {
    inferred_scalar_type(data_type)?.canonical_data_type()
}

/// The decimal type a decimal field's `BIGQUERY:type` metadata names, if it has any.
pub(crate) fn requested_decimal_type(field: &Field, subject: &str) -> Result<Option<BigQueryType>> {
    let Some(name) = field.metadata().get(metadata::TYPE) else {
        return Ok(None);
    };
    let decimal = BigQueryType::from_sql(name).filter(|kind| kind.is_decimal());
    metadata_type(field, name, decimal, subject).map(Some)
}

/// The Arrow type of the BigQuery decimal that holds every value of the Arrow decimal `data_type`
/// that `field` carries: the one its metadata names, else the narrowest.
pub(crate) fn decimal_field_mapping(data_type: &DataType, field: &Field, subject: &str) -> Result<DataType> {
    decimal_mapping(data_type, requested_decimal_type(field, subject)?)
        .map_err(|reason| invalid_argument(format!("Arrow {subject} {:?} is invalid: {reason}", field.name())))
}

/// The error for `BIGQUERY:type` metadata that cannot describe the Arrow field it annotates.
fn incompatible_metadata_error(field: &Field, name: &str) -> Error {
    invalid_argument(format!(
        "BigQuery type metadata {name:?} is incompatible with Arrow field {:?} of type {}",
        field.name(),
        field.data_type()
    ))
}

#[cfg(test)]
mod tests;
