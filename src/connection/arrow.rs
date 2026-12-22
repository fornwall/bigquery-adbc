//! Arrow builders for ADBC metadata lists, structs, and dense unions.

use std::sync::Arc;

use adbc_core::error::Result;
use arrow_array::{
    Array, ArrayRef, ListArray, RecordBatch, RecordBatchIterator, RecordBatchReader, StringArray, StructArray,
    UnionArray, new_empty_array,
};
use arrow_buffer::{NullBufferBuilder, OffsetBufferBuilder, ScalarBuffer};
use arrow_schema::{DataType, Field, SchemaRef, UnionMode};

use super::table_metadata::{ScannedCatalog, ScannedSchema};

/// Appends `value` to a dense union member, returning the offset it landed at.
pub(super) fn union_offset<T>(values: &mut Vec<T>, value: T) -> i32 {
    let offset = values.len();
    values.push(value);
    i32::try_from(offset).expect("metadata value counts fit i32 union offsets")
}

/// Builds a dense union from an `adbc_core::schemas` constant. Members absent from `members` get
/// empty arrays of their declared types.
pub(super) fn dense_union(
    data_type: &DataType,
    type_ids: Vec<i8>,
    offsets: Vec<i32>,
    members: &[(i8, ArrayRef)],
) -> Result<ArrayRef> {
    let DataType::Union(union_fields, UnionMode::Dense) = data_type else {
        unreachable!("ADBC metadata values use a dense union")
    };
    let children = union_fields
        .iter()
        .map(|(type_id, field)| {
            members
                .iter()
                .find(|(member, _)| *member == type_id)
                .map_or_else(|| new_empty_array(field.data_type()), |(_, array)| array.clone())
        })
        .collect();
    Ok(Arc::new(UnionArray::try_new(
        union_fields.clone(),
        ScalarBuffer::from(type_ids),
        Some(ScalarBuffer::from(offsets)),
        children,
    )?))
}

/// Flattens each parent's children into a list column, with a null list where there are none to
/// report.
pub(super) fn list_array<'a, P, I: IntoIterator, A: Array + 'static>(
    parents: &'a [P],
    children: impl Fn(&'a P) -> Option<I>,
    build: impl FnOnce(&[I::Item]) -> Result<A>,
) -> Result<ArrayRef> {
    let mut flattened = Vec::new();
    let mut offsets = OffsetBufferBuilder::<i32>::new(parents.len());
    let mut nulls = NullBufferBuilder::new(parents.len());
    for parent in parents {
        let items = children(parent);
        nulls.append(items.is_some());
        let start = flattened.len();
        flattened.extend(items.into_iter().flatten());
        offsets.push_length(flattened.len() - start);
    }
    let values = build(&flattened)?;
    Ok(Arc::new(ListArray::try_new(
        Arc::new(Field::new_list_field(values.data_type().clone(), true)),
        offsets.finish(),
        Arc::new(values),
        nulls.finish(),
    )?))
}

/// The `GetObjects` or `GetStatistics` result, whose shapes differ only in the `children` they list
/// for each dataset, built by `build`.
pub(super) fn listing_reader<'a, I: IntoIterator>(
    schema: &SchemaRef,
    db_schema_type: &DataType,
    catalog: Option<&'a ScannedCatalog>,
    children: impl Fn(&'a ScannedSchema) -> Option<I>,
    build: impl FnOnce(&[I::Item]) -> Result<StructArray>,
) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
    let catalogs = Vec::from_iter(catalog);
    let names = StringArray::from_iter_values(catalogs.iter().map(|catalog| catalog.name.as_str()));
    let db_schemas = list_array(
        &catalogs,
        |catalog| catalog.db_schemas.as_deref(),
        |db_schemas| {
            let names = StringArray::from_iter_values(db_schemas.iter().map(|db_schema| db_schema.name.as_str()));
            struct_array(
                db_schema_type,
                vec![
                    Arc::new(names),
                    list_array(db_schemas, |db_schema| children(db_schema), build)?,
                ],
            )
        },
    )?;
    single_batch_reader(schema, vec![Arc::new(names), db_schemas])
}

/// An array of the struct type `data_type`.
pub(super) fn struct_array(data_type: &DataType, columns: Vec<ArrayRef>) -> Result<StructArray> {
    let DataType::Struct(fields) = data_type else {
        unreachable!("ADBC nested metadata types are structs")
    };
    Ok(StructArray::try_new(fields.clone(), columns, None)?)
}

/// A reader of one batch.
pub(super) fn single_batch_reader(
    schema: &SchemaRef,
    columns: Vec<ArrayRef>,
) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
    let batch = RecordBatch::try_new(schema.clone(), columns)?;
    Ok(Box::new(RecordBatchIterator::new([Ok(batch)], schema.clone())))
}
