//! Arrow builders for ADBC metadata lists, structs, and dense unions.

use std::sync::Arc;

use adbc_core::error::Result;
use arrow_array::{
    Array, ArrayRef, ArrowPrimitiveType, ListArray, PrimitiveArray, RecordBatch, RecordBatchIterator,
    RecordBatchReader, StringArray, StructArray, UnionArray, new_empty_array,
};
use arrow_buffer::{NullBufferBuilder, OffsetBufferBuilder, ScalarBuffer};
use arrow_schema::{DataType, Field, SchemaRef, UnionMode};

use super::table_metadata::{ScannedCatalog, ScannedSchema};

/// A text column. The iterator is a trait object so that every column shares one copy of this
/// code, as in [`integers`].
pub(super) fn strings<T: AsRef<str>>(values: &mut dyn Iterator<Item = Option<T>>) -> ArrayRef {
    Arc::new(StringArray::from_iter(values))
}

pub(super) fn integers<T: ArrowPrimitiveType>(values: &mut dyn Iterator<Item = Option<T::Native>>) -> ArrayRef {
    Arc::new(PrimitiveArray::<T>::from_iter(values))
}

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
    finish_list(Arc::new(build(&flattened)?), offsets, nulls)
}

/// The part of [`list_array`] that every list shares.
fn finish_list(values: ArrayRef, offsets: OffsetBufferBuilder<i32>, mut nulls: NullBufferBuilder) -> Result<ArrayRef> {
    let field = Field::new_list_field(values.data_type().clone(), true);
    Ok(Arc::new(ListArray::try_new(
        Arc::new(field),
        offsets.finish(),
        values,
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
    let names = strings(&mut catalogs.iter().map(|catalog| Some(catalog.name.as_str())));
    let db_schemas = list_array(
        &catalogs,
        |catalog| catalog.db_schemas.as_deref(),
        |db_schemas| {
            struct_array(
                db_schema_type,
                vec![
                    strings(&mut db_schemas.iter().map(|db_schema| Some(db_schema.name.as_str()))),
                    list_array(db_schemas, |db_schema| children(db_schema), build)?,
                ],
            )
        },
    )?;
    single_batch_reader(schema, vec![names, db_schemas])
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
