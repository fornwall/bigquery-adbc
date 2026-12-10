//! Importing bound Arrow arrays, schemas and streams.
//!
//! As for any consumer of the C data interface, the producer must supply live allocations of the
//! sizes its descriptors imply: the interface carries no buffer lengths to check them against.
//! Anything else that is wrong with an input is an error. Where Arrow's importer only asserts that a
//! pointer is there, [`contain`] turns that into an error which does not poison the statement. This
//! module checks what Arrow would misread or trust: the nesting depth, counts, sizes and values.

use std::ffi::{CStr, c_int};
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use adbc_core::error::Result;
use arrow_array::ffi::{FFI_ArrowArray, FFI_ArrowSchema, from_ffi_and_data_type};
use arrow_array::ffi_stream::FFI_ArrowArrayStream;
use arrow_array::{RecordBatch, RecordBatchOptions, RecordBatchReader, StructArray};
use arrow_data::layout;
use arrow_schema::{ArrowError, DataType, Schema, SchemaRef};

use super::guard::{missing_argument, panic_message};
use crate::error::invalid_argument;
use crate::types::MAX_SCHEMA_NESTING_DEPTH;

/// The result of importing a descriptor, with what is wrong with it.
type Imported<T> = std::result::Result<T, String>;

/// Take a bound Arrow C struct named `name`, leaving the caller's struct released.
///
/// ADBC transfers bound inputs even when binding fails. Call this before validating the handle,
/// callbacks or schema so every error path drops the input. Null and released inputs have no
/// ownership to transfer and are refused.
///
/// # Safety
/// `input` must be null or point to an exclusively accessible, aligned Arrow C struct, and
/// `release` and `from_raw` must be its type's own. The caller transfers ownership of its
/// producer data and callbacks; their outputs must retain valid backing allocations and physical
/// types until released, even after this call returns.
pub(super) unsafe fn take<T>(
    input: *mut T,
    name: &str,
    release: fn(&T) -> Option<unsafe extern "C" fn(*mut T)>,
    from_raw: unsafe fn(*mut T) -> T,
) -> Result<T> {
    // SAFETY: the caller keeps the initialized struct readable; as_ref handles null.
    let Some(borrowed) = (unsafe { input.as_ref() }) else {
        return Err(missing_argument(name));
    };
    if release(borrowed).is_none() {
        return Err(invalid_argument(format!("{name} has already been released")));
    }
    // SAFETY: the caller grants exclusive ownership of this live struct. The shared borrow above
    // has ended; from_raw moves ownership and marks the source released.
    Ok(unsafe { from_raw(input) })
}

/// Run an import, in which a panic means that `descriptor` is malformed.
fn contain<T>(descriptor: &str, import: impl FnOnce() -> Imported<T>) -> Imported<T> {
    std::panic::catch_unwind(AssertUnwindSafe(import))
        .unwrap_or_else(|cause| Err(format!("malformed {descriptor}: {}", panic_message(cause.as_ref()))))
}

/// Import the schema of a batch, which the C data interface describes as a struct.
pub(super) fn import_schema(schema: &FFI_ArrowSchema) -> Imported<SchemaRef> {
    /// Arrow's importer recurses without a limit, and a stack overflow aborts the host. Importing an
    /// array recurses over its schema, so this bounds it too. The batch is at depth 0, as in
    /// [`validate_schema_nesting`](crate::types::validate_schema_nesting).
    fn check_tree(schema: &FFI_ArrowSchema, depth: usize) -> Imported<()> {
        if depth > MAX_SCHEMA_NESTING_DEPTH {
            return Err(format!(
                "it is nested {depth} levels deep; the maximum is {MAX_SCHEMA_NESTING_DEPTH}"
            ));
        }
        // Arrow takes a negative count for a huge one and would read past the children. The size of
        // this iterator is the only access to the count.
        if isize::try_from(schema.children().size_hint().0).is_err() {
            return Err("it has a negative number of children".to_owned());
        }
        schema
            .children()
            .chain(schema.dictionary())
            .try_for_each(|child| check_tree(child, depth + 1))
    }
    contain("schema", || {
        check_tree(schema, 0)?;
        if schema.format() != "+s" {
            return Err(format!(
                "its format is {:?}, but a batch of rows is a struct, \"+s\"",
                schema.format()
            ));
        }
        Schema::try_from(schema)
            .map(Arc::new)
            .map_err(|failure| failure.to_string())
    })
}

/// Import a struct array as a batch of `schema`.
///
/// # Safety
/// The producer must provide live, readable buffer and child allocations for the physical types
/// in `schema`, including every byte implied by lengths and offsets. They must remain immutable
/// and alive until the array's release callback runs.
pub(super) unsafe fn import_batch(array: FFI_ArrowArray, schema: SchemaRef) -> Imported<RecordBatch> {
    contain("array", || {
        let fields = schema.fields().clone();
        if array.num_children() != fields.len() {
            return Err(format!(
                "the array has {} columns, but its schema declares {}",
                array.num_children(),
                fields.len()
            ));
        }
        let data_type = DataType::Struct(fields.clone());
        // SAFETY: The caller vouches for the allocations behind the descriptors.
        let data = unsafe {
            check_array(&array, &data_type)?;
            from_ffi_and_data_type(array, data_type)
        }
        .map_err(|failure| failure.to_string())?;
        // Arrow's array accessors trust offsets, views and UTF-8, which its importer does not check.
        // The batch itself only has columns, and converting it below panics if one is too short.
        data.validate_data().map_err(|failure| failure.to_string())?;
        for (field, column) in fields.iter().zip(data.child_data()) {
            column
                .validate_full()
                .map_err(|failure| format!("column {:?} is invalid: {failure}", field.name()))?;
        }
        if data.null_count() != 0 {
            return Err("top-level null rows are not supported; put null values in the individual columns".to_owned());
        }
        let options = RecordBatchOptions::new().with_row_count(Some(data.len()));
        RecordBatch::try_new_with_options(schema, StructArray::from(data).into_parts().1, &options)
            .map_err(|failure| failure.to_string())
    })
}

/// Refuse an array whose counts are not those of its type, or whose sizes Arrow's importer would
/// misread. It takes a negative size for a huge one, and a buffer larger than `isize::MAX` is
/// undefined behavior as soon as it exists. It also imports nulls without a bitmap as values.
///
/// # Safety
/// As for [`import_batch`], for an array of `data_type`.
unsafe fn check_array(array: &FFI_ArrowArray, data_type: &DataType) -> Imported<()> {
    /// Arrow computes the size of most buffers in bits, and panics if that overflows. It computes
    /// the others in bytes: one element more than the length, of at most 16 bytes each.
    const MAX_ELEMENTS: usize = isize::MAX.unsigned_abs() / 16 - 1;

    // Arrow reads the buffers of a dictionary array by its key type.
    if let DataType::Dictionary(key, _) = data_type
        && !key.is_dictionary_key_type()
    {
        return Err(format!("the dictionary key type {key} is not an integer type"));
    }
    let Some(end) = array
        .len()
        .checked_add(array.offset())
        .filter(|&end| end <= MAX_ELEMENTS)
    else {
        return Err(format!(
            "the {data_type} array has a negative or impossible length or offset"
        ));
    };

    let layout = layout(data_type);
    let buffers = array.num_buffers();
    let expected = usize::from(layout.can_contain_null_mask) + layout.buffers.len() + usize::from(layout.variadic);
    // A negative count is a huge one here, which only a variadic type could take for valid.
    if buffers < expected || (buffers > expected && !layout.variadic) || isize::try_from(buffers).is_err() {
        return Err(format!(
            "the {data_type} array has {} buffers, but its type has {expected}",
            buffers.cast_signed()
        ));
    }
    if let Some(nulls @ 1..) = array.null_count_opt()
        && layout.can_contain_null_mask
        && array.buffer(0).is_null()
    {
        return Err(format!(
            "the {data_type} array declares {nulls} nulls but has no validity bitmap"
        ));
    }

    // Arrow reports null offsets itself, and does not read those of an empty array.
    let has_negative_size = match data_type {
        DataType::Utf8 | DataType::Binary if end > 0 && !array.buffer(1).is_null() => {
            // SAFETY: The producer supplies end + 1 offsets.
            unsafe { array.buffer(1).cast::<i32>().add(end).read_unaligned() < 0 }
        }
        DataType::LargeUtf8 | DataType::LargeBinary if end > 0 && !array.buffer(1).is_null() => {
            // SAFETY: As above.
            unsafe { array.buffer(1).cast::<i64>().add(end).read_unaligned() < 0 }
        }
        DataType::Utf8View | DataType::BinaryView if buffers > expected => {
            let lengths = array.buffer(buffers - 1).cast::<i64>();
            // SAFETY: The producer supplies the length of each buffer beyond the expected ones.
            lengths.is_null() || (0..buffers - expected).any(|index| unsafe { lengths.add(index).read_unaligned() < 0 })
        }
        _ => false,
    };
    if has_negative_size {
        return Err(format!("the {data_type} array has a missing or negative buffer size"));
    }

    let children: Vec<&DataType> = match data_type {
        DataType::Struct(fields) => fields.iter().map(|field| field.data_type()).collect(),
        DataType::Union(fields, _) => fields.iter().map(|(_, field)| field.data_type()).collect(),
        DataType::List(item)
        | DataType::LargeList(item)
        | DataType::ListView(item)
        | DataType::LargeListView(item)
        | DataType::FixedSizeList(item, _)
        | DataType::Map(item, _) => vec![item.data_type()],
        DataType::RunEndEncoded(run_ends, values) => vec![run_ends.data_type(), values.data_type()],
        _ => vec![],
    };
    if array.num_children() != children.len() {
        return Err(format!(
            "the {data_type} array has {} children, but its type has {}",
            array.num_children().cast_signed(),
            children.len()
        ));
    }
    for (index, child) in children.into_iter().enumerate() {
        // SAFETY: The caller's contract covers the array's children.
        unsafe { check_array(array.child(index), child) }?;
    }
    if let (DataType::Dictionary(_, values), Some(dictionary)) = (data_type, array.dictionary()) {
        // SAFETY: The caller's contract covers the array's dictionary.
        unsafe { check_array(dictionary, values) }?;
    }
    Ok(())
}

#[derive(Debug)]
pub(super) struct BoundStreamReader {
    stream: FFI_ArrowArrayStream,
    schema: SchemaRef,
    finished: bool,
}

impl BoundStreamReader {
    /// Validate a stream taken by [`take`] and read its schema.
    ///
    /// # Safety
    /// The producer must uphold [`take`]'s contract for the reader's lifetime, and
    /// [`import_batch`]'s for each batch and the stream's own schema.
    pub(super) unsafe fn new(mut stream: FFI_ArrowArrayStream) -> Result<Self> {
        let missing = |name| invalid_argument(format!("stream is missing its {name} callback"));
        let get_schema = stream.get_schema().ok_or_else(|| missing("get_schema"))?;
        stream.get_next().ok_or_else(|| missing("get_next"))?;
        stream.get_last_error().ok_or_else(|| missing("get_last_error"))?;
        let mut schema = FFI_ArrowSchema::empty();
        // SAFETY: `stream` is a live Arrow C stream, and the callback came from its own table.
        let code = unsafe { get_schema(&raw mut stream, &raw mut schema) };
        if code != 0 {
            return Err(invalid_argument(stream_error(&mut stream, "get_schema", code)));
        }
        if schema.release().is_none() {
            return Err(invalid_argument("bound stream get_schema returned a released schema"));
        }
        let schema = import_schema(&schema)
            .map_err(|failure| invalid_argument(format!("bound stream returned an invalid schema: {failure}")))?;
        Ok(Self {
            stream,
            schema,
            finished: false,
        })
    }

    fn read(&mut self) -> Imported<Option<RecordBatch>> {
        // Only the consumer may release a stream. If the producer did, the callbacks' data is gone.
        let Some(get_next) = self.stream.release().and_then(|_| self.stream.get_next()) else {
            return Err("bound stream was released or lost its get_next callback while being read".to_owned());
        };
        let mut array = FFI_ArrowArray::empty();
        // SAFETY: self owns the live producer stream and its callback; array is writable output.
        let code = unsafe { get_next(&raw mut self.stream, &raw mut array) };
        if code != 0 {
            return Err(stream_error(&mut self.stream, "get_next", code));
        }
        if array.release().is_none() {
            return Ok(None);
        }
        // SAFETY: The caller of `new` vouched for the stream's batches.
        unsafe { import_batch(array, self.schema.clone()) }
            .map(Some)
            .map_err(|failure| format!("bound stream returned an invalid batch: {failure}"))
    }
}

impl Iterator for BoundStreamReader {
    type Item = std::result::Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.finished {
            return None;
        }
        let batch = self.read().map_err(ArrowError::CDataInterface).transpose();
        self.finished = !matches!(batch, Some(Ok(_)));
        batch
    }
}

impl RecordBatchReader for BoundStreamReader {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

fn stream_error(stream: &mut FFI_ArrowArrayStream, callback: &str, code: c_int) -> String {
    // SAFETY: A stream that is not released owns its callback; exclusive access serializes calls.
    let message = stream
        .release()
        .and_then(|_| stream.get_last_error())
        .map_or(std::ptr::null(), |get_last_error| unsafe { get_last_error(stream) });
    let detail = if message.is_null() {
        "producer supplied no error description".into()
    } else {
        // SAFETY: a valid stream returns a NUL-terminated message retained until its next
        // callback; no callback occurs while this borrowed message is formatted.
        unsafe { CStr::from_ptr(message) }.to_string_lossy()
    };
    format!("bound Arrow C stream {callback} failed with error code {code}: {detail}")
}

#[cfg(test)]
mod tests;
