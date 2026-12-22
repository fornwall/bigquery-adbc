use std::ffi::{CStr, c_char, c_void};

use adbc_core::error::Status;
use arrow_array::types::Int32Type;
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, DictionaryArray, Int32Array, Int64Array, LargeStringArray, ListArray,
    RecordBatchIterator, StringArray, StringViewArray,
};
use arrow_buffer::{ArrowNativeType, Buffer, MutableBuffer, OffsetBuffer};
use arrow_schema::{Field, Fields, UnionMode};

use super::*;
use crate::ffi::test_support::{edit_stream, null};
use crate::test_support::errors::assert_failure;

/// An Arrow C array's fields, which `FFI_ArrowArray` keeps private, for [`import_edited`].
#[repr(C)]
struct ArrayParts {
    length: i64,
    null_count: i64,
    offset: i64,
    n_buffers: i64,
    n_children: i64,
    buffers: *mut *const c_void,
    children: *mut *mut Self,
    dictionary: *mut Self,
    release: Option<unsafe extern "C" fn(*mut FFI_ArrowArray)>,
    private_data: *mut c_void,
}

const _: () = {
    assert!(size_of::<ArrayParts>() == size_of::<FFI_ArrowArray>());
    assert!(align_of::<ArrayParts>() == align_of::<FFI_ArrowArray>());
};

impl ArrayParts {
    fn set_buffer<T>(&mut self, index: usize, buffer: *const T) {
        assert!(index < usize::try_from(self.n_buffers).unwrap());
        // SAFETY: Arrow exported this array with a writable array of n_buffers pointers.
        unsafe { self.buffers.add(index).write(buffer.cast()) };
    }

    fn child(&mut self) -> &mut Self {
        assert_eq!(self.n_children, 1);
        // SAFETY: Arrow exported this array with one live child, which only its parent refers to.
        unsafe { &mut **self.children }
    }

    fn dictionary(&mut self) -> &mut Self {
        // SAFETY: Arrow exported this array with a live or null dictionary that nothing else borrows.
        unsafe { self.dictionary.as_mut() }.unwrap()
    }
}

fn one_column(column: ArrayRef) -> RecordBatch {
    RecordBatch::try_from_iter_with_nullable([("c", column, true)]).unwrap()
}

/// Export a batch with the one column `column`, change that column's descriptor, and import it.
///
/// `edit` may set pointers only to null or to live allocations of the size that the import reads.
/// Arrow's release callback uses nothing but the private data.
fn import_edited(column: ArrayRef, edit: &dyn Fn(&mut ArrayParts)) -> Imported<RecordBatch> {
    let batch = one_column(column);
    let schema = batch.schema();
    let mut array = FFI_ArrowArray::new(&StructArray::from(batch).into_data());
    // SAFETY: ArrayParts has ArrowArray's layout, the export has one child that nothing else
    // borrows, and `edit` keeps every allocation that the import reads alive.
    unsafe {
        let root = (&raw mut array).cast::<ArrayParts>();
        edit(&mut **(*root).children);
        import_batch(array, schema)
    }
}

/// A producer's mistakes are errors: they neither panic nor make the driver read memory that the
/// producer does not claim to have.
#[test]
fn malformed_arrays_are_refused() {
    type Edit<'a> = &'a dyn Fn(&mut ArrayParts);

    let nullable: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), None]));
    let ints: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
    let strings: ArrayRef = Arc::new(StringArray::from(vec!["a"]));
    let large_strings: ArrayRef = Arc::new(LargeStringArray::from(vec!["a"]));
    let views: ArrayRef = Arc::new(StringViewArray::from(vec!["longer than twelve bytes"]));
    let lists: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>([Some([Some(1)])]));
    let nested: ArrayRef = Arc::new(StructArray::from(one_column(ints.clone())));
    let dictionary: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::from_iter(["a"]));

    let offsets = [0_i32, -1];
    let large_offsets = [0_i64, -1];
    let view_lengths = [-1_i64];
    let length = "impossible length or offset";
    let size = "missing or negative buffer size";
    let malformed = "malformed array";
    let cases: [(&ArrayRef, Edit<'_>, &str); 25] = [
        (&ints, &|column| column.length = -1, length),
        (&ints, &|column| column.offset = -1, length),
        (&ints, &|column| column.length = i64::MAX, length),
        (&ints, &|column| column.length = 1, "has length smaller than expected"),
        // The size of this buffer in bits overflows.
        (&ints, &|column| column.length = 1 << 58, malformed),
        (
            &ints,
            &|column| column.n_buffers = -1,
            "has -1 buffers, but its type has 2",
        ),
        (
            &ints,
            &|column| column.n_buffers = 1,
            "has 1 buffers, but its type has 2",
        ),
        (
            &ints,
            &|column| column.n_buffers = 3,
            "has 3 buffers, but its type has 2",
        ),
        (&views, &|column| column.n_buffers = -1, "has -1 buffers"),
        (&views, &|column| column.n_buffers = 2, "has 2 buffers"),
        (&ints, &|column| column.buffers = null(), malformed),
        (&ints, &|column| column.set_buffer::<i64>(1, null()), "is null"),
        // Arrow would import these nulls as values.
        (&ints, &|column| column.null_count = 1, "no validity bitmap"),
        (&nullable, &|column| column.null_count = 3, "null_count"),
        (&strings, &|column| column.set_buffer::<i32>(1, null()), "is null"),
        (&strings, &|column| column.set_buffer(1, offsets.as_ptr()), size),
        (
            &large_strings,
            &|column| column.set_buffer(1, large_offsets.as_ptr()),
            size,
        ),
        (&views, &|column| column.set_buffer(3, view_lengths.as_ptr()), size),
        (&views, &|column| column.set_buffer::<i64>(3, null()), size),
        (&ints, &|column| column.n_children = -1, "has -1 children"),
        (
            &lists,
            &|column| column.n_children = 0,
            "has 0 children, but its type has 1",
        ),
        (&lists, &|column| column.children = null(), malformed),
        (&dictionary, &|column| column.dictionary = null(), "dictionary"),
        (&nested, &|column| column.child().length = -1, length),
        (&dictionary, &|column| column.dictionary().length = -1, length),
    ];
    for (index, (column, edit, expected)) in cases.into_iter().enumerate() {
        let failure = import_edited(column.clone(), edit).unwrap_err();
        assert!(
            failure.contains(expected),
            "case {index}, {}: {failure}",
            column.data_type()
        );
    }
}

/// Arrow reads a dictionary array's buffers by its key type, so these offsets would size one.
#[test]
fn dictionary_keys_must_be_integers() {
    let offsets = [0_i32, -1];
    let batch = one_column(Arc::new(StringArray::from(vec!["a"])));
    let keyed_by_text = DataType::Dictionary(Box::new(DataType::Utf8), Box::new(DataType::Utf8));
    let schema = Schema::new(vec![Field::new("c", keyed_by_text, true)]);
    let mut array = FFI_ArrowArray::new(&StructArray::from(batch).into_data());
    // SAFETY: ArrayParts has ArrowArray's layout, and the offsets are live and as many as before.
    let failure = unsafe {
        (*(&raw mut array).cast::<ArrayParts>())
            .child()
            .set_buffer(1, offsets.as_ptr());
        import_batch(array, Arc::new(schema))
    }
    .unwrap_err();
    assert!(failure.contains("not an integer type"), "{failure}");
}

#[test]
fn null_rows_without_a_bitmap_are_refused() {
    let batch = one_column(Arc::new(Int64Array::from(vec![1])));
    let schema = batch.schema();
    let mut array = FFI_ArrowArray::new(&StructArray::from(batch).into_data());
    // SAFETY: ArrayParts has ArrowArray's layout. The count is refused before any buffer is read.
    let failure = unsafe {
        (*(&raw mut array).cast::<ArrayParts>()).null_count = 1;
        import_batch(array, schema)
    }
    .unwrap_err();
    assert!(failure.contains("declares 1 nulls"), "{failure}");
}

/// Reading an invalid view or string through Arrow is undefined behavior, and its importer checks
/// neither. Binary views under a string schema have the right layout, and only their text is wrong.
#[test]
fn invalid_values_are_refused_at_any_depth() {
    let item = |data_type| Arc::new(Field::new("item", data_type, false));
    let (bytes, text) = (item(DataType::BinaryView), item(DataType::Utf8View));
    let not_utf8: ArrayRef = Arc::new(BinaryViewArray::from_iter_values([[0xff_u8; 16]]));
    let list = ListArray::new(bytes.clone(), OffsetBuffer::from_lengths([1]), not_utf8.clone(), None);
    let nested = StructArray::new(vec![bytes].into(), vec![not_utf8.clone()], None);
    let dictionary = DictionaryArray::new(Int32Array::from(vec![0]), not_utf8.clone());
    let cases: [(ArrayRef, DataType); 4] = [
        (not_utf8, DataType::Utf8View),
        (Arc::new(list), DataType::List(text.clone())),
        (Arc::new(nested), DataType::Struct(vec![text].into())),
        (
            Arc::new(dictionary),
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8View)),
        ),
    ];
    for (column, data_type) in cases {
        let array = FFI_ArrowArray::new(&StructArray::from(one_column(column)).into_data());
        let schema = Schema::new(vec![Field::new("payload", data_type, false)]);
        // SAFETY: Arrow exported this array, and both types have the same buffers.
        let failure = unsafe { import_batch(array, Arc::new(schema)) }.unwrap_err();
        assert!(failure.contains(r#"column "payload" is invalid"#), "{failure}");
        assert!(failure.contains("non-UTF-8"), "{failure}");
    }
}

/// The C data interface recommends alignment but does not require it.
#[test]
fn misaligned_buffers_are_imported() {
    fn misaligned<T: ArrowNativeType>(values: &[T]) -> Buffer {
        let mut bytes = MutableBuffer::new(0);
        bytes.push(0_u8);
        bytes.extend_from_slice(values);
        Buffer::from(bytes).slice(1)
    }
    let text = "longer than twelve bytes";
    let length = i64::try_from(text.len()).unwrap();
    let cases: [(ArrayRef, usize, Buffer); 3] = [
        (Arc::new(Int64Array::from(vec![1, 2])), 1, misaligned(&[1_i64, 2])),
        (
            Arc::new(StringArray::from(vec!["ab", "c"])),
            1,
            misaligned(&[0_i32, 2, 3]),
        ),
        (Arc::new(StringViewArray::from(vec![text])), 3, misaligned(&[length])),
    ];
    for (column, index, buffer) in cases {
        let found = import_edited(column.clone(), &|column| column.set_buffer(index, buffer.as_ptr()));
        assert_eq!(found, Ok(one_column(column)));
    }
}

#[test]
fn every_layout_arrow_exports_is_imported() {
    use arrow_array::new_null_array;
    use arrow_schema::{IntervalUnit, TimeUnit, UnionFields};

    let item = || Arc::new(Field::new("item", DataType::Int32, true));
    let entries = Arc::new(Field::new_struct(
        "entries",
        vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("value", DataType::Int32, true),
        ],
        false,
    ));
    let union_fields = || {
        UnionFields::try_new(
            [0, 1],
            [
                Field::new("a", DataType::Int32, true),
                Field::new("b", DataType::Utf8, true),
            ],
        )
        .unwrap()
    };
    let types = [
        DataType::Null,
        DataType::Boolean,
        DataType::Int8,
        DataType::UInt64,
        DataType::Float16,
        DataType::Float64,
        DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        DataType::Date32,
        DataType::Time64(TimeUnit::Nanosecond),
        DataType::Duration(TimeUnit::Second),
        DataType::Interval(IntervalUnit::MonthDayNano),
        DataType::FixedSizeBinary(4),
        DataType::Decimal128(38, 9),
        DataType::Decimal256(76, 38),
        DataType::Binary,
        DataType::LargeBinary,
        DataType::Utf8,
        DataType::LargeUtf8,
        DataType::BinaryView,
        DataType::List(item()),
        DataType::LargeList(item()),
        DataType::FixedSizeList(item(), 2),
        DataType::ListView(item()),
        DataType::LargeListView(item()),
        DataType::Map(entries, false),
        DataType::Struct(vec![Field::new("inner", DataType::Utf8, true)].into()),
        DataType::Union(union_fields(), UnionMode::Sparse),
        DataType::Union(union_fields(), UnionMode::Dense),
        DataType::Dictionary(Box::new(DataType::Int16), Box::new(DataType::Utf8)),
        DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int32, false)),
            Arc::new(Field::new("values", DataType::Utf8, true)),
        ),
    ];
    let mut fields: Vec<Field> = types
        .iter()
        .enumerate()
        .map(|(index, data_type)| Field::new(format!("c{index}"), data_type.clone(), true))
        .collect();
    let mut columns: Vec<ArrayRef> = types.iter().map(|data_type| new_null_array(data_type, 3)).collect();
    // Long enough to live out of line, so the export carries variadic data buffers.
    fields.push(Field::new("view", DataType::Utf8View, false));
    columns.push(Arc::new(StringViewArray::from(vec![
        "a value longer than twelve bytes";
        3
    ])));
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
    let array = FFI_ArrowArray::new(&StructArray::from(batch.clone()).into_data());
    // SAFETY: Arrow exported this array from a batch of this schema and retains all its buffers.
    assert_eq!(unsafe { import_batch(array, batch.schema()) }, Ok(batch));
}

/// An Arrow C schema's fields, which `FFI_ArrowSchema` keeps private.
#[repr(C)]
struct SchemaParts {
    format: *const c_char,
    name: *const c_char,
    metadata: *const c_char,
    flags: i64,
    n_children: i64,
    children: *const *const Self,
    dictionary: *const Self,
    release: Option<unsafe extern "C" fn(*mut FFI_ArrowSchema)>,
    private_data: *mut c_void,
}

const _: () = {
    assert!(size_of::<SchemaParts>() == size_of::<FFI_ArrowSchema>());
    assert!(align_of::<SchemaParts>() == align_of::<FFI_ArrowSchema>());
};

impl SchemaParts {
    fn new(format: *const c_char, children: &[*const Self]) -> Self {
        Self {
            format,
            name: null(),
            metadata: null(),
            flags: 0,
            n_children: i64::try_from(children.len()).unwrap(),
            children: children.as_ptr(),
            dictionary: null(),
            release: None,
            private_data: null(),
        }
    }

    /// # Safety
    /// Every non-null pointer in this tree must be live and to what `ArrowSchema` specifies.
    unsafe fn import(&self) -> Imported<SchemaRef> {
        // SAFETY: The structs have the same layout, and the caller vouches for the tree.
        import_schema(unsafe { &*std::ptr::from_ref(self).cast::<FFI_ArrowSchema>() })
    }
}

/// Arrow's importer panics on each of these.
#[test]
fn malformed_schemas_are_refused() {
    let leaf = SchemaParts::new(c"l".as_ptr(), &[]);
    let one_child = [&raw const leaf];
    let null_child = [null::<SchemaParts>().cast_const()];
    let not_utf8 = [0xff_u8, 0];
    let not_utf8 = not_utf8.as_ptr().cast::<c_char>();
    let node = |format: &'static CStr| SchemaParts::new(format.as_ptr(), &[]);
    for (column, expected) in [
        (SchemaParts::new(null(), &[]), "malformed schema"),
        (SchemaParts::new(not_utf8, &[]), "non-utf8 as format"),
        (
            SchemaParts {
                name: not_utf8,
                ..node(c"l")
            },
            "non-utf8 as name",
        ),
        (
            SchemaParts {
                n_children: 1,
                children: null(),
                ..node(c"+s")
            },
            "malformed schema",
        ),
        (SchemaParts::new(c"+s".as_ptr(), &null_child), "malformed schema"),
        (node(c"+l"), "malformed schema"),
        (node(c"+w:2"), "malformed schema"),
        (SchemaParts::new(c"+r".as_ptr(), &one_child), "malformed schema"),
    ] {
        let columns = [&raw const column];
        // SAFETY: The strings are static or live locals, as are the pointer arrays and descriptors.
        let failure = unsafe { SchemaParts::new(c"+s".as_ptr(), &columns).import() }.unwrap_err();
        assert!(failure.contains(expected), "{failure}");
    }
}

/// Arrow would read past the children. `a_failed_get_schema_is_reported_and_the_stream_released`
/// has the case of a stream.
#[test]
fn negative_child_counts_are_refused() {
    let leaf = SchemaParts::new(c"l".as_ptr(), &[]);
    let one_child = [&raw const leaf];
    for count in [-1, i64::MIN] {
        let negative = SchemaParts {
            n_children: count,
            ..SchemaParts::new(c"+s".as_ptr(), &one_child)
        };
        let dictionary = SchemaParts {
            dictionary: &raw const negative,
            ..SchemaParts::new(c"i".as_ptr(), &[])
        };
        let columns = [&raw const negative, &raw const dictionary];
        let nested = SchemaParts::new(c"+s".as_ptr(), &columns[..1]);
        let in_dictionary = SchemaParts::new(c"+s".as_ptr(), &columns[1..]);
        for schema in [&negative, &nested, &in_dictionary] {
            // SAFETY: The strings are static, and the pointer arrays and descriptors live locals.
            let failure = unsafe { schema.import() }.unwrap_err();
            assert!(failure.contains("negative number of children"), "{failure}");
        }
    }
}

/// Without a limit this aborts the test process, as it would the host. Miri only needs a chain past
/// the limit.
#[test]
fn a_schema_that_would_overflow_the_stack_is_refused() {
    let depth = if cfg!(miri) { 1_000 } else { 100_000 };
    let mut nodes: Vec<SchemaParts> = (0..depth).map(|_| SchemaParts::new(c"+s".as_ptr(), &[])).collect();
    let first = nodes.as_mut_ptr();
    let links: Vec<*const SchemaParts> = (0..depth)
        // SAFETY: The index is within the nodes, which are not moved below.
        .map(|index| unsafe { first.add(index) }.cast_const())
        .collect();
    for (index, child) in links.iter().enumerate().skip(1) {
        // SAFETY: As above, and nothing borrows the nodes.
        unsafe {
            (*first.add(index - 1)).children = child;
            (*first.add(index - 1)).n_children = 1;
        }
    }
    // SAFETY: The nodes and links are live, and the formats static.
    let failure = unsafe { (*first).import() }.unwrap_err();
    assert!(failure.contains("levels deep"), "{failure}");
}

/// A column `depth` levels below its batch.
fn nested_column(depth: usize) -> ArrayRef {
    let leaf: ArrayRef = Arc::new(Int64Array::from(vec![1]));
    (1..depth).fold(leaf, |column, _| Arc::new(StructArray::from(one_column(column))))
}

/// The checks, Arrow's import and `validate_full` all recurse.
#[test]
fn a_batch_at_the_nesting_limit_is_imported() {
    let batch = one_column(nested_column(MAX_SCHEMA_NESTING_DEPTH));
    let schema = FFI_ArrowSchema::try_from(batch.schema().as_ref()).unwrap();
    assert_eq!(import_schema(&schema), Ok(batch.schema()));
    assert_eq!(import_edited(batch.column(0).clone(), &|_| ()), Ok(batch));
}

/// `inner` under one more level of the Arrow nesting type numbered `kind`.
fn nest(kind: usize, inner: DataType) -> DataType {
    let item = Arc::new(Field::new("item", inner.clone(), true));
    match kind {
        0 => DataType::Struct(vec![item].into()),
        1 => DataType::List(item),
        2 => DataType::LargeList(item),
        3 => DataType::FixedSizeList(item, 1),
        4 => DataType::ListView(item),
        5 => DataType::LargeListView(item),
        6 => DataType::Union(
            arrow_schema::UnionFields::try_new([0], [item.as_ref().clone()]).unwrap(),
            UnionMode::Sparse,
        ),
        7 => DataType::Dictionary(Box::new(DataType::Int32), Box::new(inner)),
        8 => DataType::RunEndEncoded(Arc::new(Field::new("run_ends", DataType::Int32, false)), item),
        // Two levels at once: the entries struct, then its key and value.
        9 => DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(
                    vec![
                        Arc::new(Field::new("key", DataType::Utf8, false)),
                        Arc::new(Field::new("value", inner, true)),
                    ]
                    .into(),
                ),
                false,
            )),
            false,
        ),
        _ => unreachable!("kind is below NESTING_KINDS"),
    }
}

const NESTING_KINDS: usize = 10;

/// A schema that passes Bind must not fail the check that execution repeats. Compare the two on every
/// nesting type, alone and mixed, across the limit. Miri runs only the mixed chain.
#[test]
fn the_nesting_limit_agrees_with_validate_schema_nesting() {
    for kinds in (0..NESTING_KINDS)
        .filter(|_| !cfg!(miri))
        .map(|kind| vec![kind])
        .chain([(0..NESTING_KINDS).collect()])
    {
        let mut data_type = DataType::Int64;
        let (mut accepted, mut refused) = (false, false);
        for level in 0..=MAX_SCHEMA_NESTING_DEPTH + 1 {
            let fields = Fields::from(vec![Field::new("c", data_type.clone(), true)]);
            let expected = crate::types::validate_schema_nesting(&fields, "bound").is_ok();
            let exported = FFI_ArrowSchema::try_from(&DataType::Struct(fields)).unwrap();
            assert_eq!(
                import_schema(&exported).is_ok(),
                expected,
                "{kinds:?} at {level}: {data_type}"
            );
            accepted |= expected;
            refused |= !expected;
            data_type = nest(kinds[level % kinds.len()], data_type);
        }
        assert!(accepted && refused, "{kinds:?} never crossed the limit");
    }
}

/// Take `stream` as a bind does, and validate it into a reader.
fn bound_reader(stream: &mut FFI_ArrowArrayStream) -> Result<BoundStreamReader> {
    let taken = std::mem::replace(stream, FFI_ArrowArrayStream::empty());
    // SAFETY: Test streams keep their producer's ownership and valid callback outputs, whose
    // declared shape the reader checks before using a batch.
    unsafe { BoundStreamReader::new(taken) }
}

#[test]
fn a_failed_get_schema_is_reported_and_the_stream_released() {
    extern "C" fn failed_schema(_: *mut FFI_ArrowArrayStream, _: *mut FFI_ArrowSchema) -> c_int {
        libc::EIO
    }
    extern "C" fn description(_: *mut FFI_ArrowArrayStream) -> *const c_char {
        c"producer schema unavailable".as_ptr()
    }
    extern "C" fn no_description(_: *mut FFI_ArrowArrayStream) -> *const c_char {
        null()
    }
    extern "C" fn released_schema(_: *mut FFI_ArrowArrayStream, _: *mut FFI_ArrowSchema) -> c_int {
        0
    }
    /// # Safety
    /// `out` must point to exclusively writable, aligned storage for an Arrow schema.
    unsafe extern "C" fn negative_children(_: *mut FFI_ArrowArrayStream, out: *mut FFI_ArrowSchema) -> c_int {
        let schema = Schema::new(vec![Field::new("c", DataType::Int64, true)]);
        // SAFETY: The caller supplies the storage, which takes ownership of the schema. Both structs
        // have the same layout, and Arrow's release callback does not use the count.
        unsafe {
            out.write(FFI_ArrowSchema::try_from(schema).unwrap());
            (*out.cast::<SchemaParts>()).n_children = -1;
        }
        0
    }

    for (get_schema, get_last_error, expected) in [
        (
            failed_schema as unsafe extern "C" fn(_, _) -> _,
            description as unsafe extern "C" fn(_) -> _,
            "failed with error code 5: producer schema unavailable",
        ),
        (
            failed_schema,
            no_description,
            "failed with error code 5: producer supplied no error description",
        ),
        (released_schema, no_description, "released schema"),
        (negative_children, no_description, "negative number of children"),
    ] {
        let lifetime = Arc::new(());
        let retained = lifetime.clone();
        let schema = Arc::new(Schema::empty());
        let batch = RecordBatch::new_empty(schema.clone());
        let mut stream = FFI_ArrowArrayStream::new(Box::new(RecordBatchIterator::new(
            std::iter::once_with(move || {
                drop(retained);
                Ok(batch)
            }),
            schema,
        )));
        // SAFETY: Replacement callbacks access no private data and return static or null messages.
        // The original release callback retains the producer's ownership; the deliberately empty
        // schema is rejected before any schema-dependent data access.
        unsafe {
            edit_stream(&mut stream, |parts| {
                parts.get_schema = Some(get_schema);
                parts.get_last_error = Some(get_last_error);
            });
        }
        assert_eq!(Arc::strong_count(&lifetime), 2);
        let failure = bound_reader(&mut stream).unwrap_err();
        assert_failure(&failure, Status::InvalidArguments, &[expected]);
        assert!(stream.release().is_none());
        assert_eq!(Arc::strong_count(&lifetime), 1);
    }
}

/// A producer must not do this, but calling it again would read freed data.
#[test]
fn a_stream_released_mid_read_is_not_called_again() {
    extern "C" fn stale_error(_: *mut FFI_ArrowArrayStream) -> *const c_char {
        c"read after release".as_ptr()
    }
    /// # Safety
    /// `out` must point to exclusively writable, aligned storage for an Arrow array.
    unsafe fn one_row(out: *mut FFI_ArrowArray) -> c_int {
        // SAFETY: The caller supplies the storage, which takes ownership of the array.
        unsafe { out.write(FFI_ArrowArray::new(&StructArray::new_empty_fields(1, None).to_data())) };
        0
    }
    /// # Safety
    /// `stream` must be the reader's live stream and `out` as [`one_row`] requires.
    unsafe extern "C" fn clears_get_next(stream: *mut FFI_ArrowArrayStream, out: *mut FFI_ArrowArray) -> c_int {
        // SAFETY: The reader accesses its stream only after this returns.
        unsafe {
            edit_stream(&mut *stream, |parts| parts.get_next = None);
            one_row(out)
        }
    }
    /// # Safety
    /// As [`clears_get_next`]; the stream's release callback must be its own.
    unsafe extern "C" fn releases(stream: *mut FFI_ArrowArrayStream, out: *mut FFI_ArrowArray) -> c_int {
        // SAFETY: As in `clears_get_next`. The release clears every callback; two that read no
        // private data are put back.
        unsafe {
            if let Some(release) = (*stream).release() {
                release(stream);
            }
            edit_stream(&mut *stream, |parts| {
                parts.get_next = Some(releases);
                parts.get_last_error = Some(stale_error);
            });
            one_row(out)
        }
    }
    /// # Safety
    /// As [`releases`].
    unsafe extern "C" fn releases_and_fails(stream: *mut FFI_ArrowArrayStream, out: *mut FFI_ArrowArray) -> c_int {
        // SAFETY: The caller's contract is forwarded, and the array written is dropped.
        unsafe {
            releases(stream, out);
            out.replace(FFI_ArrowArray::empty());
        }
        libc::EIO
    }

    for (get_next, batches, expected) in [
        (
            clears_get_next as unsafe extern "C" fn(_, _) -> _,
            1,
            "lost its get_next callback",
        ),
        (releases, 1, "was released"),
        (releases_and_fails, 0, "producer supplied no error description"),
    ] {
        let mut stream = FFI_ArrowArrayStream::new(Box::new(RecordBatchIterator::new(
            std::iter::empty(),
            Arc::new(Schema::empty()),
        )));
        // SAFETY: The replacements export valid owned arrays and read no private data.
        unsafe { edit_stream(&mut stream, |parts| parts.get_next = Some(get_next)) };
        let mut reader = bound_reader(&mut stream).unwrap();
        for _ in 0..batches {
            assert_eq!(reader.next().unwrap().unwrap().num_rows(), 1);
        }
        let failure = reader.next().unwrap().unwrap_err().to_string();
        assert!(failure.contains(expected), "{failure}");
        assert!(reader.next().is_none());
    }
}

#[test]
fn stream_batches_keep_their_schema_rows_and_buffers() {
    use std::collections::HashMap;

    for with_column in [false, true] {
        let fields = if with_column {
            vec![Field::new("value", DataType::Int64, true)]
        } else {
            vec![]
        };
        let metadata = [("source".to_owned(), "caller".to_owned())];
        let schema = Arc::new(Schema::new(fields).with_metadata(HashMap::from(metadata)));
        // Built afresh for the comparison, so it cannot keep the imported buffers alive.
        let batch = || {
            let columns = if with_column {
                vec![Arc::new(Int64Array::from(vec![Some(1), None, Some(3)])) as ArrayRef]
            } else {
                vec![]
            };
            let options = RecordBatchOptions::new().with_row_count(Some(3));
            RecordBatch::try_new_with_options(schema.clone(), columns, &options).unwrap()
        };
        let mut stream = FFI_ArrowArrayStream::new(Box::new(RecordBatchIterator::new(
            [Ok(RecordBatch::new_empty(schema.clone())), Ok(batch())],
            schema.clone(),
        )));
        let mut reader = bound_reader(&mut stream).unwrap();
        assert!(stream.release().is_none());
        assert_eq!(reader.schema(), schema);
        assert_eq!(reader.next().unwrap().unwrap().num_rows(), 0);
        let found = reader.next().unwrap().unwrap();
        assert!(reader.next().is_none());
        assert!(reader.next().is_none());
        drop(reader);
        assert_eq!(found, batch());
    }
}

#[test]
fn null_rows_and_unexpected_columns_are_refused() {
    /// # Safety
    /// `out` must point to exclusively writable, aligned storage for an Arrow array.
    unsafe extern "C" fn null_row(_: *mut FFI_ArrowArrayStream, out: *mut FFI_ArrowArray) -> c_int {
        let array = StructArray::new_null(vec![Field::new("value", DataType::Int64, true)].into(), 1);
        let array = FFI_ArrowArray::new(&array.into_data());
        // SAFETY: The reader invokes this callback with writable, empty output storage; the
        // exported array transfers its own buffer ownership into that destination.
        unsafe { std::ptr::write(out, array) };
        0
    }

    for (fields, expected) in [
        (vec![], "the array has 1 columns, but its schema declares 0"),
        (vec![Field::new("value", DataType::Int64, true)], "top-level null rows"),
    ] {
        let mut stream = FFI_ArrowArrayStream::new(Box::new(RecordBatchIterator::new(
            std::iter::empty(),
            Arc::new(Schema::new(fields)),
        )));
        // SAFETY: The replacement exports a valid owned array into the reader's output; the
        // original private data and release callback remain paired.
        unsafe { edit_stream(&mut stream, |parts| parts.get_next = Some(null_row)) };
        let mut reader = bound_reader(&mut stream).unwrap();
        let failure = reader.next().unwrap().unwrap_err();
        assert!(failure.to_string().contains(expected), "{failure}");
        assert!(reader.next().is_none());
    }
}
