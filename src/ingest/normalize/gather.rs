//! Copies rows of Arrow arrays: the values that the keys of a dictionary refer to, or the elements of
//! the lists that are not NULL. `arrow_data::transform::MutableArrayData` can do the same, but links
//! 60 KB more code.

use std::ops::Range;
use std::sync::Arc;

use arrow_array::builder::GenericByteBuilder;
use arrow_array::cast::AsArray as _;
use arrow_array::types::{BinaryType, ByteArrayType, LargeBinaryType, LargeUtf8Type, Utf8Type};
use arrow_array::{Array, ArrayRef, BooleanArray, GenericByteArray, ListArray, NullArray, StructArray, make_array};
use arrow_buffer::{ArrowNativeType, BooleanBuffer, MutableBuffer, NullBuffer, OffsetBuffer, bit_util};
use arrow_data::{ArrayData, BufferSpec, layout};
use arrow_schema::{DataType, Field};

use super::Normalized;
use crate::types::{child_fields, list_entries};

/// Rows to copy, as runs of consecutive ones.
#[derive(Default)]
pub(super) struct Rows {
    runs: Vec<Range<usize>>,
    length: usize,
}

/// Rows from here on stand for NULLs.
const NULLS: usize = 1 << (usize::BITS - 1);

impl Rows {
    /// The row that `row` returns for each of `length` that is valid in `nulls`, and NULL for the
    /// others.
    #[inline(never)]
    #[optimize(speed)]
    pub(super) fn new(length: usize, nulls: Option<&NullBuffer>, row: impl Fn(usize) -> usize) -> Self {
        let mut rows = Self::default();
        rows.runs.reserve(length);
        for index in 0..length {
            let is_valid = nulls.is_none_or(|nulls| nulls.is_valid(index));
            rows.push(if is_valid { row(index) } else { NULLS + index }, 1);
        }
        rows
    }

    #[inline(always)]
    fn push(&mut self, start: usize, length: usize) {
        self.length += length;
        match self.runs.last_mut() {
            Some(last) if last.end == start => last.end += length,
            _ if length == 0 => {}
            _ => self.runs.push(start..start + length),
        }
    }

    /// Copies these rows of `values`, or shares them if they are one run. Lists of any layout that
    /// are copied become a `List`.
    pub(super) fn gather(&self, values: &ArrayRef) -> Normalized {
        match self.runs.as_slice() {
            [] => return Ok(values.slice(0, 0)),
            [run] if run.start < NULLS => return Ok(values.slice(run.start, run.len())),
            _ => {}
        }
        let nulls = || {
            let nulls = values.nulls().filter(|nulls| nulls.null_count() > 0);
            let has_nulls = nulls.is_some() || self.runs.iter().any(|run| run.start >= NULLS);
            has_nulls.then(|| NullBuffer::new(self.gather_bits(nulls.map(NullBuffer::inner))))
        };
        let retyped = |field: &Field, column: &ArrayRef| field.clone().with_data_type(column.data_type().clone());
        Ok(match values.data_type() {
            DataType::Null => Arc::new(NullArray::new(self.length)),
            DataType::Boolean => {
                let bits = self.gather_bits(Some(values.as_boolean().values()));
                Arc::new(BooleanArray::new(bits, nulls()))
            }
            DataType::Utf8 => self.gather_bytes::<Utf8Type>(values)?,
            DataType::LargeUtf8 => self.gather_bytes::<LargeUtf8Type>(values)?,
            DataType::Binary => self.gather_bytes::<BinaryType>(values)?,
            DataType::LargeBinary => self.gather_bytes::<LargeBinaryType>(values)?,
            DataType::Struct(fields) => {
                let columns = values.as_struct().columns().iter().map(|column| self.gather(column));
                let columns = columns.collect::<Normalized<Vec<_>>>()?;
                let fields = std::iter::zip(fields, &columns).map(|(field, column)| retyped(field, column));
                let records = StructArray::try_new_with_length(fields.collect(), columns, nulls(), self.length);
                Arc::new(records?)
            }
            data_type => match (child_fields(data_type).as_slice(), layout(data_type).buffers.as_slice()) {
                ([item], _) => {
                    let (offsets, elements) = self.gather_lists(values)?;
                    let item = Arc::new(retyped(item, &elements));
                    Arc::new(ListArray::try_new(item, offsets, elements, nulls())?)
                }
                ([], &[BufferSpec::FixedWidth { byte_width: width, .. }]) => {
                    self.gather_fixed_width(values.to_data(), width, nulls())?
                }
                _ => return Err(format!("rows of type {data_type} cannot be copied").into()),
            },
        })
    }

    /// The elements of these rows of `lists`, in their order, and the offsets of each list. A NULL has
    /// none.
    #[optimize(speed)]
    pub(super) fn gather_lists(&self, lists: &ArrayRef) -> Normalized<(OffsetBuffer<i32>, ArrayRef)> {
        let (values, entry) = list_entries(lists).ok_or_else(|| "it is not a list".to_owned())?;
        let mut elements = Self::default();
        let mut offsets = Vec::with_capacity(self.length + 1);
        offsets.push(0);
        for row in self.runs.iter().cloned().flatten() {
            if row < NULLS {
                let entry = entry(row);
                elements.push(entry.start, entry.len());
            }
            let end = i32::try_from(elements.length);
            offsets.push(end.map_err(|_| "its lists have too many elements for 32-bit offsets".to_owned())?);
        }
        Ok((OffsetBuffer::new(offsets.into()), elements.gather(values)?))
    }

    /// Which of these rows are not NULL, and set in `bits`.
    #[inline(never)]
    #[optimize(speed)]
    fn gather_bits(&self, bits: Option<&BooleanBuffer>) -> BooleanBuffer {
        let mut gathered = MutableBuffer::new_null(self.length);
        for (index, row) in self.runs.iter().cloned().flatten().enumerate() {
            if row < NULLS && bits.is_none_or(|bits| bits.value(row)) {
                bit_util::set_bit(&mut gathered, index);
            }
        }
        BooleanBuffer::new(gathered.into(), 0, self.length)
    }

    /// Copies strings or binary values, refusing more bytes than their offsets can address before
    /// copying any.
    #[expect(clippy::indexing_slicing, reason = "there is an offset more than values")]
    fn gather_bytes<T: ByteArrayType>(&self, values: &ArrayRef) -> Normalized {
        #[inline(never)]
        #[optimize(speed)]
        fn append<T: ByteArrayType>(to: &mut GenericByteBuilder<T>, from: &GenericByteArray<T>, rows: Range<usize>) {
            for row in rows {
                to.append_option((row < NULLS && from.is_valid(row)).then(|| from.value(row)));
            }
        }
        let values = values.as_bytes::<T>();
        let offsets = values.offsets();
        let mut length = 0;
        for run in self.runs.iter().filter(|run| run.start < NULLS) {
            length += (offsets[run.end] - offsets[run.start]).as_usize();
        }
        if T::Offset::from_usize(length).is_none() {
            return Err(format!("{length} bytes of values do not fit 32-bit offsets").into());
        }
        let mut gathered = GenericByteBuilder::<T>::with_capacity(self.length, length);
        for run in &self.runs {
            // A slice is only worth its cost for some rows.
            if run.start < NULLS && run.len() >= 8 {
                gathered.append_array(&values.slice(run.start, run.len()))?;
            } else {
                append(&mut gathered, values, run.clone());
            }
        }
        Ok(Arc::new(gathered.finish()))
    }

    /// Copies values of a fixed `width`, among them the views of strings and the keys of dictionaries.
    #[optimize(speed)]
    #[expect(clippy::indexing_slicing, reason = "these are rows of the values")]
    fn gather_fixed_width(&self, values: ArrayData, width: usize, nulls: Option<NullBuffer>) -> Normalized {
        let mut buffers = values.buffers().to_vec();
        let bytes = &values.buffers()[0][values.offset() * width..];
        let mut gathered = MutableBuffer::with_capacity(self.length * width);
        for run in &self.runs {
            if run.start < NULLS {
                gathered.extend_from_slice(&bytes[run.start * width..run.end * width]);
            } else {
                gathered.extend_zeros(run.len() * width);
            }
        }
        buffers[0] = gathered.into();
        let gathered = values.into_builder().offset(0).len(self.length);
        Ok(make_array(gathered.nulls(nulls).buffers(buffers).build()?))
    }
}

#[cfg(test)]
mod tests;
