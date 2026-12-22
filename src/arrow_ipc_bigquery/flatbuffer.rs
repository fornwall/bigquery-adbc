//! Reading FlatBuffers from untrusted bytes.
//!
//! The `flatbuffers` crate reads tables with unsafe code that generated verifiers vouch for. Here
//! every position is checked when it is used instead.

use std::cell::Cell;

use arrow_schema::ArrowError;

use super::ipc_error;

/// How many times its own size a message's lists of tables and strings may add up to.
///
/// Offsets may alias, so a few hundred bytes can describe billions of nested tables, or name one
/// long string thousands of times. Only a writer that shares repeated strings has reason to exceed
/// 1.
const EXPANSION_FACTOR: usize = 4;

/// A FlatBuffer, with how many more bytes of table lists and strings may be read from it.
pub(super) struct Message<'a> {
    bytes: &'a [u8],
    budget: Cell<usize>,
}

impl<'a> Message<'a> {
    pub(super) fn new(bytes: &'a [u8]) -> Self {
        let budget = Cell::new(bytes.len().saturating_mul(EXPANSION_FACTOR));
        Self { bytes, budget }
    }

    pub(super) fn root(&self) -> Result<Table<'_>, ArrowError> {
        self.table(self.follow(0)?)
    }

    fn read<const N: usize>(&self, position: usize) -> Result<[u8; N], ArrowError> {
        let bytes = self.bytes.get(position..).and_then(<[u8]>::first_chunk);
        bytes.copied().ok_or_else(|| malformed("truncated FlatBuffer"))
    }

    /// Where the offset at `position` points to.
    fn follow(&self, position: usize) -> Result<usize, ArrowError> {
        match u32::from_le_bytes(self.read(position)?) as usize {
            0 => Err(malformed("zero offset")),
            offset => position
                .checked_add(offset)
                .ok_or_else(|| malformed("overflowing offset")),
        }
    }

    fn table(&self, position: usize) -> Result<Table<'_>, ArrowError> {
        // The distance back to the vtable, which is negative if it comes later.
        let distance = i64::from(i32::from_le_bytes(self.read(position)?));
        let vtable = i64::try_from(position)
            .ok()
            .and_then(|position| usize::try_from(position - distance).ok())
            .ok_or_else(|| malformed("invalid vtable offset"))?;
        let [low, high, size @ ..] = self.read::<4>(vtable)?;
        let vtable = self.slice(vtable, usize::from(u16::from_le_bytes([low, high])))?;
        let size = usize::from(u16::from_le_bytes(size));
        self.slice(position, size)?;
        Ok(Table {
            message: self,
            position,
            vtable,
            size,
        })
    }

    fn slice(&self, position: usize, length: usize) -> Result<&[u8], ArrowError> {
        position
            .checked_add(length)
            .and_then(|end| self.bytes.get(position..end))
            .ok_or_else(|| malformed("truncated FlatBuffer"))
    }

    /// The elements of the vector at `position`, which start four bytes later.
    fn vector<const N: usize>(&self, position: usize) -> Result<&[[u8; N]], ArrowError> {
        let length = u32::from_le_bytes(self.read(position)?) as usize;
        let bytes = self.slice(position + 4, length.saturating_mul(N))?;
        Ok(bytes.as_chunks().0)
    }

    fn charge(&self, bytes: usize) -> Result<(), ArrowError> {
        let left = self.budget.get().checked_sub(bytes);
        self.budget
            .set(left.ok_or_else(|| malformed("aliased offsets expand to more than the message can hold"))?);
        Ok(())
    }
}

/// A table, whose fields a vtable locates by their slots. A missing field has its default value.
#[derive(Clone, Copy)]
pub(super) struct Table<'a> {
    message: &'a Message<'a>,
    position: usize,
    vtable: &'a [u8],
    size: usize,
}

impl<'a> Table<'a> {
    /// The position of the field at `slot`, which is `length` bytes long.
    fn field(&self, slot: u16, length: usize) -> Result<Option<usize>, ArrowError> {
        let offset = self.vtable.get(usize::from(slot)..).and_then(<[u8]>::first_chunk);
        match offset.map_or(0, |offset| usize::from(u16::from_le_bytes(*offset))) {
            0 => Ok(None),
            offset if offset + length > self.size => Err(malformed("field outside its table")),
            offset => Ok(Some(self.position + offset)),
        }
    }

    pub(super) fn scalar<const N: usize>(&self, slot: u16) -> Result<Option<[u8; N]>, ArrowError> {
        let position = self.field(slot, N)?;
        position.map(|position| self.message.read(position)).transpose()
    }

    fn target(&self, slot: u16) -> Result<Option<usize>, ArrowError> {
        let position = self.field(slot, 4)?;
        position.map(|position| self.message.follow(position)).transpose()
    }

    pub(super) fn table(&self, slot: u16) -> Result<Option<Self>, ArrowError> {
        self.target(slot)?.map(|at| self.message.table(at)).transpose()
    }

    /// A vector of `N`-byte scalars or structs.
    pub(super) fn vector<const N: usize>(&self, slot: u16) -> Result<Option<&'a [[u8; N]]>, ArrowError> {
        self.target(slot)?.map(|at| self.message.vector(at)).transpose()
    }

    /// The tables of a vector, which is empty if it is missing.
    pub(super) fn tables(
        &self,
        slot: u16,
    ) -> Result<impl ExactSizeIterator<Item = Result<Self, ArrowError>>, ArrowError> {
        let message = self.message;
        let start = self.target(slot)?;
        let length = start.map_or(Ok(0), |start| message.vector::<4>(start).map(<[_]>::len))?;
        message.charge(4 * length)?;
        let first = start.unwrap_or_default() + 4;
        Ok((0..length).map(move |index| message.table(message.follow(first + 4 * index)?)))
    }

    pub(super) fn string(&self, slot: u16) -> Result<Option<&'a str>, ArrowError> {
        let Some(at) = self.target(slot)? else {
            return Ok(None);
        };
        let bytes = self.message.vector::<1>(at)?.as_flattened();
        self.message.charge(bytes.len())?;
        let string = std::str::from_utf8(bytes).map_err(|_| malformed("string that is not UTF-8"))?;
        Ok(Some(string))
    }
}

#[cold]
pub(super) fn malformed(what: &str) -> ArrowError {
    ipc_error(format!("malformed Arrow IPC message: {what}"))
}
