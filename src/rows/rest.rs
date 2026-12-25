//! The rows of a query response, read from JSON.
//!
//! BigQuery sends a row as `{"f":[{"v":...}]}`. A nested record repeats the `f` envelope, and an
//! array holds `v` envelopes. Rows are most of a large response, and this reader is several times
//! faster than serde_json, which is compiled for size like the driver.

use std::borrow::Cow;
use std::fmt;

use bytes::Bytes;

use crate::pipeline::BATCH_SIZE;

/// At most [`BATCH_SIZE`] rows of a response.
#[derive(Debug, Default)]
pub(crate) struct RestRows {
    rows: usize,
    /// The cells of the rows, one row after the other, each with as many. While a row is read, the
    /// cells of its arrays and records that are still open follow, the innermost last.
    pub(super) table: Vec<Cell>,
    /// The cells of the arrays and records.
    nested: Vec<Cell>,
    /// The whole response, which holds the text of the cells.
    response: Bytes,
    /// Text that the response escapes. Its spans continue after the end of the response.
    unescaped: Vec<u8>,
    /// How many bytes of the response are these rows.
    size: usize,
}

/// A value without its envelope. Its text or cells are in the [`RestRows`] that holds it.
#[derive(Clone, Copy, Debug)]
pub(super) enum Cell {
    Null,
    /// The contents of a string, or a number or boolean as it was sent.
    Text(Span),
    Array(Span),
    Record(Span),
}

#[derive(Clone, Copy, Debug)]
pub(super) struct Span {
    pub(super) start: usize,
    pub(super) end: usize,
}

impl RestRows {
    fn of(response: &Bytes) -> Self {
        Self {
            response: response.clone(),
            ..Self::default()
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.rows
    }

    pub(super) fn cells(&self, span: Span) -> &[Cell] {
        self.nested.get(span.start..span.end).unwrap_or_default()
    }

    #[inline]
    pub(super) fn text(&self, span: Span) -> &[u8] {
        let sent = self.response.len();
        let text = if span.start < sent {
            self.response.get(span.start..span.end)
        } else {
            self.unescaped.get(span.start - sent..span.end - sent)
        };
        text.unwrap_or_default()
    }

    /// The heap memory the rows hold, with their part of the response.
    pub(crate) fn allocated_bytes(&self) -> usize {
        (self.table.capacity() + self.nested.capacity()) * size_of::<Cell>() + self.unescaped.capacity() + self.size
    }
}

/// Where the rows of a response stop being what BigQuery sends. It never quotes a value.
#[derive(Debug)]
pub(crate) struct MalformedRows {
    expected: &'static str,
    at: usize,
}

impl fmt::Display for MalformedRows {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "expected {} at byte {}", self.expected, self.at)
    }
}

type Result<T> = std::result::Result<T, MalformedRows>;

/// Reads the `rows` member of a query response, and returns the response without it for serde_json.
///
/// Whatever keeps this from finding the rows is an error: serde_json might accept the response, and
/// its rows would be lost.
pub(crate) fn take_rows(response: &Bytes) -> Result<(Vec<RestRows>, Cow<'_, [u8]>)> {
    let mut reader = Reader::new(response);
    if !reader.enter(b"rows")? {
        return Ok((Vec::new(), Cow::Borrowed(response)));
    }
    let before = response.get(..reader.at()).unwrap_or_default();
    let rows = reader.rows()?;
    Ok((rows, [before, b"null", reader.rest].concat().into()))
}

/// Reads a JSON array of rows.
#[cfg(any(test, feature = "internals"))]
pub(crate) fn read_rows(json: impl Into<Bytes>) -> Result<Vec<RestRows>> {
    Reader::new(&json.into()).rows()
}

struct Reader<'a> {
    response: &'a Bytes,
    /// What follows the cursor.
    rest: &'a [u8],
    /// The rows read since the last full batch.
    batch: RestRows,
    /// How many arrays and records are open.
    depth: usize,
}

/// The most arrays and records open at once; see `MAX_SCHEMA_NESTING_DEPTH`.
const MAX_DEPTH: usize = 128;

impl<'a> Reader<'a> {
    fn new(response: &'a Bytes) -> Self {
        Self {
            response,
            rest: response,
            batch: RestRows::of(response),
            depth: 0,
        }
    }

    /// The position of the cursor.
    fn at(&self) -> usize {
        self.response.len() - self.rest.len()
    }

    fn rows(&mut self) -> Result<Vec<RestRows>> {
        let mut batches = Vec::new();
        self.expect(b'[', "an array of rows")?;
        if self.accept(b']') {
            return Ok(batches);
        }
        let mut start = self.at();
        loop {
            let width = self.envelope(b'f', Self::cells)?;
            self.batch.rows += 1;
            if width * self.batch.rows != self.batch.table.len() {
                return self.fail("as many cells as in the row before");
            }
            let last = !self.accept(b',');
            if last || self.batch.rows == BATCH_SIZE {
                let end = self.at();
                self.batch.size = end - start;
                start = end;
                batches.push(std::mem::replace(&mut self.batch, RestRows::of(self.response)));
            }
            if last {
                self.expect(b']', "a comma or the end of the rows")?;
                return Ok(batches);
            }
        }
    }

    /// Reads an array of cells into the table, and returns their number.
    #[optimize(speed)]
    fn cells(&mut self) -> Result<usize> {
        self.expect(b'[', "an array of cells")?;
        if self.depth == MAX_DEPTH {
            return self.fail("less nesting");
        }
        self.depth += 1;
        let first = self.batch.table.len();
        if !self.accept(b']') {
            loop {
                let cell = match self.simple_cell() {
                    Some(cell) => cell,
                    None => self.cell()?,
                };
                self.batch.table.push(cell);
                if !self.accept(b',') {
                    break;
                }
            }
            self.expect(b']', "a comma or the end of the cells")?;
        }
        self.depth -= 1;
        Ok(self.batch.table.len() - first)
    }

    /// Reads the cells of an array or a record.
    fn nested(&mut self) -> Result<Span> {
        let length = self.cells()?;
        let RestRows { table, nested, .. } = &mut self.batch;
        let start = nested.len();
        nested.extend(table.drain(table.len() - length..));
        Ok(Span {
            start,
            end: nested.len(),
        })
    }

    /// Reads a cell in one of the two forms that BigQuery sends most: a string without escape
    /// sequences and a NULL.
    #[inline]
    fn simple_cell(&mut self) -> Option<Cell> {
        let Some(string) = self.rest.strip_prefix(br#"{"v":""#) else {
            self.rest = self.rest.strip_prefix(br#"{"v":null}"#)?;
            return Some(Cell::Null);
        };
        let length = plain_length(string);
        self.rest = string.get(length..)?.strip_prefix(br#""}"#)?;
        let start = self.response.len() - string.len();
        Some(Cell::Text(Span {
            start,
            end: start + length,
        }))
    }

    fn cell(&mut self) -> Result<Cell> {
        self.envelope(b'v', |reader| match reader.peek() {
            Some(b'"') => reader.string().map(Cell::Text),
            Some(b'[') => reader.nested().map(Cell::Array),
            Some(b'{') => reader.envelope(b'f', Self::nested).map(Cell::Record),
            _ => reader.literal(),
        })
    }

    /// Reads an object for its member `name`.
    fn envelope<T>(&mut self, name: u8, value: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        // How BigQuery sends every envelope.
        if let [b'{', b'"', found, b'"', b':', rest @ ..] = self.rest
            && *found == name
        {
            self.rest = rest;
        } else if !self.enter(&[name])? {
            return self.fail("an object with a member `f` or `v`");
        }
        let value = value(self)?;
        while !self.accept(b'}') {
            self.expect(b',', "a comma or the end of an object")?;
            self.name()?;
            self.skip()?;
        }
        Ok(value)
    }

    /// Moves to the value of an object's member `name`, or past the object if it has none.
    fn enter(&mut self, name: &[u8]) -> Result<bool> {
        self.expect(b'{', "an object")?;
        if self.accept(b'}') {
            return Ok(false);
        }
        loop {
            if self.name()? == name {
                return Ok(true);
            }
            self.skip()?;
            if self.accept(b'}') {
                return Ok(false);
            }
            self.expect(b',', "a comma or the end of an object")?;
        }
    }

    /// Reads a member's name and its colon.
    fn name(&mut self) -> Result<Vec<u8>> {
        if self.peek() != Some(b'"') {
            return self.fail("a member's name");
        }
        let kept = self.batch.unescaped.len();
        let name = self.string()?;
        let name = self.batch.text(name).to_vec();
        self.batch.unescaped.truncate(kept);
        self.expect(b':', "a colon")?;
        Ok(name)
    }

    /// Skips a value, without checking more than its strings and that its brackets are balanced.
    fn skip(&mut self) -> Result<()> {
        let kept = self.batch.unescaped.len();
        let mut depth = 0_usize;
        loop {
            match self.peek() {
                Some(b'"') => {
                    self.string()?;
                }
                Some(b'{' | b'[') => {
                    depth += 1;
                    self.advance(1);
                }
                Some(b'}' | b']') if depth > 0 => {
                    depth -= 1;
                    self.advance(1);
                }
                Some(b',' | b':') if depth > 0 => self.advance(1),
                _ => {
                    self.literal()?;
                }
            }
            self.batch.unescaped.truncate(kept);
            if depth == 0 {
                return Ok(());
            }
        }
    }

    /// Reads a `null`, a number or a boolean. BigQuery sends all values except NULL as strings.
    fn literal(&mut self) -> Result<Cell> {
        let length = self
            .rest
            .iter()
            .position(|byte| !matches!(byte, b'0'..=b'9' | b'+' | b'-' | b'.' | b'a'..=b'z' | b'E'))
            .unwrap_or(self.rest.len());
        let start = self.at();
        let cell = match self.rest.get(..length).unwrap_or_default() {
            b"null" => Cell::Null,
            b"true" | b"false" | [b'-' | b'0'..=b'9', ..] => Cell::Text(Span {
                start,
                end: start + length,
            }),
            _ => return self.fail("a JSON value"),
        };
        self.advance(length);
        Ok(cell)
    }

    /// Reads the string at the cursor.
    fn string(&mut self) -> Result<Span> {
        self.advance(1);
        let (start, length) = (self.at(), plain_length(self.rest));
        if self.rest.get(length) == Some(&b'"') {
            self.advance(length + 1);
            return Ok(Span {
                start,
                end: start + length,
            });
        }
        let start = self.response.len() + self.batch.unescaped.len();
        loop {
            let (plain, rest) = self.rest.split_at(plain_length(self.rest));
            self.batch.unescaped.extend_from_slice(plain);
            self.rest = rest;
            match rest.first() {
                Some(b'"') => break,
                Some(_) => self.escape()?,
                None => return self.fail("the end of a string"),
            }
        }
        self.advance(1);
        Ok(Span {
            start,
            end: self.response.len() + self.batch.unescaped.len(),
        })
    }

    /// Reads the escape sequence at the cursor into the text.
    fn escape(&mut self) -> Result<()> {
        let (character, length) = match self.rest {
            [_, b'u', ..] => match self.utf16_escape() {
                Some(escape) => escape,
                None => return self.fail("a Unicode escape"),
            },
            [_, byte @ (b'"' | b'\\' | b'/'), ..] => (char::from(*byte), 2),
            [_, b'n', ..] => ('\n', 2),
            [_, b't', ..] => ('\t', 2),
            [_, b'r', ..] => ('\r', 2),
            [_, b'b', ..] => ('\u{8}', 2),
            [_, b'f', ..] => ('\u{c}', 2),
            _ => return self.fail("an escape sequence"),
        };
        let mut encoded = [0; 4];
        self.batch
            .unescaped
            .extend_from_slice(character.encode_utf8(&mut encoded).as_bytes());
        self.advance(length);
        Ok(())
    }

    /// The character that `\uXXXX`, or a surrogate pair of them, stands for, and their length.
    fn utf16_escape(&self) -> Option<(char, usize)> {
        let unit = |escape: &[u8]| match escape {
            [b'\\', b'u', digits @ ..] => digits.first_chunk::<4>()?.iter().try_fold(0_u16, |unit, &digit| {
                Some(unit << 4 | u16::try_from(char::from(digit).to_digit(16)?).ok()?)
            }),
            _ => None,
        };
        let first = unit(self.rest)?;
        if let Some(character) = char::from_u32(first.into()) {
            return Some((character, 6));
        }
        let pair = [first, unit(self.rest.get(6..)?)?];
        Some((char::decode_utf16(pair).next()?.ok()?, 12))
    }

    fn advance(&mut self, length: usize) {
        self.rest = self.rest.get(length..).unwrap_or_default();
    }

    /// The next byte that is not whitespace, which this skips.
    #[inline]
    fn peek(&mut self) -> Option<u8> {
        while let [b' ' | b'\n' | b'\r' | b'\t', rest @ ..] = self.rest {
            self.rest = rest;
        }
        self.rest.first().copied()
    }

    #[inline]
    fn accept(&mut self, byte: u8) -> bool {
        let accepted = self.peek() == Some(byte);
        if accepted {
            self.advance(1);
        }
        accepted
    }

    fn expect(&mut self, byte: u8, expected: &'static str) -> Result<()> {
        if self.accept(byte) { Ok(()) } else { self.fail(expected) }
    }

    #[cold]
    fn fail<T>(&self, expected: &'static str) -> Result<T> {
        Err(MalformedRows {
            expected,
            at: self.at(),
        })
    }
}

/// How many bytes come before the first quote or backslash.
#[inline]
fn plain_length(text: &[u8]) -> usize {
    const ONES: u64 = u64::from_ne_bytes([1; 8]);
    let (words, tail) = text.as_chunks::<8>();
    let mut length = 0;
    for word in words {
        let word = u64::from_le_bytes(*word);
        // Marks the first byte that equals `byte`, and possibly later ones that do not.
        let matches = |byte: u8| {
            let differences = word ^ (ONES * u64::from(byte));
            differences.wrapping_sub(ONES) & !differences & (ONES << 7)
        };
        let found = matches(b'"') | matches(b'\\');
        if found != 0 {
            return length + found.trailing_zeros() as usize / 8;
        }
        length += 8;
    }
    length + tail.iter().take_while(|byte| !matches!(byte, b'"' | b'\\')).count()
}

#[cfg(test)]
mod tests;
