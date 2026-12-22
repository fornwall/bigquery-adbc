//! The rows of a query response, read from JSON.
//!
//! BigQuery sends a row as `{"f":[{"v":...}]}`. A nested record repeats the `f` envelope, and an
//! array holds `v` envelopes. Rows are most of a large response, and this reader is several times
//! faster than serde_json, which is compiled for size like the driver.

use std::borrow::Cow;
use std::fmt;

use crate::pipeline::BATCH_SIZE;

/// At most [`BATCH_SIZE`] rows of a response, whose values share three allocations.
#[derive(Debug, Default)]
pub(crate) struct RestRows {
    /// One [`Cell::Record`] for each row.
    pub(super) rows: Vec<Cell>,
    cells: Vec<Cell>,
    text: Vec<u8>,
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
    pub(crate) fn len(&self) -> usize {
        self.rows.len()
    }

    pub(super) fn cells(&self, span: Span) -> &[Cell] {
        self.cells.get(span.start..span.end).unwrap_or_default()
    }

    pub(super) fn text(&self, span: Span) -> &[u8] {
        self.text.get(span.start..span.end).unwrap_or_default()
    }

    /// The heap memory the rows hold.
    pub(crate) fn allocated_bytes(&self) -> usize {
        (self.rows.capacity() + self.cells.capacity()) * size_of::<Cell>() + self.text.capacity()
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
pub(crate) fn take_rows(response: &[u8]) -> Result<(Vec<RestRows>, Cow<'_, [u8]>)> {
    let mut reader = Reader::new(response);
    if !reader.enter(b"rows")? {
        return Ok((Vec::new(), response.into()));
    }
    let start = reader.at;
    let rows = reader.rows()?;
    let (before, after) = (response.get(..start), response.get(reader.at..));
    Ok((
        rows,
        [before.unwrap_or_default(), b"null", after.unwrap_or_default()]
            .concat()
            .into(),
    ))
}

/// Reads a JSON array of rows.
#[cfg(any(test, feature = "internals"))]
pub(crate) fn read_rows(json: &[u8]) -> Result<Vec<RestRows>> {
    Reader::new(json).rows()
}

struct Reader<'a> {
    json: &'a [u8],
    at: usize,
    /// The rows read since the last full batch.
    batch: RestRows,
    /// The cells of the arrays and records that are still open, the innermost last.
    open: Vec<Cell>,
    depth: usize,
}

/// More levels than a value can have: serde_json limits a schema to 63 levels, each of which is at
/// most an array of records.
const MAX_DEPTH: usize = 128;

impl<'a> Reader<'a> {
    fn new(json: &'a [u8]) -> Self {
        Self {
            json,
            at: 0,
            batch: RestRows::default(),
            open: Vec::new(),
            depth: 0,
        }
    }

    fn rows(&mut self) -> Result<Vec<RestRows>> {
        let mut batches = Vec::new();
        self.expect(b'[', "an array of rows")?;
        if self.accept(b']') {
            return Ok(batches);
        }
        loop {
            let row = self.record()?;
            self.batch.rows.push(row);
            let last = !self.accept(b',');
            if last || self.batch.len() == BATCH_SIZE {
                batches.push(std::mem::take(&mut self.batch));
            }
            if last {
                self.expect(b']', "a comma or the end of the rows")?;
                return Ok(batches);
            }
        }
    }

    fn record(&mut self) -> Result<Cell> {
        self.envelope(b'f', Self::cells).map(Cell::Record)
    }

    fn cell(&mut self) -> Result<Cell> {
        self.envelope(b'v', |reader| match reader.peek() {
            Some(b'"') => reader.string().map(Cell::Text),
            Some(b'[') => reader.cells().map(Cell::Array),
            Some(b'{') => reader.record(),
            _ => reader.literal(),
        })
    }

    /// Reads an array of cells.
    fn cells(&mut self) -> Result<Span> {
        self.expect(b'[', "an array of cells")?;
        if self.depth == MAX_DEPTH {
            return self.fail("less nesting");
        }
        self.depth += 1;
        let first = self.open.len();
        if !self.accept(b']') {
            loop {
                let cell = self.cell()?;
                self.open.push(cell);
                if !self.accept(b',') {
                    break;
                }
            }
            self.expect(b']', "a comma or the end of the cells")?;
        }
        self.depth -= 1;
        let start = self.batch.cells.len();
        let cells = self.open.get(first..).unwrap_or_default();
        self.batch.cells.extend_from_slice(cells);
        self.open.truncate(first);
        let end = self.batch.cells.len();
        Ok(Span { start, end })
    }

    /// Reads an object for its member `name`.
    fn envelope<T>(&mut self, name: u8, value: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        // How BigQuery sends every envelope.
        if self.rest().first_chunk() == Some(&[b'{', b'"', name, b'"', b':']) {
            self.at += 5;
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
        let start = self.batch.text.len();
        self.string()?;
        let name = self.batch.text.split_off(start);
        self.expect(b':', "a colon")?;
        Ok(name)
    }

    /// Skips a value, without checking more than its strings and that its brackets are balanced.
    fn skip(&mut self) -> Result<()> {
        let kept = self.batch.text.len();
        let mut depth = 0_usize;
        loop {
            match self.peek() {
                Some(b'"') => {
                    self.string()?;
                }
                Some(b'{' | b'[') => {
                    depth += 1;
                    self.at += 1;
                }
                Some(b'}' | b']') if depth > 0 => {
                    depth -= 1;
                    self.at += 1;
                }
                Some(b',' | b':') if depth > 0 => self.at += 1,
                _ => {
                    self.literal()?;
                }
            }
            self.batch.text.truncate(kept);
            if depth == 0 {
                return Ok(());
            }
        }
    }

    /// Reads a `null`, a number or a boolean. BigQuery sends all values except NULL as strings.
    fn literal(&mut self) -> Result<Cell> {
        let rest = self.rest();
        let length = rest
            .iter()
            .position(|byte| !matches!(byte, b'0'..=b'9' | b'+' | b'-' | b'.' | b'a'..=b'z' | b'E'))
            .unwrap_or(rest.len());
        let literal = rest.get(..length).unwrap_or_default();
        let cell = match literal {
            b"null" => Cell::Null,
            b"true" | b"false" | [b'-' | b'0'..=b'9', ..] => {
                let start = self.batch.text.len();
                self.batch.text.extend_from_slice(literal);
                let end = self.batch.text.len();
                Cell::Text(Span { start, end })
            }
            _ => return self.fail("a JSON value"),
        };
        self.at += length;
        Ok(cell)
    }

    /// Reads the string at the cursor.
    fn string(&mut self) -> Result<Span> {
        let start = self.batch.text.len();
        self.at += 1;
        loop {
            let rest = self.rest();
            let (plain, rest) = rest.split_at(plain_length(rest));
            self.batch.text.extend_from_slice(plain);
            self.at += plain.len();
            match rest.first() {
                Some(b'"') => {
                    self.at += 1;
                    let end = self.batch.text.len();
                    return Ok(Span { start, end });
                }
                Some(_) => self.escape()?,
                None => return self.fail("the end of a string"),
            }
        }
    }

    /// Reads the escape sequence at the cursor into the text.
    fn escape(&mut self) -> Result<()> {
        let sequence = self.rest();
        let (character, length) = match sequence {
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
            .text
            .extend_from_slice(character.encode_utf8(&mut encoded).as_bytes());
        self.at += length;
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
        let escapes = self.rest();
        let first = unit(escapes)?;
        if let Some(character) = char::from_u32(first.into()) {
            return Some((character, 6));
        }
        let pair = [first, unit(escapes.get(6..)?)?];
        Some((char::decode_utf16(pair).next()?.ok()?, 12))
    }

    fn rest(&self) -> &'a [u8] {
        self.json.get(self.at..).unwrap_or_default()
    }

    /// The next byte that is not whitespace, which this skips.
    fn peek(&mut self) -> Option<u8> {
        loop {
            match self.json.get(self.at) {
                Some(b' ' | b'\n' | b'\r' | b'\t') => self.at += 1,
                byte => return byte.copied(),
            }
        }
    }

    fn accept(&mut self, byte: u8) -> bool {
        let accepted = self.peek() == Some(byte);
        self.at += usize::from(accepted);
        accepted
    }

    fn expect(&mut self, byte: u8, expected: &'static str) -> Result<()> {
        if self.accept(byte) { Ok(()) } else { self.fail(expected) }
    }

    #[cold]
    fn fail<T>(&self, expected: &'static str) -> Result<T> {
        Err(MalformedRows { expected, at: self.at })
    }
}

/// How many bytes come before the first quote or backslash.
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
