//! A reader for the YAML that dbt writes.
//!
//! dbt sends a Dataproc batch as `dbt_yaml::to_string` writes it, which is always the one form of
//! libyaml's emitter: block mappings and sequences indented by two spaces, `{}` and `[]`, and plain,
//! quoted and literal scalars that are never wrapped. What has another form is refused, or read as
//! YAML defines it. A general parser would add 70 KB to the library.

use std::str::Chars;

use serde_json::map::Entry;
use serde_json::{Map, Value as JsonValue};

/// The indentation of 128 nested mappings, the depth at which dbt stops reading its own files.
const MAX_INDENT: usize = 256;

/// Reads a document that is a mapping. The error is the number of the line that cannot be read.
pub(super) fn read(document: &str) -> Result<JsonValue, usize> {
    // The emitter escapes these characters, except for the two separators, at which it ends lines as
    // YAML 1.1 does.
    let unexpected = |character: char| {
        character.is_control() && character != '\n'
            || matches!(
                character,
                '\u{2028}' | '\u{2029}' | '\u{feff}' | '\u{fffe}' | '\u{ffff}'
            )
    };
    let end = document.find(unexpected).unwrap_or(document.len());
    let mut reader = Reader(&document[..end]);
    let mapping = reader.block(0).filter(JsonValue::is_object);
    let read = end - reader.0.len();
    mapping
        .filter(|_| read == document.len())
        .ok_or_else(|| document[..read].matches('\n').count() + 1)
}

/// The text that is left. A method answers `None` for what it cannot read.
struct Reader<'a>(&'a str);

impl Reader<'_> {
    fn skip(&mut self, prefix: &str) -> Option<()> {
        self.0 = self.0.strip_prefix(prefix)?;
        Some(())
    }

    /// Skips the indentation of the next line if that is `indent` and `start` follows.
    fn enter(&mut self, indent: usize, start: &str) -> Option<()> {
        let line = self.0.trim_start_matches(' ');
        let found = self.0.len() - line.len() == indent && !line.is_empty() && line.starts_with(start);
        found.then(|| self.0 = line)
    }

    /// The sequence or mapping whose first entry comes next. The others are at `indent`.
    fn block(&mut self, indent: usize) -> Option<JsonValue> {
        if indent > MAX_INDENT {
            return None;
        }
        if self.0.starts_with("- ") {
            let mut items = Vec::new();
            loop {
                self.skip("- ")?;
                items.push(self.item(indent + 2)?);
                if self.enter(indent, "- ").is_none() {
                    return Some(items.into());
                }
            }
        }
        let mut entries = Map::new();
        loop {
            // The value of a key over 128 bytes, or with a line break, is on another line.
            let explicit = self.skip("? ").is_some();
            let key = if explicit {
                self.inline(indent + 2)?
            } else {
                self.scalar()?.0.into()
            };
            let JsonValue::String(key) = key else {
                return None;
            };
            let Entry::Vacant(entry) = entries.entry(key) else {
                return None;
            };
            entry.insert(if explicit {
                self.enter(indent, "")?;
                self.skip(": ")?;
                self.item(indent + 2)?
            } else {
                self.skip(":")?;
                self.value(indent)?
            });
            if self.enter(indent, "").is_none() {
                return Some(entries.into());
            }
        }
    }

    /// The value of a key at `indent`.
    fn value(&mut self, indent: usize) -> Option<JsonValue> {
        if self.skip(" ").is_some() {
            return self.inline(indent + 2);
        }
        self.skip("\n")?;
        // The items of a sequence are not indented further than its key.
        if self.enter(indent, "- ").is_some() {
            return self.block(indent);
        }
        self.enter(indent + 2, "")?;
        self.block(indent + 2)
    }

    /// An item of a sequence, which starts on this line and has its other lines at `indent`.
    fn item(&mut self, indent: usize) -> Option<JsonValue> {
        let line = self.0;
        let is_block =
            line.starts_with("- ") || line.starts_with("? ") || self.scalar().is_some() && self.0.starts_with(':');
        self.0 = line;
        if is_block {
            self.block(indent)
        } else {
            self.inline(indent)
        }
    }

    /// The value that ends this line, or the literal block that follows it.
    fn inline(&mut self, indent: usize) -> Option<JsonValue> {
        if self.0.starts_with('|') {
            return self.literal(indent).map(JsonValue::from);
        }
        let (text, plain) = match self.0.split_at_checked(2) {
            Some((empty @ ("{}" | "[]"), rest)) => {
                self.0 = rest;
                (empty.to_owned(), true)
            }
            _ => self.scalar()?,
        };
        let value = if plain { resolve(&text)? } else { text.into() };
        self.skip("\n").map(|()| value)
    }

    /// The text of a scalar, and whether it is plain and may be other than a string.
    fn scalar(&mut self) -> Option<(String, bool)> {
        if self.0.starts_with(['\'', '"']) {
            return Some((self.quoted()?, false));
        }
        let (line, _) = self.0.split_once('\n')?;
        let whole = line.strip_suffix(':').unwrap_or(line);
        let text;
        (text, self.0) = self.0.split_at(line.find(": ").unwrap_or(whole.len()));
        let refused = matches!(text, "" | "-" | "?")
            || text.starts_with(|first| " #,[]{}&*!|>%@`".contains(first))
            || ["- ", "? ", "---", "..."].iter().any(|start| text.starts_with(start))
            || text.ends_with(' ')
            || text.contains(" #");
        (!refused).then(|| (text.to_owned(), true))
    }

    /// The text in quotes, which end on the same line.
    fn quoted(&mut self) -> Option<String> {
        let mut characters = self.0.chars();
        let quote = characters.next()?;
        let mut text = String::new();
        loop {
            match characters.next()? {
                '\n' => return None,
                '\\' if quote == '"' => text.push(unescape(&mut characters)?),
                character if character != quote => text.push(character),
                _ if quote == '\'' && characters.as_str().starts_with(quote) => text.extend(characters.next()),
                _ => {
                    self.0 = characters.as_str();
                    return Some(text);
                }
            }
        }
    }

    /// The text of a literal block. Its `|` is followed by a `2` if the text starts with a space or a
    /// line break, and then by a `-` if it ends without a line break, or by a `+` if it ends with
    /// several.
    fn literal(&mut self, indent: usize) -> Option<String> {
        let (header, mut rest) = self.0.split_once('\n')?;
        let margin = " ".repeat(indent);
        let mut text = String::new();
        // A blank line has no indentation.
        while rest.starts_with(&*margin) || rest.starts_with('\n') {
            let line;
            (line, rest) = rest.strip_prefix(&*margin).unwrap_or(rest).split_once('\n')?;
            text.extend([line, "\n"]);
        }
        let several = text == "\n" || text.ends_with("\n\n");
        match header.strip_prefix(if text.starts_with([' ', '\n']) { "|2" } else { "|" })? {
            "" if !several => {}
            "+" if several => {}
            "-" if !several => _ = text.pop()?,
            _ => return None,
        }
        self.0 = rest;
        Some(text)
    }
}

/// The character that the escape after a backslash stands for.
fn unescape(characters: &mut Chars<'_>) -> Option<char> {
    let escape = characters.next()?;
    let digits = match escape {
        'x' => 2,
        'u' => 4,
        'U' => 8,
        _ => {
            let at = "0abtnvfre\"\\NLP".find(escape)?;
            return "\0\x07\x08\t\n\x0b\x0c\r\x1b\"\\\u{85}\u{2028}\u{2029}".chars().nth(at);
        }
    };
    let code = (0..digits).try_fold(0, |code, _| Some(code * 16 + characters.next()?.to_digit(16)?));
    char::from_u32(code?)
}

/// The value of a plain scalar. The emitter quotes a string that YAML would read as another type, and
/// writes null, booleans and numbers as JSON does. Their other spellings are refused.
fn resolve(text: &str) -> Option<JsonValue> {
    let float = text.parse::<f64>().ok().filter(|float| float.is_finite());
    match serde_json::from_str::<JsonValue>(text) {
        // serde_json may miss the nearest number, and an integer out of range would lose digits.
        Ok(value) if value.is_f64() => return float.filter(|_| text.contains(['.', 'e', 'E'])).map(JsonValue::from),
        Ok(value) => return Some(value),
        Err(_) => {}
    }
    let unsigned = text.strip_prefix(['-', '+']).unwrap_or(text);
    let has_radix = |(prefix, radix)| {
        let digits = unsigned.strip_prefix(prefix).filter(|digits| !digits.starts_with('+'));
        digits.is_some_and(|digits| u128::from_str_radix(digits, radix).is_ok())
    };
    match text {
        // JSON has no infinity and no NaN.
        ".inf" | "-.inf" | ".nan" => Some(JsonValue::Null),
        "~" | "Null" | "NULL" | "True" | "TRUE" | "False" | "FALSE" | ".NaN" | ".NAN" => None,
        _ if matches!(unsigned, ".inf" | ".Inf" | ".INF")
            || float.is_some()
            || [("0x", 16), ("0o", 8), ("0b", 2)].into_iter().any(has_radix) =>
        {
            None
        }
        _ => Some(text.into()),
    }
}

#[cfg(test)]
mod tests;
