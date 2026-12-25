//! serde_norway is the reference. Its emitter differs from dbt's only in quoting a few strings less,
//! and its parser reads all of YAML.

use serde_json::{Map, Value as JsonValue, json};

use super::read;

/// Enough for about a second. Raise it to search longer.
const ROUNDS: usize = 2_000;

/// Nothing, and words that YAML gives a meaning, that look as if it did, or that the emitter escapes.
const WORDS: &str = " a Z 7 0 - + . _ ' \" \\ : # , [ ] { } & * ! | > % @ ` ? ~ null nULL true False 0x1f -0o7 0b1 0b12 1e3 \
    1e400 1_0 007 inf .inf +.INF .nan --- ... \\U0001F600 \\xE9 \\ud800 \\N é 日本 😀 \u{85} \u{feff} \0\x07\x1b\x7f\u{9f}\u{2028}\u{2029}\u{ffff}";
/// What follows a word.
const SPACES: [&str; 8] = ["", "", "", " ", "  ", "\n", "\t", "\r"];

/// A generator whose failures repeat.
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        self.0 ^ self.0 >> 32
    }

    fn below(&mut self, bound: usize) -> usize {
        usize::try_from(self.next() % bound as u64).unwrap()
    }

    fn word(&mut self) -> String {
        let words: Vec<&str> = WORDS.split(' ').collect();
        [words[self.below(words.len())], SPACES[self.below(SPACES.len())]].concat()
    }

    /// Sometimes wider than 80 columns, where emitters may wrap, and as a key than 128 bytes.
    fn text(&mut self) -> String {
        let text: String = (0..self.below(6)).map(|_| self.word()).collect();
        text.repeat(if self.below(20) == 0 { 40 } else { 1 })
    }

    fn mapping(&mut self, depth: usize, least: usize) -> JsonValue {
        let entries = (0..least + self.below(4)).map(|_| (self.text(), self.value(depth)));
        JsonValue::Object(entries.collect::<Map<_, _>>())
    }

    fn value(&mut self, depth: usize) -> JsonValue {
        match self.below(if depth == 0 { 7 } else { 10 }) {
            0 => [json!(null), json!(true), json!(false)][self.below(3)].clone(),
            1 => self.next().into(),
            2 => self.next().cast_signed().into(),
            3 => [json!(0), json!(-0.0), json!(1e16), json!(f64::from_bits(self.next()))][self.below(4)].clone(),
            4..7 => self.text().into(),
            7 => (0..self.below(4)).map(|_| self.value(depth - 1)).collect(),
            _ => self.mapping(depth - 1, 0),
        }
    }
}

fn reference(document: &str) -> Option<JsonValue> {
    serde_norway::from_str(document).ok()
}

#[test]
fn what_the_emitter_writes_is_read() {
    let mut random = Random(1);
    for _ in 0..ROUNDS {
        let batch = random.mapping(5, 1);
        let document = serde_norway::to_string(&batch).unwrap();
        assert_eq!(read(&document).as_ref(), Ok(&batch), "{document}");
        assert_eq!(reference(&document), Some(batch), "{document}");
    }
}

/// What the reader accepts of a damaged document has the meaning that YAML gives it.
#[test]
fn no_document_is_misread() {
    let mut random = Random(2);
    let mut accepted = 0;
    for _ in 0..ROUNDS {
        let mut document = serde_norway::to_string(&random.mapping(3, 1)).unwrap();
        for _ in 0..4 {
            let start = document.floor_char_boundary(random.below(document.len() + 1));
            let end = document.ceil_char_boundary(start + random.below(3));
            document.replace_range(start..end, &random.word());
            if let Ok(batch) = read(&document) {
                accepted += 1;
                assert_eq!(reference(&document), Some(batch), "{document:?}");
            }
        }
    }
    assert!(accepted > ROUNDS / 2, "{accepted}");
}

/// Most of this is YAML with another meaning than its text.
#[test]
fn another_form_is_refused() {
    let typed =
        "~ Null TRUE False +1 -0 1. .5 007 0x1F -0o7 +0b1 +.inf .INF .NaN 18446744073709551616 -9223372036854775809";
    let nodes = [
        "", "- b", "b: 1", "b:", "[1]", "{b: 1}", "!t b", "&x b", "*x", "b # c", ">\n  b", "|\n   b", "|2\n  b",
        "|+\n  b", "\"\\x4\"", "\"\\/\"",
    ];
    for value in typed.split(' ').chain(nodes) {
        assert_eq!(read(&format!("a: 1\nb: {value}\n")), Err(2), "{value}");
    }
    for (document, line) in [
        ("", 1),
        ("a: 1", 1),
        ("a:\t1\n", 1),
        ("a: 1\r\n", 1),
        ("# b\na: 1\n", 1),
        ("---\na: 1\n", 1),
        ("a: 1\n---\nb: 1\n", 2),
        ("a: 1\na: 2\n", 2),
        ("a: b\n  c\n", 2),
        ("a:\n-  b\n", 2),
        ("a:\n    b: 1\n", 2),
    ] {
        assert_eq!(read(document), Err(line), "{document:?}");
    }
    assert!(read("- a\n").is_err(), "a sequence");
}

#[test]
fn nesting_is_limited() {
    let nested = (0..128).fold(json!(1), |inner, _| json!({"a": inner}));
    assert_eq!(read(&serde_norway::to_string(&nested).unwrap()), Ok(nested));
    assert_eq!(read(&format!("a:\n{}b\n", "- ".repeat(100_000))), Err(2));
}
