//! JSON encoding and decoding for directly issued requests.
//!
//! Errors name the document and the field rather than quoting them.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt::{Display, Formatter};

use adbc_core::error::{Error, Result};
use serde::de::{DeserializeSeed, Error as _, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::value::RawValue;

use crate::error::{driver_defect, invalid_data};

/// Encodes one request body. `what` names the document in the error, as a noun phrase: "the
/// BigQuery table description".
pub(crate) fn encode_json<T: Serialize + ?Sized>(value: &T, what: &str) -> Result<Vec<u8>> {
    serde_json::to_vec(value).map_err(|source| encode_failure(what, &source))
}

/// What a failed encode of `what` reports: a driver defect, since every body is one it built.
#[cold]
pub(crate) fn encode_failure(what: &str, source: &serde_json::Error) -> Error {
    driver_defect(format_args!("failed to encode {what}: {source}"))
}

/// Decodes one response document. `what` names it in the error, as a noun phrase: "the BigQuery
/// CSV load response".
pub(crate) fn decode_json<'a, T: Deserialize<'a>>(body: &'a [u8], what: &str) -> Result<T> {
    serde_json::from_slice(body).map_err(|source| decode_failure(what, &source))
}

/// Keep the error category and location, since serde's diagnostic can quote response values.
#[cold]
pub(crate) fn decode_failure(what: &str, source: &serde_json::Error) -> Error {
    let detail = match source.classify() {
        serde_json::error::Category::Io => "JSON input failure",
        serde_json::error::Category::Syntax => "invalid JSON syntax",
        serde_json::error::Category::Data => UNEXPECTED,
        serde_json::error::Category::Eof => "incomplete JSON",
    };
    invalid_data(format!(
        "failed to decode {what}: {detail} at line {} column {}",
        source.line(),
        source.column(),
    ))
}

/// Decodes one response document that is read with [`FromJson`]. `what` is as for [`decode_json`].
pub(crate) fn decode_message<T: FromJson>(body: &[u8], what: &str) -> Result<T> {
    let failure = |reason| invalid_data(format!("failed to decode {what}: {reason}"));
    let text = std::str::from_utf8(body).map_err(|_| failure("the text is not UTF-8".to_owned()))?;
    let mut json = serde_json::Deserializer::from_str(text);
    match T::from_json(&mut Some(&mut json)) {
        Ok(message) if json.end().is_ok() => Ok(message),
        result => {
            // The reason does not tell a syntax error from a value of the wrong type.
            let _: IgnoredAny = decode_json(body, what)?;
            Err(failure(result.err().unwrap_or_else(unexpected)))
        }
    }
}

/// A value, or why its JSON cannot be one. The reason names the field but quotes nothing.
pub(crate) type Decoded<T> = std::result::Result<T, String>;

const UNEXPECTED: &str = "unexpected JSON structure";

fn unexpected() -> String {
    UNEXPECTED.to_owned()
}

/// A type that is read from JSON.
///
/// The decoders that serde derives are several times larger; see `docs/BINARY-SIZE.md`.
pub(crate) trait FromJson: Sized {
    fn from_json(json: &mut dyn Json<'_>) -> Decoded<Self>;
}

/// A JSON value that can be read once. It hides serde's generic types, so that the parser is
/// compiled once and not for every message.
pub(crate) trait Json<'de> {
    fn string(&mut self) -> Decoded<String>;

    fn raw(&mut self) -> Decoded<&'de RawValue>;

    /// Passes each field of an object to `read`, except for `null` fields, which mean the same as
    /// absent ones.
    fn fields(&mut self, read: &mut ReadChild<'_>) -> Decoded<()>;

    /// Passes each element of an array to `read`, without a name.
    fn elements(&mut self, read: &mut ReadChild<'_>) -> Decoded<()>;
}

/// Reads the field with the given name, or an element.
type ReadChild<'a> = dyn FnMut(&str, &mut dyn Json<'_>) -> Decoded<()> + 'a;

impl<'de, D: Deserializer<'de>> Json<'de> for Option<D> {
    fn string(&mut self) -> Decoded<String> {
        let json = self.take().ok_or_else(unexpected)?;
        String::deserialize(json).map_err(|_| unexpected())
    }

    fn raw(&mut self) -> Decoded<&'de RawValue> {
        let json = self.take().ok_or_else(unexpected)?;
        <&RawValue>::deserialize(json).map_err(|_| unexpected())
    }

    fn fields(&mut self, read: &mut ReadChild<'_>) -> Decoded<()> {
        read_children(self, read, |json, children| json.deserialize_map(children))
    }

    fn elements(&mut self, read: &mut ReadChild<'_>) -> Decoded<()> {
        read_children(self, read, |json, children| json.deserialize_seq(children))
    }
}

fn read_children<'de, D: Deserializer<'de>>(
    json: &mut Option<D>,
    read: &mut ReadChild<'_>,
    deserialize: fn(D, Children<'_>) -> std::result::Result<(), D::Error>,
) -> Decoded<()> {
    let json = json.take().ok_or_else(unexpected)?;
    let mut failure = None;
    let children = Children {
        read,
        failure: &mut failure,
    };
    deserialize(json, children).map_err(|_| failure.unwrap_or_else(unexpected))
}

struct Children<'a> {
    read: &'a mut ReadChild<'a>,
    /// Why `read` failed, because the error of a `Deserializer` cannot carry it unchanged.
    failure: &'a mut Option<String>,
}

impl<'de> Visitor<'de> for Children<'_> {
    type Value = ();

    fn expecting(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("an object or array")
    }

    fn visit_map<A: MapAccess<'de>>(mut self, mut fields: A) -> std::result::Result<(), A::Error> {
        #[derive(Deserialize)]
        struct Name<'a>(#[serde(borrow)] Cow<'a, str>);

        while let Some(Name(name)) = fields.next_key()? {
            fields.next_value_seed(Child {
                name: Some(&name),
                parent: &mut self,
            })?;
        }
        Ok(())
    }

    fn visit_seq<A: SeqAccess<'de>>(mut self, mut elements: A) -> std::result::Result<(), A::Error> {
        while elements
            .next_element_seed(Child {
                name: None,
                parent: &mut self,
            })?
            .is_some()
        {}
        Ok(())
    }
}

struct Child<'a, 'b> {
    name: Option<&'a str>,
    parent: &'a mut Children<'b>,
}

impl<'de> DeserializeSeed<'de> for Child<'_, '_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, json: D) -> std::result::Result<(), D::Error> {
        json.deserialize_option(self)
    }
}

impl<'de> Visitor<'de> for Child<'_, '_> {
    type Value = ();

    fn expecting(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a value")
    }

    fn visit_none<E: serde::de::Error>(self) -> std::result::Result<(), E> {
        self.name.map(|_| ()).ok_or_else(|| E::custom("null"))
    }

    fn visit_some<D: Deserializer<'de>>(self, json: D) -> std::result::Result<(), D::Error> {
        let mut json = Some(json);
        if let Err(reason) = (self.parent.read)(self.name.unwrap_or_default(), &mut json) {
            *self.parent.failure = Some(match self.name {
                Some(name) => format!("{reason} in {name}"),
                None => reason,
            });
            return Err(D::Error::custom(UNEXPECTED));
        }
        json.map_or(Ok(()), |unread| IgnoredAny::deserialize(unread).map(|_| ()))
    }
}

impl FromJson for String {
    fn from_json(json: &mut dyn Json<'_>) -> Decoded<Self> {
        json.string()
    }
}

impl FromJson for bool {
    fn from_json(json: &mut dyn Json<'_>) -> Decoded<Self> {
        json.raw()?.get().parse().map_err(|_| unexpected())
    }
}

impl FromJson for Box<RawValue> {
    fn from_json(json: &mut dyn Json<'_>) -> Decoded<Self> {
        json.raw().map(ToOwned::to_owned)
    }
}

impl FromJson for serde_json::Value {
    fn from_json(json: &mut dyn Json<'_>) -> Decoded<Self> {
        serde_json::from_str(json.raw()?.get()).map_err(|_| unexpected())
    }
}

/// The REST API writes 64-bit integers as strings, because JSON numbers are doubles, but a few
/// fields also arrive as numbers.
macro_rules! integers_from_json {
    ($($type:ty),*) => {$(
        impl FromJson for $type {
            fn from_json(json: &mut dyn Json<'_>) -> Decoded<Self> {
                let digits = json.raw()?.get().trim_matches('"');
                digits.parse().map_err(|_| concat!("not a valid ", stringify!($type)).to_owned())
            }
        }
    )*};
}
integers_from_json!(i64, u64);

impl<T: FromJson> FromJson for Option<T> {
    fn from_json(json: &mut dyn Json<'_>) -> Decoded<Self> {
        T::from_json(json).map(Some)
    }
}

impl<T: FromJson> FromJson for Box<T> {
    fn from_json(json: &mut dyn Json<'_>) -> Decoded<Self> {
        T::from_json(json).map(Self::new)
    }
}

impl<T: FromJson> FromJson for Vec<T> {
    fn from_json(json: &mut dyn Json<'_>) -> Decoded<Self> {
        let mut elements = Self::new();
        json.elements(&mut |_, element| {
            elements.push(T::from_json(element)?);
            Ok(())
        })?;
        Ok(elements)
    }
}

impl FromJson for BTreeMap<String, String> {
    fn from_json(json: &mut dyn Json<'_>) -> Decoded<Self> {
        let mut entries = Self::new();
        json.fields(&mut |name, value| {
            entries.insert(name.to_owned(), String::from_json(value)?);
            Ok(())
        })?;
        Ok(entries)
    }
}

/// Reads `field` from `json`.
pub(crate) fn read<T: FromJson>(field: &mut T, json: &mut dyn Json<'_>) -> Decoded<()> {
    *field = T::from_json(json)?;
    Ok(())
}

/// Defines the messages of a response, giving each field's name in JSON. A field that is absent
/// keeps its default. Other fields are ignored, or kept in the map named after `..`. The fields
/// are `pub(crate)`.
macro_rules! messages {
    ($(
        $(#[$attribute:meta])*
        $visibility:vis struct $message:ident {
            $($(#[$field_attribute:meta])* $($name:literal)|+ => $field:ident: $type:ty,)*
            $(..$others:ident)?
        }
    )*) => {$(
        $(#[$attribute])*
        $visibility struct $message {
            $($(#[$field_attribute])* pub(crate) $field: $type,)*
            $(#[serde(flatten)] pub(crate) $others: serde_json::Map<String, serde_json::Value>,)?
        }

        impl $crate::rest::json::FromJson for $message {
            fn from_json(json: &mut dyn $crate::rest::json::Json<'_>) -> $crate::rest::json::Decoded<Self> {
                let mut message = Self::default();
                json.fields(&mut |name, value| {
                    match name {
                        $($($name)|+ => return $crate::rest::json::read(&mut message.$field, value),)*
                        _ => {}
                    }
                    $(
                        let value = $crate::rest::json::FromJson::from_json(value)?;
                        message.$others.insert(name.to_owned(), value);
                    )?
                    Ok(())
                })?;
                Ok(message)
            }
        }

        /// For the types that serde derives.
        impl<'de> serde::Deserialize<'de> for $message {
            fn deserialize<D: serde::Deserializer<'de>>(json: D) -> std::result::Result<Self, D::Error> {
                $crate::rest::json::FromJson::from_json(&mut Some(json)).map_err(serde::de::Error::custom)
            }
        }
    )*};
}
pub(crate) use messages;

/// A 64-bit integer field for `deserialize_with`.
pub(crate) fn optional_json_int<'de, D, T>(deserializer: D) -> std::result::Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: FromJson,
{
    let json = Option::<serde_json::Value>::deserialize(deserializer)?.map(|json| json.to_string());
    json.map(|json| T::from_json(&mut Some(&mut serde_json::Deserializer::from_str(&json))))
        .transpose()
        .map_err(serde::de::Error::custom)
}

/// Writes a 64-bit integer as a string, as the REST API does.
#[derive(Clone, Copy, Debug)]
pub(crate) struct JsonInt<T>(pub(crate) T);

impl<T: Display> Serialize for JsonInt<T> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_str(&self.0)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::decode_message;

    #[test]
    fn decode_failures_omit_unexpected_values() {
        for value in ["private-value".to_owned(), "\u{e9}".repeat(10_000)] {
            let body = serde_json::to_vec(&value).unwrap();
            let failure = super::decode_json::<u64>(&body, "the response").unwrap_err();
            assert_eq!(failure.status, adbc_core::error::Status::InvalidData);
            assert_eq!(
                failure.message,
                format!(
                    "failed to decode the response: unexpected JSON structure at line 1 column {}",
                    body.len(),
                )
            );
            crate::test_support::errors::assert_message_omits(&failure, &[&value]);
        }
    }

    #[test]
    fn decode_failures_keep_category_and_location() {
        for (body, detail) in [
            (b"[\n  true false]".as_slice(), "invalid JSON syntax at line 2 column 8"),
            (b"[\n  true", "incomplete JSON at line 2 column 6"),
        ] {
            let failure = super::decode_json::<serde_json::Value>(body, "the response").unwrap_err();
            assert_eq!(failure.status, adbc_core::error::Status::InvalidData);
            assert_eq!(failure.message, format!("failed to decode the response: {detail}"));
        }
    }

    messages! {
        #[derive(Debug, Default, PartialEq)]
        struct Message {
            "text" => text: String,
            "flag" => flag: Option<bool>,
            "signed" => signed: Option<i64>,
            "unsigned" => unsigned: u64,
            "list" => list: Vec<String>,
            "map" => map: BTreeMap<String, String>,
            "inner" => inner: Option<Box<Message>>,
        }
    }

    #[test]
    fn messages_are_read_from_their_fields() {
        let read = |json: &str| decode_message::<Message>(json.as_bytes(), "it").unwrap();
        let message = Message {
            text: "\u{e9}\n".to_owned(),
            flag: Some(false),
            signed: Some(-12),
            unsigned: 9_007_199_254_740_993,
            list: vec!["a".to_owned(), "b".to_owned()],
            map: BTreeMap::from([("k".to_owned(), "v".to_owned())]),
            inner: Some(Box::new(Message::default())),
        };
        assert_eq!(
            read(
                r#" {"text": "\u00e9\n", "flag": false, "signed": "-12", "unsigned": 9007199254740993,
                    "list": ["a", "b"], "map": {"k": "v"}, "inner": {}} "#
            ),
            message
        );
        // Names can have escapes, and unknown fields do not matter.
        assert_eq!(
            read(
                r#"{"unknown": [{"text": 1}], "t\u0065xt": "\u00e9\n", "flag": false, "signed": -12,
                    "unsigned": "9007199254740993", "list": ["a", "b"], "map": {"k": "v"}, "inner": {"unknown": 1}}"#
            ),
            message
        );
        for absent in [
            "{}",
            r#"{"text": null, "flag": null, "signed": null, "unsigned": null, "list": null, "map": null, "inner": null}"#,
        ] {
            assert_eq!(read(absent), Message::default());
        }
    }

    #[test]
    fn a_wrong_type_is_an_error_that_names_the_field() {
        const STRUCTURE: &str = "unexpected JSON structure";
        for (json, reason) in [
            ("[]", STRUCTURE),
            ("null", STRUCTURE),
            (r#"{"text": 7}"#, "unexpected JSON structure in text"),
            (r#"{"flag": "false"}"#, "unexpected JSON structure in flag"),
            (r#"{"signed": "secret"}"#, "not a valid i64 in signed"),
            (r#"{"signed": 18446744073709551615}"#, "not a valid i64 in signed"),
            (r#"{"signed": "1.5"}"#, "not a valid i64 in signed"),
            (r#"{"unsigned": -1}"#, "not a valid u64 in unsigned"),
            (r#"{"unsigned": true}"#, "not a valid u64 in unsigned"),
            (r#"{"list": {"first": "a"}}"#, "unexpected JSON structure in list"),
            (r#"{"list": ["a", null]}"#, "unexpected JSON structure in list"),
            (r#"{"map": []}"#, "unexpected JSON structure in map"),
            (r#"{"map": {"k": 1}}"#, "unexpected JSON structure in k in map"),
            (
                r#"{"inner": {"inner": {"text": []}}}"#,
                "unexpected JSON structure in text in inner in inner",
            ),
            (r#"{"text": 7, "#, "incomplete JSON at line 1 column 12"),
            (r#"{"text": "a"} b"#, "invalid JSON syntax at line 1 column 15"),
        ] {
            let failure = decode_message::<Message>(json.as_bytes(), "it").unwrap_err();
            assert_eq!(failure.status, adbc_core::error::Status::InvalidData, "{json}");
            assert_eq!(failure.message, format!("failed to decode it: {reason}"), "{json}");
        }
    }

    #[test]
    fn a_64_bit_integer_is_written_as_a_string() {
        assert_eq!(
            serde_json::to_string(&super::JsonInt(9_007_199_254_740_993_i64)).unwrap(),
            "\"9007199254740993\""
        );
    }
}
