use std::borrow::Cow;
use std::io::{self, Write};

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::ser::{CharEscape, CompactFormatter, Formatter};
use serde_json::value::RawValue;
use smallvec::SmallVec;

const INDENT: &[u8] = b"  ";

#[derive(Debug, Default, Clone, Copy, Deserialize)]
#[serde(transparent)]
pub struct Document<'a>(#[serde(borrow)] pub Option<&'a RawValue>);

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct Record<'a> {
    #[serde(borrow, default)]
    pub source: Document<'a>,
    #[serde(borrow, default)]
    pub position: Document<'a>,
    #[serde(rename = "ts_ms", default, skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<i64>,
    #[serde(
        rename = "databaseName",
        default,
        deserialize_with = "text",
        skip_serializing_if = "Option::is_none"
    )]
    pub database: Option<Cow<'a, str>>,
    #[serde(
        rename = "schemaName",
        default,
        deserialize_with = "text",
        skip_serializing_if = "Option::is_none"
    )]
    pub schema: Option<Cow<'a, str>>,
    #[serde(default, deserialize_with = "text", skip_serializing_if = "Option::is_none")]
    pub ddl: Option<Cow<'a, str>>,
    #[serde(rename = "tableChanges", borrow, default, skip_serializing_if = "Option::is_none")]
    pub changes: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct Text<'a>(#[serde(borrow)] Cow<'a, str>);

fn text<'de: 'a, 'a, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Cow<'a, str>>, D::Error> {
    Ok(Option::<Text<'a>>::deserialize(deserializer)?.map(|Text(text)| text))
}

impl Serialize for Document<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.0 {
            Some(value) => value.serialize(serializer),
            None => serializer.collect_map(std::iter::empty::<((), ())>()),
        }
    }
}

impl Document<'_> {
    fn is_object(self) -> bool {
        self.0.is_some_and(|value| value.get().starts_with('{'))
    }
}

struct Jackson;

impl Formatter for Jackson {
    fn write_char_escape<W: ?Sized + Write>(
        &mut self,
        out: &mut W,
        escape: CharEscape,
    ) -> io::Result<()> {
        match escape {
            CharEscape::AsciiControl(byte) => write!(out, "\\u{byte:04X}"),
            other => CompactFormatter.write_char_escape(out, other),
        }
    }
}

impl<'a> Record<'a> {
    pub fn parse(text: &'a [u8]) -> serde_json::Result<Self> {
        serde_json::from_slice(text)
    }

    #[must_use]
    pub fn is_valid(&self) -> bool {
        self.source.is_object() && self.position.is_object()
    }

    pub fn compact(&self, out: &mut Vec<u8>) {
        let start = out.len();
        let written =
            self.serialize(&mut serde_json::Serializer::with_formatter(&mut *out, Jackson));
        debug_assert!(written.is_ok(), "writing into memory cannot fail");
        squeeze(out, start);
    }

    pub fn pretty(&self, out: &mut Vec<u8>, scratch: &mut Vec<u8>) {
        scratch.clear();
        self.compact(scratch);
        pretty(scratch, out);
    }
}

fn squeeze(out: &mut Vec<u8>, start: usize) {
    let (mut kept, mut quoted, mut escaped) = (start, false, false);
    for at in start..out.len() {
        let byte = out[at];
        if quoted {
            match byte {
                b'"' if !escaped => quoted = false,
                b'\\' => escaped = !escaped,
                _ => escaped = false,
            }
        } else if byte == b'"' {
            quoted = true;
        } else if byte.is_ascii_whitespace() {
            continue;
        }
        out[kept] = byte;
        kept += 1;
    }
    out.truncate(kept);
}

fn indent(out: &mut Vec<u8>, depth: usize) {
    out.extend_from_slice(super::NEWLINE);
    (0..depth).for_each(|_| out.extend_from_slice(INDENT));
}

fn pretty(json: &[u8], out: &mut Vec<u8>) {
    let mut arrays = SmallVec::<[bool; 32]>::new();
    let mut depth = 0;
    let mut bytes = json.iter().copied().enumerate().peekable();
    while let Some((at, byte)) = bytes.next() {
        let next = || json[at + 1..].iter().copied().find(|byte| !byte.is_ascii_whitespace());
        match byte {
            b'{' | b'[' if next() == Some(byte + 2) => {
                out.extend_from_slice(if byte == b'{' { b"{ }" } else { b"[ ]" });
                bytes.find(|&(_, byte)| !byte.is_ascii_whitespace());
            }
            b'{' => {
                depth += 1;
                arrays.push(false);
                out.push(b'{');
                indent(out, depth);
            }
            b'[' => {
                arrays.push(true);
                out.extend_from_slice(b"[ ");
            }
            b'}' => {
                depth -= 1;
                arrays.pop();
                indent(out, depth);
                out.push(b'}');
            }
            b']' => {
                arrays.pop();
                out.extend_from_slice(b" ]");
            }
            b',' if arrays.last() == Some(&true) => out.extend_from_slice(b", "),
            b',' => {
                out.push(b',');
                indent(out, depth);
            }
            b':' => out.extend_from_slice(b" : "),
            b'"' => {
                out.push(byte);
                let mut escaped = false;
                for (_, byte) in bytes.by_ref() {
                    out.push(byte);
                    match byte {
                        b'"' if !escaped => break,
                        b'\\' => escaped = !escaped,
                        _ => escaped = false,
                    }
                }
            }
            byte if byte.is_ascii_whitespace() => {}
            byte => out.push(byte),
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::value::RawValue;

    use super::{Document, Record, pretty};

    fn raw(text: &str) -> &RawValue {
        serde_json::from_str(text).expect("valid JSON")
    }

    #[test]
    fn records_are_written_like_debezium_documents() {
        let record = Record {
            source: Document(Some(raw(r#"{"server":"s"}"#))),
            timestamp: Some(7),
            database: Some("db".into()),
            ddl: Some("CREATE TABLE \u{1}t (a INT)".into()),
            ..Record::default()
        };
        let (mut out, mut scratch) = (Vec::new(), Vec::new());
        record.compact(&mut out);
        let compact = r#"{"source":{"server":"s"},"position":{},"ts_ms":7,"databaseName":"db","ddl":"CREATE TABLE \u0001t (a INT)"}"#;
        assert_eq!(String::from_utf8_lossy(&out), compact);
        out.clear();
        record.pretty(&mut out, &mut scratch);
        let indented = "{\n  \"source\" : {\n    \"server\" : \"s\"\n  },\n  \"position\" : { },\n  \"ts_ms\" : 7,\n  \"databaseName\" : \"db\",\n  \"ddl\" : \"CREATE TABLE \\u0001t (a INT)\"\n}";
        assert_eq!(String::from_utf8_lossy(&out), lines(indented));
    }

    #[test]
    fn stored_pretty_records_are_written_back_compact() -> serde_json::Result<()> {
        let stored =
            b"{\n  \"source\" : {\n    \"a b\" : \"x \\\" y\"\n  },\n  \"position\" : [ 1, 2 ]\n}";
        let mut out = b"kept ".to_vec();
        Record::parse(stored)?.compact(&mut out);
        assert_eq!(
            String::from_utf8_lossy(&out),
            r#"kept {"source":{"a b":"x \" y"},"position":[1,2]}"#
        );
        Ok(())
    }

    fn lines(text: &str) -> String {
        text.replace('\n', str::from_utf8(super::super::NEWLINE).unwrap_or("\n"))
    }

    #[test]
    fn arrays_stay_on_their_line_like_jackson() {
        let mut out = Vec::new();
        pretty(br#"{"a":[{"b":[1, 2],"c":[ ],"d":"x,\"y:{"}],"e":{ }}"#, &mut out);
        let expected = "{\n  \"a\" : [ {\n    \"b\" : [ 1, 2 ],\n    \"c\" : [ ],\n    \"d\" : \"x,\\\"y:{\"\n  } ],\n  \"e\" : { }\n}";
        assert_eq!(String::from_utf8_lossy(&out), lines(expected));
    }

    #[test]
    fn only_records_with_a_source_and_a_position_are_valid() {
        let valid =
            Record::parse(br#"{"source":{},"position":{"pos":1},"ddl":"x"}"#).expect("parsed");
        assert!(valid.is_valid());
        let invalid = Record::parse(br#"{"source":{},"position":"p"}"#).expect("parsed");
        assert!(!invalid.is_valid());
        let plain = Record::parse(br#"{"ddl":"x","databaseName":"d"}"#).expect("parsed");
        assert!(!plain.is_valid());
        assert!(matches!(plain.ddl, Some(std::borrow::Cow::Borrowed("x"))));
    }
    #[test]
    fn a_stored_record_is_written_back_byte_for_byte_like_java() -> serde_json::Result<()> {
        let input = br#"{"source":{"server":"s","n":[]},"position":{"file":"b.1","pos":4,"bin":"AQI="},"ts_ms":7,"databaseName":"db","ddl":"CREATE TABLE \u0001t\u001f (a INT) \t\b\f\r\n/\\","tableChanges":[{"type":"CREATE","id":"\"db\".\"t\"","table":{"cols":[{"name":"a","x":1.5,"e":[]},{"name":"b"}],"o":{}}},{"type":"DROP"}]}"#;
        let compact = r#"{"source":{"server":"s","n":[]},"position":{"file":"b.1","pos":4,"bin":"AQI="},"ts_ms":7,"databaseName":"db","ddl":"CREATE TABLE \u0001t\u001F (a INT) \t\b\f\r\n/\\","tableChanges":[{"type":"CREATE","id":"\"db\".\"t\"","table":{"cols":[{"name":"a","x":1.5,"e":[]},{"name":"b"}],"o":{}}},{"type":"DROP"}]}"#;
        let indented = "{\n  \"source\" : {\n    \"server\" : \"s\",\n    \"n\" : [ ]\n  },\n  \"position\" : {\n    \"file\" : \"b.1\",\n    \"pos\" : 4,\n    \"bin\" : \"AQI=\"\n  },\n  \"ts_ms\" : 7,\n  \"databaseName\" : \"db\",\n  \"ddl\" : \"CREATE TABLE \\u0001t\\u001F (a INT) \\t\\b\\f\\r\\n/\\\\\",\n  \"tableChanges\" : [ {\n    \"type\" : \"CREATE\",\n    \"id\" : \"\\\"db\\\".\\\"t\\\"\",\n    \"table\" : {\n      \"cols\" : [ {\n        \"name\" : \"a\",\n        \"x\" : 1.5,\n        \"e\" : [ ]\n      }, {\n        \"name\" : \"b\"\n      } ],\n      \"o\" : { }\n    }\n  }, {\n    \"type\" : \"DROP\"\n  } ]\n}";
        let record = Record::parse(input)?;
        let (mut out, mut scratch) = (Vec::new(), Vec::new());
        record.compact(&mut out);
        assert_eq!(String::from_utf8_lossy(&out), compact);
        out.clear();
        record.pretty(&mut out, &mut scratch);
        assert_eq!(String::from_utf8_lossy(&out), lines(indented));
        Ok(())
    }
}
