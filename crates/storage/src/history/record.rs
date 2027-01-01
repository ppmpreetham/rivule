use std::borrow::Cow;
use std::fmt;
use std::io::{self, Write};

use rivule_core::JavaReal;
use serde::de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::ser::{CharEscape, CompactFormatter, Formatter};
use serde_json::value::RawValue;
use smallvec::SmallVec;

const INDENT: &[u8] = b"  ";

#[derive(Debug, Default, Clone, Copy, Deserialize)]
#[serde(transparent)]
pub struct Document<'a>(#[serde(borrow)] pub Option<&'a RawValue>);

#[derive(Debug, Default, Serialize)]
pub struct Record<'a> {
    pub source: Document<'a>,
    pub position: Document<'a>,
    #[serde(rename = "ts_ms", skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<i64>,
    #[serde(rename = "databaseName", skip_serializing_if = "Option::is_none")]
    pub database: Option<Cow<'a, str>>,
    #[serde(rename = "schemaName", skip_serializing_if = "Option::is_none")]
    pub schema: Option<Cow<'a, str>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ddl: Option<Cow<'a, str>>,
    #[serde(rename = "tableChanges", skip_serializing_if = "Option::is_none")]
    pub changes: Option<&'a RawValue>,
    #[serde(skip)]
    pub(crate) stored: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct Text<'a>(#[serde(borrow)] Cow<'a, str>);

type Member<'a> = (Cow<'a, str>, &'a RawValue);

struct Members<'a>(SmallVec<[Member<'a>; 8]>);

impl<'de> Deserialize<'de> for Members<'de> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Fields;

        impl<'de> Visitor<'de> for Fields {
            type Value = Members<'de>;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a JSON object")
            }

            fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
                let mut members = SmallVec::<[Member<'de>; 8]>::new();
                while let Some(Text(key)) = map.next_key::<Text<'de>>()? {
                    let value = map.next_value::<&'de RawValue>()?;
                    match members.iter_mut().find(|(known, _)| *known == key) {
                        Some((_, old)) => *old = value,
                        None => members.push((key, value)),
                    }
                }
                Ok(Members(members))
            }
        }

        deserializer.deserialize_map(Fields)
    }
}

struct Items<'o>(&'o mut Vec<u8>);

impl<'de> DeserializeSeed<'de> for Items<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_seq(self)
    }
}

impl<'de> Visitor<'de> for Items<'_> {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a JSON array")
    }

    fn visit_seq<S: SeqAccess<'de>>(self, mut items: S) -> Result<(), S::Error> {
        self.0.push(b'[');
        let mut first = true;
        while let Some(item) = items.next_element::<&'de RawValue>()? {
            if !std::mem::take(&mut first) {
                self.0.push(b',');
            }
            jackson(item, self.0).map_err(de::Error::custom)?;
        }
        self.0.push(b']');
        Ok(())
    }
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

fn string(out: &mut Vec<u8>, text: &str) {
    let written = text.serialize(&mut serde_json::Serializer::with_formatter(&mut *out, Jackson));
    debug_assert!(written.is_ok(), "writing into memory cannot fail");
}

fn number(out: &mut Vec<u8>, text: &str) -> serde_json::Result<()> {
    if !text.contains(['.', 'e', 'E']) {
        out.extend_from_slice(if text == "-0" { b"0" } else { text.as_bytes() });
        return Ok(());
    }
    let value = text.parse::<f64>().map_err(de::Error::custom)?;
    if value.is_infinite() {
        string(out, if value > 0.0 { "Infinity" } else { "-Infinity" });
    } else {
        let written = write!(out, "{}", JavaReal(value));
        debug_assert!(written.is_ok(), "writing into memory cannot fail");
    }
    Ok(())
}

fn jackson(raw: &RawValue, out: &mut Vec<u8>) -> serde_json::Result<()> {
    let text = raw.get();
    match text.as_bytes().first() {
        Some(b'{') => {
            let Members(members) = serde_json::from_str(text)?;
            out.push(b'{');
            for (at, (key, value)) in members.iter().enumerate() {
                if at > 0 {
                    out.push(b',');
                }
                string(out, key);
                out.push(b':');
                jackson(value, out)?;
            }
            out.push(b'}');
        }
        Some(b'[') => Items(out).deserialize(&mut serde_json::Deserializer::from_str(text))?,
        Some(b'"') => {
            let Text(value) = serde_json::from_str(text)?;
            string(out, &value);
        }
        Some(b't' | b'f' | b'n') => out.extend_from_slice(text.as_bytes()),
        _ => number(out, text)?,
    }
    Ok(())
}

fn text<'a>(raw: &'a RawValue) -> Option<Cow<'a, str>> {
    serde_json::from_str::<Text<'a>>(raw.get()).ok().map(|Text(text)| text)
}

struct Edits<'a> {
    bytes: &'a [u8],
    out: Vec<u8>,
    kept: usize,
}

impl<'a> Edits<'a> {
    fn replace(&mut self, from: usize, to: usize, with: &[u8]) {
        self.out.extend_from_slice(&self.bytes[self.kept..from]);
        self.out.extend_from_slice(with);
        self.kept = to;
    }

    fn finish(mut self, end: usize) -> Cow<'a, [u8]> {
        if self.out.is_empty() {
            return Cow::Borrowed(&self.bytes[..end]);
        }
        self.out.extend_from_slice(&self.bytes[self.kept..end]);
        Cow::Owned(self.out)
    }
}

const fn allowed(byte: u8) -> bool {
    byte >= 0x20 || byte == b'\t'
}

fn comment_end(bytes: &[u8], at: usize) -> Option<usize> {
    match bytes.get(at) {
        Some(b'*') => {
            let rest = bytes.get(at + 1..)?;
            let found = rest.windows(2).position(|pair| pair == b"*/")?;
            rest[..found].iter().all(|&byte| allowed(byte)).then_some(at + found + 3)
        }
        Some(b'/') => {
            let rest = &bytes[at + 1..];
            let found = rest.iter().position(|&byte| matches!(byte, b'\n' | b'\r'));
            let end = found.map_or(bytes.len(), |found| at + 1 + found);
            bytes[at + 1..end].iter().all(|&byte| allowed(byte)).then_some(end)
        }
        _ => None,
    }
}

pub fn jackson_text(bytes: &[u8]) -> Cow<'_, [u8]> {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut edits = Edits { bytes, out: Vec::new(), kept: 0 };
    let (mut depth, mut quoted, mut escaped) = (0_usize, false, false);
    let mut at = 0;
    while let Some(&byte) = bytes.get(at) {
        at += 1;
        if quoted {
            match byte {
                b'"' if !escaped => quoted = false,
                b'\\' => {
                    escaped = !escaped;
                    continue;
                }
                0..0x20 if !escaped => {
                    let escape = [
                        b'\\',
                        b'u',
                        b'0',
                        b'0',
                        HEX[usize::from(byte >> 4)],
                        HEX[usize::from(byte & 15)],
                    ];
                    edits.replace(at - 1, at, &escape);
                }
                _ => {}
            }
            escaped = false;
            continue;
        }
        match byte {
            b'"' => quoted = true,
            b'{' | b'[' => depth += 1,
            b'}' | b']' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return edits.finish(at);
                }
            }
            b'/' => match comment_end(bytes, at) {
                Some(end) => {
                    edits.replace(at - 1, end, b" ");
                    at = end;
                }
                None => break,
            },
            _ => {}
        }
    }
    edits.finish(bytes.len())
}

impl<'a> Record<'a> {
    pub fn parse(bytes: &'a [u8]) -> serde_json::Result<Self> {
        let stored = serde_json::from_slice::<&'a RawValue>(bytes)?;
        if !stored.get().starts_with('{') {
            return Err(de::Error::custom("Expected data to start with an Object"));
        }
        let Members(members) = serde_json::from_str(stored.get())?;
        let mut record = Self { stored: Some(stored), ..Self::default() };
        for (key, value) in members {
            match &*key {
                "source" => record.source = Document(Some(value)),
                "position" => record.position = Document(Some(value)),
                "ts_ms" => record.timestamp = serde_json::from_str(value.get()).ok(),
                "databaseName" => record.database = text(value),
                "schemaName" => record.schema = text(value),
                "ddl" => record.ddl = text(value),
                "tableChanges" => record.changes = Some(value),
                _ => {}
            }
        }
        Ok(record)
    }

    #[must_use]
    pub fn is_valid(&self) -> bool {
        self.source.is_object() && self.position.is_object()
    }

    pub fn compact(&self, out: &mut Vec<u8>) {
        let start = out.len();
        let written = match self.stored {
            Some(stored) => jackson(stored, out),
            None => self.serialize(&mut serde_json::Serializer::with_formatter(&mut *out, Jackson)),
        };
        if let (Err(error), Some(stored)) = (written, self.stored) {
            tracing::warn!(%error, "a stored schema history record is written back as it was stored");
            out.truncate(start);
            out.extend_from_slice(stored.get().as_bytes());
        }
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

    use std::borrow::Cow;

    use super::{Document, Record, jackson_text, pretty};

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

    #[test]
    fn a_stored_record_is_written_back_as_javas_document() -> serde_json::Result<()> {
        let stored = br#"{"zz":{"b":1,"a":[1.50,1E2,-0,1e-5,12345678.0,1e400,-0.0,123456789012345678901234567890]},"source":null,"ts_ms":"t","a":"\/\u00e9\u001f","a":2,"position":{"k":1,"k":{"x":true}},"ddl":7}"#;
        let record = Record::parse(stored)?;
        assert!(record.timestamp.is_none() && record.ddl.is_none() && !record.is_valid());
        let mut out = Vec::new();
        record.compact(&mut out);
        let expected = r#"{"zz":{"b":1,"a":[1.5,100.0,0,1.0E-5,1.2345678E7,"Infinity",-0.0,123456789012345678901234567890]},"source":null,"ts_ms":"t","a":2,"position":{"k":{"x":true}},"ddl":7}"#;
        assert_eq!(String::from_utf8_lossy(&out), expected);
        let escaped =
            Record::parse(br#"{"source":{"s":"\/\u00e9\u001f\ud83d\ude00"},"position":{}}"#)?;
        out.clear();
        escaped.compact(&mut out);
        assert_eq!(
            String::from_utf8_lossy(&out),
            "{\"source\":{\"s\":\"/\u{e9}\\u001F\u{1f600}\"},\"position\":{}}"
        );
        assert!(Record::parse(b"[{}]").is_err());
        Ok(())
    }

    #[test]
    fn records_are_read_like_debezium_jackson_reader() -> serde_json::Result<()> {
        let stored =
            b"/* c */ {\"source\":{\"a\\\"\":\"x\ty\nz\"}, // n\n \"position\":{/**/}} tail {";
        let text = jackson_text(stored);
        let record = Record::parse(&text)?;
        assert!(record.is_valid());
        let mut out = Vec::new();
        record.compact(&mut out);
        assert_eq!(String::from_utf8_lossy(&out), r#"{"source":{"a\"":"x\ty\nz"},"position":{}}"#);
        assert!(matches!(jackson_text(br#"{"a":"}"} x"#), Cow::Borrowed(br#"{"a":"}"}"#)));
        assert!(matches!(jackson_text(b"{\"a\":1}\n"), Cow::Borrowed(b"{\"a\":1}")));
        for refused in [
            &b"{\"a\":\"\\\n\"}"[..],
            b"{/* open",
            b"{\"a\":1 / 2}",
            b"{/*\x00*/}",
            b"{// \x0c\n}",
            b"# c\n{}",
            b"[{}]",
        ] {
            assert!(Record::parse(&jackson_text(refused)).is_err());
        }
        Ok(())
    }
}
