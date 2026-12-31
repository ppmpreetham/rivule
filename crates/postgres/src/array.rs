use std::fmt::{self, Display, Formatter, Write};

use rivule_core::{Reshape, Structure, java_hash, serialize_text};
use serde::ser::SerializeSeq;
use serde::{Serialize, Serializer};

use super::kind::{Kind, Nesting};
use super::literal::{Unescaped, elements};
use super::value::{Setup, Unknown, Value};

#[derive(Debug)]
pub struct Array<'a> {
    kind: Kind,
    body: &'a str,
    setup: Setup<'a>,
    nested: bool,
}

impl<'a> Array<'a> {
    pub fn body(text: &str) -> Option<(&str, bool)> {
        let text = if text.starts_with('[') { text.split_once('=')?.1 } else { text };
        let body = text.strip_prefix('{')?.strip_suffix('}')?;
        Some((body, body.starts_with('{')))
    }

    pub fn value(kind: Kind, text: &'a str, setup: Setup<'a>) -> Option<Value<'a>> {
        let (body, nested) = Self::body(text)?;
        let mut items = elements(body, kind.delimiter());
        let required = !kind.optional_items();
        match kind.nesting() {
            Nesting::Null if nested && required => None,
            Nesting::Fail if nested => None,
            _ if required && items.any(|item| item == ("NULL", false)) => None,
            _ if kind.throws() && !nested && failing(kind, body, setup) => None,
            _ => Some(Value::Array(Self { kind, body, setup, nested })),
        }
    }

    pub fn unparsed(kind: Kind, array: bool, text: &str) {
        let hint = match kind {
            Kind::Date(_) | Kind::Structured(Structure::Date) => "y..y-MM-dd[ GG]",
            Kind::Timestamp(_) | Kind::Structured(Structure::Timestamp(_)) => {
                "y..y-MM-dd HH:mm:ss[.S]"
            }
            Kind::TimestampTz { .. } | Kind::Structured(Structure::ZonedTimestamp(_)) => {
                "y..y-MM-dd HH:mm:ss[.S]X"
            }
            _ => return,
        };
        let Some((body, true)) = array.then(|| Self::body(text)).flatten() else { return };
        if let Some((first, _)) = elements(body, kind.delimiter()).next() {
            let first = Quoted { text: first, delimiter: kind.delimiter() };
            tracing::error!("Cannot parse time/date value '{first}', expected format '{hint}'");
        }
    }

    pub fn unexpected(kind: Kind, array: bool, text: &str, setup: Setup<'_>) -> bool {
        array
            && kind.fallible()
            && !kind.throws()
            && Self::body(text).is_some_and(|(body, nested)| !nested && failing(kind, body, setup))
    }
}

fn failing(kind: Kind, body: &str, setup: Setup<'_>) -> bool {
    elements(body, kind.delimiter())
        .any(|(text, quoted)| element(kind, text, quoted, setup).is_none())
}

fn element<'a>(kind: Kind, text: &'a str, quoted: bool, setup: Setup<'a>) -> Option<Value<'a>> {
    Some(match kind {
        _ if !quoted && text == "NULL" => Value::Null,
        Kind::Text(_) if quoted && text.contains('\\') => Value::Unescaped(Unescaped(text)),
        Kind::Unknown => Value::Unknown(Unknown::new(text, quoted, setup)),
        Kind::Bytes => Value::scalar(Kind::Bytes, text.strip_prefix('\\').unwrap_or(text), setup)?,
        Kind::Hstore => Value::hstore(text, quoted, setup),
        kind => Value::scalar(kind, text, setup)?,
    })
}

impl Serialize for Array<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.write(serializer, None)
    }
}

impl Array<'_> {
    pub fn write<S: Serializer>(
        &self,
        serializer: S,
        reshape: Option<Reshape<'_>>,
    ) -> Result<S::Ok, S::Error> {
        let delimiter = self.kind.delimiter();
        let class = match self.kind.nesting() {
            Nesting::Class(class) => Some(class),
            Nesting::Null | Nesting::Fail => None,
        };
        let mut seq = serializer.serialize_seq(Some(elements(self.body, delimiter).count()))?;
        for (text, quoted) in elements(self.body, delimiter) {
            if self.nested {
                seq.serialize_element(&class.map(|class| Nested { text, class }))?;
            } else {
                let value = element(self.kind, text, quoted, self.setup).unwrap_or(Value::Null);
                match reshape {
                    Some(reshape) => seq.serialize_element(&value.reshaped(reshape))?,
                    None => seq.serialize_element(&value)?,
                }
            }
        }
        seq.end()
    }
}

struct Quoted<'a> {
    text: &'a str,
    delimiter: char,
}

impl Display for Quoted<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let body = self.text.strip_prefix('{').and_then(|text| text.strip_suffix('}'));
        f.write_char('{')?;
        for (at, (text, quoted)) in elements(body.unwrap_or_default(), self.delimiter).enumerate() {
            if at > 0 {
                f.write_char(self.delimiter)?;
            }
            match (text, quoted) {
                ("NULL", false) => f.write_str(text)?,
                (_, false) if text.starts_with('{') => {
                    Quoted { text, delimiter: self.delimiter }.fmt(f)?;
                }
                _ => write!(f, "\"{text}\"")?,
            }
        }
        f.write_char('}')
    }
}

struct Nested<'a> {
    text: &'a str,
    class: &'static str,
}

impl Display for Nested<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let depth = self.text.bytes().take_while(|&byte| byte == b'{').count();
        (0..depth).try_for_each(|_| f.write_char('['))?;
        let hash = java_hash(self.text).unwrap_or_default() & i32::MAX;
        write!(f, "L{};@{hash:x}", self.class)
    }
}

impl Serialize for Nested<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serialize_text(self, serializer)
    }
}

#[cfg(test)]
mod tests {
    use rivule_core::{Form, Structure};
    use serde_json::{Value as Json, json, to_value};

    use super::super::config::sample;
    use super::super::kind::Vector;
    use super::super::kind::{Kind, Spatial, Text, Width};
    use super::super::literal::elements;
    use super::{Array, Quoted, Setup};

    fn converted(kind: Kind, text: &str, options: &str) -> Option<Json> {
        let config = sample(options);
        to_value(Array::value(kind, text, Setup { config: &config, form: Form::TEXT })?).ok()
    }

    #[test]
    fn nested_elements_respect_quotes_and_braces() {
        let body = r#"{a,"}{\"",b},{{c}},{NULL,"x\\"}"#;
        let found = elements(body, ',').map(|(text, _)| text).collect::<Vec<_>>();
        assert_eq!(found, [r#"{a,"}{\"",b}"#, "{{c}}", r#"{NULL,"x\\"}"#]);
    }

    #[test]
    fn nested_arrays_keep_one_entry_per_subarray_as_java() {
        let ints = converted(Kind::Int(Width::Int), "{{1,2},{3,NULL}}", "");
        assert_eq!(ints, Some(json!([null, null])));
        let texts = converted(Kind::Text(Text::Plain), "{{{a}},{{b}}}", "").expect("texts");
        let first = texts[0].as_str().expect("text");
        assert!(first.starts_with("[[Ljava.lang.String;@"), "{first}");
        let dates = converted(Kind::Date(super::super::kind::Calendar::Days), "{{2020-01-01}}", "");
        assert_eq!(dates, None);
        let vectors = converted(Kind::Vector(Vector::Double), r#"{{"[1,2]"},{"[3,4]"}}"#, "");
        assert_eq!(vectors, None);
        let bounded = converted(Kind::Int(Width::Int), "[0:1]={7,8}", "");
        assert_eq!(bounded, Some(json!([7, 8])));
    }

    #[test]
    fn a_structured_element_that_fails_fails_the_whole_array() {
        let time = Kind::Structured(Structure::Time(3));
        assert_eq!(converted(time, "{12:00:00,24:00:00}", ""), None);
        let times = converted(time, "{12:00:00.5,NULL}", "");
        let first =
            json!({"hour": 12, "minute": 0, "second": 0, "nanos": 500_000_000, "precision": 3});
        assert_eq!(times, Some(json!([first, null])));
        let zoned = Kind::Structured(Structure::ZonedTime(6));
        let value = converted(zoned, "{24:00:00-00:30}", "").expect("an array");
        assert_eq!(value[0]["offsetSeconds"], -1800);
    }

    #[test]
    fn sub_arrays_are_quoted_as_pgjdbc_prints_them() {
        let quoted = |text| Quoted { text, delimiter: ',' }.to_string();
        assert_eq!(quoted("{2020-01-01,NULL}"), r#"{"2020-01-01",NULL}"#);
        assert_eq!(
            quoted(r#"{{"2020-01-01 10:00:00"},{infinity}}"#),
            r#"{{"2020-01-01 10:00:00"},{"infinity"}}"#
        );
        assert_eq!(quoted(r#"{"a\"b"}"#), r#"{"a\"b"}"#);
        assert_eq!(quoted("{}"), "{}");
    }

    #[test]
    fn spatial_arrays_split_on_colons() {
        let text = "{0101000000000000000000F03F000000000000F03F:NULL}";
        let shapes = converted(Kind::Spatial(Spatial::Geography), text, "");
        let wkb = "AQEAAAAAAAAAAADwPwAAAAAAAPA/";
        assert_eq!(shapes, Some(json!([{"wkb": wkb, "srid": null}, null])));
    }

    #[test]
    fn hstore_arrays_hold_json_or_maps() {
        let text = r#"{"\"a\"=>\"1\", \"b\"=>NULL",NULL,""}"#;
        let json = converted(Kind::Hstore, text, "");
        assert_eq!(json, Some(json!([r#"{"a":"1","b":null}"#, null, "{}"])));
        let maps = converted(Kind::Hstore, text, "debezium.source.hstore.handling.mode=map");
        assert_eq!(maps, Some(json!([{"a": "1", "b": null}, null, {}])));
    }
}
