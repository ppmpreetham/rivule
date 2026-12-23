use std::fmt::{self, Display, Formatter, Write};

use rivule_core::{Reshape, java_hash, serialize_text};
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
    pub fn value(kind: Kind, text: &'a str, setup: Setup<'a>) -> Option<Value<'a>> {
        let text = if text.starts_with('[') { text.split_once('=')?.1 } else { text };
        let body = text.strip_prefix('{')?.strip_suffix('}')?;
        let nested = body.starts_with('{');
        let mut items = elements(body, kind.delimiter());
        let required = !kind.optional_items();
        match kind.nesting() {
            Nesting::Null if nested && required => None,
            Nesting::Fail if nested => Some(Value::Null),
            _ if required && items.any(|item| item == ("NULL", false)) => None,
            _ if matches!(kind, Kind::Structured(_))
                && elements(body, kind.delimiter()).any(|item| failed(kind, item, setup)) =>
            {
                tracing::warn!(
                    ?kind,
                    "cannot convert an array element, the array is written as null"
                );
                Some(Value::Null)
            }
            _ => Some(Value::Array(Self { kind, body, setup, nested })),
        }
    }

    fn element(&self, text: &'a str, quoted: bool) -> Value<'a> {
        match self.kind {
            _ if !quoted && text == "NULL" => Value::Null,
            Kind::Text(_) if quoted && text.contains('\\') => Value::Unescaped(Unescaped(text)),
            Kind::Unknown => Value::Unknown(Unknown::new(text, quoted, self.setup)),
            Kind::Bytes => {
                Value::scalar(Kind::Bytes, text.strip_prefix('\\').unwrap_or(text), self.setup)
                    .unwrap_or(Value::Null)
            }
            Kind::Hstore => Value::hstore(text, quoted, self.setup),
            kind => Value::scalar(kind, text, self.setup).unwrap_or(Value::Null),
        }
    }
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
                let value = self.element(text, quoted);
                match reshape {
                    Some(reshape) => seq.serialize_element(&value.reshaped(reshape))?,
                    None => seq.serialize_element(&value)?,
                }
            }
        }
        seq.end()
    }
}

fn failed(kind: Kind, (text, quoted): (&str, bool), setup: Setup<'_>) -> bool {
    (quoted || text != "NULL") && Value::scalar(kind, text, setup).is_none()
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
    use super::{Array, Setup};

    fn converted(kind: Kind, text: &str, options: &str) -> Option<Json> {
        let config = sample(options);
        to_value(Array::value(kind, text, Setup { config: &config, form: Form::Text })?).ok()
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
        assert_eq!(dates, Some(Json::Null));
        let vectors = converted(Kind::Vector(Vector::Double), r#"{{"[1,2]"},{"[3,4]"}}"#, "");
        assert_eq!(vectors, None);
        let bounded = converted(Kind::Int(Width::Int), "[0:1]={7,8}", "");
        assert_eq!(bounded, Some(json!([7, 8])));
    }

    #[test]
    fn a_structured_element_that_fails_empties_the_whole_array() {
        let time = Kind::Structured(Structure::Time(3));
        assert_eq!(converted(time, "{12:00:00,24:00:00}", ""), Some(Json::Null));
        let times = converted(time, "{12:00:00.5,NULL}", "");
        let first =
            json!({"hour": 12, "minute": 0, "second": 0, "nanos": 500_000_000, "precision": 3});
        assert_eq!(times, Some(json!([first, null])));
        let zoned = Kind::Structured(Structure::ZonedTime(6));
        let value = converted(zoned, "{24:00:00-00:30}", "").expect("an array");
        assert_eq!(value[0]["offsetSeconds"], -1800);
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
