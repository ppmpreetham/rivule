use std::fmt::{self, Display, Formatter, Write as _};
use std::io;
use std::ops::Range;

use arrayvec::{ArrayString, ArrayVec};
use base64::Engine as _;
use base64::display::Base64Display;
use base64::engine::general_purpose::STANDARD;
use hashlink::LruCache;
use hifijson::escape::{Error as Escape, Lex as _};
use hifijson::str::Error::{Escape as Escaped, Utf8};
use hifijson::str::LexWrite as _;
use hifijson::token::Lex as _;
use hifijson::{Read as _, SliceLexer};
use rivule_core::{Form, Row, Schema, Source, Type, java_calendar, serialize_text};
use rivule_format::{
    CloudCodec, CloudData, CloudOrigin, Codec, JavaSink, extension_name, write_java, write_json,
};
use serde::de::{DeserializeSeed, MapAccess, SeqAccess, Visitor};
use serde::ser::{Error as _, SerializeMap};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::error::Category;
use serde_json::value::RawValue;

use super::context::Stamp;
use super::edit::{Edited, Edits, STRINGIFIED, UNSOURCED};
use super::header::Plain;
use super::outbox::{DECIMAL, cast, java_class};
use super::stringify::Retype;
use super::transaction::FIELDS;
use super::transform::Unwrap;
use super::view::{Event as Record, Extra, View};

const SOURCE_FIELDS: usize = 64;
const NAMES: usize = 1000;
const LONG: &str = "java.lang.Long";
const STRUCT: &str = "org.apache.kafka.connect.data.Struct";
const UNTIMED_NPE: &str = r#"Cannot invoke "java.lang.Long.longValue()" because the return value of "io.debezium.converters.spi.CloudEventsMaker.sourceField(String)" is null"#;
const UNSOURCED_NPE: &str = r#"Cannot invoke "org.apache.kafka.connect.data.Struct.getString(String)" because "source" is null"#;
const ORDERS: [&str; 2] = ["transaction.total_order", "transaction.data_collection_order"];
const UNTRANSACTED: &str = "Field 'transaction' is not of type STRUCT";
const UNTIMED: &str = "class java.lang.String cannot be cast to class java.lang.Long (java.lang.String and java.lang.Long are in module java.base of loader 'bootstrap')";

pub struct Extension {
    field: Box<str>,
    name: Box<str>,
    text: bool,
}

pub struct Named {
    codec: Codec,
    schema: Box<str>,
}

pub struct Unregistered(pub Option<Box<str>>);

pub struct Clouded {
    pub codec: CloudCodec,
    extensions: Option<Box<[Extension]>>,
    transaction: [Box<str>; 3],
    connector: Box<str>,
    id: &'static [&'static str],
    named_event: bool,
    names: LruCache<Box<str>, Named>,
    anonymous: Option<Named>,
}

fn label(field: &str) -> Box<str> {
    extension_name(field).collect()
}

impl Clouded {
    pub fn new<S: Source>(codec: CloudCodec, extensions: bool, named_event: bool) -> Self {
        let extensions = extensions.then(|| {
            S::schema()
                .fields
                .iter()
                .flatten()
                .map(|field| Extension {
                    field: field.name.as_ref().into(),
                    name: label(&field.name),
                    text: field.schema.as_ref().r#type == Type::Int64,
                })
                .collect()
        });
        let transaction = FIELDS.map(|field| label(&format!("tx{field}")));
        let connector = connector(&S::schema()).into();
        let (names, anonymous) = (LruCache::new(NAMES), None);
        let id = S::CLOUD_ID;
        Self { codec, extensions, transaction, connector, id, named_event, names, anonymous }
    }

    const fn whole(&self) -> bool {
        matches!(self.codec.metadata.global, CloudOrigin::Header)
    }

    pub fn unread(&self, edits: &Edits) -> Option<&'static str> {
        let texted = |path| !self.whole() && edits.texted(path, usize::MAX);
        if texted("source") {
            Some(UNSOURCED)
        } else if texted("transaction") {
            Some(UNTRANSACTED)
        } else if texted("source.ts_ms") {
            Some(UNTIMED)
        } else {
            None
        }
    }

    #[must_use]
    pub fn named(&self, name: Option<&str>) -> Option<&Named> {
        match name {
            Some(name) => self.names.peek(name),
            None => self.anonymous.as_ref(),
        }
    }

    pub fn found<'h>(
        &self,
        header: impl Fn(&str) -> Option<&'h [u8]>,
        out: &mut Vec<u8>,
    ) -> Result<Option<Found>, rivule_format::Error> {
        Found::read((&self.codec, &self.connector), header, out)
    }

    pub fn remember(&mut self, name: Option<Box<str>>, (codec, schema): (Codec, Box<str>)) {
        let named = Named { codec, schema };
        match name {
            Some(name) => {
                self.names.insert(name, named);
            }
            None => self.anonymous = Some(named),
        }
    }
}

pub fn connector<'a>(source: &'a Schema<'_>) -> &'a str {
    let name = source.name.as_deref().unwrap_or_default();
    let name = name.strip_prefix("io.debezium.connector.").unwrap_or(name);
    name.strip_suffix(".Source").unwrap_or(name)
}

struct Failed;

impl fmt::Debug for Failed {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("cannot write a source field as text")
    }
}

impl Display for Failed {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

impl std::error::Error for Failed {}

impl serde::ser::Error for Failed {
    fn custom<T: Display>(_: T) -> Self {
        Self
    }
}

struct Pipe<'f, 'g>(&'f mut Formatter<'g>);

impl io::Write for Pipe<'_, '_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let text = str::from_utf8(bytes).map_err(|_| io::ErrorKind::InvalidData)?;
        self.0.write_str(text).map_err(|_| io::ErrorKind::Other)?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl JavaSink for Pipe<'_, '_> {}

struct Values<'f, 'g>(&'f mut Formatter<'g>);

impl SerializeMap for Values<'_, '_> {
    type Ok = ();
    type Error = Failed;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, _: &T) -> Result<(), Failed> {
        Ok(())
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Failed> {
        write_java(&value, &mut Pipe(self.0)).map_err(|_| Failed)
    }

    fn end(self) -> Result<(), Failed> {
        Ok(())
    }
}

#[derive(Debug, PartialEq)]
enum Scalar<'a> {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Text(&'a str),
    Nested,
}

impl<'a> Scalar<'a> {
    fn parse(raw: &'a RawValue) -> Result<Self, rivule_format::Error> {
        let text = raw.get();
        Ok(match text.as_bytes().first() {
            Some(b'n') => Self::Null,
            Some(b't') => Self::Bool(true),
            Some(b'f') => Self::Bool(false),
            Some(b'"') => Self::Text(text),
            Some(b'{' | b'[') => Self::Nested,
            _ => match serde_json::from_str(text) {
                Ok(number) => Self::Int(number),
                Err(_) => Self::Float(serde_json::from_str(text)?),
            },
        })
    }
}

impl Serialize for Scalar<'_> {
    fn serialize<Z: Serializer>(&self, serializer: Z) -> Result<Z::Ok, Z::Error> {
        match self {
            Self::Null => serializer.serialize_none(),
            Self::Bool(value) => serializer.serialize_bool(*value),
            Self::Int(value) => serializer.serialize_i64(*value),
            Self::Float(value) => serializer.serialize_f64(*value),
            Self::Text(raw) => match raw.get(1..raw.len() - 1) {
                Some(plain) if !plain.contains('\\') => serializer.serialize_str(plain),
                _ => serializer.collect_str(&Unescaped(raw)),
            },
            Self::Nested => Err(Z::Error::custom("A header struct field is not a primitive")),
        }
    }
}

impl Scalar<'_> {
    fn is(&self, text: &str) -> bool {
        let Self::Text(raw) = self else { return false };
        let mut rest = text;
        let mut same = true;
        let folded = unescaped(raw, |part| match rest.strip_prefix(part) {
            Some(tail) if same => rest = tail,
            _ => same = false,
        });
        folded.is_ok() && same && rest.is_empty()
    }
}

struct Unescaped<'a>(&'a str);

impl Display for Unescaped<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let mut written = Ok(());
        unescaped(self.0, |part| {
            if written.is_ok() {
                written = f.write_str(part);
            }
        })
        .map_err(|_| fmt::Error)?;
        written
    }
}

struct Entry<'a> {
    name: &'a str,
    kind: &'a str,
    logical: Option<&'a str>,
    value: Scalar<'a>,
}

impl Entry<'_> {
    fn checked(
        &self,
        long: bool,
        schema: &str,
        label: &dyn Display,
    ) -> Result<(), rivule_format::Error> {
        if matches!(self.value, Scalar::Null) {
            return Ok(());
        }
        let class = match Type::from_name(self.kind) {
            Some(Type::Bytes) if self.logical != Some(DECIMAL) => "[B",
            Some(kind) => java_class(kind, self.logical),
            None => self.kind,
        };
        if long && class != LONG {
            return Err(failed(cast(class, LONG)));
        }
        let wanted = match schema {
            "BOOLEAN" => "java.lang.Boolean",
            "INT32" => "java.lang.Integer",
            _ => "java.lang.String",
        };
        if long || class == wanted {
            return Ok(());
        }
        let invalid = format!(
            "Invalid Java object for schema with type {schema}: class {class} for field: \"{label}\""
        );
        Err(failed(invalid))
    }

    fn extended(&self) -> Result<(), rivule_format::Error> {
        let schema = match self.kind {
            "boolean" => "BOOLEAN",
            "int8" | "int16" | "int32" => "INT32",
            _ => "STRING",
        };
        self.checked(self.kind == "int64", schema, &Label(self.name))
    }
}

struct Label<'a>(&'a str);

impl Display for Label<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        extension_name(self.0).try_for_each(|letter| f.write_char(letter))
    }
}

pub struct Carried<'a>(ArrayVec<Entry<'a>, SOURCE_FIELDS>);

impl Carried<'_> {
    fn get(&self, field: &str) -> Option<&Scalar<'_>> {
        self.0.iter().find(|entry| entry.name == field).map(|entry| &entry.value)
    }

    fn ordered(&self, label: &str) -> Result<(), rivule_format::Error> {
        for at in 0..3 {
            let Some(entry) = self.0.get(at) else {
                let bounds = format!("Index {at} out of bounds for length {}", self.0.len());
                return Err(failed(bounds));
            };
            entry.checked(at > 0, "STRING", &label)?;
        }
        Ok(())
    }

    fn put<M: SerializeMap>(&self, field: &str, name: &str, map: &mut M) -> Result<(), M::Error> {
        match self.get(field) {
            Some(value) => map.serialize_entry(name, value),
            None => Err(M::Error::custom(format!("{field} is not a valid field name"))),
        }
    }
}

enum Origin<'a, S> {
    Stamp(&'a S, &'a Edits),
    Header(&'a Carried<'a>),
}

impl<S: Source> Origin<'_, S> {
    fn put<M: SerializeMap>(&self, field: &str, name: &str, map: &mut M) -> Result<(), M::Error> {
        match self {
            Self::Stamp(source, edits) => edits.write_source(*source, field, name, map),
            Self::Header(carried) => carried.put(field, name, map),
        }
    }
}

struct Field<'a, S>(&'a Origin<'a, S>, &'a str);

impl<S: Source> Display for Field<'_, S> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        self.0.put(self.1, "", &mut Values(f)).map_err(|_| fmt::Error)
    }
}

struct Id<'a, S>(&'a Origin<'a, S>);

impl<S: Source> Display for Id<'_, S> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        for (at, field) in S::CLOUD_ID.iter().enumerate() {
            let separator = if at == 0 { "" } else { ";" };
            write!(f, "{separator}{field}:{}", Field(self.0, field))?;
        }
        Ok(())
    }
}

struct Time<'a, S>(&'a Origin<'a, S>);

impl<S: Source> Display for Time<'_, S> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let mut digits = arrayvec::ArrayString::<24>::new();
        fmt::write(&mut digits, format_args!("{}", Field(self.0, "ts_ms")))?;
        let millis = digits.parse::<i64>().map_err(|_| fmt::Error)?;
        Rfc3339(millis).fmt(f)
    }
}

struct Rfc3339(i64);

impl Display for Rfc3339 {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        const DAY: i64 = 86_400_000;
        let (day, millis) = (self.0.div_euclid(DAY), self.0.rem_euclid(DAY));
        let (year, month, date) = java_calendar(day);
        let (hours, minutes) = (millis / 3_600_000, millis / 60_000 % 60);
        let (seconds, millis) = (millis / 1000 % 60, millis % 1000);
        write!(
            f,
            "{year:04}-{month:02}-{date:02}T{hours:02}:{minutes:02}:{seconds:02}.{millis:03}Z"
        )
    }
}

struct Texted<D>(D);

impl<D: Display> Serialize for Texted<D> {
    fn serialize<Z: Serializer>(&self, serializer: Z) -> Result<Z::Ok, Z::Error> {
        serialize_text(&self.0, serializer)
    }
}

struct Text<'a, T: ?Sized>(&'a T);

impl<T: Serialize + ?Sized> Serialize for Text<'_, T> {
    fn serialize<Z: Serializer>(&self, serializer: Z) -> Result<Z::Ok, Z::Error> {
        let mut text = ArrayVec::<u8, 64>::new();
        write_java(&self.0, &mut text).map_err(Z::Error::custom)?;
        match str::from_utf8(&text).map_err(Z::Error::custom)? {
            "null" => serializer.serialize_none(),
            text => serializer.serialize_str(text),
        }
    }
}

struct Extended<'m, M> {
    map: &'m mut M,
    text: bool,
}

impl<M: SerializeMap> SerializeMap for Extended<'_, M> {
    type Ok = ();
    type Error = M::Error;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), M::Error> {
        self.map.serialize_key(key)
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), M::Error> {
        if self.text {
            self.map.serialize_value(&Text(value))
        } else {
            self.map.serialize_value(value)
        }
    }

    fn end(self) -> Result<(), M::Error> {
        Ok(())
    }
}

struct Attribute<'a> {
    kind: &'a str,
    value: &'a Scalar<'a>,
}

impl Serialize for Attribute<'_> {
    fn serialize<Z: Serializer>(&self, serializer: Z) -> Result<Z::Ok, Z::Error> {
        match (self.kind, self.value) {
            ("int64", Scalar::Int(value)) => serialize_text(value, serializer),
            ("int8" | "int16" | "int32", Scalar::Int(value)) => {
                serializer.serialize_i32(i32::try_from(*value).map_err(Z::Error::custom)?)
            }
            (_, value) => value.serialize(serializer),
        }
    }
}

struct Rows<'a, R> {
    before: Option<R>,
    after: Option<R>,
    form: Form,
    extra: Extra<'a>,
}

impl<R: Row> Serialize for Rows<'_, R> {
    fn serialize<Z: Serializer>(&self, serializer: Z) -> Result<Z::Ok, Z::Error> {
        let paths = self.extra.edits.paths();
        if paths.is_empty() {
            return BareRows(self).serialize(serializer);
        }
        let reference = Rows { form: STRINGIFIED, ..*self };
        let (value, reference) = (&BareRows(self), &BareRows(&reference));
        Retype { value, reference, paths, form: self.form }.serialize(serializer)
    }
}

struct BareRows<'r, 'a, R>(&'r Rows<'a, R>);

impl<R: Row> Serialize for BareRows<'_, '_, R> {
    fn serialize<Z: Serializer>(&self, serializer: Z) -> Result<Z::Ok, Z::Error> {
        let rows = self.0;
        let mut map = serializer.serialize_map(Some(2))?;
        let Extra { edits, cuts, .. } = rows.extra;
        let raw = rows.form == Form::String;
        let edited = |side| move |row| Plain(Edited { row, edits, raw, side, cuts }, rows.form);
        map.serialize_entry("before", &rows.before.map(edited(0)))?;
        map.serialize_entry("after", &rows.after.map(edited(1)))?;
        map.end()
    }
}

enum Payload<'a, R, S> {
    Rows(Rows<'a, R>),
    Whole(View<'a, R, S>),
}

impl<R: Row, S: Source> Serialize for Payload<'_, R, S> {
    fn serialize<Z: Serializer>(&self, serializer: Z) -> Result<Z::Ok, Z::Error> {
        match self {
            Self::Rows(rows) => rows.serialize(serializer),
            Self::Whole(view) => view.serialize(serializer),
        }
    }
}

#[derive(Serialize)]
struct Described<'a, T> {
    schema: &'a RawValue,
    payload: T,
}

const ENVELOPE: &str = "JsonConverter with schemas.enable requires \"schema\" and \"payload\" fields and may not contain additional fields. If you are trying to deserialize plain JSON data, set schemas.enable=false in your converter configuration.";
const SERIALIZATION: &str =
    "Converting byte[] to Kafka Connect data failed due to serialization error: ";
const TRACE_FROM_VALUE: &str = "Value for `traceparent` CloudEvents field currently can't be obtained from a record value and can only be obtained from a record header";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Enveloped<'a, T> {
    schema: T,
    #[serde(borrow)]
    payload: &'a RawValue,
}

#[derive(Deserialize)]
struct Typed<'a> {
    #[serde(default, borrow)]
    field: &'a str,
    #[serde(rename = "type", default, borrow)]
    kind: &'a str,
    #[serde(default, borrow)]
    name: Option<&'a str>,
}

#[derive(Default)]
struct Listed<'a>(ArrayVec<Typed<'a>, SOURCE_FIELDS>);

impl<'de: 'a, 'a> Deserialize<'de> for Listed<'a> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_seq(ListedVisitor)
    }
}

struct ListedVisitor;

impl<'de> Visitor<'de> for ListedVisitor {
    type Value = Listed<'de>;

    fn expecting(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("a list of fields")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Listed<'de>, A::Error> {
        let mut listed = Listed::default();
        while let Some(field) = seq.next_element()? {
            listed.0.try_push(field).map_err(serde::de::Error::custom)?;
        }
        Ok(listed)
    }
}

struct Entries<'a>(ArrayVec<(&'a str, &'a RawValue), SOURCE_FIELDS>);

impl<'de: 'a, 'a> Deserialize<'de> for Entries<'a> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(EntriesVisitor)
    }
}

struct EntriesVisitor;

impl<'de> Visitor<'de> for EntriesVisitor {
    type Value = Entries<'de>;

    fn expecting(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("a struct")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Entries<'de>, A::Error> {
        let mut entries = Entries(ArrayVec::new());
        while let Some(entry) = map.next_entry()? {
            entries.0.try_push(entry).map_err(serde::de::Error::custom)?;
        }
        Ok(entries)
    }
}

fn unescaped(raw: &str, put: impl FnMut(&str)) -> Result<(), hifijson::Error> {
    let mut lexer = SliceLexer::new(raw.as_bytes());
    lexer
        .discarded()
        .str_fold(
            put,
            |bytes, put| {
                put(str::from_utf8(bytes).map_err(Utf8)?);
                Ok::<_, hifijson::Error>(())
            },
            |lexer, put| {
                let kind = lexer.take_next().ok_or(Escape::Eof).map_err(Escaped)?;
                let letter = lexer.escape(kind).map_err(Escaped)?;
                put(letter.encode_utf8(&mut [0; 4]));
                Ok(())
            },
        )
        .map(drop)
}

fn unescape(raw: &RawValue, out: &mut Vec<u8>) -> Result<(), rivule_format::Error> {
    unescaped(raw.get(), |part| out.extend_from_slice(part.as_bytes()))
        .map_err(|_| failed(SERIALIZATION))
}

struct Rewrite<'v>(&'v mut Vec<u8>);

impl<'de> DeserializeSeed<'de> for Rewrite<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_str(self)
    }
}

impl Visitor<'_> for Rewrite<'_> {
    type Value = ();

    fn expecting(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("a string")
    }

    fn visit_str<E: serde::de::Error>(self, text: &str) -> Result<(), E> {
        write_json(&text, self.0).map_err(E::custom)
    }
}

fn failed(text: impl Into<Box<str>>) -> rivule_format::Error {
    rivule_format::Error::CloudEvents(text.into())
}

fn required(field: &str) -> rivule_format::Error {
    failed(format!("Invalid value: null used for required field: \"{field}\", schema type: STRING"))
}

fn enveloped<'h, T: Deserialize<'h>>(
    bytes: &'h [u8],
) -> Result<Enveloped<'h, T>, rivule_format::Error> {
    serde_json::from_slice(bytes).map_err(|error| match error.classify() {
        Category::Data => failed(ENVELOPE),
        Category::Io | Category::Syntax | Category::Eof => failed(SERIALIZATION),
    })
}

#[derive(Deserialize)]
struct Declared<'a> {
    #[serde(rename = "type", default, borrow)]
    kind: Option<&'a RawValue>,
    #[serde(default, borrow)]
    optional: Option<&'a RawValue>,
    #[serde(default, borrow)]
    name: Option<&'a RawValue>,
    #[serde(default, borrow)]
    default: Option<&'a RawValue>,
    #[serde(default, borrow)]
    keys: Option<Keys<'a>>,
    #[serde(default, borrow)]
    items: Option<&'a RawValue>,
    #[serde(default, borrow)]
    values: Option<&'a RawValue>,
    #[serde(default, borrow)]
    parameters: Option<Parameters<'a>>,
    #[serde(default, borrow)]
    fields: Listed<'a>,
}

#[derive(Deserialize)]
struct Parameters<'a> {
    #[serde(default, borrow)]
    scale: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct Keys<'a> {
    #[serde(rename = "type", default, borrow)]
    kind: Option<&'a RawValue>,
}

fn node(raw: &RawValue) -> &'static str {
    match raw.get().as_bytes().first() {
        Some(b'"') => "STRING",
        Some(b'{') => "OBJECT",
        Some(b'[') => "ARRAY",
        Some(b't' | b'f') => "BOOLEAN",
        Some(b'n') | None => "NULL",
        Some(_) => "NUMBER",
    }
}

fn textual(raw: Option<&RawValue>) -> Option<&str> {
    raw.and_then(|raw| raw.get().strip_prefix('"')?.strip_suffix('"'))
}

#[expect(
    clippy::large_enum_variant,
    reason = "a struct header's fields stay on the stack so reading it does not allocate"
)]
enum Converted<'h> {
    Null,
    Text(&'h RawValue),
    Object(&'static str, Option<Declared<'h>>, &'h RawValue),
}

fn schemaless(payload: &RawValue) -> Converted<'_> {
    let integral = !payload.get().contains(['.', 'e', 'E']);
    let class = match node(payload) {
        "STRING" => return Converted::Text(payload),
        "NULL" => return Converted::Null,
        "BOOLEAN" => "java.lang.Boolean",
        "NUMBER" if integral => LONG,
        "NUMBER" => "java.lang.Double",
        "ARRAY" => "java.util.ArrayList",
        _ => "java.util.HashMap",
    };
    Converted::Object(class, None, payload)
}

fn converted(bytes: &[u8]) -> Result<Converted<'_>, rivule_format::Error> {
    let Enveloped::<Option<Declared<'_>>> { schema, payload } = enveloped(bytes)?;
    let Some(schema) = schema else { return Ok(schemaless(payload)) };
    let kind = textual(schema.kind).ok_or_else(|| failed("Schema must contain 'type' field"))?;
    let lower = !kind.bytes().any(|letter| letter.is_ascii_uppercase());
    let kind = Type::from_name(kind)
        .filter(|_| lower)
        .ok_or_else(|| failed(format!("Unknown schema type: {kind}")))?;
    match kind {
        Type::Array if schema.items.is_none_or(|items| items.get() == "null") => {
            return Err(failed("Array schema did not specify the element type"));
        }
        Type::Map if schema.keys.is_none() => {
            return Err(failed("Map schema did not specify the key type"));
        }
        Type::Map if schema.values.is_none_or(|values| values.get() == "null") => {
            return Err(failed("Map schema did not specify the value type"));
        }
        _ => {}
    }
    let payload = match (node(payload), schema.default) {
        ("NULL", Some(default)) if default.get() != "null" => default,
        ("NULL", _) if schema.optional.is_some_and(|raw| raw.get() == "true") => {
            return Ok(Converted::Null);
        }
        ("NULL", _) => {
            return Err(failed(format!("Invalid null value for required {} field", kind.name())));
        }
        _ => payload,
    };
    let found = node(payload);
    if let Some(class) = logical(&schema, payload)? {
        return Ok(Converted::Object(class, Some(schema), payload));
    }
    match kind {
        Type::String if found == "STRING" => return Ok(Converted::Text(payload)),
        Type::String => return Ok(Converted::Null),
        Type::Struct if found != "OBJECT" => {
            return Err(failed(format!(
                "Structs should be encoded as JSON objects, but found {found}"
            )));
        }
        Type::Map => {
            let keys = schema.keys.as_ref().and_then(|keys| textual(keys.kind));
            match (keys == Some("string"), found) {
                (true, "OBJECT") | (false, "ARRAY") => {}
                (true, _) => {
                    return Err(failed(format!(
                        "Maps with string fields should be encoded as JSON objects, but found {found}"
                    )));
                }
                (false, _) => {
                    return Err(failed(format!(
                        "Maps with non-string fields should be encoded as JSON array of tuples, but found {found}"
                    )));
                }
            }
        }
        Type::Bytes if found != "STRING" => return Ok(Converted::Null),
        Type::Bytes => {
            let text = textual(Some(payload)).unwrap_or_default();
            if STANDARD.decode(text).is_err() {
                return Err(failed("Invalid bytes field"));
            }
        }
        _ => {}
    }
    let class = match (kind, textual(schema.name)) {
        (Type::Bytes, name) if name != Some(DECIMAL) => "[B",
        (kind, name) => java_class(kind, name),
    };
    Ok(Converted::Object(class, Some(schema), payload))
}

fn logical(
    schema: &Declared<'_>,
    payload: &RawValue,
) -> Result<Option<&'static str>, rivule_format::Error> {
    let found = node(payload);
    let integral = found == "NUMBER" && !payload.get().contains(['.', 'e', 'E']);
    let (label, whole) = match textual(schema.name) {
        Some(DECIMAL) => {
            return match found {
                "NUMBER" => Ok(Some("java.math.BigDecimal")),
                "STRING" => {
                    let scale = schema.parameters.as_ref().and_then(|of| textual(of.scale));
                    let scaled = scale.is_some_and(|scale| scale.parse::<i32>().is_ok());
                    let bytes = STANDARD.decode(textual(Some(payload)).unwrap_or_default());
                    if !bytes.is_ok_and(|bytes| !bytes.is_empty()) || !scaled {
                        return Err(failed("Invalid bytes for Decimal field"));
                    }
                    Ok(Some("java.math.BigDecimal"))
                }
                _ => Err(failed(format!(
                    "Invalid type for Decimal, underlying representation should be numeric or bytes but was {found}"
                ))),
            };
        }
        Some("org.apache.kafka.connect.data.Date") => {
            ("Date", integral && payload.get().parse::<i32>().is_ok())
        }
        Some("org.apache.kafka.connect.data.Time") => {
            ("Time", integral && payload.get().parse::<i32>().is_ok())
        }
        Some("org.apache.kafka.connect.data.Timestamp") => ("Timestamp", integral),
        _ => return Ok(None),
    };
    if whole {
        return Ok(Some("java.util.Date"));
    }
    let wanted = if label == "Timestamp" { "integral" } else { "integer" };
    Err(failed(format!(
        "Invalid type for {label}, underlying representation should be {wanted} but was {found}"
    )))
}

fn payload(header: Option<&[u8]>) -> Result<Option<&RawValue>, rivule_format::Error> {
    let Some(bytes) = header else { return Ok(None) };
    match converted(bytes)? {
        Converted::Null => Ok(None),
        Converted::Text(raw) => Ok(Some(raw)),
        Converted::Object(class, ..) => Err(failed(cast(class, "java.lang.String"))),
    }
}

fn structure(bytes: &[u8]) -> Result<Option<(Listed<'_>, Entries<'_>)>, rivule_format::Error> {
    match converted(bytes)? {
        Converted::Null => Ok(None),
        Converted::Object(STRUCT, Some(schema), payload) => {
            Ok(Some((schema.fields, serde_json::from_str(payload.get())?)))
        }
        Converted::Text(_) => Err(failed(cast("java.lang.String", STRUCT))),
        Converted::Object(class, ..) => Err(failed(cast(class, STRUCT))),
    }
}

fn provided(source: &[u8], connector: &str) -> Result<(), rivule_format::Error> {
    let (fields, entries) = structure(source)?.ok_or_else(|| failed(UNSOURCED_NPE))?;
    let source = carried(&fields, &entries)?;
    let entry = source.0.iter().find(|entry| entry.name == "connector");
    let entry = entry.ok_or_else(|| failed("connector is not a valid field name"))?;
    if entry.kind != "string" {
        return Err(failed("Field 'connector' is not of type STRING"));
    }
    if entry.value.is(connector) {
        return Ok(());
    }
    let unusable = |name: &dyn Display| {
        failed(format!("No usable CloudEvents converters for connector type \"{name}\""))
    };
    Err(match entry.value {
        Scalar::Text(raw) => unusable(&Unescaped(raw)),
        _ => unusable(&"null"),
    })
}

fn carried<'h>(
    fields: &Listed<'h>,
    entries: &Entries<'h>,
) -> Result<Carried<'h>, rivule_format::Error> {
    let mut carried = Carried(ArrayVec::new());
    for field in &fields.0 {
        let raw = entries.0.iter().find(|(name, _)| *name == field.field).map(|(_, raw)| *raw);
        let value = raw.map(Scalar::parse).transpose()?.unwrap_or(Scalar::Null);
        let entry = Entry { name: field.field, kind: field.kind, logical: field.name, value };
        carried.0.try_push(entry).map_err(|_| failed("the header struct has too many fields"))?;
    }
    Ok(carried)
}

fn copy(bytes: &[u8], out: &mut Vec<u8>) -> Range<usize> {
    let start = out.len();
    out.extend_from_slice(bytes);
    start..out.len()
}

fn text(
    name: &str,
    field: &str,
    header: Option<&[u8]>,
    optional: bool,
    out: &mut Vec<u8>,
) -> Result<Range<usize>, rivule_format::Error> {
    if header.is_none() && !optional {
        return Err(failed(format!("Header `{name}` was not provided")));
    }
    let raw = payload(header)?.ok_or_else(|| required(field))?;
    let start = out.len();
    unescape(raw, out)?;
    Ok(start..out.len())
}

#[derive(Debug, PartialEq, Eq)]
pub enum Naming<T> {
    Anonymous,
    Named(T),
}

impl<T> Naming<T> {
    pub fn named(self) -> Option<T> {
        match self {
            Self::Anonymous => None,
            Self::Named(name) => Some(name),
        }
    }
}

#[derive(Default)]
pub struct Found {
    id: Option<Range<usize>>,
    kind: Option<Range<usize>>,
    trace: Option<Range<usize>>,
    schema: Option<Range<usize>>,
    name: Option<Naming<Range<usize>>>,
    source: Option<Range<usize>>,
    op: Option<Range<usize>>,
    transaction: Option<Range<usize>>,
}

pub struct Headed<'a> {
    source: Carried<'a>,
    op: Option<Scalar<'a>>,
    transaction: Option<Carried<'a>>,
}

pub struct Meta<'a> {
    id: Option<&'a str>,
    kind: Option<&'a str>,
    trace: Option<&'a str>,
    schema: Option<&'a RawValue>,
    data_schema: Option<&'a str>,
    header: Option<Headed<'a>>,
}

fn slice<'o>(
    out: &'o [u8],
    range: Option<&Range<usize>>,
) -> Result<Option<&'o str>, rivule_format::Error> {
    range
        .map(|range| str::from_utf8(&out[range.start..range.end]))
        .transpose()
        .map_err(|_| failed("a header is not UTF-8"))
}

impl Found {
    pub fn read<'h>(
        (codec, connector): (&CloudCodec, &str),
        header: impl Fn(&str) -> Option<&'h [u8]>,
        out: &mut Vec<u8>,
    ) -> Result<Option<Self>, rivule_format::Error> {
        let metadata = codec.metadata;
        let mut found = Self::default();
        if metadata.global == CloudOrigin::Header {
            let (Some(source), Some(op)) = (header("source"), header("op")) else {
                return Ok(None);
            };
            provided(source, connector)?;
            found.source = Some(copy(source, out));
            found.op = Some(copy(op, out));
            found.transaction = header("transaction").map(|bytes| copy(bytes, out));
        }
        let named = |origin, name, field, out: &mut Vec<u8>| match origin {
            CloudOrigin::Generate => Ok(None),
            CloudOrigin::Value => Err(required(field)),
            CloudOrigin::Header => text(name, field, header(name), false, out).map(Some),
        };
        let early = !matches!(codec.data, CloudData::JsonSchema { .. });
        if early {
            found.schema_name(codec, header("dataSchemaName"), out)?;
        }
        found.id = named(metadata.id, "id", "id", out)?;
        found.kind = named(metadata.kind, "type", "type", out)?;
        found.trace = match metadata.trace {
            None => None,
            Some(CloudOrigin::Header) => {
                Some(text("traceparent", "traceparent", header("traceparent"), true, out)?)
            }
            Some(_) => return Err(failed(TRACE_FROM_VALUE)),
        };
        if !early {
            found.schema_name(codec, header("dataSchemaName"), out)?;
        }
        Ok(Some(found))
    }

    fn schema_name(
        &mut self,
        codec: &CloudCodec,
        bytes: Option<&[u8]>,
        out: &mut Vec<u8>,
    ) -> Result<(), rivule_format::Error> {
        if codec.metadata.name != CloudOrigin::Header {
            return Ok(());
        }
        if bytes.is_none() {
            return Err(failed("Header `dataSchemaName` was not provided"));
        }
        let raw = payload(bytes)?;
        match &codec.data {
            CloudData::JsonSchema { text, name: Some(name) } => {
                let (text, start) = (text.get(), out.len());
                out.extend_from_slice(&text.as_bytes()[..name.start]);
                if let Some(raw) = raw {
                    out.extend_from_slice(br#","name":"#);
                    Rewrite(out).deserialize(&mut serde_json::Deserializer::from_str(raw.get()))?;
                }
                out.extend_from_slice(&text.as_bytes()[name.end..]);
                self.schema = Some(start..out.len());
            }
            CloudData::Named { .. } => {
                self.name = Some(match raw {
                    Some(raw) => {
                        let start = out.len();
                        unescape(raw, out)?;
                        Naming::Named(start..out.len())
                    }
                    None => Naming::Anonymous,
                });
            }
            _ => {}
        }
        Ok(())
    }

    pub fn name<'o>(&self, out: &'o [u8]) -> Result<Option<Naming<&'o str>>, rivule_format::Error> {
        Ok(match &self.name {
            None => None,
            Some(Naming::Anonymous) => Some(Naming::Anonymous),
            Some(Naming::Named(range)) => slice(out, Some(range))?.map(Naming::Named),
        })
    }

    pub fn meta<'a>(
        &self,
        out: &'a [u8],
        cloud: &'a Clouded,
        named: Option<&'a Named>,
    ) -> Result<Meta<'a>, rivule_format::Error> {
        let text = |range: &Option<Range<usize>>| slice(out, range.as_ref());
        let schema = text(&self.schema)?.map(serde_json::from_str).transpose()?;
        let data_schema = named.map(|named| &*named.schema);
        let data_schema = data_schema.or(cloud.codec.data_schema.as_deref());
        let header = match &self.source {
            Some(source) => Some(self.headed(&out[source.start..source.end], out, cloud)?),
            None => None,
        };
        Ok(Meta {
            id: text(&self.id)?,
            kind: text(&self.kind)?,
            trace: text(&self.trace)?,
            schema,
            data_schema,
            header,
        })
    }

    fn present<'f>(
        source: &Carried<'_>,
        fields: impl IntoIterator<Item = &'f str>,
    ) -> Result<(), rivule_format::Error> {
        match fields.into_iter().find(|field| source.get(field).is_none()) {
            Some(field) => Err(failed(format!("{field} is not a valid field name"))),
            None => Ok(()),
        }
    }

    fn headed<'a>(
        &self,
        source: &'a [u8],
        out: &'a [u8],
        cloud: &Clouded,
    ) -> Result<Headed<'a>, rivule_format::Error> {
        let (fields, entries) = structure(source)?.ok_or_else(|| failed(UNSOURCED_NPE))?;
        let source = carried(&fields, &entries)?;
        let transaction = match &self.transaction {
            Some(range) => structure(&out[range.start..range.end])?
                .map(|(fields, entries)| carried(&fields, &entries))
                .transpose()?,
            None => None,
        };
        let named = (!cloud.named_event).then_some(["name", "db"]).into_iter().flatten();
        Self::present(&source, named)?;
        if cloud.extensions.is_some() {
            for Entry { kind, .. } in &source.0 {
                if !matches!(*kind, "boolean" | "int8" | "int16" | "int32" | "int64" | "string") {
                    return Err(failed(format!(
                        "Source field of type {} cannot be converted into CloudEvents extension attribute.",
                        kind.to_ascii_uppercase()
                    )));
                }
            }
        }
        let generated = cloud.codec.metadata.id == CloudOrigin::Generate;
        Self::present(&source, cloud.id.iter().copied().filter(|_| generated))?;
        let entry = |field| source.0.iter().find(|entry| entry.name == field);
        Self::present(&source, ["name"])?;
        if entry("name").is_some_and(|name| name.kind != "string") {
            return Err(failed("Field 'name' is not of type STRING"));
        }
        let time = entry("ts_ms").ok_or_else(|| failed("ts_ms is not a valid field name"))?;
        match &time.value {
            Scalar::Null => return Err(failed(UNTIMED_NPE)),
            _ if time.kind != "int64" => time.checked(true, "STRING", &"ts_ms")?,
            Scalar::Int(_) => {}
            _ => return Err(failed("ts_ms of the `source` header is not a number")),
        }
        let op = match (&cloud.extensions, &self.op) {
            (Some(_), Some(range)) => {
                let raw = payload(Some(&out[range.start..range.end]))?;
                Some(Scalar::parse(raw.ok_or_else(|| required("iodebeziumop"))?)?)
            }
            _ => None,
        };
        Ok(Headed { source, op, transaction })
    }
}

pub struct Body<'a, R: Row, S> {
    pub event: &'a Record<R>,
    pub unwrap: Option<&'a Unwrap>,
    pub stamp: &'a Stamp<S>,
    pub extra: Extra<'a>,
}

impl<'a, R: Row, S: Source> Body<'a, R, S> {
    fn payload(&self, whole: bool, form: Form) -> Option<Payload<'a, R, S>> {
        if whole {
            return View::new(self.event, self.unwrap, self.stamp, form, self.extra)
                .map(Payload::Whole);
        }
        let (before, after, extra) = (self.event.before, self.event.after, self.extra);
        Some(Payload::Rows(Rows { before, after, form, extra }))
    }

    pub fn empty(&self, cloud: &Clouded) -> bool {
        self.payload(cloud.whole(), Form::Java).is_none()
    }

    pub fn unordered(&self, cloud: &Clouded, meta: &Meta<'_>) -> Result<(), rivule_format::Error> {
        if cloud.extensions.is_none() {
            return Ok(());
        }
        if let Some(header) = &meta.header {
            header.source.0.iter().try_for_each(Entry::extended)?;
            let carried = header.transaction.as_ref();
            return carried.map_or(Ok(()), |carried| carried.ordered(&cloud.transaction[0]));
        }
        let edits = self.extra.edits;
        let texted = || ORDERS.iter().any(|path| edits.texted(path, usize::MAX));
        if self.stamp.transaction.is_some() && texted() {
            return Err(failed(UNTIMED));
        }
        Ok(())
    }

    pub fn encode_data(
        &self,
        cloud: &Clouded,
        named: Option<&Named>,
        out: &mut Vec<u8>,
    ) -> Result<Range<usize>, rivule_format::Error> {
        let start = out.len();
        let codec = match (&cloud.codec.data, named) {
            (CloudData::Avro(codec), _) => codec,
            (CloudData::Named { .. }, Some(named)) => &named.codec,
            _ => return Ok(start..start),
        };
        codec.encode(|form| self.payload(cloud.whole(), form), out)?;
        Ok(start..out.len())
    }
}

struct Data<'a, R: Row, S> {
    payload: Option<Payload<'a, R, S>>,
    format: &'a CloudData,
    form: Form,
    encoded: &'a [u8],
    schema: Option<&'a RawValue>,
}

impl<R: Row, S: Source> Serialize for Data<'_, R, S> {
    fn serialize<Z: Serializer>(&self, serializer: Z) -> Result<Z::Ok, Z::Error> {
        match self.format {
            CloudData::Json => self.payload.serialize(serializer),
            CloudData::JsonSchema { text, .. } => {
                let schema = self.schema.unwrap_or(text);
                Described { schema, payload: &self.payload }.serialize(serializer)
            }
            CloudData::Avro(_) | CloudData::Named { .. } if matches!(self.form, Form::Text(_)) => {
                serializer.collect_str(&Base64Display::new(self.encoded, &STANDARD))
            }
            CloudData::Avro(_) | CloudData::Named { .. } => {
                serializer.serialize_bytes(self.encoded)
            }
        }
    }
}

pub struct Event<'a, R: Row, S> {
    pub cloud: &'a Clouded,
    pub body: Body<'a, R, S>,
    pub form: Form,
    pub encoded: &'a [u8],
    pub meta: &'a Meta<'a>,
}

impl<R: Row, S: Source> Event<'_, R, S> {
    fn extensions<M: SerializeMap>(&self, map: &mut M) -> Result<(), M::Error> {
        let Some(extensions) = &self.cloud.extensions else { return Ok(()) };
        let [id, total, order] = &self.cloud.transaction;
        let Some(header) = &self.meta.header else {
            let stamp = self.body.stamp;
            map.serialize_entry("iodebeziumop", &stamp.op)?;
            for Extension { field, name, text } in extensions {
                let extended = &mut Extended { map: &mut *map, text: *text };
                self.body.extra.edits.write_source(&stamp.source, field, name, extended)?;
            }
            let block = stamp.transaction.as_ref();
            map.serialize_entry(&**id, &block.map(|block| block.id.as_str()))?;
            map.serialize_entry(&**total, &block.map(|block| Texted(block.total_order)))?;
            return map.serialize_entry(
                &**order,
                &block.map(|block| Texted(block.data_collection_order)),
            );
        };
        map.serialize_entry("iodebeziumop", &header.op)?;
        for Entry { name, kind, value, .. } in &header.source.0 {
            let mut label = ArrayString::<256>::new();
            for letter in extension_name(name) {
                label.try_push(letter).map_err(M::Error::custom)?;
            }
            map.serialize_entry(label.as_str(), &Attribute { kind, value })?;
        }
        let carried = header.transaction.as_ref();
        let labels = [(id, "string"), (total, "int64"), (order, "int64")];
        for (at, (label, kind)) in labels.into_iter().enumerate() {
            let entry = carried.and_then(|carried| carried.0.get(at));
            let value = entry.map_or(&Scalar::Null, |entry| &entry.value);
            map.serialize_entry(&**label, &Attribute { kind, value })?;
        }
        Ok(())
    }
}

impl<R: Row, S: Source> Serialize for Event<'_, R, S> {
    fn serialize<Z: Serializer>(&self, serializer: Z) -> Result<Z::Ok, Z::Error> {
        let meta = self.meta;
        let origin = &match &meta.header {
            Some(header) => Origin::Header(&header.source),
            None => Origin::Stamp(&self.body.stamp.source, self.body.extra.edits),
        };
        let connector = &Field(origin, "connector");
        let mut map = serializer.serialize_map(None)?;
        match meta.id {
            Some(id) => map.serialize_entry("id", id)?,
            None => map.serialize_entry("id", &Texted(Id(origin)))?,
        }
        let source = format_args!("/debezium/{connector}/{}", Field(origin, "name"));
        map.serialize_entry("source", &Texted(source))?;
        map.serialize_entry("specversion", "1.0")?;
        let kind = format_args!("io.debezium.connector.{connector}.DataChangeEvent");
        match meta.kind {
            Some(kind) => map.serialize_entry("type", kind)?,
            None => map.serialize_entry("type", &Texted(kind))?,
        }
        map.serialize_entry("time", &Texted(Time(origin)))?;
        map.serialize_entry("datacontenttype", self.cloud.codec.content_type)?;
        if let Some(schema) = meta.data_schema {
            map.serialize_entry("dataschema", schema)?;
        }
        if let Some(trace) = meta.trace {
            map.serialize_entry("traceparent", trace)?;
        }
        self.extensions(&mut map)?;
        let data = Data {
            payload: self.body.payload(self.cloud.whole(), self.form),
            format: &self.cloud.codec.data,
            form: self.form,
            encoded: self.encoded,
            schema: meta.schema,
        };
        map.serialize_entry("data", &data)?;
        map.end()
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;

    use rivule_format::{CloudCodec, CloudData, CloudMetadata, CloudOrigin, Codec};
    use serde_json::value::RawValue;

    use super::{Clouded, Found, Meta, Rfc3339, Scalar, cast, label};
    use crate::transaction::FIELDS;

    #[test]
    fn times_print_like_simple_date_format_in_utc() {
        for (millis, java) in [
            (0, "1970-01-01T00:00:00.000Z"),
            (-1, "1969-12-31T23:59:59.999Z"),
            (1_234_567_890_123, "2009-02-13T23:31:30.123Z"),
            (-12_219_292_800_000, "1582-10-15T00:00:00.000Z"),
            (-12_219_292_800_001, "1582-10-04T23:59:59.999Z"),
            (-62_135_596_800_000, "0001-01-03T00:00:00.000Z"),
            (-62_198_755_200_000, "0002-01-03T00:00:00.000Z"),
            (-62_198_755_200_001, "0002-01-02T23:59:59.999Z"),
            (253_402_300_800_000, "10000-01-01T00:00:00.000Z"),
            (253_402_300_799_999, "9999-12-31T23:59:59.999Z"),
            (-100_000_000_000_000, "1200-02-26T14:13:20.000Z"),
            (i64::MAX, "292278994-08-17T07:12:55.807Z"),
            (i64::MIN, "292269055-12-02T16:47:04.192Z"),
            (8_640_000_000_000_000, "275760-09-13T00:00:00.000Z"),
        ] {
            assert_eq!(Rfc3339(millis).to_string(), java, "{millis}");
        }
    }

    const SCHEMA: &str = r#"{"type":"struct","fields":[],"optional":false,"name":"io.debezium.connector.test.Data"}"#;
    const TRACE: &[u8] = br#"{"schema":{"type":"string","optional":false},"payload":"00-a-b-01"}"#;
    const NAME: &[u8] = br#"{"schema":{"type":"string","optional":false},"payload":"my.Data"}"#;
    const OP: &[u8] = br#"{"schema":{"type":"string","optional":false},"payload":"c"}"#;
    const SOURCE: &[u8] = br#"{"schema":{"type":"struct","fields":[{"type":"string","optional":false,"field":"connector"},{"type":"string","optional":false,"field":"name"},{"type":"string","optional":false,"field":"db"},{"type":"int64","optional":false,"field":"ts_ms"},{"type":"boolean","optional":true,"field":"last"}],"optional":false,"name":"io.debezium.connector.test.Source"},"payload":{"connector":"test","name":"n\"1","db":"d","ts_ms":12,"last":null}}"#;
    const TRANSACTION: &[u8] = br#"{"schema":{"type":"struct","fields":[{"type":"string","optional":false,"field":"id"},{"type":"int64","optional":false,"field":"total_order"},{"type":"int64","optional":false,"field":"data_collection_order"}],"optional":true},"payload":{"id":"7:1","total_order":2,"data_collection_order":1}}"#;

    fn codec(metadata: CloudMetadata) -> Result<CloudCodec, Box<dyn StdError>> {
        let at = SCHEMA.rfind(r#","name""#).ok_or("no name")?;
        Ok(CloudCodec {
            event: Codec::Json(rivule_core::JsonOptions::KAFKA),
            data: CloudData::JsonSchema {
                text: RawValue::from_string(SCHEMA.into())?,
                name: Some(at..SCHEMA.len() - 1),
            },
            content_type: "application/json",
            data_schema: None,
            metadata,
        })
    }

    fn clouded(codec: CloudCodec, extensions: bool) -> Clouded {
        Clouded {
            codec,
            extensions: extensions.then(Box::default),
            transaction: FIELDS.map(|field| label(&format!("tx{field}"))),
            connector: "test".into(),
            id: &["name", "lsn"],
            named_event: false,
            names: hashlink::LruCache::new(super::NAMES),
            anonymous: None,
        }
    }

    const GENERATED: CloudMetadata = CloudMetadata {
        global: CloudOrigin::Value,
        id: CloudOrigin::Generate,
        kind: CloudOrigin::Generate,
        trace: None,
        name: CloudOrigin::Generate,
    };

    const HEADED: CloudMetadata = CloudMetadata { global: CloudOrigin::Header, ..GENERATED };

    type Headers<'a> = &'a [(&'a str, &'static [u8])];

    fn found(codec: &CloudCodec, headers: Headers<'_>) -> Result<(Vec<u8>, Found), String> {
        let mut out = Vec::new();
        let header = |name: &str| {
            headers.iter().rev().find(|(key, _)| *key == name).map(|(_, value)| *value)
        };
        let found =
            Found::read((codec, "test"), header, &mut out).map_err(|error| error.to_string())?;
        Ok((out, found.ok_or("no event")?))
    }

    fn read(metadata: CloudMetadata, headers: Headers<'_>) -> Result<(Vec<u8>, Found), String> {
        found(&codec(metadata).map_err(|error| error.to_string())?, headers)
    }

    fn meta<'a>(cloud: &'a Clouded, out: &'a [u8], found: &Found) -> Result<Meta<'a>, String> {
        found.meta(out, cloud, None).map_err(|error| error.to_string())
    }

    #[test]
    fn header_sources_fill_the_metadata() -> Result<(), Box<dyn StdError>> {
        let metadata = CloudMetadata {
            global: CloudOrigin::Value,
            id: CloudOrigin::Header,
            kind: CloudOrigin::Header,
            trace: Some(CloudOrigin::Header),
            name: CloudOrigin::Header,
        };
        let id = br#"{"schema":{"type":"string","optional":false},"payload":"a\"b"}"#;
        let headers =
            [("id", &id[..]), ("type", NAME), ("traceparent", TRACE), ("dataSchemaName", NAME)];
        let (out, found) = read(metadata, &headers)?;
        let cloud = clouded(codec(metadata)?, false);
        let meta = meta(&cloud, &out, &found)?;
        assert_eq!(
            (meta.id, meta.kind, meta.trace),
            (Some("a\"b"), Some("my.Data"), Some("00-a-b-01"))
        );
        let schema = meta.schema.ok_or("no schema")?.get();
        assert_eq!(schema, r#"{"type":"struct","fields":[],"optional":false,"name":"my.Data"}"#);
        let (out, found) = read(GENERATED, &[])?;
        let cloud = clouded(codec(GENERATED)?, false);
        let meta = super::Found::meta(&found, &out, &cloud, None)?;
        assert!(meta.id.is_none() && meta.kind.is_none() && meta.trace.is_none());
        assert!(meta.schema.is_none() && meta.header.is_none());
        Ok(())
    }

    #[test]
    fn escaped_header_texts_use_no_heap() -> Result<(), Box<dyn StdError>> {
        use allocation_counter::measure;
        let metadata = CloudMetadata { id: CloudOrigin::Header, ..GENERATED };
        let codec = codec(metadata)?;
        let id =
            br#"{"schema":{"type":"string","optional":false},"payload":"a\"\u00e9\ud83d\ude00\n"}"#;
        let header = |name: &str| (name == "id").then_some(&id[..]);
        let mut out = Vec::with_capacity(256);
        let mut found = None;
        let heap =
            measure(|| found = Found::read((&codec, "test"), header, &mut out).ok().flatten());
        assert_eq!(heap.count_total, 0);
        let found = found.ok_or("no event")?;
        let cloud = clouded(codec, false);
        assert_eq!(meta(&cloud, &out, &found)?.id, Some("a\"é😀\n"));
        Ok(())
    }

    #[test]
    fn header_schema_names_are_written_again() -> Result<(), Box<dyn StdError>> {
        let metadata = CloudMetadata { name: CloudOrigin::Header, ..GENERATED };
        let name =
            br#"{"schema":{"type":"string","optional":false},"payload":"caf\u00e9\u001f\/"}"#;
        let (out, found) = read(metadata, &[("dataSchemaName", &name[..])])?;
        let cloud = clouded(codec(metadata)?, false);
        let schema = meta(&cloud, &out, &found)?.schema.ok_or("no schema")?.get().to_owned();
        assert!(schema.ends_with(r#""name":"café\u001F/"}"#), "{schema}");
        Ok(())
    }

    #[test]
    fn avro_data_names_come_unescaped_from_the_header() -> Result<(), Box<dyn StdError>> {
        let metadata = CloudMetadata { name: CloudOrigin::Header, ..GENERATED };
        let mut codec = codec(metadata)?;
        codec.data = CloudData::Named { template: "{}".into(), subject: "t-data".into() };
        let name = br#"{"schema":{"type":"string","optional":true},"payload":"my.D\u0061ta"}"#;
        let (out, named) = found(&codec, &[("dataSchemaName", &name[..])])?;
        assert_eq!(named.name(&out)?, Some(super::Naming::Named("my.Data")));
        let none = br#"{"schema":{"type":"string","optional":true},"payload":null}"#;
        let (out, named) = found(&codec, &[("dataSchemaName", &none[..])])?;
        assert_eq!(named.name(&out)?, Some(super::Naming::Anonymous));
        let (out, plain) = read(metadata, &[("dataSchemaName", NAME)])?;
        assert_eq!(plain.name(&out)?, None);
        let missing = found(&codec, &[]).err();
        assert_eq!(missing.as_deref(), Some("Header `dataSchemaName` was not provided"));
        Ok(())
    }

    #[test]
    fn data_without_schema_reads_the_schema_name_first() -> Result<(), Box<dyn StdError>> {
        let metadata =
            CloudMetadata { id: CloudOrigin::Header, name: CloudOrigin::Header, ..GENERATED };
        let mut codec = codec(metadata)?;
        let header = |_: &str| None;
        let failure = |codec: &CloudCodec| {
            Found::read((codec, "test"), header, &mut Vec::new())
                .err()
                .map(|error| error.to_string())
        };
        assert_eq!(failure(&codec).as_deref(), Some("Header `id` was not provided"));
        codec.data = CloudData::Json;
        assert_eq!(failure(&codec).as_deref(), Some("Header `dataSchemaName` was not provided"));
        Ok(())
    }

    #[test]
    fn missing_or_bad_headers_fail_like_java() {
        let traced = CloudMetadata { trace: Some(CloudOrigin::Header), ..GENERATED };
        let required =
            "Invalid value: null used for required field: \"traceparent\", schema type: STRING";
        let failure = |metadata, headers: Headers<'_>| read(metadata, headers).err();
        assert_eq!(failure(traced, &[]).as_deref(), Some(required));
        let valued = CloudMetadata { trace: Some(CloudOrigin::Generate), ..GENERATED };
        assert!(
            failure(valued, &[]).is_some_and(|error| error.starts_with("Value for `traceparent`"))
        );
        let id = CloudMetadata { id: CloudOrigin::Header, ..GENERATED };
        assert_eq!(failure(id, &[]).as_deref(), Some("Header `id` was not provided"));
        let plain = failure(id, &[("id", b"\"x\"")]);
        assert!(plain.is_some_and(|error| error.starts_with("JsonConverter with schemas.enable")));
        let text = failure(id, &[("id", b"x")]);
        assert!(text.is_some_and(|error| error.ends_with("serialization error: ")));
        let list = failure(id, &[("id", br#"{"schema":null,"payload":["a"]}"#)]);
        let class = |class: &str| Some(cast(class, "java.lang.String"));
        assert_eq!(list, class("java.util.ArrayList"));
        let changed = br#"{"schema":{"type":"array","items":{"type":"string"}},"payload":["a"]}"#;
        assert_eq!(failure(id, &[("id", changed)]), class("java.util.ArrayList"));
        let number = br#"{"schema":{"type":"int32"},"payload":"7"}"#;
        assert_eq!(failure(id, &[("id", number)]), class("java.lang.Integer"));
        let bytes = br#"{"schema":{"type":"bytes"},"payload":"AQI="}"#;
        assert_eq!(failure(id, &[("id", bytes)]), class("[B"));
        let broken = br#"{"schema":{"type":"bytes"},"payload":"!"}"#;
        assert_eq!(failure(id, &[("id", broken)]).as_deref(), Some("Invalid bytes field"));
        let decimal = br#"{"schema":{"type":"bytes","name":"org.apache.kafka.connect.data.Decimal","parameters":{"scale":"2"}},"payload":"AQI="}"#;
        assert_eq!(failure(id, &[("id", decimal)]), class("java.math.BigDecimal"));
        let unscaled = br#"{"schema":{"type":"bytes","name":"org.apache.kafka.connect.data.Decimal"},"payload":"AQI="}"#;
        let invalid = "Invalid bytes for Decimal field";
        assert_eq!(failure(id, &[("id", unscaled)]).as_deref(), Some(invalid));
        let dated = br#"{"schema":{"type":"int32","name":"org.apache.kafka.connect.data.Date"},"payload":"x"}"#;
        let invalid =
            "Invalid type for Date, underlying representation should be integer but was STRING";
        assert_eq!(failure(id, &[("id", dated)]).as_deref(), Some(invalid));
        let stamped = br#"{"schema":{"type":"int64","name":"org.apache.kafka.connect.data.Timestamp"},"payload":5000000000}"#;
        assert_eq!(failure(id, &[("id", stamped)]), class("java.util.Date"));
        let empty = br#"{"schema":{"type":"bytes","name":"org.apache.kafka.connect.data.Decimal","parameters":{"scale":"2"}},"payload":""}"#;
        let invalid = "Invalid bytes for Decimal field";
        assert_eq!(failure(id, &[("id", empty)]).as_deref(), Some(invalid));
        let valueless = br#"{"schema":{"type":"map","keys":{"type":"string"}},"payload":null}"#;
        let invalid = "Map schema did not specify the value type";
        assert_eq!(failure(id, &[("id", valueless)]).as_deref(), Some(invalid));
        let keyless = br#"{"schema":{"type":"map","values":{"type":"string"}},"payload":null}"#;
        let invalid = "Map schema did not specify the key type";
        assert_eq!(failure(id, &[("id", keyless)]).as_deref(), Some(invalid));
        let required_id =
            "Invalid value: null used for required field: \"id\", schema type: STRING";
        let texted = br#"{"schema":{"type":"string","optional":true},"payload":[1]}"#;
        assert_eq!(failure(id, &[("id", texted)]).as_deref(), Some(required_id));
        let nulled = br#"{"schema":{"type":"int32","optional":true},"payload":null}"#;
        assert_eq!(failure(id, &[("id", nulled)]).as_deref(), Some(required_id));
        let strict = br#"{"schema":{"type":"string"},"payload":null}"#;
        let invalid = "Invalid null value for required STRING field";
        assert_eq!(failure(id, &[("id", strict)]).as_deref(), Some(invalid));
        let double = br#"{"schema":{"type":"double"},"payload":null}"#;
        let invalid = "Invalid null value for required FLOAT64 field";
        assert_eq!(failure(id, &[("id", double)]).as_deref(), Some(invalid));
        let defaulted = br#"{"schema":{"type":"string","default":"d"},"payload":null}"#;
        assert!(failure(id, &[("id", defaulted)]).is_none());
        let shaped = br#"{"schema":{"type":"struct","fields":[]},"payload":"x"}"#;
        let object = "Structs should be encoded as JSON objects, but found STRING";
        assert_eq!(failure(id, &[("id", shaped)]).as_deref(), Some(object));
        let keyed = br#"{"schema":{"type":"map","keys":{"type":"string"},"values":{"type":"string"}},"payload":[]}"#;
        let object = "Maps with string fields should be encoded as JSON objects, but found ARRAY";
        assert_eq!(failure(id, &[("id", keyed)]).as_deref(), Some(object));
        let unknown = br#"{"schema":{"type":"text"},"payload":"x"}"#;
        assert_eq!(failure(id, &[("id", unknown)]).as_deref(), Some("Unknown schema type: text"));
        let flag = failure(id, &[("id", br#"{"schema":null,"payload":true}"#)]);
        assert_eq!(flag, class("java.lang.Boolean"));
        let long = failure(id, &[("id", br#"{"schema":null,"payload":12}"#)]);
        assert_eq!(long, class("java.lang.Long"));
        let value = CloudMetadata { kind: CloudOrigin::Value, ..GENERATED };
        let missing = "Invalid value: null used for required field: \"type\", schema type: STRING";
        assert_eq!(failure(value, &[]).as_deref(), Some(missing));
    }

    #[test]
    fn a_header_global_source_needs_source_and_op_headers() -> Result<(), Box<dyn StdError>> {
        let codec = codec(HEADED)?;
        let mut out = Vec::new();
        for headers in [&[][..], &[("source", SOURCE)], &[("op", OP)]] {
            let header = |name: &str| {
                headers.iter().find(|(key, _)| *key == name).map(|(_, value): &(_, &[u8])| *value)
            };
            assert!(Found::read((&codec, "test"), header, &mut out)?.is_none());
        }
        Ok(())
    }

    #[test]
    fn header_global_sources_are_read_from_the_headers() -> Result<(), Box<dyn StdError>> {
        let headed = codec(HEADED)?;
        let headers = [("source", SOURCE), ("op", OP), ("transaction", TRANSACTION)];
        let (out, found) = found(&headed, &headers)?;
        let cloud = clouded(codec(HEADED)?, true);
        let failure = meta(&cloud, &out, &found).err();
        assert_eq!(failure.as_deref(), Some("lsn is not a valid field name"));
        let cloud = Clouded { id: &["name"], ..cloud };
        let meta = meta(&cloud, &out, &found)?;
        let header = meta.header.ok_or("no header")?;
        assert!(header.op.is_some_and(|op| op.is("c")));
        assert!(header.source.get("name").is_some_and(|name| name.is("n\"1")));
        assert!(header.source.get("name").is_some_and(|name| !name.is("n\"")));
        assert_eq!(header.source.get("ts_ms"), Some(&Scalar::Int(12)));
        assert_eq!(header.source.get("last"), Some(&Scalar::Null));
        let transaction = header.transaction.ok_or("no transaction")?;
        assert_eq!(transaction.get("total_order"), Some(&Scalar::Int(2)));
        Ok(())
    }

    const fn other_source() -> &'static [u8] {
        br#"{"schema":{"type":"struct","fields":[{"type":"string","optional":false,"field":"connector"}]},"payload":{"connector":"mysql"}}"#
    }

    #[test]
    fn bad_header_global_sources_fail() -> Result<(), Box<dyn StdError>> {
        let headed = codec(HEADED)?;
        let cloud = Clouded { id: &[], ..clouded(codec(HEADED)?, true) };
        let failure = |source: &'static [u8], op: &'static [u8]| {
            let (out, found) = found(&headed, &[("source", source), ("op", op)])?;
            meta(&cloud, &out, &found).map(|_| ())
        };
        let text = br#"{"schema":{"type":"string","optional":true},"payload":"x"}"#;
        let cast = "class java.lang.String cannot be cast to class org.apache.kafka.connect.data.Struct (java.lang.String is in module java.base of loader 'bootstrap'; org.apache.kafka.connect.data.Struct is in unnamed module of loader 'app')";
        assert_eq!(failure(text, OP).err().as_deref(), Some(cast));
        let none = br#"{"schema":{"type":"struct","fields":[],"optional":true},"payload":null}"#;
        let npe = r#"Cannot invoke "org.apache.kafka.connect.data.Struct.getString(String)" because "source" is null"#;
        assert_eq!(failure(none, OP).err().as_deref(), Some(npe));
        let numbered = br#"{"schema":{"type":"struct","fields":[{"type":"int32","field":"connector"}]},"payload":{"connector":1}}"#;
        let typed = "Field 'connector' is not of type STRING";
        assert_eq!(failure(numbered, OP).err().as_deref(), Some(typed));
        let unknown = br#"{"schema":{"type":"struct","fields":[{"type":"string","optional":true,"field":"connector"}]},"payload":{"connector":null}}"#;
        let expected = "No usable CloudEvents converters for connector type \"null\"";
        assert_eq!(failure(unknown, OP).err().as_deref(), Some(expected));
        let early = CloudMetadata { id: CloudOrigin::Header, ..HEADED };
        let first = found(&codec(early)?, &[("source", other_source()), ("op", OP)]).err();
        let expected = "No usable CloudEvents converters for connector type \"mysql\"";
        assert_eq!(first.as_deref(), Some(expected));
        let other = br#"{"schema":{"type":"struct","fields":[{"type":"string","optional":false,"field":"connector"}]},"payload":{"connector":"mysql"}}"#;
        let expected = "No usable CloudEvents converters for connector type \"mysql\"";
        assert_eq!(failure(other, OP).err().as_deref(), Some(expected));
        let null = br#"{"schema":{"type":"string","optional":true},"payload":null}"#;
        let expected =
            "Invalid value: null used for required field: \"iodebeziumop\", schema type: STRING";
        assert_eq!(failure(SOURCE, null).err().as_deref(), Some(expected));
        let untimed = br#"{"schema":{"type":"struct","fields":[{"type":"string","field":"connector"},{"type":"string","field":"name"},{"type":"string","field":"db"},{"type":"int64","optional":true,"field":"ts_ms"}]},"payload":{"connector":"test","name":"n","db":"d","ts_ms":null}}"#;
        let npe = r#"Cannot invoke "java.lang.Long.longValue()" because the return value of "io.debezium.converters.spi.CloudEventsMaker.sourceField(String)" is null"#;
        assert_eq!(failure(untimed, OP).err().as_deref(), Some(npe));
        let texted = br#"{"schema":{"type":"struct","fields":[{"type":"string","field":"connector"},{"type":"string","field":"name"},{"type":"string","field":"db"},{"type":"string","field":"ts_ms"}]},"payload":{"connector":"test","name":"n","db":"d","ts_ms":"1"}}"#;
        let typed = "class java.lang.String cannot be cast to class java.lang.Long (java.lang.String and java.lang.Long are in module java.base of loader 'bootstrap')";
        assert_eq!(failure(texted, OP).err().as_deref(), Some(typed));
        let unnamed = br#"{"schema":{"type":"struct","fields":[{"type":"string","field":"connector"},{"type":"int32","field":"name"},{"type":"string","field":"db"}]},"payload":{"connector":"test","name":1,"db":"d"}}"#;
        let typed = "Field 'name' is not of type STRING";
        assert_eq!(failure(unnamed, OP).err().as_deref(), Some(typed));
        let numbered = br#"{"schema":{"type":"struct","fields":[{"type":"string","field":"connector"},{"type":"int32","field":"name"},{"type":"string","field":"db"},{"type":"int64","field":"ts_ms"}]},"payload":{"connector":"test","name":1,"db":"d","ts_ms":1}}"#;
        let typed = "Field 'name' is not of type STRING";
        assert_eq!(failure(numbered, OP).err().as_deref(), Some(typed));
        let nested = br#"{"schema":{"type":"struct","fields":[{"type":"string","optional":false,"field":"connector"},{"type":"string","optional":false,"field":"name"},{"type":"string","optional":false,"field":"db"},{"type":"int64","optional":false,"field":"ts_ms"},{"type":"array","optional":true,"field":"list"}]},"payload":{"connector":"test","name":"n","db":"d","ts_ms":1}}"#;
        let expected =
            "Source field of type ARRAY cannot be converted into CloudEvents extension attribute.";
        assert_eq!(failure(nested, OP).err().as_deref(), Some(expected));
        Ok(())
    }

    #[test]
    fn header_transactions_are_read_by_position_and_cast() -> Result<(), Box<dyn StdError>> {
        let headed = codec(HEADED)?;
        let cloud = Clouded { id: &["name"], ..clouded(codec(HEADED)?, true) };
        let ordered = |transaction: &'static [u8]| {
            let headers = [("source", SOURCE), ("op", OP), ("transaction", transaction)];
            let (out, found) = found(&headed, &headers)?;
            let meta = meta(&cloud, &out, &found)?;
            let carried = meta.header.and_then(|header| header.transaction).ok_or("none")?;
            let label = &cloud.transaction[0];
            carried.ordered(label).map_err(|error| error.to_string())
        };
        assert_eq!(ordered(TRANSACTION), Ok(()));
        let renamed = br#"{"schema":{"type":"struct","fields":[{"type":"string","field":"a"},{"type":"int64","field":"b"},{"type":"int64","field":"c"}]},"payload":{"a":"x","b":2,"c":null}}"#;
        assert_eq!(ordered(renamed), Ok(()));
        let short = br#"{"schema":{"type":"struct","fields":[{"type":"string","field":"id"}]},"payload":{"id":"x"}}"#;
        assert_eq!(ordered(short), Err("Index 1 out of bounds for length 1".into()));
        let numbered = br#"{"schema":{"type":"struct","fields":[{"type":"int64","field":"id"},{"type":"int64","field":"b"},{"type":"int64","field":"c"}]},"payload":{"id":7,"b":2,"c":1}}"#;
        let invalid = "Invalid Java object for schema with type STRING: class java.lang.Long for field: \"iodebeziumtxid\"";
        assert_eq!(ordered(numbered), Err(invalid.into()));
        let texted = br#"{"schema":{"type":"struct","fields":[{"type":"string","field":"id"},{"type":"string","field":"b"},{"type":"int64","field":"c"}]},"payload":{"id":"x","b":"2","c":1}}"#;
        let cast = "class java.lang.String cannot be cast to class java.lang.Long (java.lang.String and java.lang.Long are in module java.base of loader 'bootstrap')";
        assert_eq!(ordered(texted), Err(cast.into()));
        let timed = br#"{"schema":{"type":"struct","fields":[{"type":"string","field":"id"},{"type":"int64","field":"b"},{"type":"int64","name":"org.apache.kafka.connect.data.Timestamp","field":"c"}]},"payload":{"id":"x","b":2,"c":1}}"#;
        let cast = "class java.util.Date cannot be cast to class java.lang.Long (java.util.Date and java.lang.Long are in module java.base of loader 'bootstrap')";
        assert_eq!(ordered(timed), Err(cast.into()));
        let bytes = br#"{"schema":{"type":"struct","fields":[{"type":"string","field":"id"},{"type":"bytes","field":"b"},{"type":"int64","field":"c"}]},"payload":{"id":"x","b":"AA==","c":1}}"#;
        let cast = "class [B cannot be cast to class java.lang.Long ([B and java.lang.Long are in module java.base of loader 'bootstrap')";
        assert_eq!(ordered(bytes), Err(cast.into()));
        Ok(())
    }

    #[test]
    fn header_source_attributes_fail_like_java() -> Result<(), Box<dyn StdError>> {
        let headed = codec(HEADED)?;
        let cloud = Clouded { id: &["name"], ..clouded(codec(HEADED)?, true) };
        let checked = |source: &'static [u8]| {
            let (out, found) = found(&headed, &[("source", source), ("op", OP)])?;
            let meta = meta(&cloud, &out, &found)?;
            let header = meta.header.ok_or("none")?;
            header.source.0.iter().try_for_each(super::Entry::extended).map_err(|e| e.to_string())
        };
        assert_eq!(checked(SOURCE), Ok(()));
        let short = br#"{"schema":{"type":"struct","fields":[{"type":"string","field":"connector"},{"type":"string","field":"name"},{"type":"string","field":"db"},{"type":"int64","field":"ts_ms"},{"type":"int16","field":"x_y"}]},"payload":{"connector":"test","name":"n","db":"d","ts_ms":1,"x_y":3}}"#;
        let invalid = "Invalid Java object for schema with type INT32: class java.lang.Short for field: \"iodebeziumxy\"";
        assert_eq!(checked(short), Err(invalid.into()));
        let timed = br#"{"schema":{"type":"struct","fields":[{"type":"string","field":"connector"},{"type":"string","field":"name"},{"type":"string","field":"db"},{"type":"int64","field":"ts_ms"},{"type":"int64","name":"org.apache.kafka.connect.data.Timestamp","field":"t"}]},"payload":{"connector":"test","name":"n","db":"d","ts_ms":1,"t":5}}"#;
        let cast = "class java.util.Date cannot be cast to class java.lang.Long (java.util.Date and java.lang.Long are in module java.base of loader 'bootstrap')";
        assert_eq!(checked(timed), Err(cast.into()));
        Ok(())
    }
}
