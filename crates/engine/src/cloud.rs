use std::fmt::{self, Display, Formatter};
use std::io;
use std::ops::Range;

use arrayvec::ArrayVec;
use base64::display::Base64Display;
use base64::engine::general_purpose::STANDARD;
use chrono::{DateTime, Datelike, Timelike};
use rivule_core::{Form, Row, Schema, Source, Type, serialize_text};
use rivule_format::{CloudCodec, CloudData, CloudOrigin, extension_name, write_java, write_json};
use serde::de::{DeserializeSeed, IgnoredAny, Visitor};
use serde::ser::{Error as _, SerializeMap};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::value::RawValue;

use super::context::Stamp;
use super::edit::Edited;
use super::header::Plain;
use super::transaction::FIELDS;
use super::view::Extra;

pub struct Extension {
    field: Box<str>,
    name: Box<str>,
    text: bool,
}

pub struct Clouded {
    pub codec: CloudCodec,
    extensions: Option<Box<[Extension]>>,
    transaction: [Box<str>; 3],
}

impl Clouded {
    pub fn new<S: Source>(codec: CloudCodec, extensions: bool) -> Self {
        let named = |field: &str| {
            let mut name = String::new();
            extension_name(field, &mut name);
            name.into_boxed_str()
        };
        let extensions = extensions.then(|| {
            S::schema()
                .fields
                .iter()
                .flatten()
                .map(|field| Extension {
                    field: field.name.as_ref().into(),
                    name: named(&field.name),
                    text: field.schema.as_ref().r#type == Type::Int64,
                })
                .collect()
        });
        let transaction = FIELDS.map(|field| named(&format!("tx{field}")));
        Self { codec, extensions, transaction }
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

struct Field<'a, S>(&'a S, &'a str);

impl<S: Source> Display for Field<'_, S> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        self.0.write_field(self.1, "", &mut Values(f)).map_err(|_| fmt::Error)
    }
}

struct Id<'a, S>(&'a S);

impl<S: Source> Display for Id<'_, S> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        for (at, field) in S::CLOUD_ID.iter().enumerate() {
            let separator = if at == 0 { "" } else { ";" };
            write!(f, "{separator}{field}:{}", Field(self.0, field))?;
        }
        Ok(())
    }
}

struct Time<'a, S>(&'a S);

impl<S: Source> Display for Time<'_, S> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let mut digits = arrayvec::ArrayString::<24>::new();
        fmt::write(&mut digits, format_args!("{}", Field(self.0, "ts_ms")))?;
        let millis = digits.parse::<i64>().map_err(|_| fmt::Error)?;
        let time = DateTime::from_timestamp_millis(millis).ok_or(fmt::Error)?;
        let (date, clock) = (time.date_naive(), time.time());
        write!(
            f,
            "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}Z",
            date.year(),
            date.month(),
            date.day(),
            clock.hour(),
            clock.minute(),
            clock.second(),
            time.timestamp_subsec_millis()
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

struct Rows<'a, R> {
    before: Option<R>,
    after: Option<R>,
    form: Form,
    extra: Extra<'a>,
}

impl<R: Row> Serialize for Rows<'_, R> {
    fn serialize<Z: Serializer>(&self, serializer: Z) -> Result<Z::Ok, Z::Error> {
        let mut map = serializer.serialize_map(Some(2))?;
        let Extra { edits, cuts, .. } = self.extra;
        let raw = self.form == Form::String;
        let edited = |side| move |row| Plain(Edited { row, edits, raw, side, cuts }, self.form);
        map.serialize_entry("before", &self.before.map(edited(0)))?;
        map.serialize_entry("after", &self.after.map(edited(1)))?;
        map.end()
    }
}

#[derive(Serialize)]
struct Described<'a, T> {
    schema: &'a RawValue,
    payload: T,
}

const ENVELOPE: &str = "JsonConverter with schemas.enable requires \"schema\" and \"payload\" fields and may not contain additional fields. If you are trying to deserialize plain JSON data, set schemas.enable=false in your converter configuration.";
const TRACE_FROM_VALUE: &str = "Value for `traceparent` CloudEvents field currently can't be obtained from a record value and can only be obtained from a record header";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Enveloped<'a> {
    #[serde(rename = "schema")]
    _schema: IgnoredAny,
    #[serde(borrow)]
    payload: &'a RawValue,
}

struct Unescape<'v>(&'v mut Vec<u8>);

impl<'de> DeserializeSeed<'de> for Unescape<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_str(self)
    }
}

impl Visitor<'_> for Unescape<'_> {
    type Value = ();

    fn expecting(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("a string")
    }

    fn visit_str<E>(self, text: &str) -> Result<(), E> {
        self.0.extend_from_slice(text.as_bytes());
        Ok(())
    }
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

fn payload<'h>(
    name: &str,
    header: Option<&'h [u8]>,
) -> Result<Option<&'h RawValue>, rivule_format::Error> {
    let Some(bytes) = header else { return Ok(None) };
    serde_json::from_slice::<IgnoredAny>(bytes).map_err(|_| {
        failed("Converting byte[] to Kafka Connect data failed due to serialization error: ")
    })?;
    let Enveloped { payload, .. } = serde_json::from_slice(bytes).map_err(|_| failed(ENVELOPE))?;
    if payload.get() == "null" {
        return Ok(None);
    }
    if !payload.get().starts_with('"') {
        return Err(failed(format!("Header `{name}` is not a string")));
    }
    Ok(Some(payload))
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
    let raw = payload(name, header)?.ok_or_else(|| required(field))?;
    let start = out.len();
    Unescape(out).deserialize(&mut serde_json::Deserializer::from_str(raw.get()))?;
    Ok(start..out.len())
}

fn schema_name(
    codec: &CloudCodec,
    bytes: Option<&[u8]>,
    out: &mut Vec<u8>,
) -> Result<Option<Range<usize>>, rivule_format::Error> {
    if codec.metadata.name != CloudOrigin::Header {
        return Ok(None);
    }
    if bytes.is_none() {
        return Err(failed("Header `dataSchemaName` was not provided"));
    }
    let raw = payload("dataSchemaName", bytes)?;
    let CloudData::JsonSchema { text, name: Some(name) } = &codec.data else { return Ok(None) };
    let (text, start) = (text.get(), out.len());
    out.extend_from_slice(&text.as_bytes()[..name.start]);
    if let Some(raw) = raw {
        out.extend_from_slice(br#","name":"#);
        Rewrite(out).deserialize(&mut serde_json::Deserializer::from_str(raw.get()))?;
    }
    out.extend_from_slice(&text.as_bytes()[name.end..]);
    Ok(Some(start..out.len()))
}

#[derive(Default)]
pub struct Found {
    id: Option<Range<usize>>,
    kind: Option<Range<usize>>,
    trace: Option<Range<usize>>,
    schema: Option<Range<usize>>,
}

pub struct Meta<'a> {
    id: Option<&'a str>,
    kind: Option<&'a str>,
    trace: Option<&'a str>,
    schema: Option<&'a RawValue>,
}

impl Found {
    pub fn read<'h>(
        codec: &CloudCodec,
        header: impl Fn(&str) -> Option<&'h [u8]>,
        out: &mut Vec<u8>,
    ) -> Result<Self, rivule_format::Error> {
        let metadata = codec.metadata;
        let mut found = Self::default();
        let named = |origin, name, field, out: &mut Vec<u8>| match origin {
            CloudOrigin::Generate => Ok(None),
            CloudOrigin::Value => Err(required(field)),
            CloudOrigin::Header => text(name, field, header(name), false, out).map(Some),
        };
        let early = !matches!(codec.data, CloudData::JsonSchema { .. });
        if early {
            found.schema = schema_name(codec, header("dataSchemaName"), out)?;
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
            found.schema = schema_name(codec, header("dataSchemaName"), out)?;
        }
        Ok(found)
    }

    pub fn meta<'a>(&self, out: &'a [u8]) -> Result<Meta<'a>, rivule_format::Error> {
        let text = |range: &Option<Range<usize>>| {
            range
                .as_ref()
                .map(|range| str::from_utf8(&out[range.start..range.end]))
                .transpose()
                .map_err(|_| failed("a header is not UTF-8"))
        };
        let schema = text(&self.schema)?.map(serde_json::from_str).transpose()?;
        Ok(Meta { id: text(&self.id)?, kind: text(&self.kind)?, trace: text(&self.trace)?, schema })
    }
}

pub struct Data<'a, R> {
    rows: Rows<'a, R>,
    format: &'a CloudData,
    encoded: &'a [u8],
    schema: Option<&'a RawValue>,
}

impl<R: Row> Serialize for Data<'_, R> {
    fn serialize<Z: Serializer>(&self, serializer: Z) -> Result<Z::Ok, Z::Error> {
        match self.format {
            CloudData::Json => self.rows.serialize(serializer),
            CloudData::JsonSchema { text, .. } => {
                let schema = self.schema.unwrap_or(text);
                Described { schema, payload: &self.rows }.serialize(serializer)
            }
            CloudData::Avro(_) if self.rows.form == Form::Text => {
                serializer.collect_str(&Base64Display::new(self.encoded, &STANDARD))
            }
            CloudData::Avro(_) => serializer.serialize_bytes(self.encoded),
        }
    }
}

pub struct Event<'a, R, S> {
    pub cloud: &'a Clouded,
    pub before: Option<R>,
    pub after: Option<R>,
    pub stamp: &'a Stamp<S>,
    pub form: Form,
    pub extra: Extra<'a>,
    pub encoded: &'a [u8],
    pub meta: &'a Meta<'a>,
}

impl<'a, R: Row, S: Source> Event<'a, R, S> {
    pub fn encode_data(
        cloud: &Clouded,
        before: Option<R>,
        after: Option<R>,
        extra: Extra<'a>,
        out: &mut Vec<u8>,
    ) -> Result<(), rivule_format::Error> {
        out.clear();
        let CloudData::Avro(codec) = &cloud.codec.data else { return Ok(()) };
        codec.encode(|form| Rows { before, after, form, extra }, out)
    }
}

impl<R: Row, S: Source> Serialize for Event<'_, R, S> {
    fn serialize<Z: Serializer>(&self, serializer: Z) -> Result<Z::Ok, Z::Error> {
        let source = &self.stamp.source;
        let connector = &Field(source, "connector");
        let mut map = serializer.serialize_map(None)?;
        let meta = self.meta;
        match meta.id {
            Some(id) => map.serialize_entry("id", id)?,
            None => map.serialize_entry("id", &Texted(Id(source)))?,
        }
        let origin = format_args!("/debezium/{connector}/{}", Field(source, "name"));
        map.serialize_entry("source", &Texted(origin))?;
        map.serialize_entry("specversion", "1.0")?;
        let kind = format_args!("io.debezium.connector.{connector}.DataChangeEvent");
        match meta.kind {
            Some(kind) => map.serialize_entry("type", kind)?,
            None => map.serialize_entry("type", &Texted(kind))?,
        }
        map.serialize_entry("time", &Texted(Time(source)))?;
        map.serialize_entry("datacontenttype", self.cloud.codec.content_type)?;
        if let Some(schema) = &self.cloud.codec.data_schema {
            map.serialize_entry("dataschema", schema)?;
        }
        if let Some(trace) = meta.trace {
            map.serialize_entry("traceparent", trace)?;
        }
        if let Some(extensions) = &self.cloud.extensions {
            map.serialize_entry("iodebeziumop", &self.stamp.op)?;
            for Extension { field, name, text } in extensions {
                source.write_field(field, name, &mut Extended { map: &mut map, text: *text })?;
            }
            let block = self.stamp.transaction.as_ref();
            let [id, total, order] = &self.cloud.transaction;
            map.serialize_entry(&**id, &block.map(|block| block.id.as_str()))?;
            map.serialize_entry(&**total, &block.map(|block| Texted(block.total_order)))?;
            map.serialize_entry(&**order, &block.map(|block| Texted(block.data_collection_order)))?;
        }
        let rows =
            Rows { before: self.before, after: self.after, form: self.form, extra: self.extra };
        map.serialize_entry(
            "data",
            &Data {
                rows,
                format: &self.cloud.codec.data,
                encoded: self.encoded,
                schema: meta.schema,
            },
        )?;
        map.end()
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;

    use rivule_format::{CloudCodec, CloudData, CloudMetadata, CloudOrigin, Codec};
    use serde_json::value::RawValue;

    use super::Found;

    const SCHEMA: &str = r#"{"type":"struct","fields":[],"optional":false,"name":"io.debezium.connector.test.Data"}"#;
    const TRACE: &[u8] = br#"{"schema":{"type":"string","optional":false},"payload":"00-a-b-01"}"#;
    const NAME: &[u8] = br#"{"schema":{"type":"string","optional":false},"payload":"my.Data"}"#;

    fn codec(metadata: CloudMetadata) -> Result<CloudCodec, Box<dyn StdError>> {
        let at = SCHEMA.rfind(r#","name""#).ok_or("no name")?;
        Ok(CloudCodec {
            event: Codec::Json,
            data: CloudData::JsonSchema {
                text: RawValue::from_string(SCHEMA.into())?,
                name: Some(at..SCHEMA.len() - 1),
            },
            content_type: "application/json",
            data_schema: None,
            metadata,
        })
    }

    const GENERATED: CloudMetadata = CloudMetadata {
        id: CloudOrigin::Generate,
        kind: CloudOrigin::Generate,
        trace: None,
        name: CloudOrigin::Generate,
    };

    fn read(
        metadata: CloudMetadata,
        headers: &[(&str, &'static [u8])],
    ) -> Result<(Vec<u8>, Found), String> {
        let codec = codec(metadata).map_err(|error| error.to_string())?;
        let mut out = Vec::new();
        let header = |name: &str| {
            headers.iter().rev().find(|(key, _)| *key == name).map(|(_, value)| *value)
        };
        let found = Found::read(&codec, header, &mut out).map_err(|error| error.to_string())?;
        Ok((out, found))
    }

    #[test]
    fn header_sources_fill_the_metadata() -> Result<(), Box<dyn StdError>> {
        let metadata = CloudMetadata {
            id: CloudOrigin::Header,
            kind: CloudOrigin::Header,
            trace: Some(CloudOrigin::Header),
            name: CloudOrigin::Header,
        };
        let id = br#"{"schema":{"type":"string","optional":false},"payload":"a\"b"}"#;
        let headers =
            [("id", &id[..]), ("type", NAME), ("traceparent", TRACE), ("dataSchemaName", NAME)];
        let (out, found) = read(metadata, &headers)?;
        let meta = found.meta(&out)?;
        assert_eq!(
            (meta.id, meta.kind, meta.trace),
            (Some("a\"b"), Some("my.Data"), Some("00-a-b-01"))
        );
        let schema = meta.schema.ok_or("no schema")?.get();
        assert_eq!(schema, r#"{"type":"struct","fields":[],"optional":false,"name":"my.Data"}"#);
        let (out, found) = read(GENERATED, &[])?;
        let meta = found.meta(&out)?;
        assert!(meta.id.is_none() && meta.kind.is_none() && meta.trace.is_none());
        assert!(meta.schema.is_none());
        Ok(())
    }

    #[test]
    fn header_schema_names_are_written_again() -> Result<(), Box<dyn StdError>> {
        let metadata = CloudMetadata { name: CloudOrigin::Header, ..GENERATED };
        let name =
            br#"{"schema":{"type":"string","optional":false},"payload":"caf\u00e9\u001f\/"}"#;
        let (out, found) = read(metadata, &[("dataSchemaName", &name[..])])?;
        let schema = found.meta(&out)?.schema.ok_or("no schema")?.get().to_owned();
        assert!(schema.ends_with(r#""name":"café\u001F/"}"#), "{schema}");
        Ok(())
    }

    #[test]
    fn data_without_schema_reads_the_schema_name_first() -> Result<(), Box<dyn StdError>> {
        let metadata =
            CloudMetadata { id: CloudOrigin::Header, name: CloudOrigin::Header, ..GENERATED };
        let mut codec = codec(metadata)?;
        let header = |_: &str| None;
        let failure = |codec: &CloudCodec| {
            Found::read(codec, header, &mut Vec::new()).err().map(|error| error.to_string())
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
        let failure = |metadata, headers: &[(&str, &'static [u8])]| read(metadata, headers).err();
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
        assert_eq!(list.as_deref(), Some("Header `id` is not a string"));
        let value = CloudMetadata { kind: CloudOrigin::Value, ..GENERATED };
        let missing = "Invalid value: null used for required field: \"type\", schema type: STRING";
        assert_eq!(failure(value, &[]).as_deref(), Some(missing));
    }
}
