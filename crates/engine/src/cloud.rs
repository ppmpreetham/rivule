use std::fmt::{self, Display, Formatter};
use std::io;

use arrayvec::ArrayVec;
use base64::display::Base64Display;
use base64::engine::general_purpose::STANDARD;
use chrono::{DateTime, Datelike, Timelike};
use rivule_core::{Form, Row, Schema, Source, Type, serialize_text};
use rivule_format::{CloudCodec, CloudData, extension_name, write_java};
use serde::ser::{Error as _, SerializeMap};
use serde::{Serialize, Serializer};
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

pub struct Data<'a, R> {
    rows: Rows<'a, R>,
    format: &'a CloudData,
    encoded: &'a [u8],
}

impl<R: Row> Serialize for Data<'_, R> {
    fn serialize<Z: Serializer>(&self, serializer: Z) -> Result<Z::Ok, Z::Error> {
        match self.format {
            CloudData::Json => self.rows.serialize(serializer),
            CloudData::JsonSchema(schema) => {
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
        map.serialize_entry("id", &Texted(Id(source)))?;
        let origin = format_args!("/debezium/{connector}/{}", Field(source, "name"));
        map.serialize_entry("source", &Texted(origin))?;
        map.serialize_entry("specversion", "1.0")?;
        let kind = format_args!("io.debezium.connector.{connector}.DataChangeEvent");
        map.serialize_entry("type", &Texted(kind))?;
        map.serialize_entry("time", &Texted(Time(source)))?;
        map.serialize_entry("datacontenttype", self.cloud.codec.content_type)?;
        if let Some(schema) = &self.cloud.codec.data_schema {
            map.serialize_entry("dataschema", schema)?;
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
            &Data { rows, format: &self.cloud.codec.data, encoded: self.encoded },
        )?;
        map.end()
    }
}
