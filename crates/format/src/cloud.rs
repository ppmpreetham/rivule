use rivule_config::{java_split, java_trim};
use rivule_core::{Adjustment, JsonOptions, NameKind, Namer, Schema, Type};
use serde::Deserialize;
use serde_json::value::RawValue;

use std::borrow::Cow;
use std::ops::Range;

use super::Error;
use super::avro::{ANONYMOUS, schema_text};
use super::codec::{Codec, avro, json_options, registered};
use super::registry::{Registry, Role};

const DEFAULT_METADATA: &str =
    "value,id:generate,type:generate,traceparent:header,dataSchemaName:generate";
const DATA_SUFFIX: &str = "-data";
const SCHEMA_PATH: &str = "/schemas/ids/";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Serializer {
    Json,
    Avro,
}

#[derive(Debug, Default)]
pub struct CloudSettings {
    pub json_decimals: Option<Box<str>>,
    pub json_replaces_null: Option<Box<str>>,
    pub serializer: Option<Serializer>,
    pub data: Option<Serializer>,
    pub json_schemas: Option<Box<str>>,
    pub registry: Option<Box<str>>,
    pub extensions: Option<Box<str>>,
    pub tracing: Option<Box<str>>,
    pub adjustment: Option<Box<str>>,
    pub name: Option<Box<str>>,
    pub header_name: Option<Box<str>>,
    pub metadata: Option<Box<str>>,
    pub apicurio_url: Option<Box<str>>,
}

#[derive(Debug)]
pub struct Cloud {
    serializer: Serializer,
    data: Serializer,
    json_schemas: bool,
    json: JsonOptions,
    registry: Option<(Registry, Box<str>)>,
    pub extensions: bool,
    adjustment: Adjustment,
    name: Option<Box<str>>,
    metadata: Metadata,
}

#[derive(Debug)]
pub enum Data {
    Json,
    JsonSchema { text: Box<RawValue>, name: Option<Range<usize>> },
    Avro(Codec),
    Named { template: Box<str>, subject: Box<str> },
}

#[derive(Debug)]
pub struct CloudCodec {
    pub event: Codec,
    pub data: Data,
    pub content_type: &'static str,
    pub data_schema: Option<Box<str>>,
    pub metadata: Metadata,
}

fn flag(text: Option<&str>, default: bool, name: &str) -> Result<bool, Error> {
    match text.map(|text| text.trim().to_ascii_lowercase()) {
        None => Ok(default),
        Some(text) if text == "true" => Ok(true),
        Some(text) if text == "false" => Ok(false),
        Some(_) => Err(Error::CloudEvents(format!("{name} must be true or false").into())),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Origin {
    Value,
    Header,
    Generate,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Metadata {
    pub global: Origin,
    pub id: Origin,
    pub kind: Origin,
    pub trace: Option<Origin>,
    pub name: Origin,
}

impl Origin {
    fn parse(text: &str) -> Option<Self> {
        match &*text.trim().to_ascii_lowercase() {
            "value" => Some(Self::Value),
            "header" => Some(Self::Header),
            "generate" => Some(Self::Generate),
            _ => None,
        }
    }

    const fn upper(self) -> &'static str {
        match self {
            Self::Value => "VALUE",
            Self::Header => "HEADER",
            Self::Generate => "GENERATE",
        }
    }
}

fn metadata(text: &str, tracing: bool, header_name: bool) -> Result<Metadata, Error> {
    let fail = |text: String| Err(Error::CloudEvents(text.into()));
    let trimmed = java_trim(text);
    if trimmed.is_empty() {
        return fail("Index 0 out of bounds for length 0".into());
    }
    let mut parts = trimmed.split(',').map(java_trim);
    let global = parts.next().unwrap_or_default();
    let global = match Origin::parse(global) {
        Some(origin @ (Origin::Value | Origin::Header)) => origin,
        Some(other) => return fail(format!("Global metadata source can't be {}", other.upper())),
        None => {
            return fail(format!(
                "Global metadata source can't be {}",
                global.to_ascii_uppercase()
            ));
        }
    };
    let mut custom = [None; 4];
    for part in parts {
        let mut pieces = java_split(part, ':');
        let (Some(field), Some(source)) = (pieces.next(), pieces.next()) else {
            let count = java_split(part, ':').count();
            return fail(format!("Index {count} out of bounds for length {count}"));
        };
        let origin = match Origin::parse(source) {
            None => return fail(format!("Field source `{source}` is not valid")),
            Some(Origin::Value) => return fail("Field metadata source can't be VALUE".into()),
            Some(origin) => origin,
        };
        let at = match field {
            "id" => 0,
            "type" => 1,
            "traceparent" => 2,
            "dataSchemaName" => 3,
            other => return fail(format!("Field `{other}` is not allowed to set custom source")),
        };
        custom[at] = Some(origin);
    }
    let [id, kind, trace, name] = custom.map(|origin| origin.unwrap_or(global));
    let trace = tracing.then_some(trace);
    let name = if name == Origin::Header && !header_name { Origin::Generate } else { name };
    Ok(Metadata { global, id, kind, trace, name })
}

impl Cloud {
    pub fn new(settings: CloudSettings, apicurio: Option<Registry>) -> Result<Self, Error> {
        let serializer = settings.serializer.unwrap_or(Serializer::Json);
        let data = settings.data.unwrap_or(Serializer::Json);
        if serializer == Serializer::Avro && data == Serializer::Json {
            return Err(Error::CloudEvents(
                "Cannot use 'application/json' data content type within Avro events".into(),
            ));
        }
        let tracing =
            flag(settings.tracing.as_deref(), false, "opentelemetry.tracing.attributes.enable")?;
        let header_name =
            flag(settings.header_name.as_deref(), false, "schema.data.name.source.header.enable")?;
        let metadata = metadata(
            settings.metadata.as_deref().unwrap_or(DEFAULT_METADATA),
            tracing,
            header_name,
        )?;
        let avro = serializer == Serializer::Avro || data == Serializer::Avro;
        let registry = match (apicurio, settings.registry) {
            (Some(registry), _) if avro => {
                let url = settings.apicurio_url.unwrap_or_default();
                Some((registry, url.trim_end_matches(',').into()))
            }
            (None, Some(url)) if avro => {
                Some((Registry::new(&url), url.trim_end_matches(',').into()))
            }
            (None, None) if avro => {
                return Err(Error::CloudEvents("Need URL(s) for schema registry instances for CloudEvents when using Apache Avro".into()));
            }
            _ => None,
        };
        let adjustment =
            match settings.adjustment.as_deref().map(|mode| mode.trim().to_ascii_lowercase()) {
                None => Adjustment::Avro,
                Some(mode) if mode == "avro" => Adjustment::Avro,
                Some(mode) if mode == "avro_unicode" => Adjustment::AvroUnicode,
                Some(mode) if mode == "none" => Adjustment::None,
                Some(_) => {
                    return Err(Error::CloudEvents(
                        "schema.name.adjustment.mode is not valid".into(),
                    ));
                }
            };
        let json = match (serializer, data) {
            (Serializer::Avro, Serializer::Avro) => JsonOptions::KAFKA,
            _ => json_options(
                settings.json_decimals.as_deref(),
                settings.json_replaces_null.as_deref(),
            )?,
        };
        Ok(Self {
            serializer,
            data,
            json,
            json_schemas: match data {
                Serializer::Avro => true,
                Serializer::Json => {
                    flag(settings.json_schemas.as_deref(), true, "json.schemas.enable")?
                }
            },
            registry,
            extensions: flag(settings.extensions.as_deref(), true, "extension.attributes.enable")?,
            adjustment,
            name: settings.name,
            metadata,
        })
    }
}

pub fn extension_name(field: &str) -> impl Iterator<Item = char> + '_ {
    "iodebezium".chars().chain(field.chars().filter(char::is_ascii_alphanumeric))
}

fn extension(schema: &Schema<'_>, always_optional: bool) -> Result<Schema<'static>, Error> {
    let base = match schema.r#type {
        Type::Boolean => Type::Boolean,
        Type::Int8 | Type::Int16 | Type::Int32 => Type::Int32,
        Type::String | Type::Int64 => Type::String,
        other => {
            return Err(Error::CloudEvents(
                format!("Source field of type {other:?} cannot be converted into CloudEvents extension attribute.").into(),
            ));
        }
    };
    let extension = Schema::from(base);
    Ok(if always_optional || schema.optional { extension.optional() } else { extension })
}

pub struct Shape<'a> {
    pub connector: &'a str,
    pub server: &'a str,
    pub database: &'a str,
    pub source: &'a Schema<'a>,
    pub transaction: &'a Schema<'a>,
    pub value: &'a Schema<'a>,
}

fn named<'a>(name: impl Into<Cow<'a, str>>) -> Schema<'a> {
    Schema { name: Some(name.into()), ..Type::Struct.into() }
}

impl Cloud {
    #[must_use]
    pub const fn is_json(&self) -> bool {
        matches!(self.serializer, Serializer::Json)
    }

    #[must_use]
    pub const fn names_events(&self) -> bool {
        self.name.is_some()
    }

    #[must_use]
    pub const fn headed(&self) -> bool {
        matches!(self.metadata.global, Origin::Header)
    }

    #[must_use]
    pub const fn content_type(&self) -> &'static str {
        match self.data {
            Serializer::Json => "application/json",
            Serializer::Avro => "application/avro",
        }
    }

    fn data_schema<'a>(&self, shape: &Shape<'a>) -> Result<Schema<'a>, Error> {
        let data = named(format!("io.debezium.connector.{}.Data", shape.connector));
        let mut fields = shape.value.fields.iter().flatten();
        if self.metadata.global == Origin::Header {
            return Ok(fields.fold(data, |data, field| {
                data.field(Cow::Borrowed(&*field.name), field.schema.as_ref())
            }));
        }
        ["before", "after"].into_iter().try_fold(data, |data, side| {
            let field = fields.find(|field| field.name == side);
            let field = field.ok_or(Error::CloudEvents("the value is not an envelope".into()))?;
            Ok(data.field(side, field.schema.as_ref()))
        })
    }

    fn event_schema(&self, shape: &Shape<'_>) -> Result<Schema<'static>, Error> {
        let name = match &self.name {
            Some(name) => name.to_string(),
            None => format!("{}.{}.CloudEvents.Envelope", shape.server, shape.database),
        };
        let name = match self.adjustment {
            Adjustment::None => name,
            adjustment => Namer { adjustment, kind: NameKind::Schema }.adjust(&name).into_owned(),
        };
        let text = || Schema::from(Type::String);
        let mut schema = named(name)
            .field("id", text())
            .field("source", text())
            .field("specversion", text())
            .field("type", text())
            .field("time", text())
            .field("datacontenttype", text())
            .field("dataschema", text());
        if self.metadata.trace.is_some() {
            schema = schema.field("traceparent", text());
        }
        if self.extensions {
            schema = schema.field("iodebeziumop", text());
            let sources = shape
                .source
                .fields
                .iter()
                .flatten()
                .map(|field| (Cow::Borrowed(&*field.name), field, false));
            let transaction = shape.transaction.fields.iter().flatten();
            let transaction =
                transaction.map(|field| (Cow::Owned(format!("tx{}", field.name)), field, true));
            for (name, field, optional) in sources.chain(transaction) {
                let label = extension_name(&name).collect::<String>();
                schema = schema.field(label, extension(field.schema.as_ref(), optional)?);
            }
        }
        Ok(schema.field("data", Schema::from(Type::Bytes)))
    }

    pub async fn codec(&self, topic: &str, shape: &Shape<'_>) -> Result<CloudCodec, Error> {
        let data_schema = self.data_schema(shape)?;
        let subject = match self.serializer {
            Serializer::Json => Cow::Borrowed(topic),
            Serializer::Avro => Cow::Owned(format!("{topic}{DATA_SUFFIX}")),
        };
        let (data, id) = match (self.data, &self.registry) {
            (Serializer::Json, _) if self.json_schemas => {
                let text = super::text::json_text(
                    &data_schema.shown(self.json.decimals),
                    super::text::NESTING,
                )?;
                let name = match self.metadata.name {
                    Origin::Header => {
                        let named = data_schema.name.as_deref().unwrap_or_default();
                        let needle = format!(
                            r#","name":{}"#,
                            super::text::json_text(&named, super::text::NESTING)?
                        );
                        let at = text
                            .rfind(&needle)
                            .ok_or(Error::CloudEvents("no data schema name".into()))?;
                        Some(at..at + needle.len())
                    }
                    Origin::Value | Origin::Generate => None,
                };
                (Data::JsonSchema { text: RawValue::from_string(text)?, name }, None)
            }
            (Serializer::Json, _) => (Data::Json, None),
            (Serializer::Avro, Some(_)) if self.metadata.name == Origin::Header => {
                let template = schema_text(&data_schema)?.into();
                (Data::Named { template, subject: subject.into() }, None)
            }
            (Serializer::Avro, Some((registry, _))) => {
                let (codec, id) = avro(registry, &subject, Role::Value, &data_schema).await?;
                (Data::Avro(codec), Some(id))
            }
            (Serializer::Avro, None) => return Err(Error::NoRegistry("cloudevents")),
        };
        let data_schema = match (id, &self.registry) {
            (Some(id), Some((_, url))) => Some(format!("{url}{SCHEMA_PATH}{id}").into()),
            _ => None,
        };
        let event = match (self.serializer, &self.registry) {
            (Serializer::Json, _) => Codec::Json(self.json),
            (Serializer::Avro, Some((registry, _))) => {
                avro(registry, topic, Role::Value, &self.event_schema(shape)?).await?.0
            }
            (Serializer::Avro, None) => return Err(Error::NoRegistry("cloudevents")),
        };
        let metadata = self.metadata;
        Ok(CloudCodec { event, data, content_type: self.content_type(), data_schema, metadata })
    }

    pub async fn named(&self, data: &Data, name: Option<&str>) -> Result<(Codec, Box<str>), Error> {
        let (Data::Named { template, subject }, Some((registry, url))) = (data, &self.registry)
        else {
            return Err(Error::NoRegistry("cloudevents"));
        };
        let text = renamed(template, name)?;
        let (codec, id) = registered(registry, subject, Role::Value, &text).await?;
        Ok((codec, format!("{url}{SCHEMA_PATH}{id}").into()))
    }
}

fn renamed(template: &str, name: Option<&str>) -> Result<String, Error> {
    let mut schema = serde_json::from_str::<serde_json::Value>(template)?;
    if let Some(map) = schema.as_object_mut() {
        let full = name.unwrap_or(ANONYMOUS);
        let (namespace, short) = full.rsplit_once('.').unwrap_or(("", full));
        map.insert("name".into(), short.into());
        match namespace {
            "" => map.shift_remove("namespace"),
            namespace => map.insert("namespace".into(), namespace.into()),
        };
        match name {
            Some(name) => map.insert("connect.name".into(), name.into()),
            None => map.shift_remove("connect.name"),
        };
    }
    Ok(schema.to_string())
}

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;
    use std::net::TcpListener;
    use std::thread;

    use rivule_core::{Schema, Type};

    use super::{
        Cloud, CloudSettings, Data, Error, Metadata, Origin, Serializer, Shape, metadata, renamed,
    };
    use crate::registry::tests::serve;

    fn parsed(text: &str, tracing: bool, header_name: bool) -> Result<Metadata, Box<str>> {
        metadata(text, tracing, header_name).map_err(|error| match error {
            Error::CloudEvents(text) => text,
            other => other.to_string().into(),
        })
    }

    #[test]
    fn metadata_sources_follow_java() {
        let default = "value,id:generate,type:generate,traceparent:header,dataSchemaName:generate";
        let generated = Metadata {
            global: Origin::Value,
            id: Origin::Generate,
            kind: Origin::Generate,
            trace: None,
            name: Origin::Generate,
        };
        assert_eq!(parsed(default, false, false), Ok(generated));
        let traced = Metadata { trace: Some(Origin::Header), ..generated };
        assert_eq!(parsed(default, true, false), Ok(traced));
        let plain = Metadata {
            global: Origin::Value,
            id: Origin::Value,
            kind: Origin::Header,
            trace: Some(Origin::Value),
            name: Origin::Generate,
        };
        assert_eq!(parsed("value,type:header,dataSchemaName:header", true, false), Ok(plain));
        let named = Metadata { name: Origin::Header, ..plain };
        assert_eq!(parsed("value,type:header,dataSchemaName:header", true, true), Ok(named));
        let headed = Metadata {
            global: Origin::Header,
            id: Origin::Header,
            kind: Origin::Header,
            trace: None,
            name: Origin::Generate,
        };
        assert_eq!(parsed(" Header ", false, false), Ok(headed));
        let traced = Metadata { trace: Some(Origin::Header), name: Origin::Header, ..headed };
        assert_eq!(parsed("header", true, true), Ok(traced));
        let generated = Metadata { id: Origin::Generate, ..headed };
        assert_eq!(parsed("header,id:generate", false, false), Ok(generated));
        for (text, error) in [
            ("generate", "Global metadata source can't be GENERATE"),
            ("value,id:value", "Field metadata source can't be VALUE"),
            ("value,id:other", "Field source `other` is not valid"),
            ("value,time:header", "Field `time` is not allowed to set custom source"),
            (" ", "Index 0 out of bounds for length 0"),
            ("value,id", "Index 1 out of bounds for length 1"),
            ("value,id:", "Index 1 out of bounds for length 1"),
            ("value, ,id:header", "Index 1 out of bounds for length 1"),
            ("value,:", "Index 0 out of bounds for length 0"),
            ("value,id:header:x,type:bad", "Field source `bad` is not valid"),
        ] {
            assert_eq!(parsed(text, false, false), Err(error.into()));
        }
    }

    #[test]
    fn header_names_rename_the_avro_data_record() -> Result<(), Error> {
        let template = r#"{"type":"record","name":"Data","namespace":"io.debezium.connector.postgresql","fields":[],"connect.name":"io.debezium.connector.postgresql.Data"}"#;
        assert_eq!(
            renamed(template, Some("my.app.Order"))?,
            r#"{"type":"record","name":"Order","namespace":"my.app","fields":[],"connect.name":"my.app.Order"}"#
        );
        assert_eq!(
            renamed(template, Some("Order"))?,
            r#"{"type":"record","name":"Order","fields":[],"connect.name":"Order"}"#
        );
        assert_eq!(
            renamed(template, None)?,
            r#"{"type":"record","name":"ConnectDefault","namespace":"io.confluent.connect.avro","fields":[]}"#
        );
        Ok(())
    }

    #[tokio::test]
    async fn header_names_register_one_avro_data_schema_each() -> Result<(), Box<dyn StdError>> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let url = format!("http://{}", listener.local_addr()?);
        let server = thread::spawn(move || serve(&listener, &[r#"{"id":42}"#]));
        let settings = CloudSettings {
            data: Some(Serializer::Avro),
            registry: Some(url.as_str().into()),
            metadata: Some("header,id:generate,type:generate".into()),
            header_name: Some("true".into()),
            ..CloudSettings::default()
        };
        let cloud = Cloud::new(settings, None)?;
        let row = Schema::logical(Type::Struct, "t.Value").field("id", Schema::from(Type::Int32));
        let value = Schema::logical(Type::Struct, "t.Value").field("id", &row);
        let source = Schema::logical(Type::Struct, "io.debezium.connector.test.Source");
        let transaction = Schema::from(Type::Struct).optional();
        let shape = Shape {
            connector: "test",
            server: "s",
            database: "d",
            source: &source,
            transaction: &transaction,
            value: &value,
        };
        let codec = cloud.codec("t", &shape).await?;
        let Data::Named { template, subject } = &codec.data else { return Err("not named".into()) };
        assert!(codec.data_schema.is_none());
        assert_eq!(&**subject, "t");
        assert!(template.contains(r#""name":"Data","namespace":"io.debezium.connector.test""#));
        let (_, schema) = cloud.named(&codec.data, Some("my.Order")).await?;
        assert_eq!(&*schema, format!("{url}/schemas/ids/42"));
        let seen = server.join().map_err(|_| "server panicked")??;
        assert!(seen[0].starts_with("POST /subjects/t-value/versions"), "{}", seen[0]);
        assert!(seen[0].contains(r#"\"name\":\"Order\",\"namespace\":\"my\""#), "{}", seen[0]);
        Ok(())
    }

    #[tokio::test]
    async fn json_events_register_avro_data_under_the_topic() -> Result<(), Box<dyn StdError>> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let url = format!("http://{}", listener.local_addr()?);
        let server = thread::spawn(move || serve(&listener, &[r#"{"id":42}"#]));
        let settings = CloudSettings {
            data: Some(Serializer::Avro),
            registry: Some(url.as_str().into()),
            ..CloudSettings::default()
        };
        let cloud = Cloud::new(settings, None)?;
        let row = Schema::logical(Type::Struct, "t.Value").field("id", Schema::from(Type::Int32));
        let value = Schema::logical(Type::Struct, "t.Envelope")
            .field("before", row.optional())
            .field("after", Schema::logical(Type::Struct, "t.Value").optional());
        let source = Schema::logical(Type::Struct, "io.debezium.connector.test.Source");
        let transaction = Schema::from(Type::Struct).optional();
        let shape = Shape {
            connector: "test",
            server: "s",
            database: "d",
            source: &source,
            transaction: &transaction,
            value: &value,
        };
        let codec = cloud.codec("t", &shape).await?;
        assert!(matches!(codec.data, Data::Avro(_)));
        assert_eq!(codec.data_schema.as_deref(), Some(format!("{url}/schemas/ids/42").as_str()));
        let seen = server.join().map_err(|_| "server panicked")??;
        assert!(seen[0].starts_with("POST /subjects/t-value/versions"), "{}", seen[0]);
        Ok(())
    }
}
