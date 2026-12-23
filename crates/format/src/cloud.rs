use rivule_core::{Adjustment, NameKind, Namer, Schema, Type};
use serde::Deserialize;
use serde_json::value::RawValue;

use std::borrow::Cow;

use super::Error;
use super::codec::{Codec, avro};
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
    registry: Option<(Registry, Box<str>)>,
    pub extensions: bool,
    adjustment: Adjustment,
    name: Option<Box<str>>,
}

#[derive(Debug)]
pub enum Data {
    Json,
    JsonSchema(Box<RawValue>),
    Avro(Codec),
}

#[derive(Debug)]
pub struct CloudCodec {
    pub event: Codec,
    pub data: Data,
    pub content_type: &'static str,
    pub data_schema: Option<Box<str>>,
}

fn flag(text: Option<&str>, default: bool, name: &str) -> Result<bool, Error> {
    match text.map(|text| text.trim().to_ascii_lowercase()) {
        None => Ok(default),
        Some(text) if text == "true" => Ok(true),
        Some(text) if text == "false" => Ok(false),
        Some(_) => Err(Error::CloudEvents(format!("{name} must be true or false").into())),
    }
}

fn metadata(text: &str, header_name: bool) -> Result<(), Error> {
    let mut parts = text.split(',').map(str::trim);
    let global = parts.next().unwrap_or_default().to_ascii_lowercase();
    match &*global {
        "value" => {}
        "header" => {
            return Err(Error::CloudEvents(
                "metadata.source with a header global source is not supported".into(),
            ));
        }
        other => {
            return Err(Error::CloudEvents(
                format!("Global metadata source can't be {}", other.to_ascii_uppercase()).into(),
            ));
        }
    }
    for part in parts {
        let mut pieces = part.split(':');
        let (field, source) =
            (pieces.next().unwrap_or_default(), pieces.next().unwrap_or_default());
        let source = source.trim().to_ascii_lowercase();
        if !matches!(&*source, "header" | "generate") {
            let shown = if matches!(&*source, "value") {
                "Field metadata source can't be VALUE".into()
            } else {
                format!("Field source `{source}` is not valid")
            };
            return Err(Error::CloudEvents(shown.into()));
        }
        let header = source == "header";
        match field {
            "id" | "type" if header => {
                return Err(Error::CloudEvents(
                    format!("metadata.source {field}:header is not supported").into(),
                ));
            }
            "dataSchemaName" if header && header_name => {
                return Err(Error::CloudEvents("dataSchemaName:header is not supported".into()));
            }
            "id" | "type" | "traceparent" | "dataSchemaName" => {}
            other => {
                return Err(Error::CloudEvents(
                    format!("Field `{other}` is not allowed to set custom source").into(),
                ));
            }
        }
    }
    Ok(())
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
        if tracing {
            return Err(Error::CloudEvents(
                "opentelemetry.tracing.attributes.enable is not supported".into(),
            ));
        }
        let header_name =
            flag(settings.header_name.as_deref(), false, "schema.data.name.source.header.enable")?;
        metadata(settings.metadata.as_deref().unwrap_or(DEFAULT_METADATA), header_name)?;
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
        Ok(Self {
            serializer,
            data,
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
        })
    }
}

pub fn extension_name(field: &str, out: &mut String) {
    out.push_str("iodebezium");
    out.extend(field.chars().filter(char::is_ascii_alphanumeric));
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
    pub row: &'a Schema<'a>,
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
    pub const fn content_type(&self) -> &'static str {
        match self.data {
            Serializer::Json => "application/json",
            Serializer::Avro => "application/avro",
        }
    }

    fn data_schema<'a>(shape: &Shape<'a>) -> Schema<'a> {
        named(format!("io.debezium.connector.{}.Data", shape.connector))
            .field("before", shape.row)
            .field("after", shape.row)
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
                let mut label = String::new();
                extension_name(&name, &mut label);
                schema = schema.field(label, extension(field.schema.as_ref(), optional)?);
            }
        }
        Ok(schema.field("data", Schema::from(Type::Bytes)))
    }

    pub async fn codec(&self, topic: &str, shape: &Shape<'_>) -> Result<CloudCodec, Error> {
        let data_schema = Self::data_schema(shape);
        let (data, id) = match (self.data, &self.registry) {
            (Serializer::Json, _) if self.json_schemas => {
                let text = super::text::json_text(&data_schema)?;
                (Data::JsonSchema(RawValue::from_string(text)?), None)
            }
            (Serializer::Json, _) => (Data::Json, None),
            (Serializer::Avro, Some((registry, _))) => {
                let subject = format!("{topic}{DATA_SUFFIX}");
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
            (Serializer::Json, _) => Codec::Json,
            (Serializer::Avro, Some((registry, _))) => {
                avro(registry, topic, Role::Value, &self.event_schema(shape)?).await?.0
            }
            (Serializer::Avro, None) => return Err(Error::NoRegistry("cloudevents")),
        };
        Ok(CloudCodec { event, data, content_type: self.content_type(), data_schema })
    }
}
