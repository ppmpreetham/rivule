use std::io::Write;

use rivule_config::flag;
use rivule_core::{Form, Schema, Type};
use serde::{Deserialize, Serialize};
use serde_avro_fast::ser::SerializerConfig;

use super::avro::Names;
use super::proto::Root;
use super::protobuf;
use super::registry::{Registry, Role};
use super::text;
use super::{DECIMAL, Error};

const DECIMAL_TAG: &str = r#""logicalType":"decimal","#;
const MAGIC: u8 = 0;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Encoding {
    #[default]
    #[serde(alias = "jsonbytearray")]
    Json,
    SimpleString,
    Binary,
    Avro,
    Protobuf,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    #[serde(default, rename = "")]
    encoding: Encoding,
    #[serde(rename = ".schemas.enable", default = "enabled", deserialize_with = "flag")]
    schemas: bool,
    #[serde(rename = ".schema.registry.url")]
    registry: Option<String>,
    #[serde(rename = ".delegate.converter.type")]
    delegate: Option<String>,
    #[serde(
        rename = ".delegate.converter.type.schemas.enable",
        default = "enabled",
        deserialize_with = "flag"
    )]
    delegate_schemas: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Plain {
    Json { schemas: bool },
    Text,
}

#[derive(Debug)]
pub enum Format {
    Plain(Plain),
    Binary(Option<Plain>),
    Avro(Registry),
    Protobuf(Registry),
}

#[derive(Debug)]
pub enum Codec {
    Json,
    JsonSchema(Box<str>),
    Text,
    Raw,
    Avro { id: u32, schema: Box<serde_avro_fast::Schema> },
    Protobuf { id: u32, root: Root },
}

const fn enabled() -> bool {
    true
}

impl Settings {
    fn delegate(&self) -> Result<Option<Plain>, Error> {
        Ok(match self.delegate.as_deref() {
            None => None,
            Some("org.apache.kafka.connect.json.JsonConverter") => {
                Some(Plain::Json { schemas: self.delegate_schemas })
            }
            Some("org.apache.kafka.connect.storage.StringConverter") => Some(Plain::Text),
            Some(other) => return Err(Error::Delegate(other.into())),
        })
    }
}

impl TryFrom<Settings> for Format {
    type Error = Error;

    fn try_from(settings: Settings) -> Result<Self, Error> {
        let registry = |name| {
            let url = settings.registry.as_deref().ok_or(Error::NoRegistry(name))?;
            Ok::<_, Error>(Registry::new(url))
        };
        Ok(match settings.encoding {
            Encoding::Json => Self::Plain(Plain::Json { schemas: settings.schemas }),
            Encoding::SimpleString => Self::Plain(Plain::Text),
            Encoding::Binary => Self::Binary(settings.delegate()?),
            Encoding::Avro => Self::Avro(registry("avro")?),
            Encoding::Protobuf => Self::Protobuf(registry("protobuf")?),
        })
    }
}

impl Plain {
    fn codec(self, schema: &Schema<'_>) -> Result<Codec, Error> {
        Ok(match self {
            Self::Text => {
                text::check(schema)?;
                Codec::Text
            }
            Self::Json { schemas: false } => Codec::Json,
            Self::Json { schemas: true } => {
                let schema = serde_json::to_string(schema)?;
                Codec::JsonSchema(format!(r#"{{"schema":{schema},"payload":"#).into())
            }
        })
    }
}

impl Format {
    #[must_use]
    pub const fn depends_on_schema(&self) -> bool {
        !matches!(self, Self::Plain(Plain::Json { schemas: false }))
    }

    #[must_use]
    pub const fn writes_null(&self) -> bool {
        matches!(self, Self::Plain(Plain::Json { .. }) | Self::Binary(Some(Plain::Json { .. })))
    }

    pub async fn codec(
        &self,
        topic: &str,
        role: Role,
        schema: &Schema<'_>,
    ) -> Result<Codec, Error> {
        match self {
            Self::Plain(plain) => plain.codec(schema),
            Self::Binary(_)
                if schema.r#type == Type::Bytes && schema.name.as_deref() != Some(DECIMAL) =>
            {
                Ok(Codec::Raw)
            }
            Self::Binary(delegate) => delegate.ok_or(Error::NoDelegate)?.codec(schema),
            Self::Avro(registry) => {
                let text = Names::default().convert(schema).to_string();
                let id = registry.register(topic, role, "AVRO", &text).await?;
                let physical = text.replace(DECIMAL_TAG, "");
                Ok(Codec::Avro { id, schema: Box::new(physical.parse()?) })
            }
            Self::Protobuf(registry) => {
                let root = Root::try_from(schema)?;
                let text = root.to_string();
                let id = registry.register(topic, role, "PROTOBUF", &text).await?;
                Ok(Codec::Protobuf { id, root })
            }
        }
    }
}

impl Codec {
    #[must_use]
    pub const fn writes_null(&self) -> bool {
        matches!(self, Self::Json | Self::JsonSchema(_))
    }

    pub fn encode<T: Serialize>(
        &self,
        view: impl FnOnce(Form) -> T,
        out: &mut Vec<u8>,
    ) -> Result<(), Error> {
        let value = &view(match self {
            Self::Json | Self::JsonSchema(_) | Self::Text => Form::Text,
            Self::Raw | Self::Avro { .. } | Self::Protobuf { .. } => Form::Binary,
        });
        match self {
            Self::Json => serde_json::to_writer(out, value)?,
            Self::JsonSchema(prefix) => {
                out.extend_from_slice(prefix.as_bytes());
                serde_json::to_writer(&mut *out, value)?;
                out.push(b'}');
            }
            Self::Text => text::encode(value, out)?,
            Self::Raw => protobuf::raw(value, out)?,
            Self::Avro { id, schema } => {
                frame(out, *id);
                let mut config = SerializerConfig::new(schema);
                serde_avro_fast::to_datum(
                    value,
                    out.by_ref(),
                    config.allow_slow_sequence_to_bytes(),
                )?;
            }
            Self::Protobuf { id, root } => {
                frame(out, *id);
                protobuf::encode(root, value, out)?;
            }
        }
        Ok(())
    }
}

fn frame(out: &mut Vec<u8>, id: u32) {
    out.push(MAGIC);
    out.extend_from_slice(&id.to_be_bytes());
}

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;

    use allocation_counter::measure;
    use rivule_core::{Schema, Type};
    use serde::Serialize;

    use super::{Codec, Names, Root};

    #[derive(Serialize)]
    struct Event {
        id: i64,
        text: Option<&'static str>,
        tags: [&'static str; 2],
        raw: &'static [u8],
    }

    const EVENT: Event = Event { id: 300, text: Some("abc"), tags: ["x", "y"], raw: &[1, 2] };

    fn schema() -> Schema<'static> {
        Schema::logical(Type::Struct, "a.Event")
            .field("id", Schema::from(Type::Int64))
            .field("text", Schema::from(Type::String).optional())
            .field("tags", Schema::array(Type::String.into()))
            .field("raw", Schema::from(Type::Bytes))
    }

    fn check(codec: &Codec, expected: &[u8]) -> Result<(), Box<dyn StdError>> {
        let mut out = Vec::with_capacity(256);
        let mut result = Ok(());
        let heap = measure(|| result = codec.encode(|_| EVENT, &mut out));
        result?;
        assert_eq!((out.as_slice(), heap.count_total), (expected, 0));
        Ok(())
    }

    #[test]
    fn avro_follows_the_specification_without_heap() -> Result<(), Box<dyn StdError>> {
        let text = Names::default().convert(&schema()).to_string();
        let codec = Codec::Avro { id: 5, schema: Box::new(text.parse()?) };
        check(&codec, b"\0\0\0\0\x05\xd8\x04\x02\x06abc\x04\x02x\x02y\0\x04\x01\x02")
    }

    #[test]
    fn protobuf_follows_the_specification_without_heap() -> Result<(), Box<dyn StdError>> {
        let codec = Codec::Protobuf { id: 5, root: Root::try_from(&schema())? };
        check(&codec, b"\0\0\0\0\x05\0\x08\xac\x02\x12\x03abc\x1a\x01x\x1a\x01y\x22\x02\x01\x02")
    }

    #[test]
    fn protobuf_wraps_bare_values() -> Result<(), Box<dyn StdError>> {
        let codec = Codec::Protobuf { id: 5, root: Root::try_from(&Schema::from(Type::String))? };
        let mut out = Vec::new();
        codec.encode(|_| "k1", &mut out)?;
        assert_eq!(out, b"\0\0\0\0\x05\x02\x0e\x0a\x02k1");
        let nested = Schema::array(Schema::array(Type::Int32.into()));
        assert!(Root::try_from(&Schema::from(Type::Struct).field("a", nested)).is_err());
        Ok(())
    }
}
