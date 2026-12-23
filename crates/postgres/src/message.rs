use std::fmt::{Display, Formatter, Result as Formatted};

use base64::display::Base64Display;
use base64::engine::general_purpose::STANDARD;
use rivule_core::{
    Description, Fields, Form, JavaBuffer, Operation, RawBytes, Schema, Source as _, Type,
};
use rivule_engine::{Block as TransactionBlock, Channel, Engine, Error};
use serde::ser::SerializeMap;
use serde::{Serialize, Serializer};

use super::config::{BinaryMode, Config};
use super::source::Source;

#[derive(Debug, Clone, Copy)]
pub struct Logical<'a> {
    pub transactional: bool,
    pub prefix: &'a str,
    pub content: &'a [u8],
}

pub struct Prefix<'a>(pub &'a str);

pub struct Body<'a> {
    pub message: Logical<'a>,
    pub source: Source<'a>,
    pub binary: BinaryMode,
    pub ts_ms: i64,
    pub transaction: Option<TransactionBlock>,
}

#[derive(Serialize)]
struct Block<'a> {
    prefix: &'a str,
    content: Content<'a>,
}

struct Content<'a> {
    bytes: &'a [u8],
    mode: BinaryMode,
    form: Form,
}

struct Hex<'a>(&'a [u8]);

impl Display for Hex<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Formatted {
        self.0.iter().try_for_each(|byte| write!(f, "{byte:02x}"))
    }
}

impl Serialize for Content<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.mode {
            BinaryMode::Bytes if self.form == Form::String => {
                serializer.collect_str(&JavaBuffer(self.bytes.len()))
            }
            BinaryMode::Bytes => RawBytes(self.bytes, self.form).serialize(serializer),
            BinaryMode::Base64 => {
                serializer.collect_str(&Base64Display::new(self.bytes, &STANDARD))
            }
            BinaryMode::Hex => serializer.collect_str(&Hex(self.bytes)),
        }
    }
}

impl Fields for Prefix<'_> {
    fn write<M: SerializeMap>(&self, _: Form, map: &mut M) -> Result<(), M::Error> {
        map.serialize_entry("prefix", self.0)
    }
}

impl Fields for Body<'_> {
    fn write<M: SerializeMap>(&self, form: Form, map: &mut M) -> Result<(), M::Error> {
        let Logical { prefix, content: bytes, .. } = self.message;
        map.serialize_entry("op", &Operation::Message)?;
        map.serialize_entry("ts_ms", &self.ts_ms)?;
        map.serialize_entry("source", &self.source)?;
        map.serialize_entry("transaction", &self.transaction)?;
        let content = Content { bytes, mode: self.binary, form };
        map.serialize_entry("message", &Block { prefix, content })
    }
}

pub async fn define(engine: &mut Engine, config: &Config) -> Result<Channel, Error> {
    let name = |name| format!("io.debezium.connector.postgresql.{name}");
    let prefix = || Schema::from(Type::String).optional();
    let content = match config.binary {
        BinaryMode::Bytes => Type::Bytes,
        BinaryMode::Base64 | BinaryMode::Hex => Type::String,
    };
    let key = Schema::logical(Type::Struct, name("MessageKey")).field("prefix", prefix());
    let block = Schema::logical(Type::Struct, name("Message"))
        .field("prefix", prefix())
        .field("content", Schema::from(content).optional());
    let value = Schema::logical(Type::Struct, name("MessageValue"))
        .field("op", Schema::from(Type::String))
        .field("ts_ms", Schema::from(Type::Int64).optional())
        .field("source", Source::schema())
        .field("transaction", rivule_engine::transaction_schema())
        .field("message", block);
    let topic = &format!("{}.message", config.topic_prefix);
    engine
        .define(Description {
            topic,
            database: Some(&config.database),
            table: None,
            key: Some(key),
            row: value,
            chunk: None,
        })
        .await
}
