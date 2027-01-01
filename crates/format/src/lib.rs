mod avro;
mod cloud;
mod codec;
mod content;
mod proto;
mod protobuf;
mod registry;
mod text;
mod written;

pub use cloud::{
    Cloud, CloudCodec, Data as CloudData, Metadata as CloudMetadata, Origin as CloudOrigin,
    Shape as CloudShape, extension_name,
};
pub use codec::{Codec, Format, Plain, ROLES, Settings, json_options};
pub use registry::Role;
pub use text::{JavaSink, NULL_HEADER, encode as write_java, write_json};

use rivule_core::DECIMAL;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("cannot write JSON")]
    Json(#[from] serde_json::Error),
    #[error("cannot write Avro: {0}")]
    Avro(#[from] serde_avro_fast::ser::SerError),
    #[error("the Avro schema is not valid: {0}")]
    AvroSchema(#[from] serde_avro_fast::schema::SchemaError),
    #[error("the Avro schema is nested more than {0} levels deep")]
    AvroDepth(usize),
    #[error("cannot write Protobuf: {0}")]
    Protobuf(#[from] protobuf::Error),
    #[error("Protobuf has no type for {0}")]
    ProtobufSchema(&'static str),
    #[error("the delegate converter {0} is not supported")]
    Delegate(Box<str>),
    #[error("the binary format needs a delegate.converter.type for values that are not bytes")]
    NoDelegate,
    #[error("the schema registry request failed")]
    Registry(#[from] reqwest::Error),
    #[error("{0} needs the property schema.registry.url")]
    NoRegistry(&'static str),
    #[error("{0}")]
    CloudEvents(Box<str>),
    #[error("Apicurio has no artifact {0} with this schema")]
    NoArtifact(Box<str>),
    #[error("apicurio.registry.{0} is not valid")]
    Apicurio(&'static str),
    #[error("{0}")]
    ApicurioOption(Box<str>),
    #[error("{0}")]
    Token(Box<str>),
    #[error("{0}")]
    Converter(Box<str>),
    #[error("{0}")]
    Written(Box<str>),
}
