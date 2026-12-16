mod avro;
mod codec;
mod proto;
mod protobuf;
mod registry;

pub use codec::{Codec, Format, Settings};
pub use registry::Role;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("cannot write JSON")]
    Json(#[from] serde_json::Error),
    #[error("cannot write Avro: {0}")]
    Avro(#[from] serde_avro_fast::ser::SerError),
    #[error("the Avro schema is not valid: {0}")]
    AvroSchema(#[from] serde_avro_fast::schema::SchemaError),
    #[error("cannot write Protobuf: {0}")]
    Protobuf(#[from] protobuf::Error),
    #[error("Protobuf has no type for {0}")]
    ProtobufSchema(&'static str),
    #[error("the schema registry request failed")]
    Registry(#[from] reqwest::Error),
    #[error("{0} needs the property schema.registry.url")]
    NoRegistry(&'static str),
}
