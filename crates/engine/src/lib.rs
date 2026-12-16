mod context;
mod engine;
mod transform;
mod view;

pub use context::Stamp;
pub use engine::{Channel, Engine};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Config(#[from] rivule_config::Error),
    #[error(transparent)]
    Format(#[from] rivule_format::Error),
    #[error(transparent)]
    Sink(#[from] rivule_sink::Error),
    #[error(transparent)]
    Storage(#[from] rivule_storage::Error),
    #[error("the saved offset cannot be read or written")]
    Offset(#[from] serde_json::Error),
    #[error("a transform has an invalid pattern")]
    Pattern(#[from] regex::Error),
    #[error("the option debezium.{0} is not supported")]
    UnknownOption(Box<str>),
    #[error("debezium.format.header must be json")]
    BinaryHeader,
    #[error("the transform {0} is not supported")]
    UnknownTransform(Box<str>),
    #[error("the transform {0} has no type")]
    NoTransformType(Box<str>),
}
