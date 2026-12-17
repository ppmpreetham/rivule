mod action;
mod inbox;
mod settings;

pub use action::{Action, Execute, Mark, Patterns, Signal};
pub use inbox::Inbox;
pub use settings::Settings;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Config(#[from] rivule_config::Error),
    #[error("the Kafka signal channel cannot be used")]
    Kafka(#[from] rdkafka::error::KafkaError),
    #[error("the kafka signal channel needs signal.kafka.bootstrap.servers")]
    NoServers,
    #[error("the data is not valid")]
    Data(#[from] serde_json::Error),
    #[error("the type {0} is not supported")]
    UnknownType(Box<str>),
    #[error("blocking snapshots are not supported")]
    Blocking,
    #[error("data-collections is missing or empty")]
    NoTables,
}
