mod action;
mod inbox;
mod process;
mod settings;

pub use action::{Action, Blocking, Execute, Mark, Patterns, Select, Selects, Signal};
pub use inbox::Inbox;
pub use process::Signaler;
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
    #[error("a data collection is not a valid pattern")]
    Pattern(#[from] regex::Error),
    #[error("{0} is not a valid table name")]
    TableId(Box<str>),
    #[error("a blocking snapshot cannot be stopped")]
    Unstoppable,
    #[error("Duplicate key {0} (attempted merging values {1} and {2})")]
    DuplicateCondition(Box<str>, Box<str>, Box<str>),
    #[error("java.lang.NullPointerException")]
    NullPointer,
    #[error("data-collections is missing or empty")]
    NoTables,
    #[error("Channel already closed")]
    Closed,
    #[error("the requested field '{0}' is missing from data")]
    Missing(&'static str),
}
