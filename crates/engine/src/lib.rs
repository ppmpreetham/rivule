mod channel;
mod context;
mod document;
mod engine;
mod header;
mod outbox;
mod predicate;
mod route;
mod transform;
mod view;

pub use channel::Channel;
pub use context::Stamp;
pub use engine::Engine;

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
    Header,
    #[error("the transform {0} is not supported")]
    UnknownTransform(Box<str>),
    #[error("{0} has no type")]
    NoType(Box<str>),
    #[error("the predicate {0} is not in debezium.predicates")]
    UnknownPredicate(Box<str>),
    #[error(
        "the EventRouter transform cannot follow ExtractChangedRecordState or come before a table router"
    )]
    OutboxCombined,
    #[error("negate must be true or false, not {0}")]
    Negate(Box<str>),
    #[error("the outbox table has no column {0} of the right type")]
    OutboxColumn(Box<str>),
    #[error("{0} is not a valid placement of an outbox column")]
    Placement(Box<str>),
    #[error("an outbox row has no value to route by")]
    OutboxRoute,
    #[error("an outbox row was updated")]
    OutboxUpdate,
}
