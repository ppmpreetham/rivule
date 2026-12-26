mod channel;
mod claim;
mod cloud;
mod context;
mod document;
mod edit;
mod enforce;
mod engine;
mod exporter;
mod exposition;
mod expression;
mod header;
mod heartbeat;
mod lift;
mod metrics;
mod neo4j;
mod notification;
mod outbox;
mod partition;
mod predicate;
mod probe;
mod route;
mod settings;
mod sketch;
mod span;
mod tags;
mod transaction;
mod transform;
mod tree;
mod view;
mod webhook;
mod zone;

pub use channel::Channel;
pub use context::{Stamp, transaction_schema};
pub use engine::Engine;
pub use exporter::Exporter;
pub use metrics::Meters;
pub use notification::{Aggregate, Key, Notice, Status, Value};
pub use transaction::{Block, Collection, Part, Position, Transaction};
pub use transform::{TIMESCALE_SECTIONS, timescale_option, timescale_section};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Names(#[from] rivule_core::Conflict),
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
    #[error("the pattern {0:?} is not valid: {1}")]
    Expression(Box<str>, Box<str>),
    #[error("outbox events of schema version {0:?} carry payloads of different schemas")]
    OutboxVersion(Option<i32>),
    #[error("the option debezium.{0} is not supported")]
    UnknownOption(Box<str>),
    #[error("debezium.format.header must be json or simplestring")]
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
    #[error("{0} is not a valid topic name")]
    Topic(Box<str>),
    #[error("a predicate needs a pattern and a valid field path, not {0:?}")]
    FieldPath(Box<str>),
    #[error("a predicate cannot be evaluated on the field {0}")]
    Unevaluable(Box<str>),
    #[error("cannot export traces")]
    Tracing(#[from] opentelemetry_otlp::ExporterBuildError),
    #[error("negate must be true or false, not {0}")]
    Negate(Box<str>),
    #[error("the outbox table has no column {0} of the right type")]
    OutboxColumn(Box<str>),
    #[error("{0} is not a valid placement of an outbox column")]
    Placement(Box<str>),
    #[error("an outbox row has no value to route by")]
    OutboxRoute,
    #[error("the header {0} of drop.fields.header.name holds no list of fields")]
    DropHeader(Box<str>),
    #[error("route.by.field names no text column {0}")]
    RouteField(Box<str>),
    #[error("PartitionRouting needs a valid {0}")]
    Partition(&'static str),
    #[error(
        "Class {0} must implement io.debezium.spi.storage.OversizedRecordStorage; only io.debezium.storage.s3.S3OversizedRecordStorage is available"
    )]
    ClaimStorage(Box<str>),
    #[error("{0}")]
    Claim(Box<str>),
    #[error("StringifyFields cannot use the path {0}")]
    Stringify(Box<str>),
    #[error(
        "StringifyFields must retype the same fields of before and after, which share one schema"
    )]
    StringifyShared,
    #[error("the transform option {0} is not valid")]
    Option(&'static str),
    #[error("TimezoneConverter takes include.list or exclude.list, not both")]
    TimezoneLists,
    #[error("a column has more than three column edits")]
    Edits,
    #[error("a geometry or vector transform cannot follow another edit of the same column")]
    ShapeAfterEdit,
    #[error("TimezoneConverter needs a valid {0}")]
    Timezone(&'static str),
    #[error("HeaderToValue needs valid {0}")]
    Lift(&'static str),
    #[error("HeaderToValue cannot add the field {0}: nested or already there")]
    LiftField(Box<str>),
    #[error("the tracing span context column {0} is not text")]
    TraceField(Box<str>),
    #[error(
        "ExtractSchemaToNewRecord needs column.propagate.source.type or datatype.propagate.source.type set to .*"
    )]
    SourceTypes,
    #[error("EnforceRecordSize needs a valid {0}")]
    Enforce(&'static str),
    #[error("EnforceRecordSize cannot truncate a decimal or bits column")]
    EnforceDecimal,
    #[error("{0}")]
    Neo4j(Box<str>),
    #[error("an outbox row was updated")]
    OutboxUpdate,
    #[error("Only Struct objects supported for [Read Outbox Event], found: null")]
    OutboxTruncate,
    #[error("transaction.metadata.factory {0} is not supported, only the default factory is")]
    TransactionFactory(Box<str>),
    #[error(
        "The 'notification.sink.topic.name' value is invalid: Notification topic name must be provided when kafka notification channel is enabled"
    )]
    NotificationTopic,
    #[error(transparent)]
    NotificationUrl(#[from] rivule_sink::BadTarget),
    #[error("The '{0}' value is invalid: {1}")]
    InvalidValue(&'static str, &'static str),
    #[error("{}", Problems(.0))]
    Invalid(Box<[Self]>),
    #[error("the transaction id {0} is longer than 64 bytes")]
    TransactionId(Box<str>),
    #[error("only one TimescaleDb transform can be configured")]
    Timescales,
    #[error("{0} is not supported")]
    Metrics(&'static str),
    #[error(
        "The 'custom.metric.tags' value is invalid: The custom metric tag key '{0}' is not a valid JMX ObjectName property key"
    )]
    MetricTag(Box<str>),
    #[error("the custom metric tag key '{0}' is part of Debezium's MBean name")]
    ReservedTag(Box<str>),
    #[error("JMX_EXPORTER_PORT must be a port number, not {0}")]
    ExporterPort(Box<str>),
    #[error("the metrics port cannot be opened")]
    Exporter(#[source] std::io::Error),
}

impl Error {
    #[must_use]
    pub fn is_temporary(&self) -> bool {
        matches!(self, Self::Storage(error) if error.is_temporary())
    }
}

struct Problems<'e>(&'e [Error]);

impl std::fmt::Display for Problems<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for (at, error) in self.0.iter().enumerate() {
            let space = if at == 0 { "" } else { " " };
            write!(formatter, "{space}{error}")?;
        }
        Ok(())
    }
}
