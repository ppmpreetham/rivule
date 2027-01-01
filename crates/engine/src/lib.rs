mod blocks;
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
mod naming;
mod neo4j;
mod notification;
mod outbox;
mod partition;
mod predicate;
mod probe;
mod problems;
mod route;
mod settings;
mod sketch;
mod span;
mod stringify;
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
pub use expression::Expression;
pub use metrics::Meters;
pub use naming::check_naming;
pub use notification::{Aggregate, Key, Notice, Status, Value, check_notifications};
pub use problems::Problems;
pub use rivule_sink::Chain;
pub use transaction::{Block, Collection, Part, Position, Transaction, TransactionContext};
pub use transform::{TIMESCALE_SECTIONS, timescale_option, timescale_sections};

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
    #[error("the pattern {0:?} could not be matched against {1:?}: {2}")]
    Unmatched(Box<str>, Box<str>, Box<str>),
    #[error("outbox events of schema version {0:?} carry payloads of different schemas")]
    OutboxVersion(Option<i32>),
    #[error("{0}")]
    OutboxValue(Box<str>),
    #[error("debezium.format.header must be json or simplestring")]
    Header,
    #[error("the transform {0} is not supported")]
    UnknownTransform(Box<str>),
    #[error("{0} has no type")]
    NoType(Box<str>),
    #[error("the predicate {0} is not in debezium.predicates")]
    UnknownPredicate(Box<str>),
    #[error("Only Struct objects supported for [Updating schema], found: {0}")]
    OutboxCombined(&'static str),
    #[error("Call to constructor of class {0} failed")]
    Strategy(&'static str, #[source] naming::Failure),
    #[error(
        "the topic naming strategy {0} is not supported, only io.debezium.schema.SchemaTopicNamingStrategy and io.debezium.schema.SchemaUnicodeTopicNamingStrategy are"
    )]
    NamingStrategy(Box<str>),
    #[error("Unable to find class {0}")]
    UnknownClass(Box<str>),
    #[error("a predicate needs a pattern and a valid field path, not {0:?}")]
    FieldPath(Box<str>),
    #[error("a predicate cannot be evaluated on the field {0}")]
    Unevaluable(Box<str>),
    #[error("cannot export traces")]
    Tracing(#[from] opentelemetry_otlp::ExporterBuildError),
    #[error("negate must be true or false, not {0}")]
    Negate(Box<str>),
    #[error("{0}")]
    OutboxColumn(Box<str>),
    #[error("{0} is not a valid placement of an outbox column")]
    Placement(Box<str>),
    #[error("an outbox row has no value to route by")]
    OutboxRoute,
    #[error("the header {0} of drop.fields.header.name holds no list of fields")]
    DropHeader(Box<str>),
    #[error("{0}")]
    RouteField(Box<str>),
    #[error("PartitionRouting needs a valid {0}")]
    Partition(&'static str),
    #[error("{0}")]
    Claim(Box<str>),
    #[error("{0}")]
    Stringify(Box<str>),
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
    #[error("HeaderToValue cannot add the field {0}: nested in a struct or already there")]
    LiftField(Box<str>),
    #[error("Field '{0}' is a primitive type, not a struct. Cannot add nested field '{1}'.")]
    Primitive(Box<str>, Box<str>),
    #[error("Field '{0}' is not of type STRING")]
    TraceField(Box<str>),
    #[error(
        "ExtractSchemaToNewRecord needs column.propagate.source.type or datatype.propagate.source.type set to .*"
    )]
    SourceTypes,
    #[error("{0}")]
    Enforce(Box<str>),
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
    #[error("The '{0}' value is invalid: {1}")]
    InvalidValue(&'static str, &'static str),
    #[error("{0}")]
    Invalid(Box<str>),
    #[error(transparent)]
    Refused(Box<dyn std::error::Error + Send + Sync>),
    #[error("the transaction id {0} is longer than 64 bytes")]
    TransactionId(Box<str>),
    #[error("the lag publisher thread cannot start")]
    Publisher(#[source] std::io::Error),
    #[error(
        "The 'custom.metric.tags' value is invalid: The custom metric tag key '{0}' is not a valid JMX ObjectName property key"
    )]
    MetricTag(Box<str>),
    #[error("Invalid metric name '{0}'")]
    MetricName(Box<str>),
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
