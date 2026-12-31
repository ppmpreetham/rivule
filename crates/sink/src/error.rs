#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("cannot write to the output")]
    Io(#[from] std::io::Error),
    #[error("a message is not valid JSON")]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Config(#[from] rivule_config::Error),
    #[error("{0} must be a whole number of at least 1")]
    Option(&'static str),
    #[error("debezium.sink.type is {0:?}, which is not supported")]
    Unknown(Box<str>),
    #[error("the HTTP request failed")]
    Http(#[source] reqwest::Error),
    #[error("the login failed")]
    Digest(#[from] diqwest::error::Error),
    #[error("the HTTP server answered {0}")]
    Status(reqwest::StatusCode),
    #[error("debezium.sink.http.batch.enabled needs the json value format")]
    BinaryArray,
    #[error("debezium.sink.http.authentication.type is {0:?}, which is not supported")]
    Authentication(Box<str>),
    #[error("the secret key is not valid (webhooks need 24 to 64 bytes in base64)")]
    Secret,
    #[error("the HTTP login was answered with {0}")]
    Login(reqwest::StatusCode),
    #[error("the HTTP login failed")]
    LoginAnswer(#[source] reqwest::Error),
    #[error("the OAuth2 answer has no access token")]
    NoToken,
    #[error("debezium.sink.http.url is not set")]
    NoUrl,
    #[error("a header cannot be sent over HTTP")]
    Header,
    #[error("Kafka did not accept the messages")]
    Kafka(#[from] rdkafka::error::KafkaError),
    #[error("Redis did not accept the messages")]
    Redis(#[from] redis::RedisError),
    #[error("the batch size cannot be more than {0}")]
    BatchSize(usize),
    #[error("keys and values must be text for this sink")]
    Text(#[from] std::str::Utf8Error),
    #[error("the request is not valid")]
    Request(#[from] http::Error),
    #[error("the request cannot be signed")]
    Sign(#[from] reqsign::Error),
    #[error("the service answered {0}: {1}")]
    Refused(reqwest::StatusCode, Box<str>),
    #[error("the service rejected {0} messages")]
    Rejected(usize),
    #[error("a message has {0} bytes, more than the sink takes")]
    TooLarge(usize),
    #[error("the answer of the service cannot be read")]
    Xml(#[from] quick_xml::DeError),
    #[error("the messages were not delivered in time")]
    Timeout,
    #[error("debezium.sink.pubsub.project.id is not set")]
    NoProject,
    #[error("RabbitMQ did not accept the messages")]
    Rabbit(#[from] lapin::Error),
    #[error("the TLS protocol {0} is not supported")]
    Protocol(Box<str>),
    #[error("the RabbitMQ URI is not valid: {0}")]
    RabbitUri(Box<str>),
    #[error("cannot read a keystore")]
    Keystore(#[from] rivule_client::KeystoreError),
    #[error("the TLS options of the RabbitMQ stream are not valid: {0}")]
    StreamTls(&'static str),
    #[error("cannot connect to the RabbitMQ stream")]
    Stream(#[from] rabbitmq_stream_client::error::ClientError),
    #[error("cannot create the RabbitMQ stream")]
    StreamCreate(#[from] rabbitmq_stream_client::error::StreamCreateError),
    #[error("cannot open the RabbitMQ stream")]
    StreamOpen(#[from] rabbitmq_stream_client::error::ProducerCreateError),
    #[error("the RabbitMQ stream did not accept the messages")]
    StreamPublish(#[from] rabbitmq_stream_client::error::ProducerPublishError),
    #[error("the RabbitMQ super stream did not accept the messages")]
    SuperStream(#[from] rabbitmq_stream_client::error::SuperStreamProducerPublishError),
    #[error("the partitions of the RabbitMQ super stream {0} cannot be read")]
    NoPartitions(Box<str>),
    #[error("this sink needs a key for each message")]
    NoKey,
    #[error("Unexpected data type '{0}'")]
    DataType(&'static str),
    #[error("RocketMQ answered {0}: {1}")]
    Rocket(i32, Box<str>),
    #[error("no RocketMQ name server is set")]
    NoServer,
    #[error("RocketMQ has no topic {0} and cannot create it")]
    NoTopic(Box<str>),
    #[error("producer.acl.enabled needs an access key and a secret key")]
    NoAccessKey,
    #[error("Event Hubs did not accept the messages")]
    Events(#[source] Box<dyn std::error::Error + Send + Sync>),
    #[error("the Event Hubs connection string has no {0}")]
    ConnectionString(&'static str),
    #[error(
        "the Event Hubs connection string cannot include both a SharedAccessSignature and a \
         SharedAccessKeyName or SharedAccessKey"
    )]
    MixedLogin,
    #[error("Event Hubs has no partition {0}")]
    NoPartition(Box<str>),
    #[error("a partition key has {0} characters, Event Hubs takes 128")]
    PartitionKey(usize),
    #[cfg(feature = "fluss")]
    #[error("Fluss did not accept the messages")]
    Fluss(#[source] Box<dyn std::error::Error + Send + Sync>),
    #[cfg(feature = "fluss")]
    #[error("Fluss has no type for the column {0}")]
    FlussType(Box<str>),
    #[cfg(feature = "fluss")]
    #[error("primary.key.mode=upsert needs a primary key in the Fluss table of {0}")]
    FlussKey(Box<str>),
    #[cfg(feature = "pravega")]
    #[error("Pravega did not accept the messages: {0}")]
    Pravega(Box<str>),
    #[cfg(feature = "pulsar")]
    #[error("Pulsar did not accept the messages: {0}")]
    Pulsar(#[from] pulsar::Error),
    #[cfg(feature = "pulsar")]
    #[error("the Pulsar login {0} is not supported, only tokens are")]
    PulsarLogin(Box<str>),
    #[error("this build has no support for {0}, build it with --features {0}")]
    NotBuilt(&'static str),
    #[error("NATS did not accept the messages")]
    Nats(#[source] Box<dyn std::error::Error + Send + Sync>),
}

impl From<tokio::time::error::Elapsed> for Error {
    fn from(_: tokio::time::error::Elapsed) -> Self {
        Self::Timeout
    }
}

impl Error {
    #[must_use]
    pub const fn is_remote(&self) -> bool {
        !matches!(
            self,
            Self::TooLarge(_)
                | Self::Text(_)
                | Self::Json(_)
                | Self::Request(_)
                | Self::NoKey
                | Self::DataType(_)
                | Self::NoPartition(_)
                | Self::PartitionKey(_)
        )
    }

    #[must_use]
    pub const fn is_service(&self) -> bool {
        matches!(self, Self::Refused(..) | Self::Rejected(_))
    }

    #[must_use]
    pub const fn is_client(&self) -> bool {
        matches!(self, Self::Http(_) | Self::Sign(_))
    }

    pub const fn rejected(count: usize) -> Result<(), Self> {
        if count == 0 { Ok(()) } else { Err(Self::Rejected(count)) }
    }

    pub fn events(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self::Events(error.into())
    }

    #[cfg(feature = "fluss")]
    pub fn fluss(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self::Fluss(error.into())
    }

    #[cfg(feature = "pravega")]
    pub fn pravega(error: impl std::fmt::Display) -> Self {
        Self::Pravega(error.to_string().into())
    }

    pub fn nats(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self::Nats(error.into())
    }
}

impl From<rivule_client::cloud::CloudError> for Error {
    fn from(error: rivule_client::cloud::CloudError) -> Self {
        use rivule_client::cloud::CloudError;
        match error {
            CloudError::Http(error) => Self::Http(error),
            CloudError::Sign(error) => Self::Sign(error),
            CloudError::Request(error) => Self::Request(error),
        }
    }
}

impl From<rivule_client::rocket::RocketError> for Error {
    fn from(error: rivule_client::rocket::RocketError) -> Self {
        use rivule_client::rocket::RocketError;
        match error {
            RocketError::Io(error) => Self::Io(error),
            RocketError::Json(error) => Self::Json(error),
            RocketError::Secret => Self::Secret,
            RocketError::Refused(code, remark) => Self::Rocket(code, remark),
            RocketError::NoServer => Self::NoServer,
            RocketError::TimedOut => Self::Timeout,
        }
    }
}

impl From<reqwest::Error> for Error {
    fn from(error: reqwest::Error) -> Self {
        Self::Http(error.without_url())
    }
}
