#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("cannot write to the output")]
    Io(#[from] std::io::Error),
    #[error("a message is not valid JSON")]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Config(#[from] rivule_config::Error),
    #[error("debezium.sink.type is {0:?}, which is not supported")]
    Unknown(Box<str>),
    #[error("the HTTP request failed")]
    Http(#[source] reqwest::Error),
    #[error("the HTTP server answered {0}")]
    Status(reqwest::StatusCode),
    #[error("debezium.sink.http.batch.enabled needs the json value format")]
    BinaryArray,
    #[error("debezium.sink.http.authentication.type is {0:?}, which is not supported")]
    Authentication(Box<str>),
    #[error("the webhook secret must be 24 to 64 bytes in base64")]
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
    #[error("a message has {0} bytes, more than SNS takes")]
    TooLarge(usize),
    #[error("the answer of the service cannot be read")]
    Xml(#[from] quick_xml::DeError),
    #[error("the messages were not delivered in time")]
    Timeout,
    #[error("debezium.sink.pubsub.project.id is not set")]
    NoProject,
    #[error("RabbitMQ did not accept the messages")]
    Rabbit(#[from] lapin::Error),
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
    #[error("this sink needs a key for each message")]
    NoKey,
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
        !matches!(self, Self::TooLarge(_) | Self::Text(_) | Self::Json(_) | Self::Request(_))
    }

    pub const fn rejected(count: usize) -> Result<(), Self> {
        if count == 0 { Ok(()) } else { Err(Self::Rejected(count)) }
    }

    pub fn nats(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self::Nats(error.into())
    }
}

impl From<reqwest::Error> for Error {
    fn from(error: reqwest::Error) -> Self {
        Self::Http(error.without_url())
    }
}
