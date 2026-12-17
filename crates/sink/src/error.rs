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
    Http(#[from] reqwest::Error),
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
    #[error("a header cannot be sent over HTTP")]
    Header,
    #[error("Kafka did not accept the messages")]
    Kafka(#[from] rdkafka::error::KafkaError),
    #[error("Redis did not accept the messages")]
    Redis(#[from] redis::RedisError),
    #[error("NATS did not accept the messages")]
    Nats(#[source] Box<dyn std::error::Error + Send + Sync>),
}

impl Error {
    pub fn nats(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self::Nats(error.into())
    }
}
