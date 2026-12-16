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
    #[error("a header cannot be sent over HTTP")]
    Header,
    #[error("Kafka did not accept the messages")]
    Kafka(#[from] rdkafka::error::KafkaError),
    #[error("Redis did not accept the messages")]
    Redis(#[from] redis::RedisError),
    #[error("NATS did not accept the messages")]
    Nats(#[source] Box<dyn std::error::Error + Send + Sync>),
}
