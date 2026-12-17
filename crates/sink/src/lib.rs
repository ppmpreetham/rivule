mod auth;
mod batch;
mod cloud;
mod error;
mod http;
mod kafka;
mod nats;
mod rabbit;
mod redis;
mod retry;
mod stan;
mod stdout;

use rivule_config::Properties;

pub use batch::{Batch, Draft, Message};
use cloud::{Kinesis, PubSub, Sns, Sqs};
pub use error::Error;
use http::Http;
use kafka::Kafka;
use nats::Nats;
use rabbit::{RabbitMq, RabbitStream};
use redis::Redis;
use stan::Stan;
use stdout::Stdout;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Body {
    Json,
    Text,
    Bytes,
}

#[derive(Debug, Clone, Copy)]
pub struct Demands {
    pub raw_headers: bool,
    pub raw_text: bool,
    pub tombstones: bool,
}

pub enum Sink {
    Kinesis(Kinesis),
    PubSub(Box<PubSub>),
    Sns(Sns),
    Sqs(Sqs),
    Stdout(Stdout),
    Http(Http),
    Kafka(Kafka),
    Nats(Nats),
    RabbitMq(Box<RabbitMq>),
    RabbitStream(Box<RabbitStream>),
    Redis(Box<Redis>),
    Stan(Stan),
}

impl Demands {
    #[must_use]
    pub fn new(properties: &Properties) -> Self {
        let sink = properties.get("debezium.sink.type").unwrap_or_default();
        let schemas = properties
            .get("debezium.format.header.schemas.enable")
            .or_else(|| properties.get("debezium.format.schemas.enable"));
        let schemas = schemas.is_none_or(|text| text.trim().eq_ignore_ascii_case("true"));
        Self {
            raw_headers: sink == "sns" || sink == "pubsub" && !schemas,
            raw_text: sink == "sns",
            tombstones: sink != "pubsub",
        }
    }
}

impl Sink {
    pub async fn connect(properties: &Properties, key: Body, value: Body) -> Result<Self, Error> {
        Ok(match properties.get("debezium.sink.type").unwrap_or("stdout") {
            "stdout" => Self::Stdout(Stdout::new(key, value)),
            "http" => Self::Http(Http::new(properties, value)?),
            "kinesis" => Self::Kinesis(Kinesis::new(properties)?),
            "pubsub" => Self::PubSub(PubSub::new(properties)?.into()),
            "sns" => Self::Sns(Sns::new(properties)?),
            "sqs" => Self::Sqs(Sqs::new(properties)?),
            "kafka" => Self::Kafka(Kafka::new(properties)?),
            "nats-jetstream" => {
                let settings = properties.section("debezium.sink.nats-jetstream.")?;
                Self::Nats(Nats::connect(settings).await?)
            }
            "nats-streaming" => {
                let settings = properties.section("debezium.sink.nats-streaming.")?;
                Self::Stan(Stan::connect(settings).await?)
            }
            "rabbitmq" => Self::RabbitMq(RabbitMq::connect(properties).await?.into()),
            "rabbitmqstream" => Self::RabbitStream(RabbitStream::connect(properties).await?.into()),
            "redis" => Self::Redis(Box::new(Redis::connect(properties).await?)),
            other => return Err(Error::Unknown(other.into())),
        })
    }

    pub async fn write(&mut self, batch: &mut Batch) -> Result<(), Error> {
        batch.seal();
        match self {
            Self::Stdout(sink) => sink.write(batch).await,
            Self::Http(sink) => sink.write(batch).await,
            Self::Kafka(sink) => sink.write(batch).await,
            Self::Nats(sink) => sink.write(batch).await,
            Self::Kinesis(sink) => sink.write(batch).await,
            Self::PubSub(sink) => sink.write(batch).await,
            Self::Sns(sink) => sink.write(batch).await,
            Self::Sqs(sink) => sink.write(batch).await,
            Self::RabbitMq(sink) => sink.write(batch).await,
            Self::RabbitStream(sink) => sink.write(batch).await,
            Self::Redis(sink) => sink.write(batch).await,
            Self::Stan(sink) => sink.write(batch).await,
        }
    }
}
