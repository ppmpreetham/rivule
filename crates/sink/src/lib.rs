mod auth;
mod batch;
mod cloud;
mod error;
mod eventhubs;
#[cfg(feature = "fluss")]
mod fluss;
mod hook;
mod http;
mod infinispan;
mod kafka;
mod nats;
#[cfg(feature = "pravega")]
mod pravega;
#[cfg(feature = "pulsar")]
mod pulsar;
mod rabbit;
mod redis;
mod retry;
mod rocket;
mod stan;
mod stdout;

use rivule_config::Properties;

pub use batch::{Batch, Draft, Message};
use cloud::{Kinesis, PubSub, Sns, Sqs};
pub use error::Error;
use eventhubs::EventHubs;
pub use hook::{BadTarget, Failure, Hook, Target};
use http::Http;
use infinispan::Infinispan;
use kafka::Kafka;
use nats::Nats;
use rabbit::{RabbitMq, RabbitStream};
use redis::Redis;
pub use retry::Chain;
use rocket::RocketMq;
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
    pub schemas: bool,
}

pub enum Sink {
    #[cfg(feature = "fluss")]
    Fluss(Box<fluss::Fluss>),
    EventHubs(Box<EventHubs>),
    Infinispan(Infinispan),
    Kinesis(Kinesis),
    PubSub(Box<PubSub>),
    Sns(Sns),
    Sqs(Sqs),
    Stdout(Stdout),
    Http(Http),
    Kafka(Kafka),
    Nats(Nats),
    #[cfg(feature = "pravega")]
    Pravega(Box<pravega::Pravega>),
    #[cfg(feature = "pulsar")]
    Pulsar(Box<pulsar::Pulsar>),
    RabbitMq(Box<RabbitMq>),
    RabbitStream(Box<RabbitStream>),
    Redis(Box<Redis>),
    RocketMq(Box<RocketMq>),
    Stan(Stan),
}

fn java_string(part: Option<&[u8]>, body: Body) -> Result<&str, Error> {
    match (part, body) {
        (None, _) => Err(Error::DataType("null")),
        (Some(_), Body::Bytes) => Err(Error::DataType("[B")),
        (Some(text), Body::Json | Body::Text) => Ok(str::from_utf8(text)?),
    }
}

fn java_bytes(part: Option<&[u8]>) -> Result<&[u8], Error> {
    part.ok_or(Error::DataType("null"))
}

fn java_hash(text: &str) -> i32 {
    text.encode_utf16().fold(0, |hash: i32, unit| hash.wrapping_mul(31).wrapping_add(unit.into()))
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
            schemas: sink == "fluss",
        }
    }
}

impl Sink {
    pub async fn connect(properties: &Properties, bodies: [Body; 3]) -> Result<Self, Error> {
        let [key, value, header] = bodies;
        Ok(match properties.get("debezium.sink.type").unwrap_or("stdout") {
            "stdout" => Self::Stdout(Stdout::new(key, value, header)),
            "http" => Self::Http(Http::new(properties, value)?),
            "eventhubs" => Self::EventHubs(EventHubs::connect(properties).await?.into()),
            #[cfg(feature = "fluss")]
            "fluss" => Self::Fluss(Box::pin(fluss::Fluss::connect(properties)).await?.into()),
            #[cfg(not(feature = "fluss"))]
            "fluss" => return Err(Error::NotBuilt("fluss")),
            "infinispan" => Self::Infinispan(Infinispan::new(properties, key, value)?),
            "kinesis" => Self::Kinesis(Kinesis::new(properties)?),
            "pubsub" => Self::PubSub(PubSub::new(properties).await?.into()),
            "sns" => Self::Sns(Sns::new(properties)?),
            "sqs" => Self::Sqs(Sqs::new(properties)?),
            "kafka" => Self::Kafka(Kafka::new(properties)?),
            "nats-jetstream" => {
                let settings = properties.lenient("debezium.sink.nats-jetstream.", &[])?;
                Self::Nats(Nats::connect(settings).await?)
            }
            "nats-streaming" => {
                let settings = properties.lenient("debezium.sink.nats-streaming.", &[])?;
                Self::Stan(Stan::connect(settings).await?)
            }
            #[cfg(feature = "pravega")]
            "pravega" => Self::Pravega(pravega::Pravega::new(properties)?.into()),
            #[cfg(not(feature = "pravega"))]
            "pravega" => return Err(Error::NotBuilt("pravega")),
            #[cfg(feature = "pulsar")]
            "pulsar" => {
                Self::Pulsar(Box::pin(pulsar::Pulsar::connect(properties, value)).await?.into())
            }
            #[cfg(not(feature = "pulsar"))]
            "pulsar" => return Err(Error::NotBuilt("pulsar")),
            "rabbitmq" => Self::RabbitMq(RabbitMq::connect(properties).await?.into()),
            "rabbitmqstream" => Self::RabbitStream(RabbitStream::connect(properties).await?.into()),
            "rocketmq" => Self::RocketMq(RocketMq::new(properties, key)?.into()),
            "redis" => Self::Redis(Box::new(Redis::connect(properties).await?)),
            other => return Err(Error::Unknown(other.into())),
        })
    }

    pub async fn close(&self) -> Result<(), Error> {
        match self {
            Self::Stan(sink) => sink.close().await,
            _ => Ok(()),
        }
    }

    pub async fn write(&mut self, batch: &mut Batch) -> Result<(), Error> {
        batch.seal();
        match self {
            Self::Stdout(sink) => sink.write(batch).await,
            Self::Http(sink) => sink.write(batch).await,
            Self::Kafka(sink) => sink.write(batch).await,
            Self::Nats(sink) => sink.write(batch).await,
            Self::EventHubs(sink) => sink.write(batch).await,
            #[cfg(feature = "fluss")]
            Self::Fluss(sink) => sink.write(batch).await,
            Self::Infinispan(sink) => sink.write(batch).await,
            Self::Kinesis(sink) => sink.write(batch).await,
            Self::PubSub(sink) => sink.write(batch).await,
            Self::Sns(sink) => sink.write(batch).await,
            Self::Sqs(sink) => sink.write(batch).await,
            #[cfg(feature = "pravega")]
            Self::Pravega(sink) => sink.write(batch).await,
            #[cfg(feature = "pulsar")]
            Self::Pulsar(sink) => sink.write(batch).await,
            Self::RabbitMq(sink) => sink.write(batch).await,
            Self::RabbitStream(sink) => sink.write(batch).await,
            Self::RocketMq(sink) => sink.write(batch).await,
            Self::Redis(sink) => sink.write(batch).await,
            Self::Stan(sink) => sink.write(batch).await,
        }
    }
}
