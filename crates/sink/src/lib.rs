mod auth;
mod batch;
mod error;
mod http;
mod kafka;
mod nats;
mod redis;
mod retry;
mod stan;
mod stdout;

use rivule_config::Properties;

pub use batch::{Batch, Draft, Message};
pub use error::Error;
use http::Http;
use kafka::Kafka;
use nats::Nats;
use redis::Redis;
use stan::Stan;
use stdout::Stdout;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Body {
    Json,
    Text,
    Bytes,
}

pub enum Sink {
    Stdout(Stdout),
    Http(Http),
    Kafka(Kafka),
    Nats(Nats),
    Redis(Box<Redis>),
    Stan(Stan),
}

impl Sink {
    pub async fn connect(properties: &Properties, key: Body, value: Body) -> Result<Self, Error> {
        Ok(match properties.get("debezium.sink.type").unwrap_or("stdout") {
            "stdout" => Self::Stdout(Stdout::new(key, value)),
            "http" => Self::Http(Http::new(properties, value)?),
            "kafka" => Self::Kafka(Kafka::new(properties)?),
            "nats-jetstream" => {
                let settings = properties.section("debezium.sink.nats-jetstream.")?;
                Self::Nats(Nats::connect(settings).await?)
            }
            "nats-streaming" => {
                let settings = properties.section("debezium.sink.nats-streaming.")?;
                Self::Stan(Stan::connect(settings).await?)
            }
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
            Self::Redis(sink) => sink.write(batch).await,
            Self::Stan(sink) => sink.write(batch).await,
        }
    }
}
