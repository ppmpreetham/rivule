mod claim;
mod configmap;
mod file;
pub mod history;
mod jdbc;
mod kafka;
pub(crate) mod nats;
mod redis;

pub use claim::{ClaimSettings, Claims};
use configmap::ConfigMap;
use file::File;
use jdbc::Jdbc;
use kafka::Kafka;
use nats::Nats;
use redis::Redis;
use rivule_client::is_temporary_state;
use rivule_config::Properties;

const FILE: &str = "org.apache.kafka.connect.storage.FileOffsetBackingStore";
const PREFIX: &str = "debezium.source.offset.storage.";

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("cannot read or write the offset file")]
    Io(#[from] std::io::Error),
    #[error("the saved offset is not valid JSON")]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Config(#[from] rivule_config::Error),
    #[error("the offset table cannot be used")]
    Jdbc(#[from] tokio_postgres::Error),
    #[error("the offset table could not be used after {0} attempts")]
    Exhausted(u32, #[source] Box<jdbc::Failure>),
    #[error("{0}")]
    Claim(Box<str>),
    #[error("the ConfigMap offset store cannot be used")]
    ConfigMap(#[source] Box<kube::Error>),
    #[error("the JDBC URL cannot be used: {0}")]
    Url(Box<str>),
    #[error("the offset topic cannot be used")]
    Kafka(#[from] rdkafka::error::KafkaError),
    #[error("the Redis offset store cannot be used")]
    Redis(#[from] ::redis::RedisError),
    #[error("the NATS offset store cannot be used")]
    Nats(#[source] Box<dyn std::error::Error + Send + Sync>),
    #[error("{0}")]
    Failed(Box<str>, #[source] Box<dyn std::error::Error + Send + Sync>),
    #[error("the offset store {0} is not supported")]
    Unknown(Box<str>),
}

impl Error {
    #[must_use]
    pub fn is_temporary(&self) -> bool {
        let Self::Jdbc(error) = self else { return false };
        error.code().is_none_or(|code| is_temporary_state(code.code()))
    }
}

pub enum OffsetStore {
    Memory,
    ConfigMap(Box<ConfigMap>),
    File(File),
    Jdbc(Box<Jdbc>),
    Kafka(Kafka),
    Nats(Box<Nats>),
    Redis(Redis),
}

impl OffsetStore {
    pub async fn open(properties: &Properties) -> Result<Self, Error> {
        Ok(match properties.get("debezium.source.offset.storage").unwrap_or(FILE) {
            FILE | "file" => Self::File(File::new(properties.section(PREFIX)?)),
            "org.apache.kafka.connect.storage.MemoryOffsetBackingStore" | "memory" => Self::Memory,
            "io.debezium.storage.configmap.ConfigMapOffsetStore" | "configmap" => {
                let settings = properties.section("debezium.source.offset.storage.configmap.")?;
                Self::ConfigMap(Box::new(ConfigMap::open(settings).await?))
            }
            "org.apache.kafka.connect.storage.KafkaOffsetBackingStore" | "kafka" => {
                let servers = properties.get("debezium.source.bootstrap.servers");
                Self::Kafka(
                    Kafka::open(servers.unwrap_or_default(), properties.section(PREFIX)?).await?,
                )
            }
            "io.debezium.storage.jdbc.offset.JdbcOffsetBackingStore" | "jdbc" => {
                let settings = properties.section("debezium.source.offset.storage.jdbc.")?;
                Self::Jdbc(Box::new(Jdbc::open(settings).await?))
            }
            "io.debezium.storage.nats.offset.NatsOffsetBackingStore" | "nats" => {
                let prefix = "debezium.source.offset.storage.nats.";
                let connection = properties.section_without(prefix, &nats::Settings::KEYS)?;
                let settings = properties.section_without(prefix, &nats::Connection::KEYS)?;
                Self::Nats(Box::new(Nats::open(connection, settings).await?))
            }
            "io.debezium.storage.redis.offset.RedisOffsetBackingStore" | "redis" => {
                Self::Redis(Redis::open(properties).await?)
            }
            other => return Err(Error::Unknown(other.into())),
        })
    }

    pub async fn load(&mut self, key: &str) -> Result<Option<Vec<u8>>, Error> {
        match self {
            Self::Memory => Ok(None),
            Self::ConfigMap(store) => store.load(key),
            Self::File(store) => store.load(key),
            Self::Jdbc(store) => Ok(store.load(key)),
            Self::Kafka(store) => store.load(key),
            Self::Nats(store) => Ok(store.load(key)),
            Self::Redis(store) => store.load(key).await,
        }
    }

    pub async fn save(&mut self, key: &str, value: &str) -> Result<(), Error> {
        match self {
            Self::Memory => Ok(()),
            Self::ConfigMap(store) => store.save(key, value).await,
            Self::File(store) => store.save(key, value),
            Self::Jdbc(store) => store.save(key, value).await,
            Self::Kafka(store) => store.save(key, value).await,
            Self::Nats(store) => store.save(key, value).await,
            Self::Redis(store) => store.save(key, value).await,
        }
    }
}
