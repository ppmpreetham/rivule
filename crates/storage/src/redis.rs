use redis::Pipeline;
use rivule_client::{RedisClient, RedisSettings};
use rivule_config::Properties;
use serde::Deserialize;

use super::Error;

const PREFIX: &str = "debezium.source.offset.storage.redis.";

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    #[serde(default = "default_key")]
    key: String,
}

fn default_key() -> String {
    "metadata:debezium:offsets".into()
}

pub struct Redis {
    client: RedisClient,
    hash: String,
}

impl Redis {
    pub async fn open(properties: &Properties) -> Result<Self, Error> {
        let Settings { key } = properties.section_without(PREFIX, &RedisSettings::KEYS)?;
        let client =
            properties.section::<RedisSettings>(PREFIX)?.connect("debezium:offsets").await?;
        Ok(Self { client, hash: key })
    }

    pub async fn load(&mut self, key: &str) -> Result<Option<Vec<u8>>, Error> {
        let mut pipeline = Pipeline::with_capacity(1);
        pipeline.cmd("HGET").arg(&self.hash).arg(key);
        let (value,) = self.client.run(&pipeline).await?;
        Ok(value)
    }

    pub async fn save(&mut self, key: &str, value: &str) -> Result<(), Error> {
        let mut pipeline = Pipeline::with_capacity(1);
        pipeline.cmd("HSET").arg(&self.hash).arg(key).arg(value).ignore();
        Ok(self.client.write(&pipeline).await?)
    }
}
