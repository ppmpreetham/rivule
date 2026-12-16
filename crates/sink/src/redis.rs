use std::num::NonZeroUsize;

use redis::{Pipeline, Value};
use rivule_client::{RedisClient, RedisSettings};
use rivule_config::Properties;
use serde::Deserialize;

use super::batch::{Batch, Message};
use super::error::Error;

const PREFIX: &str = "debezium.sink.redis.";
const BATCH: NonZeroUsize = NonZeroUsize::new(500).expect("not zero");

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    #[serde(rename = "null.key", default = "default_null")]
    null_key: String,
    #[serde(rename = "null.value", default = "default_null")]
    null_value: String,
    #[serde(rename = "batch.size", default = "default_batch")]
    batch_size: NonZeroUsize,
    #[serde(rename = "wait.enabled", default)]
    wait: bool,
    #[serde(rename = "wait.timeout.ms", default = "default_wait_timeout")]
    wait_timeout: u64,
    #[serde(rename = "message.format", default)]
    format: Format,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Format {
    #[default]
    Compact,
    Extended,
}

fn default_null() -> String {
    "default".into()
}

const fn default_batch() -> NonZeroUsize {
    BATCH
}

const fn default_wait_timeout() -> u64 {
    1000
}

pub struct Redis {
    client: RedisClient,
    pipeline: Pipeline,
    settings: Settings,
}

impl Redis {
    pub async fn connect(properties: &Properties) -> Result<Self, Error> {
        let settings = properties.section_without(PREFIX, &RedisSettings::KEYS)?;
        let client = properties.section::<RedisSettings>(PREFIX)?.connect().await?;
        Ok(Self { client, pipeline: Pipeline::new(), settings })
    }

    pub async fn write(&mut self, batch: &Batch) -> Result<(), Error> {
        let mut messages = batch.messages().peekable();
        while messages.peek().is_some() {
            self.pipeline.clear();
            self.pipeline.atomic();
            for message in messages.by_ref().take(self.settings.batch_size.get()) {
                add(&mut self.pipeline, &self.settings, &message);
            }
            self.client.run::<Value>(&self.pipeline).await?;
        }
        if self.settings.wait {
            self.wait().await?;
        }
        Ok(())
    }

    async fn wait(&mut self) -> Result<(), Error> {
        let mut wait = Pipeline::with_capacity(1);
        wait.cmd("WAIT").arg(1).arg(self.settings.wait_timeout);
        let [replicas] = self.client.run::<[i64; 1]>(&wait).await?;
        if replicas == 0 {
            tracing::warn!("no Redis replica confirmed the last batch");
        }
        Ok(())
    }
}

fn add(pipeline: &mut Pipeline, settings: &Settings, message: &Message<'_>) {
    let key = message.key.unwrap_or(settings.null_key.as_bytes());
    let value = message.value.unwrap_or(settings.null_value.as_bytes());
    let entry = pipeline.cmd("XADD").arg(message.topic).arg("*");
    match settings.format {
        Format::Compact => entry.arg(key).arg(value),
        Format::Extended => entry.arg("key").arg(key).arg("value").arg(value),
    }
    .ignore();
}

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;

    use rivule_config::Properties;

    use super::{Batch, Pipeline, add};

    fn packed(options: &str) -> Result<String, Box<dyn StdError>> {
        let properties = Properties::parse(options)?;
        let mut batch = Batch::default();
        batch.draft("t").finish();
        batch.seal();
        let mut pipeline = Pipeline::new();
        let settings = properties.section("")?;
        batch.messages().for_each(|message| add(&mut pipeline, &settings, &message));
        Ok(String::from_utf8(pipeline.get_packed_pipeline())?.replace("\r\n", " "))
    }

    #[test]
    fn entries_follow_the_message_format() -> Result<(), Box<dyn StdError>> {
        let compact = "*5 $4 XADD $1 t $1 * $7 default $1 - ";
        assert_eq!(packed("null.value=-")?, compact);
        let extended = "*7 $4 XADD $1 t $1 * $3 key $7 default $5 value $7 default ";
        assert_eq!(packed("message.format=extended")?, extended);
        Ok(())
    }
}
