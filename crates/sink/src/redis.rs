use std::num::NonZeroUsize;

use redis::Pipeline;
use rivule_client::{RedisClient, RedisSettings};
use rivule_config::{Properties, flag};
use serde::Deserialize;
use tokio::time::sleep;

use super::batch::{Batch, Message};
use super::error::Error;

const PREFIX: &str = "debezium.sink.redis.";
const HEARTBEATS: &str = "debezium.source.topic.heartbeat.prefix";
const BATCH: NonZeroUsize = NonZeroUsize::new(500).expect("not zero");
const UNCHANGED: u32 = 3;
const READINGS: &str = "debezium.sink.internal.redis.max.unchanged.memory.readings";

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    #[serde(rename = "null.key", default = "default::null")]
    null_key: String,
    #[serde(rename = "null.value", default = "default::null")]
    null_value: String,
    #[serde(rename = "batch.size", default = "default::batch")]
    batch_size: NonZeroUsize,
    #[serde(rename = "message.format", default)]
    format: Format,
    #[serde(
        rename = "skip.heartbeat.messages",
        default = "default::enabled",
        deserialize_with = "flag"
    )]
    skip_heartbeats: bool,
    #[serde(rename = "memory.limit.mb", default)]
    memory_limit: u64,
    #[serde(rename = "buffer.fill.rate", default = "default::rate")]
    rate: u64,
    #[serde(rename = "retry.max.attempts", default)]
    _attempts: Option<i32>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Format {
    #[default]
    Compact,
    Extended,
}

mod default {
    use std::num::NonZeroUsize;

    pub fn null() -> String {
        "default".into()
    }

    pub const fn batch() -> NonZeroUsize {
        super::BATCH
    }

    pub const fn enabled() -> bool {
        true
    }

    pub const fn rate() -> u64 {
        30_000
    }
}

pub struct Redis {
    client: RedisClient,
    pipeline: Pipeline,
    settings: Settings,
    heartbeats: Box<str>,
    memory: Memory,
    name: String,
}

#[derive(Debug, Default)]
struct Memory {
    limit: u64,
    rate: u64,
    used: u64,
    pending: u64,
    unchanged: u32,
    readings: u32,
}

impl Memory {
    fn fits(&mut self, info: &str, record: u64, records: u64) -> bool {
        let read = |name| {
            let mut lines = info.lines().filter_map(|line| line.split_once(':'));
            lines.find(|(key, _)| *key == name).and_then(|(_, value)| value.parse::<u64>().ok())
        };
        let allowed = read("maxmemory").unwrap_or(self.limit);
        let allowed = if self.limit > 0 { allowed.min(self.limit) } else { allowed };
        if allowed == 0 {
            return true;
        }
        let used = read("used_memory").unwrap_or_default();
        let (before, batch) = (self.pending, record * records);
        if used != self.used {
            (self.used, self.pending, self.unchanged) = (used, batch, 0);
        } else if self.unchanged < self.readings {
            self.unchanged += 1;
            self.pending += batch;
        }
        let fits = used + self.pending + record * self.rate < allowed;
        if !fits {
            self.pending = before;
        }
        fits
    }
}

impl Redis {
    pub async fn connect(properties: &Properties) -> Result<Self, Error> {
        let settings = properties.section_without::<Settings>(PREFIX, &RedisSettings::KEYS)?;
        Ok(Self {
            client: properties
                .section::<RedisSettings>(PREFIX)?
                .connect("debezium:redis:sink")
                .await?,
            pipeline: Pipeline::new(),
            heartbeats: properties.get(HEARTBEATS).unwrap_or("__debezium-heartbeat").into(),
            memory: Memory {
                limit: settings.memory_limit << 20,
                rate: settings.rate,
                readings: match properties.get(READINGS).map(str::trim) {
                    Some(text) => text
                        .parse()
                        .ok()
                        .filter(|&count| count >= 1)
                        .ok_or(Error::Option(READINGS))?,
                    None => UNCHANGED,
                },
                ..Memory::default()
            },
            settings,
            name: String::new(),
        })
    }

    pub async fn write(&mut self, batch: &Batch) -> Result<(), Error> {
        let Self { client, pipeline, settings, heartbeats, memory, name } = self;
        let skips = |topic: &str| settings.skip_heartbeats && topic.starts_with(&**heartbeats);
        let mut messages = batch.messages().filter(|message| !skips(message.topic)).peekable();
        let single_topic = client.is_cluster();
        while let Some(&first) = messages.peek() {
            let (size, mut count) = (size(settings, &first), 0);
            pipeline.clear();
            pipeline.atomic();
            let joins = |message: &Message<'_>| !single_topic || message.topic == first.topic;
            while count < settings.batch_size.get()
                && let Some(message) = messages.next_if(joins)
            {
                add(pipeline, settings, &message, name);
                count += 1;
            }
            while !memory.fits(&client.memory().await?, size, count as u64) {
                tracing::warn!("Redis has not enough memory for the next batch");
                sleep(client.wait_delay).await;
            }
            client.write(pipeline).await?;
        }
        Ok(())
    }
}

fn pair<'a>(settings: &'a Settings, message: &Message<'a>) -> (&'a [u8], &'a [u8]) {
    let key = message.key.unwrap_or(settings.null_key.as_bytes());
    (key, message.value.unwrap_or(settings.null_value.as_bytes()))
}

fn size(settings: &Settings, message: &Message<'_>) -> u64 {
    let (key, value) = pair(settings, message);
    let names = match settings.format {
        Format::Compact => 0,
        Format::Extended => {
            let headers = message.headers().map(|(name, value)| name.len() + value.len());
            "key".len() + "value".len() + headers.sum::<usize>()
        }
    };
    (message.topic.len() + key.len() + value.len() + names) as u64
}

fn add(pipeline: &mut Pipeline, settings: &Settings, message: &Message<'_>, name: &mut String) {
    let (key, value) = pair(settings, message);
    let entry = pipeline.cmd("XADD").arg(message.topic).arg("*");
    match settings.format {
        Format::Compact => {
            entry.arg(key).arg(value);
        }
        Format::Extended => {
            entry.arg("key").arg(key).arg("value").arg(value);
            for (header, value) in message.unique_headers() {
                name.clear();
                name.extend(header.chars().flat_map(char::to_uppercase));
                entry.arg(&*name).arg(value);
            }
        }
    }
    entry.ignore();
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::error::Error as StdError;

    use super::{Batch, Memory, Pipeline, Properties, add};

    fn packed(options: &str) -> Result<String, Box<dyn StdError>> {
        let properties = Properties::parse(options)?;
        let mut batch = Batch::default();
        let mut draft = batch.draft("t");
        draft.header("op", |out| {
            out.push(b'c');
            Ok::<_, Infallible>(())
        })?;
        draft.finish();
        batch.seal();
        let mut pipeline = Pipeline::new();
        let settings = properties.section("")?;
        let name = &mut String::new();
        batch.messages().for_each(|message| add(&mut pipeline, &settings, &message, name));
        Ok(String::from_utf8(pipeline.get_packed_pipeline())?.replace("\r\n", " "))
    }

    #[test]
    fn entries_follow_the_message_format() -> Result<(), Box<dyn StdError>> {
        let compact = "*5 $4 XADD $1 t $1 * $7 default $1 - ";
        assert_eq!(packed("null.value=-")?, compact);
        let extended = "*9 $4 XADD $1 t $1 * $3 key $7 default $5 value $7 default $2 OP $1 c ";
        assert_eq!(packed("message.format=extended")?, extended);
        Ok(())
    }

    #[test]
    fn memory_is_estimated_like_debezium() {
        let info = |used, most| format!("# Memory\r\nused_memory:{used}\r\nmaxmemory:{most}\r\n");
        let mut memory =
            Memory { limit: 1000, rate: 2, readings: super::UNCHANGED, ..Memory::default() };
        assert!(memory.fits(&info(5000, 0), 10, 10));
        assert!(memory.fits(&info(100, 900), 10, 10));
        assert_eq!((memory.used, memory.pending), (100, 100));
        assert!((0..5).all(|_| memory.fits(&info(100, 2000), 10, 10)));
        assert_eq!((memory.pending, memory.unchanged), (400, 3));
        assert!(!memory.fits(&info(900, 2000), 10, 10));
        assert_eq!((memory.used, memory.pending), (900, 400));
    }
}
