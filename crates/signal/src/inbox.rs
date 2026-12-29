use std::fs::{OpenOptions, read_to_string};
use std::io::ErrorKind;
use std::iter::from_fn;
use std::time::{Duration, Instant};

use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::{Message, TopicPartitionList};
use rivule_client::KafkaOptions;
use serde::de::IgnoredAny;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use serde_json::value::RawValue;
use tokio::task::block_in_place;

use super::process::InProcess;
use super::{Error, Settings, Signal};

pub struct Inbox<'s> {
    file: Option<&'s str>,
    kafka: Option<Kafka<'s>>,
    in_process: Option<&'s InProcess>,
    interval: Duration,
    last: Option<Instant>,
}

struct Kafka<'s> {
    consumer: BaseConsumer,
    name: &'s str,
    timeout: Duration,
}

impl<'s> Inbox<'s> {
    pub fn open(settings: &'s Settings, name: &'s str) -> Result<Self, Error> {
        let kafka = settings.reads_kafka().then(|| Kafka::open(settings, name)).transpose()?;
        let interval = Duration::from_millis(settings.interval.get());
        let in_process = settings.reads_in_process().then_some(&settings.in_process);
        if in_process.is_some() {
            tracing::info!("Reading signals from in-process channel");
        }
        Ok(Self { file: settings.file(), kafka, in_process, interval, last: None })
    }

    #[must_use]
    pub fn until_due(&self) -> Option<Duration> {
        (self.file.is_some() || self.kafka.is_some() || self.in_process.is_some()).then(|| {
            self.last.map_or(Duration::ZERO, |last| self.interval.saturating_sub(last.elapsed()))
        })
    }

    pub fn read(&mut self) -> Vec<String> {
        self.last = Some(Instant::now());
        let kafka = self.kafka.as_ref().map(|kafka| block_in_place(|| kafka.read().collect()));
        let mut signals: Vec<String> = kafka.unwrap_or_default();
        signals.extend(self.file.map(lines).unwrap_or_default());
        signals
    }

    #[must_use]
    pub fn signal(&self) -> Option<Signal> {
        self.in_process?.read()
    }
}

fn lines(path: &str) -> Vec<String> {
    let taken = read_to_string(path).and_then(|text| {
        if !text.is_empty() {
            OpenOptions::new().write(true).truncate(true).open(path)?;
        }
        Ok(text)
    });
    match taken {
        Ok(text) => text.lines().filter(|line| complete(line)).map(Into::into).collect(),
        Err(error) if error.kind() == ErrorKind::NotFound => Vec::new(),
        Err(error) => {
            tracing::warn!(%error, path, "the signal file cannot be read");
            Vec::new()
        }
    }
}

#[derive(Deserialize)]
struct Fields {
    #[serde(default, deserialize_with = "present")]
    id: bool,
    #[serde(rename = "type", default, deserialize_with = "present")]
    kind: bool,
    #[serde(default, deserialize_with = "present")]
    data: bool,
}

fn present<'de, D: Deserializer<'de>>(deserializer: D) -> Result<bool, D::Error> {
    IgnoredAny::deserialize(deserializer).map(|_| true)
}

fn complete(line: &str) -> bool {
    if line.trim().is_empty() {
        return false;
    }
    match serde_json::from_str::<Fields>(line) {
        Ok(Fields { id: true, kind: true, data: true }) | Err(_) => true,
        Ok(_) => {
            tracing::warn!(line, "Skipped signal due to a parse error");
            false
        }
    }
}

#[derive(Deserialize, Serialize)]
struct Record<'a> {
    #[serde(default, deserialize_with = "string", skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    #[serde(rename = "type", default, deserialize_with = "string")]
    kind: Option<String>,
    #[serde(borrow)]
    data: &'a RawValue,
}

fn string<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<String>, D::Error> {
    Ok(match Value::deserialize(deserializer)? {
        Value::String(text) => Some(text),
        _ => None,
    })
}

fn record(text: &str) -> String {
    let record = serde_json::from_str::<Record<'_>>(text).ok();
    record.and_then(|record| serde_json::to_string(&record).ok()).unwrap_or_else(|| text.into())
}

impl<'s> Kafka<'s> {
    fn open(settings: &'s Settings, name: &'s str) -> Result<Self, Error> {
        let mut config = ClientConfig::new();
        config
            .set("bootstrap.servers", settings.servers.as_deref().ok_or(Error::NoServers)?)
            .set("group.id", &settings.group)
            .set("auto.offset.reset", "earliest");
        let consumer = settings.consumer.iter().map(|(key, value)| (key.as_str(), value.as_str()));
        for (key, value) in KafkaOptions::from_java(consumer)?.pairs() {
            config.set(key, value);
        }
        let consumer = config.create::<BaseConsumer>()?;
        let mut assignment = TopicPartitionList::new();
        match &settings.topic {
            Some(topic) => assignment.add_partition(topic, 0),
            None => assignment.add_partition(&format!("{name}-signal"), 0),
        };
        consumer.assign(&assignment)?;
        Ok(Self { consumer, name, timeout: Duration::from_millis(settings.timeout) })
    }

    fn read(&self) -> impl Iterator<Item = String> {
        let messages = from_fn(|| {
            let message = self.consumer.poll(self.timeout)?;
            message.inspect_err(|error| tracing::warn!(%error, "cannot read the signal topic")).ok()
        });
        messages.filter_map(|message| {
            if message.key() != Some(self.name.as_bytes()) {
                tracing::info!("a signal for another connector was skipped");
                return None;
            }
            Some(record(str::from_utf8(message.payload()?).ok()?))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{complete, record};

    #[test]
    fn file_signals_need_an_id_a_type_and_data() {
        assert!(complete(r#"{"id":"1","type":"log","data":{}}"#));
        assert!(!complete(r#"{"type":"log","data":{}}"#));
        assert!(!complete(r#"{"id":"1","data":{}}"#));
        assert!(complete(r#"{"id":null,"type":null,"data":null}"#));
        assert!(!complete("   "));
        assert!(complete("not json"));
    }

    #[test]
    fn kafka_signals_read_fields_like_document_get_string() {
        assert_eq!(
            record(r#"{"id":7,"type":true,"data":{"a":1}}"#),
            r#"{"type":null,"data":{"a":1}}"#
        );
        assert_eq!(record(r#"{"id":null,"data":{}}"#), r#"{"type":null,"data":{}}"#);
        assert_eq!(
            record(r#"{"id":"1","type":"log","data":{}}"#),
            r#"{"id":"1","type":"log","data":{}}"#
        );
        assert_eq!(record(r#"{"id":"1","type":"log"}"#), r#"{"id":"1","type":"log"}"#);
    }
}
