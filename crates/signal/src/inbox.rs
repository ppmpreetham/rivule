use std::fs::{OpenOptions, read_to_string};
use std::io::ErrorKind;
use std::iter::from_fn;
use std::time::{Duration, Instant};

use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::{Message, TopicPartitionList};
use rivule_client::KafkaOptions;
use rivule_config::java_trim;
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
    stopped: bool,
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
        Ok(Self { file: settings.file(), kafka, in_process, interval, last: None, stopped: false })
    }

    #[must_use]
    pub fn until_due(&self) -> Option<Duration> {
        let reads = self.file.is_some() || self.kafka.is_some() || self.in_process.is_some();
        (reads && !self.stopped).then(|| {
            self.last.map_or(Duration::ZERO, |last| self.interval.saturating_sub(last.elapsed()))
        })
    }

    pub fn read(&mut self) -> Vec<String> {
        self.last = Some(Instant::now());
        let kafka = self.kafka.as_ref().map(|kafka| block_in_place(|| kafka.read()));
        let Some(mut signals) = kafka.unwrap_or_default() else {
            tracing::warn!(
                "a Kafka signal has no object data; signal polling stops like Java's signal processor after its NullPointerException"
            );
            self.stopped = true;
            return Vec::new();
        };
        signals.extend(self.file.map(lines).unwrap_or_default());
        signals
    }

    #[must_use]
    pub fn signal(&self) -> Option<Signal> {
        if self.stopped {
            return None;
        }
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
    #[serde(borrow, default)]
    data: Option<&'a RawValue>,
}

fn string<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<String>, D::Error> {
    Ok(match Value::deserialize(deserializer)? {
        Value::String(text) => Some(text),
        _ => None,
    })
}

#[derive(Debug, PartialEq, Eq)]
enum Read {
    Signal(String),
    Skipped,
    NoData,
}

fn record(text: &str) -> Read {
    if text.is_empty() {
        return Read::Skipped;
    }
    let parsed = if java_trim(text).starts_with('{') {
        serde_json::from_str::<Record<'_>>(text)
    } else {
        Err(serde::de::Error::custom("Expected data to start with an Object"))
    };
    let record = match parsed {
        Ok(record) => record,
        Err(error) => {
            tracing::error!(%error, signal = text, "Skipped signal due to an error");
            return Read::Skipped;
        }
    };
    if record.data.is_none_or(|data| !data.get().starts_with('{')) {
        return Read::NoData;
    }
    serde_json::to_string(&record).map_or(Read::Skipped, Read::Signal)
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

    fn read(&self) -> Option<Vec<String>> {
        let messages = from_fn(|| {
            let message = self.consumer.poll(self.timeout)?;
            message.inspect_err(|error| tracing::warn!(%error, "cannot read the signal topic")).ok()
        });
        let signals = messages.filter_map(|message| {
            if message.key() != Some(self.name.as_bytes()) {
                tracing::info!("a signal for another connector was skipped");
                return None;
            }
            Some(record(&String::from_utf8_lossy(message.payload()?)))
        });
        let read = signals.collect::<Vec<_>>();
        if read.contains(&Read::NoData) {
            return None;
        }
        let signals = read.into_iter().filter_map(|read| match read {
            Read::Signal(text) => Some(text),
            Read::Skipped | Read::NoData => None,
        });
        Some(signals.collect())
    }
}

#[cfg(test)]
mod tests {
    use super::{Read, complete, record};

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
            Read::Signal(r#"{"type":null,"data":{"a":1}}"#.into())
        );
        assert_eq!(
            record(r#"{"id":null,"data":{}}"#),
            Read::Signal(r#"{"type":null,"data":{}}"#.into())
        );
        assert_eq!(
            record(r#"{"id":"1","type":"log","data":{}}"#),
            Read::Signal(r#"{"id":"1","type":"log","data":{}}"#.into())
        );
    }

    #[test]
    fn kafka_signals_without_object_data_fail_like_java() {
        for text in [
            r#"{"id":"1","type":"log"}"#,
            r#"{"id":"1","type":"log","data":null}"#,
            r#"{"id":"1","type":"log","data":"x"}"#,
            r#"{"id":"1","type":"log","data":[1]}"#,
        ] {
            assert_eq!(record(text), Read::NoData, "{text}");
        }
        for text in ["not json", "[]", r#"["1","log",{"a":1}]"#, "", "{"] {
            assert_eq!(record(text), Read::Skipped, "{text}");
        }
    }
}
