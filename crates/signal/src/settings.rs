use std::num::NonZeroU64;

use rivule_config::{Properties, int, items};
use serde::Deserialize;

use super::process::InProcess;
use super::{Error, Signaler};

const SECTION: &str = "debezium.source.signal.";
const CONSUMER: &str = "consumer";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Channel {
    Source,
    File,
    Kafka,
    #[serde(rename = "in-process")]
    InProcess,
}

#[derive(Debug, Deserialize)]
#[serde(default)]
pub struct Settings {
    #[serde(rename = "enabled.channels", deserialize_with = "items")]
    channels: Vec<Channel>,
    #[serde(rename = "poll.interval.ms")]
    pub(super) interval: NonZeroU64,
    #[serde(rename = "file")]
    file: String,
    #[serde(rename = "kafka.topic")]
    pub(super) topic: Option<String>,
    #[serde(rename = "kafka.bootstrap.servers")]
    pub(super) servers: Option<String>,
    #[serde(rename = "kafka.groupid")]
    pub(super) group: String,
    #[serde(rename = "kafka.poll.timeout.ms")]
    pub(super) timeout: u64,
    #[serde(rename = "emit.failure.max.retries", deserialize_with = "int")]
    pub emit_retries: u32,
    #[serde(rename = "emit.failure.backoff.ms")]
    pub emit_backoff: NonZeroU64,
    #[serde(skip)]
    pub(super) consumer: Vec<(String, String)>,
    #[serde(skip)]
    pub(super) in_process: InProcess,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            channels: vec![Channel::Source],
            interval: const { NonZeroU64::new(5000).expect("not zero") },
            file: "file-signals.txt".into(),
            topic: None,
            servers: None,
            group: "kafka-signal".into(),
            timeout: 0,
            emit_retries: 0,
            emit_backoff: const { NonZeroU64::new(10_000).expect("not zero") },
            consumer: Vec::new(),
            in_process: InProcess::default(),
        }
    }
}

impl Settings {
    pub const OPTIONS: [&'static str; 6] = [
        "signal.enabled.channels",
        "signal.emit.failure",
        "signal.poll.interval.ms",
        "signal.file",
        "signal.kafka",
        "signal.consumer",
    ];

    pub fn new(properties: &Properties) -> Result<Self, Error> {
        let owned: Vec<_> = Self::OPTIONS
            .iter()
            .filter_map(|option| option.strip_prefix("signal."))
            .filter(|option| *option != CONSUMER)
            .collect();
        let settings: Self = properties.lenient_within(SECTION, &owned)?;
        let consumer = properties.pairs("debezium.source.signal.consumer.");
        let consumer = consumer.map(|(key, value)| (key.into(), value.into())).collect();
        let in_process = InProcess::new(settings.reads_in_process());
        Ok(Self { consumer, in_process, ..settings })
    }

    #[must_use]
    pub fn reads_source(&self) -> bool {
        self.channels.contains(&Channel::Source)
    }

    #[must_use]
    pub const fn signaler(&self) -> &Signaler {
        self.in_process.signaler()
    }

    pub fn close(&self) {
        self.in_process.close();
    }

    pub(super) fn reads_in_process(&self) -> bool {
        self.channels.contains(&Channel::InProcess)
    }

    pub(super) fn reads_kafka(&self) -> bool {
        self.channels.contains(&Channel::Kafka)
    }

    pub(super) fn file(&self) -> Option<&str> {
        self.channels.contains(&Channel::File).then_some(&self.file)
    }
}
