use std::time::Duration;

use async_nats::HeaderMap;
use async_nats::Subject;
use async_nats::jetstream::ErrorCode;
use async_nats::jetstream::consumer::{AckPolicy, DeliverPolicy, pull};
use async_nats::jetstream::context::{
    Context, CreateStreamErrorKind, GetStreamErrorKind, PublishError, PublishErrorKind,
};
use async_nats::jetstream::stream::{self, StorageType, Stream};
use bytes::Bytes;
use futures_util::TryStreamExt;
use rivule_config::{Properties, any_case};
use serde::Deserialize;
use tokio::time::{Instant, sleep};
use uuid::Uuid;

use super::{Error, Record, Store};
use crate::nats::Connection;

const BATCH: usize = 100;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Storage {
    File,
    Memory,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    #[serde(rename = "stream.name", default = "default_stream")]
    stream: Box<str>,
    #[serde(default = "default_subject")]
    subject: Box<str>,
    #[serde(rename = "storage.type", default = "default_storage", deserialize_with = "any_case")]
    storage: Storage,
    #[serde(default = "one")]
    replicas: usize,
    #[serde(rename = "max.age.ms", default)]
    max_age: i64,
    #[serde(rename = "max.bytes", default = "unlimited")]
    max_bytes: i64,
    #[serde(rename = "duplicate.window.ms", default = "default_window")]
    window: i64,
    #[serde(rename = "retry.delay.ms", default = "default_delay")]
    delay: u64,
    #[serde(rename = "max.retries", default = "default_retries")]
    retries: i64,
    #[serde(rename = "recovery.poll.interval.ms", default = "default_delay")]
    poll: u64,
    #[serde(rename = "recovery.timeout.ms", default = "default_timeout")]
    timeout: u64,
}

const KEYS: [&str; 11] = [
    "stream.name",
    "subject",
    "storage.type",
    "replicas",
    "max.age.ms",
    "max.bytes",
    "duplicate.window.ms",
    "retry.delay.ms",
    "max.retries",
    "recovery.poll.interval.ms",
    "recovery.timeout.ms",
];

fn default_stream() -> Box<str> {
    "debezium-schema-history".into()
}

fn default_subject() -> Box<str> {
    "debezium.schema.history".into()
}

const fn default_storage() -> Storage {
    Storage::File
}

const fn one() -> usize {
    1
}

const fn unlimited() -> i64 {
    -1
}

const fn default_window() -> i64 {
    120_000
}

const fn default_delay() -> u64 {
    100
}

const fn default_retries() -> i64 {
    20
}

const fn default_timeout() -> u64 {
    60_000
}

pub struct Plan(Connection, Settings);

impl Plan {
    pub fn new(properties: &Properties, prefix: &str) -> Result<Self, Error> {
        let connection = properties.section_without(prefix, &KEYS)?;
        Ok(Self(connection, properties.section_without(prefix, &Connection::KEYS)?))
    }
}

pub struct Nats {
    context: Context,
    settings: Settings,
    line: Vec<u8>,
}

fn failed(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Error {
    Error::Nats(error.into())
}

struct Iso(Duration);

impl std::fmt::Display for Iso {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let total = self.0.as_secs();
        let (hours, minutes, seconds) = (total / 3600, total / 60 % 60, total % 60);
        let nanos = self.0.subsec_nanos();
        f.write_str("PT")?;
        if hours > 0 {
            write!(f, "{hours}H")?;
        }
        if minutes > 0 {
            write!(f, "{minutes}M")?;
        }
        if seconds == 0 && nanos == 0 && total > 0 {
            return Ok(());
        }
        write!(f, "{seconds}")?;
        if nanos > 0 {
            let mut fraction = nanos;
            let mut width = 9;
            while fraction.is_multiple_of(10) {
                fraction /= 10;
                width -= 1;
            }
            write!(f, ".{fraction:0width$}")?;
        }
        f.write_str("S")
    }
}

const fn milliseconds(value: i64) -> Duration {
    Duration::from_millis(value.unsigned_abs())
}

impl Nats {
    pub async fn start(Plan(connection, settings): Plan) -> Result<Self, Error> {
        let (context, _) = connection.connect().await.map_err(Error::Nats)?;
        Ok(Self { context, settings, line: Vec::new() })
    }

    async fn info(&self) -> Result<Option<Stream>, Error> {
        match self.context.get_stream(&*self.settings.stream).await {
            Ok(stream) => Ok(Some(stream)),
            Err(error) => match error.kind() {
                GetStreamErrorKind::JetStream(api)
                    if api.error_code() == ErrorCode::STREAM_NOT_FOUND =>
                {
                    Ok(None)
                }
                _ => Err(Error::Store(
                    format!(
                        "Failed to check the schema history NATS stream '{}': {error}",
                        self.settings.stream
                    )
                    .into(),
                )),
            },
        }
    }

    fn warn_about(&self, config: &stream::Config) {
        let mut limits = Vec::new();
        if config.max_age > Duration::ZERO {
            limits.push(format!("'nats.max.age.ms' is {}", Iso(config.max_age)));
        }
        if config.max_bytes > 0 {
            limits.push(format!("'nats.max.bytes' is {} bytes", config.max_bytes));
        }
        if !limits.is_empty() {
            tracing::warn!(
                "NATS stream '{}' does not retain its schema history indefinitely ({}). Older schema history records will be discarded, and a later recovery will rebuild an incomplete schema. Remove the limit, or raise it enough to hold the entire history.",
                config.name,
                limits.join(" and ")
            );
        }
        let retries = u32::try_from(self.settings.retries).unwrap_or(u32::MAX);
        let retrying = Duration::from_millis(self.settings.delay) * retries;
        let window = config.duplicate_window;
        if window > Duration::ZERO && window < retrying {
            tracing::warn!(
                "NATS stream '{}' has a message ID duplicate window of {} ('nats.duplicate.window.ms'), which is shorter than the {} a publish can spend being retried, so a retry after a lost acknowledgement may be stored twice. Raise 'nats.duplicate.window.ms'.",
                config.name,
                Iso(window),
                Iso(retrying)
            );
        }
    }

    async fn publish(&self, id: &str, payload: &Bytes) -> Result<(), PublishError> {
        let mut attempt = 0;
        loop {
            let mut headers = HeaderMap::new();
            headers.insert("Nats-Msg-Id", id);
            let subject = Subject::from(&*self.settings.subject);
            let sent = async {
                self.context.publish_with_headers(subject, headers, payload.slice(..)).await?.await
            };
            let Err(error) = sent.await else { return Ok(()) };
            let retried = matches!(
                error.kind(),
                PublishErrorKind::TimedOut
                    | PublishErrorKind::BrokenPipe
                    | PublishErrorKind::StreamNotFound
            );
            let retries = self.settings.retries;
            if !retried || (retries >= 0 && attempt >= retries) {
                return Err(error);
            }
            attempt += 1;
            tracing::info!(%error, attempt, retries, "publishing the schema history record failed, it will be retried");
            sleep(Duration::from_millis(self.settings.delay)).await;
        }
    }
}

impl Store for Nats {
    async fn record(&mut self, record: &Record<'_>) -> Result<(), Error> {
        self.line.clear();
        record.compact(&mut self.line);
        let mut id = [0; 36];
        let id = &*Uuid::new_v4().hyphenated().encode_lower(&mut id);
        let payload = Bytes::from(std::mem::take(&mut self.line));
        let published = self.publish(id, &payload).await;
        self.line = payload.into();
        let Err(error) = published else { return Ok(()) };
        let gone = matches!(self.info().await, Ok(None));
        let stream = &self.settings.stream;
        Err(Error::Store(if gone {
            format!("NATS stream '{stream}' no longer exists, so the database schema history cannot be recorded. Any DDL that it held has been lost. Restart the connector with a 'recovery' snapshot to rebuild the schema history.").into()
        } else {
            format!("Failed to store schema history record: {error}").into()
        }))
    }

    async fn recover<E: From<Error>>(
        &mut self,
        each: &mut impl FnMut(Record<'_>) -> Result<(), E>,
    ) -> Result<(), E> {
        let subject = &*self.settings.subject;
        let name = self.context.stream_by_subject(subject).await.map_err(failed)?;
        let stream = self.context.get_stream(&name).await.map_err(failed)?;
        let config = pull::Config {
            deliver_policy: DeliverPolicy::All,
            ack_policy: AckPolicy::Explicit,
            filter_subject: subject.into(),
            ..pull::Config::default()
        };
        let mut consumer = stream.create_consumer(config).await.map_err(failed)?;
        let poll = Duration::from_millis(self.settings.poll);
        let deadline = Instant::now() + Duration::from_millis(self.settings.timeout);
        let drained = async {
            let mut pending = consumer.info().await.map_err(failed)?.num_pending;
            while Instant::now() < deadline {
                let mut batch = consumer
                    .fetch()
                    .max_messages(BATCH)
                    .expires(poll)
                    .messages()
                    .await
                    .map_err(failed)?;
                while let Some(message) = batch.try_next().await.map_err(failed)? {
                    let text = message.payload.trim_ascii();
                    if !text.is_empty() {
                        match Record::parse(&message.payload) {
                            Ok(record) if record.is_valid() => each(record)?,
                            Ok(_) => {
                                tracing::warn!(subject, "skipping an invalid schema history record");
                            }
                            Err(error) => {
                                tracing::warn!(%error, subject, "skipping a schema history record that could not be deserialized");
                            }
                        }
                    }
                    message.ack().await.map_err(failed)?;
                }
                pending = consumer.info().await.map_err(failed)?.num_pending;
                if pending == 0 {
                    break;
                }
            }
            Ok::<_, E>(pending)
        }
        .await;
        if let Err(error) = stream.delete_consumer(&consumer.cached_info().name).await {
            tracing::debug!(%error, "cannot remove the recovery consumer");
        }
        let pending = drained?;
        if pending > 0 {
            return Err(Error::Store(format!(
                "The database schema history couldn't be recovered: {pending} messages were still pending after {} ms. Consider increasing 'nats.recovery.timeout.ms'.",
                self.settings.timeout
            ).into()).into());
        }
        tracing::info!("Schema history recovery completed");
        Ok(())
    }

    async fn exists(&mut self) -> Result<bool, Error> {
        let Some(stream) = self.info().await? else { return Ok(false) };
        let info = stream.cached_info();
        self.warn_about(&info.config);
        Ok(info.state.messages > 0)
    }

    async fn storage_exists(&mut self) -> Result<bool, Error> {
        let exists = self.info().await?.is_some();
        let state = if exists { "exists" } else { "does not exist yet" };
        tracing::info!(stream = %self.settings.stream, "NATS stream used to store schema history {state}");
        Ok(exists)
    }

    async fn initialize(&mut self) -> Result<(), Error> {
        let settings = &self.settings;
        tracing::info!(stream = %settings.stream, "Creating NATS stream for schema history storage");
        let config = stream::Config {
            name: settings.stream.as_ref().into(),
            subjects: vec![settings.subject.as_ref().into()],
            storage: match settings.storage {
                Storage::File => StorageType::File,
                Storage::Memory => StorageType::Memory,
            },
            num_replicas: settings.replicas,
            max_age: if settings.max_age > 0 {
                milliseconds(settings.max_age)
            } else {
                Duration::ZERO
            },
            max_bytes: if settings.max_bytes > 0 { settings.max_bytes } else { -1 },
            duplicate_window: if settings.window > 0 {
                milliseconds(settings.window)
            } else {
                Duration::ZERO
            },
            ..stream::Config::default()
        };
        match self.context.create_stream(config).await {
            Ok(_) => Ok(()),
            Err(error) => match error.kind() {
                CreateStreamErrorKind::JetStream(api)
                    if api.error_code() == ErrorCode::STREAM_NAME_EXIST =>
                {
                    tracing::warn!(stream = %settings.stream, "NATS stream already exists with a different configuration; reusing the existing stream");
                    Ok(())
                }
                _ => Err(Error::Store(
                    format!("Failed to initialize NATS stream for schema history: {error}").into(),
                )),
            },
        }
    }

    async fn check_settings(&mut self) {
        match self.info().await {
            Ok(Some(stream)) => self.warn_about(&stream.cached_info().config),
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(%error, stream = %self.settings.stream, "Failed to check the settings of stream");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn durations_print_like_java() {
        use std::time::Duration;
        let iso = |millis| super::Iso(Duration::from_millis(millis)).to_string();
        assert_eq!(iso(0), "PT0S");
        assert_eq!(iso(120_000), "PT2M");
        assert_eq!(iso(3_723_500), "PT1H2M3.5S");
        assert_eq!(iso(7_200_000), "PT2H");
        assert_eq!(iso(250), "PT0.25S");
    }
}
