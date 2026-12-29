use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::mem::take;
use std::time::Duration;

use iso8601_duration::Duration as IsoDuration;
use rabbitmq_stream_client::error::StreamCreateError;
use rabbitmq_stream_client::types::{
    ByteCapacity, HashRoutingMurmurStrategy, Message as Record, ResponseCode, RoutingStrategy,
    StreamCreator, SuperStreamProducer,
};
use rabbitmq_stream_client::{
    ConfirmationStatus, Environment, NoDedup, Producer, TlsConfiguration,
};
use rivule_config::{Properties, flag};
use serde::{Deserialize, Deserializer};
use tokio::sync::mpsc::channel;
use tokio::time::timeout;

use crate::batch::{Batch, Message};
use crate::error::Error;

const PREFIX: &str = "debezium.sink.rabbitmqstream.";
const FRAME: usize = 1000 * 1000;
const OVERHEAD: usize = 32;
const UNITS: [(&str, u32); 4] = [("kb", 1), ("mb", 2), ("gb", 3), ("tb", 4)];
const ROUTE_BY_ID: RoutingStrategy =
    RoutingStrategy::HashRoutingStrategy(HashRoutingMurmurStrategy { routing_extractor: &id });

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    #[serde(default = "default::host", alias = "connection.host")]
    host: String,
    #[serde(default = "default::port", alias = "connection.port")]
    port: u16,
    #[serde(default = "default::user")]
    username: String,
    #[serde(default = "default::user")]
    password: String,
    #[serde(rename = "virtualhost", default = "default::vhost")]
    vhost: String,
    #[serde(rename = "requestedheartbeat", default = "default::heartbeat")]
    heartbeat: u32,
    #[serde(default = "default::id")]
    id: String,
    #[serde(rename = "tls.enable", default, deserialize_with = "flag")]
    tls: bool,
    #[serde(rename = "tls.truststore.type", default)]
    _truststore: Store,
    #[serde(rename = "tls.truststore.filepath")]
    roots: Option<String>,
    #[serde(rename = "tls.keystore.type", default)]
    _keystore: Store,
    #[serde(rename = "tls.keystore.certificatefilepath")]
    certificate: Option<String>,
    #[serde(rename = "tls.keystore.keyfilepath")]
    key: Option<String>,
    stream: Option<String>,
    #[serde(rename = "stream.maxage", default, deserialize_with = "age")]
    max_age: Option<Duration>,
    #[serde(rename = "stream.maxlength", default, deserialize_with = "bytes")]
    max_length: Option<u64>,
    #[serde(rename = "stream.maxsegmentsize", default, deserialize_with = "bytes")]
    max_segment: Option<u64>,
    #[serde(rename = "superstream.enable", default, deserialize_with = "flag")]
    partitioned: bool,
    #[serde(rename = "superstream.partitions", default = "default::partitions")]
    partitions: usize,
    #[serde(rename = "superstream.bindingkeys")]
    binding_keys: Option<Vec<String>>,
    #[serde(rename = "producer.filtervalue")]
    filter: Option<String>,
    #[serde(rename = "producer.batchsize", default = "default::batch")]
    batch: usize,
    #[serde(rename = "batchconfirmtimeout", default = "default::confirm")]
    confirm: u64,
    #[serde(rename = "null.value", default = "default::null")]
    null: String,
    #[serde(rename = "rpctimeout")]
    _rpc_timeout: Option<String>,
    #[serde(rename = "requestedmaxframesize")]
    _frame: Option<String>,
    #[serde(rename = "maxproducersbyconnection")]
    _max_producers: Option<String>,
    #[serde(rename = "maxtrackingconsumersbyconnection")]
    _max_tracking: Option<String>,
    #[serde(rename = "maxconsumersbyconnection")]
    _max_consumers: Option<String>,
    #[serde(rename = "lazyinitialization")]
    _lazy: Option<String>,
    #[serde(rename = "forceleaderforproducers")]
    _leader: Option<String>,
    #[serde(rename = "locatorconnectioncount")]
    _locators: Option<String>,
    #[serde(rename = "producer.subentrysize")]
    _sub_entry: Option<String>,
    #[serde(rename = "producer.maxunconfirmedmessages")]
    _unconfirmed: Option<String>,
    #[serde(rename = "producer.batchpublishingdelay")]
    _delay: Option<String>,
    #[serde(rename = "producer.confirmtimeout")]
    _confirm: Option<String>,
    #[serde(rename = "producer.enqueuetimeout")]
    _enqueue: Option<String>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
enum Store {
    #[default]
    #[serde(rename = "PEM", alias = "pem")]
    Pem,
}

mod default {
    pub fn host() -> String {
        "localhost".into()
    }

    pub const fn port() -> u16 {
        5552
    }

    pub fn user() -> String {
        "guest".into()
    }

    pub fn vhost() -> String {
        "/".into()
    }

    pub const fn heartbeat() -> u32 {
        60
    }

    pub fn id() -> String {
        "rabbitmq-stream".into()
    }

    pub const fn partitions() -> usize {
        3
    }

    pub const fn batch() -> usize {
        100
    }

    pub const fn confirm() -> u64 {
        30
    }

    pub fn null() -> String {
        "default".into()
    }
}

enum Target {
    Stream(Producer<NoDedup>),
    Partitions(Box<SuperStreamProducer<NoDedup>>),
}

pub struct RabbitStream {
    environment: Environment,
    settings: Settings,
    targets: HashMap<Box<str>, Target>,
}

fn age<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Duration>, D::Error> {
    let text = String::deserialize(deserializer)?;
    let age = text.parse::<IsoDuration>().ok().and_then(|age| age.to_std());
    age.map(Some).ok_or_else(|| serde::de::Error::custom("not an ISO 8601 duration"))
}

fn bytes<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<u64>, D::Error> {
    let text = String::deserialize(deserializer)?.to_ascii_lowercase();
    let unit = UNITS.iter().find_map(|(unit, power)| Some((text.strip_suffix(unit)?, *power)));
    let (number, power) = unit.unwrap_or((&text, 0));
    let number = number.trim().parse::<u64>().map_err(serde::de::Error::custom)?;
    let bytes = number.checked_mul(1000_u64.pow(power));
    bytes.map(Some).ok_or_else(|| serde::de::Error::custom("too many bytes"))
}

fn size(message: &Message<'_>) -> usize {
    let part = |part: Option<&[u8]>| part.map_or(0, <[u8]>::len) + OVERHEAD;
    let headers = message.headers().map(|(name, value)| name.len() + part(Some(value)));
    part(message.key) + part(message.value) + headers.sum::<usize>()
}

fn existing(created: Result<(), StreamCreateError>) -> Result<(), StreamCreateError> {
    match created {
        Err(StreamCreateError::Create { status: ResponseCode::StreamAlreadyExists, .. }) => Ok(()),
        created => created,
    }
}

fn id(record: &Record) -> String {
    let id = record.properties().and_then(|properties| properties.message_id.as_ref());
    id.and_then(|id| id.to_owned().try_into().ok()).unwrap_or_default()
}

impl Settings {
    fn tls(&self) -> Result<TlsConfiguration, Error> {
        if !self.tls {
            return Ok(TlsConfiguration::default());
        }
        let roots = self.roots.as_deref().ok_or(Error::StreamTls("a truststore is needed"))?;
        let builder = TlsConfiguration::builder().add_root_certificates(roots);
        let builder = match (&self.certificate, &self.key) {
            (Some(certificate), Some(key)) => {
                builder.add_client_certificates_keys(certificate, key)
            }
            (None, None) => builder,
            _ => {
                return Err(Error::StreamTls(
                    "certificateFilePath and keyFilePath belong together",
                ));
            }
        };
        builder.build().map_err(Error::StreamTls)
    }

    fn record(&self, message: &Message<'_>) -> Result<Record, Error> {
        let mut properties = Record::builder().application_properties();
        for (name, value) in message.unique_headers() {
            properties = properties.insert(name, str::from_utf8(value)?);
        }
        let key = message.key_text()?.ok_or(Error::NoKey)?;
        let record =
            properties.message_builder().properties().message_id(key.to_owned()).message_builder();
        Ok(record.body(message.value.unwrap_or(self.null.as_bytes())).build())
    }
}

impl RabbitStream {
    pub async fn connect(properties: &Properties) -> Result<Self, Error> {
        let settings = properties.section_without::<Settings>(PREFIX, &[])?;
        let environment = Environment::builder()
            .host(&settings.host)
            .port(settings.port)
            .username(&settings.username)
            .password(&settings.password)
            .virtual_host(&settings.vhost)
            .heartbeat(settings.heartbeat)
            .client_provided_name(&settings.id)
            .load_balancer_mode(true)
            .tls(settings.tls()?);
        let environment = environment.build().await?;
        Ok(Self { environment, settings, targets: HashMap::new() })
    }

    async fn create(
        environment: &Environment,
        settings: &Settings,
        name: &str,
    ) -> Result<(), Error> {
        let creator = environment.stream_creator();
        let creator = settings.max_age.into_iter().fold(creator, StreamCreator::max_age);
        let length = settings.max_length.map(ByteCapacity::B).into_iter();
        let creator = length.fold(creator, StreamCreator::max_length);
        let segment = settings.max_segment.map(ByteCapacity::B).into_iter();
        let creator = segment.fold(creator, StreamCreator::max_segment_size);
        let created = if settings.partitioned {
            let keys = settings.binding_keys.as_ref().map(|keys| keys.iter().map(String::to_owned));
            creator
                .create_super_stream(name, settings.partitions, keys.map(Iterator::collect))
                .await
        } else {
            creator.create(name).await
        };
        Ok(existing(created)?)
    }

    async fn open(
        environment: &Environment,
        settings: &Settings,
        name: &str,
    ) -> Result<Target, Error> {
        Self::create(environment, settings, name).await?;
        let filter = settings.filter.as_deref().map(|name| {
            let name = name.to_owned();
            move |record: &Record| {
                let value = record.application_properties().and_then(|all| all.get(name.as_str()));
                value.and_then(|value| value.to_owned().try_into().ok()).unwrap_or_default()
            }
        });
        Ok(if settings.partitioned {
            let producer = environment.super_stream_producer(ROUTE_BY_ID);
            let producer =
                filter.into_iter().fold(producer, |of, name| of.filter_value_extractor(name));
            Target::Partitions(producer.build(name).await?.into())
        } else {
            let producer = environment.producer().batch_size(settings.batch.max(1));
            let producer =
                filter.into_iter().fold(producer, |of, name| of.filter_value_extractor(name));
            Target::Stream(producer.build(name).await?)
        })
    }

    pub async fn write(&mut self, batch: &Batch) -> Result<(), Error> {
        let limit = Duration::from_secs(self.settings.confirm);
        timeout(limit, self.publish(batch)).await.map_err(|_| Error::Timeout)?
    }

    async fn publish(&mut self, batch: &Batch) -> Result<(), Error> {
        let Self { environment, settings, targets } = self;
        let shared = settings.stream.as_deref();
        let name = |topic| shared.unwrap_or(topic);
        let messages = batch.sorted(|topic| if shared.is_some() { "" } else { topic });
        for messages in messages.chunk_by(|left, right| name(left.topic) == name(right.topic)) {
            let name = name(messages[0].topic);
            let target = match targets.entry(name.into()) {
                Entry::Occupied(target) => target.into_mut(),
                Entry::Vacant(place) => {
                    place.insert(Self::open(environment, settings, name).await?)
                }
            };
            let mut records = Vec::with_capacity(messages.len());
            let mut room = FRAME;
            for message in messages {
                let size = size(message);
                if size > FRAME {
                    return Err(Error::TooLarge(size));
                }
                if size > room {
                    target.send(take(&mut records)).await?;
                    room = FRAME;
                }
                room -= size;
                records.push(settings.record(message)?);
            }
            target.send(records).await?;
        }
        Ok(())
    }
}

impl Target {
    async fn send(&mut self, records: Vec<Record>) -> Result<(), Error> {
        let failed = match self {
            Self::Stream(producer) => {
                let count = records.len();
                let sent = producer.batch_send_with_confirm(records).await?;
                count.saturating_sub(sent.iter().filter(|status| status.confirmed()).count())
            }
            Self::Partitions(producer) => {
                let mut pending = Vec::with_capacity(records.len());
                for record in records {
                    let (sender, receiver) = channel(1);
                    let confirm = move |status: Result<ConfirmationStatus, _>| {
                        let _ = sender.try_send(status.is_ok_and(|status| status.confirmed()));
                        async {}
                    };
                    producer.send(record, confirm).await?;
                    pending.push(receiver);
                }
                let mut failed = 0;
                for mut confirmed in pending {
                    failed += usize::from(confirmed.recv().await != Some(true));
                }
                failed
            }
        };
        Error::rejected(failed)
    }
}

#[cfg(test)]
mod tests {
    use rabbitmq_stream_client::error::StreamCreateError;
    use rabbitmq_stream_client::types::ResponseCode;

    use super::existing;

    #[test]
    fn only_an_existing_stream_is_used_like_the_java_creator() {
        let refused = |status| Err(StreamCreateError::Create { stream: "t".into(), status });
        assert!(existing(Ok(())).is_ok());
        assert!(existing(refused(ResponseCode::StreamAlreadyExists)).is_ok());
        assert!(existing(refused(ResponseCode::PreconditionFailed)).is_err());
        assert!(existing(refused(ResponseCode::AccessRefused)).is_err());
    }
}
