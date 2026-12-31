use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::io::Cursor;
use std::mem::take;
use std::time::Duration;

use iso8601_duration::Duration as IsoDuration;
use murmur3::murmur3_32;
use rabbitmq_stream_client::error::StreamCreateError;
use rabbitmq_stream_client::types::{ByteCapacity, Message as Record, ResponseCode, StreamCreator};
use rabbitmq_stream_client::{
    Client, ClientOptions, Dedup, Environment, NoDedup, Producer, ProducerBuilder, TlsConfiguration,
};
use rivule_config::{Properties, flag};
use serde::{Deserialize, Deserializer};
use tokio::time::timeout;

use crate::batch::{Batch, Message};
use crate::error::Error;

const PREFIX: &str = "debezium.sink.rabbitmqstream.";
const FRAME: usize = 1000 * 1000;
const OVERHEAD: usize = 32;
const NEGOTIATED: usize = 1024 * 1024;
const HEADER: usize = 64;
const UNITS: [(&str, u32); 4] = [("kb", 1), ("mb", 2), ("gb", 3), ("tb", 4)];
const CLIENT: &str = "clientProperty.";
const SEED: u32 = 104_729;

#[derive(Deserialize)]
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
    #[serde(rename = "tls.verify.hostname", default, deserialize_with = "flag")]
    verify: bool,
    #[serde(rename = "tls.truststore.password")]
    _trust_password: Option<String>,
    #[serde(rename = "tls.keystore.filepath")]
    _key_store: Option<String>,
    #[serde(rename = "tls.keystore.password")]
    key_password: Option<String>,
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
    #[serde(rename = "producer.name")]
    name: Option<String>,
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
    #[serde(rename = "requestedmaxframesize", default)]
    frame: u32,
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

enum Writer {
    Plain(Producer<NoDedup>),
    Named(Producer<Dedup>),
}

enum Target {
    Stream(Writer),
    Partitions(Vec<(String, Option<Writer>)>),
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

fn size(message: &Message<'_>, filter: Option<&str>) -> usize {
    let part = |part: Option<&[u8]>| part.map_or(0, <[u8]>::len) + OVERHEAD;
    let headers = message.headers().map(|(name, value)| {
        let filtered = if filter == Some(name) { part(Some(value)) } else { 0 };
        name.len() + part(Some(value)) + filtered
    });
    part(message.key) + part(message.value) + headers.sum::<usize>()
}

fn existing(created: Result<(), StreamCreateError>) -> Result<(), StreamCreateError> {
    match created {
        Err(StreamCreateError::Create { status: ResponseCode::StreamAlreadyExists, .. }) => Ok(()),
        created => created,
    }
}

fn filter_value(record: &Record, name: &str) -> String {
    let value = record.application_properties().and_then(|all| all.get(name));
    let value = value.and_then(|value| value.to_owned().try_into().ok());
    value.unwrap_or_else(|| {
        tracing::warn!(
            "Property '{name}' not found in message application properties. Filter will return null."
        );
        String::new()
    })
}

fn route(key: &str, partitions: usize) -> usize {
    let hash = murmur3_32(&mut Cursor::new(key.as_bytes()), SEED).unwrap_or_default();
    usize::try_from(hash).map_or(0, |hash| hash % partitions.max(1))
}

fn configured<T>(producer: ProducerBuilder<T>, settings: &Settings) -> ProducerBuilder<T> {
    let producer = producer.batch_size(settings.batch.max(1));
    let filter = settings.filter.as_deref().map(|name| {
        let name = name.to_owned();
        move |record: &Record| filter_value(record, &name)
    });
    filter.into_iter().fold(producer, ProducerBuilder::filter_value_extractor)
}

fn client_properties(properties: &Properties) {
    for (name, _) in properties.pairs(&format!("{PREFIX}{CLIENT}")) {
        tracing::warn!(
            "{PREFIX}{CLIENT}{name} has no effect, the client crate sends only its own client properties"
        );
    }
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

    fn options(&self) -> Result<ClientOptions, Error> {
        Ok(ClientOptions::builder()
            .host(&self.host)
            .port(self.port)
            .user(&self.username)
            .password(&self.password)
            .v_host(&self.vhost)
            .heartbeat(self.heartbeat)
            .max_frame_size(self.frame)
            .client_provided_name(self.id.as_str().into())
            .load_balancer_mode(true)
            .tls(self.tls()?)
            .build())
    }

    fn frame(&self) -> usize {
        match usize::try_from(self.frame) {
            Ok(0) | Err(_) => FRAME,
            Ok(frame) => frame.min(NEGOTIATED).saturating_sub(HEADER).min(FRAME),
        }
    }

    async fn partitions(&self, name: &str) -> Result<Vec<String>, Error> {
        let client = Client::connect(self.options()?).await?;
        let partitions = client.partitions(name.into()).await;
        if let Err(error) = client.close().await {
            tracing::warn!(%error, "the RabbitMQ stream locator connection did not close");
        }
        let partitions = partitions?;
        if partitions.is_ok() && !partitions.streams.is_empty() {
            Ok(partitions.streams)
        } else {
            Err(Error::NoPartitions(name.into()))
        }
    }

    fn record(&self, message: &Message<'_>, partitions: usize) -> Result<(usize, Record), Error> {
        let mut properties = Record::builder().application_properties();
        for (name, value) in message.unique_headers() {
            properties = properties.insert(name, str::from_utf8(value)?);
        }
        let key = message.key_text()?.ok_or(Error::NoKey)?;
        let route = if partitions > 1 { route(key, partitions) } else { 0 };
        let record =
            properties.message_builder().properties().message_id(key.to_owned()).message_builder();
        Ok((route, record.body(message.value.unwrap_or(self.null.as_bytes())).build()))
    }

    fn warn(&self) {
        if !self.tls {
            return;
        }
        if !self.verify {
            tracing::warn!(
                "{PREFIX}tls.verify.hostname=false has no effect, the server name is always checked"
            );
        }
        if self.key_password.is_some() {
            tracing::warn!(
                "{PREFIX}tls.keyStore.password has no effect, the PEM key must not be encrypted"
            );
        }
    }

    fn producer(&self) -> Option<&str> {
        self.name.as_deref().filter(|name| !name.is_empty())
    }
}

impl Writer {
    async fn open(
        environment: &Environment,
        settings: &Settings,
        name: &str,
    ) -> Result<Self, Error> {
        let producer = environment.producer();
        Ok(match settings.producer() {
            Some(producer_name) => {
                Self::Named(configured(producer.name(producer_name), settings).build(name).await?)
            }
            None => Self::Plain(configured(producer, settings).build(name).await?),
        })
    }

    async fn send(&mut self, records: Vec<Record>) -> Result<usize, Error> {
        let count = records.len();
        let sent = match self {
            Self::Plain(producer) => producer.batch_send_with_confirm(records).await?,
            Self::Named(producer) => producer.batch_send_with_confirm(records).await?,
        };
        Ok(count.saturating_sub(sent.iter().filter(|status| status.confirmed()).count()))
    }
}

impl RabbitStream {
    pub async fn connect(properties: &Properties) -> Result<Self, Error> {
        let settings = properties.lenient::<Settings>(PREFIX, &[CLIENT])?;
        client_properties(properties);
        settings.warn();
        let environment = Environment::from_client_option(settings.options()?).await?;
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
        Ok(if settings.partitioned {
            let partitions = settings.partitions(name).await?;
            Target::Partitions(partitions.into_iter().map(|partition| (partition, None)).collect())
        } else {
            Target::Stream(Writer::open(environment, settings, name).await?)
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
            let partitions = target.width();
            let mut records: Vec<Vec<Record>> = (0..partitions).map(|_| Vec::new()).collect();
            let frame = settings.frame();
            let mut room = frame;
            for message in messages {
                let size = size(message, settings.filter.as_deref());
                if size > frame {
                    return Err(Error::TooLarge(size));
                }
                if size > room {
                    target.send(environment, settings, &mut records).await?;
                    room = frame;
                }
                room -= size;
                let (route, record) = settings.record(message, partitions)?;
                records[route].push(record);
            }
            target.send(environment, settings, &mut records).await?;
        }
        Ok(())
    }
}

impl Target {
    const fn width(&self) -> usize {
        match self {
            Self::Stream(_) => 1,
            Self::Partitions(partitions) => partitions.len(),
        }
    }

    async fn send(
        &mut self,
        environment: &Environment,
        settings: &Settings,
        records: &mut [Vec<Record>],
    ) -> Result<(), Error> {
        let mut failed = 0;
        match self {
            Self::Stream(writer) => {
                for chunk in records.iter_mut().filter(|chunk| !chunk.is_empty()) {
                    failed += writer.send(take(chunk)).await?;
                }
            }
            Self::Partitions(partitions) => {
                for ((name, writer), chunk) in partitions.iter_mut().zip(records) {
                    if chunk.is_empty() {
                        continue;
                    }
                    let writer = match writer {
                        Some(writer) => writer,
                        None => writer.insert(Writer::open(environment, settings, name).await?),
                    };
                    failed += writer.send(take(chunk)).await?;
                }
            }
        }
        Error::rejected(failed)
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;

    use rabbitmq_stream_client::error::StreamCreateError;
    use rabbitmq_stream_client::types::{Message as Record, ResponseCode};
    use rivule_config::Properties;

    use super::{CLIENT, FRAME, PREFIX, Settings, existing, filter_value, route};

    fn settings(option: &str) -> Result<Settings, Box<dyn StdError>> {
        let properties = Properties::parse(&format!("{PREFIX}{option}"))?;
        Ok(properties.lenient::<Settings>(PREFIX, &[CLIENT])?)
    }

    #[test]
    fn a_named_producer_deduplicates_and_an_empty_name_is_none_like_java()
    -> Result<(), Box<dyn StdError>> {
        assert_eq!(settings("producer.name=orders")?.producer(), Some("orders"));
        assert_eq!(settings("producer.name=")?.producer(), None);
        assert_eq!(settings("host=h")?.producer(), None);
        Ok(())
    }

    #[test]
    fn client_properties_and_unknown_keys_are_accepted_like_java() -> Result<(), Box<dyn StdError>>
    {
        assert_eq!(settings("clientProperty.connection_name=x")?.batch, 100);
        assert_eq!(settings("no.such.option=1")?.batch, 100);
        assert!(settings("producer.batchSize=x").is_err());
        Ok(())
    }

    #[test]
    fn super_stream_partitions_follow_the_java_murmur3_hash_routing() {
        assert_eq!(route("hello", 3), 0);
        assert_eq!(route("{\"id\":1}", 3), 2);
        assert_eq!(route("{\"id\":1}", 5), 1);
        assert_eq!(route("b", 3), 2);
        assert_eq!(route("c", 5), 2);
        assert_eq!(route("a", 1), 0);
    }

    #[test]
    fn the_requested_frame_size_bounds_the_chunks_like_the_negotiated_one()
    -> Result<(), Box<dyn StdError>> {
        assert_eq!(settings("host=h")?.frame(), FRAME);
        assert_eq!(settings("requestedMaxFrameSize=0")?.frame(), FRAME);
        assert_eq!(settings("requestedMaxFrameSize=131072")?.frame(), 131_008);
        assert_eq!(settings("requestedMaxFrameSize=4000000")?.frame(), FRAME);
        Ok(())
    }

    #[test]
    fn the_filter_value_comes_from_the_named_application_property() {
        let record = Record::builder()
            .application_properties()
            .insert("region", "eu")
            .message_builder()
            .body("v")
            .build();
        assert_eq!(filter_value(&record, "region"), "eu");
        assert_eq!(filter_value(&record, "other"), "");
        assert_eq!(filter_value(&Record::builder().body("v").build(), "region"), "");
    }

    #[test]
    fn only_an_existing_stream_is_used_like_the_java_creator() {
        let refused = |status| Err(StreamCreateError::Create { stream: "t".into(), status });
        assert!(existing(Ok(())).is_ok());
        assert!(existing(refused(ResponseCode::StreamAlreadyExists)).is_ok());
        assert!(existing(refused(ResponseCode::PreconditionFailed)).is_err());
        assert!(existing(refused(ResponseCode::AccessRefused)).is_err());
    }
}
