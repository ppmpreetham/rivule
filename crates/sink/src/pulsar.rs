use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::time::Duration;

use pulsar::compression::{
    Compression, CompressionLz4, CompressionSnappy, CompressionZlib, CompressionZstd,
};
use pulsar::message::proto::{Schema, schema::Type};
use pulsar::producer::{Message as Record, ProducerOptions};
use pulsar::routing_policy::{CustomRoutingPolicy, RoutingPolicy};
use pulsar::{Authentication, Producer, TokioExecutor};
use reqwest::Url;
use rivule_config::{Properties, flag};
use serde::Deserialize;
use tokio::fs::read_to_string;
use tokio::time::timeout;

use super::batch::{Batch, Message};
use super::error::Error;
use super::{Body, java_hash};

const PREFIX: &str = "debezium.sink.pulsar.";
const TOKEN: &str = "org.apache.pulsar.client.impl.auth.AuthenticationToken";

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    #[serde(rename = "null.key", default = "default::null")]
    null_key: String,
    #[serde(default = "default::tenant")]
    tenant: String,
    #[serde(default = "default::null")]
    namespace: String,
    #[serde(default)]
    timeout: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ClientSettings {
    #[serde(rename = "serviceurl")]
    url: String,
    #[serde(rename = "authpluginclassname")]
    plugin: Option<String>,
    #[serde(rename = "authparams", default)]
    token: String,
    #[serde(rename = "tlstrustcertsfilepath")]
    roots: Option<String>,
    #[serde(rename = "tlsallowinsecureconnection", default, deserialize_with = "flag")]
    insecure: bool,
    #[serde(rename = "tlshostnameverificationenable", default, deserialize_with = "flag")]
    verify: bool,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ProducerSettings {
    #[serde(rename = "batcherbuilder", default)]
    batcher: Batcher,
    #[serde(rename = "batchingenabled", default = "default::enabled", deserialize_with = "flag")]
    batching: bool,
    #[serde(rename = "batchingmaxmessages", default = "default::messages")]
    messages: u32,
    #[serde(rename = "batchingmaxbytes", default = "default::bytes")]
    bytes: usize,
    #[serde(rename = "batchingmaxpublishdelaymicros", default = "default::delay")]
    delay: u64,
    #[serde(rename = "compressiontype", default)]
    compression: Kind,
    #[serde(rename = "producername")]
    name: Option<String>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum Batcher {
    #[default]
    Default,
    KeyBased,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
enum Kind {
    #[default]
    None,
    Lz4,
    Zlib,
    Zstd,
    Snappy,
}

mod default {
    pub fn null() -> String {
        "default".into()
    }

    pub fn tenant() -> String {
        "public".into()
    }

    pub const fn enabled() -> bool {
        true
    }

    pub const fn messages() -> u32 {
        1000
    }

    pub const fn bytes() -> usize {
        128 * 1024
    }

    pub const fn delay() -> u64 {
        1000
    }
}

struct ByKey;

impl CustomRoutingPolicy for ByKey {
    fn route(&self, message: &Record, partitions: usize) -> usize {
        let hash = message.partition_key.as_deref().map_or(0, java_hash);
        (hash & i32::MAX) as usize % partitions
    }
}

pub struct Pulsar {
    client: pulsar::Pulsar<TokioExecutor>,
    settings: Settings,
    options: ProducerSettings,
    value: Body,
    producers: HashMap<Box<str>, Producer<TokioExecutor>>,
}

impl ClientSettings {
    async fn connect(self) -> Result<pulsar::Pulsar<TokioExecutor>, Error> {
        let builder = pulsar::Pulsar::builder(self.url, TokioExecutor)
            .with_allow_insecure_connection(self.insecure)
            .with_tls_hostname_verification_enabled(self.verify);
        let builder = match self.roots {
            Some(path) => builder.with_certificate_chain_file(path)?,
            None => builder,
        };
        let builder = match self.plugin.as_deref() {
            None => builder,
            Some(TOKEN) => {
                let token = match self.token.strip_prefix("file:") {
                    Some(_) => {
                        let path =
                            Url::parse(&self.token).ok().and_then(|of| of.to_file_path().ok());
                        let path = path.ok_or_else(|| Error::PulsarLogin(self.token.into()))?;
                        read_to_string(path).await?
                    }
                    None => self.token,
                };
                let token = token.strip_prefix("token:").unwrap_or(&token).trim();
                builder.with_auth(Authentication { name: "token".into(), data: token.into() })
            }
            Some(other) => return Err(Error::PulsarLogin(other.into())),
        };
        Ok(builder.build().await?)
    }
}

impl ProducerSettings {
    fn batches(&self) -> bool {
        self.batching && self.messages > 1 && self.batcher == Batcher::Default
    }

    fn options(&self, value: Body) -> ProducerOptions {
        let by_key: Box<dyn CustomRoutingPolicy> = Box::new(ByKey);
        let batching = self.batches();
        ProducerOptions {
            schema: (value != Body::Bytes)
                .then(|| Schema { r#type: Type::String.into(), ..Schema::default() }),
            batch_size: Some(if batching { self.messages } else { 1 }),
            batch_byte_size: batching.then_some(self.bytes),
            batch_timeout: batching.then(|| Duration::from_micros(self.delay)),
            compression: match self.compression {
                Kind::None => None,
                Kind::Lz4 => Some(Compression::Lz4(CompressionLz4::default())),
                Kind::Zlib => Some(Compression::Zlib(CompressionZlib::default())),
                Kind::Zstd => Some(Compression::Zstd(CompressionZstd::default())),
                Kind::Snappy => Some(Compression::Snappy(CompressionSnappy::default())),
            },
            routing_policy: Some(RoutingPolicy::Custom(by_key.into())),
            block_queue_if_full: true,
            ..ProducerOptions::default()
        }
    }
}

impl Pulsar {
    pub async fn connect(properties: &Properties, value: Body) -> Result<Self, Error> {
        let client = properties.section::<ClientSettings>(&format!("{PREFIX}client."))?;
        Ok(Self {
            client: client.connect().await?,
            settings: properties.section_without(PREFIX, &["client.", "producer."])?,
            options: properties.section(&format!("{PREFIX}producer."))?,
            value,
            producers: HashMap::new(),
        })
    }

    pub async fn write(&mut self, batch: &Batch) -> Result<(), Error> {
        let limit = Some(self.settings.timeout).filter(|&limit| limit > 0);
        let publish = Box::pin(self.publish(batch));
        match limit.map(Duration::from_millis) {
            None => publish.await,
            Some(limit) => timeout(limit, publish).await.map_err(|_| Error::Timeout)?,
        }
    }

    async fn publish(&mut self, batch: &Batch) -> Result<(), Error> {
        let Self { client, settings, options, value, producers } = self;
        let mut receipts = Vec::with_capacity(batch.len());
        let messages = batch.sorted(|topic| topic);
        for messages in messages.chunk_by(|left, right| left.topic == right.topic) {
            let topic = messages[0].topic;
            let producer = match producers.entry(topic.into()) {
                Entry::Occupied(producer) => producer.into_mut(),
                Entry::Vacant(place) => {
                    let Settings { tenant, namespace, .. } = &*settings;
                    let producer = client
                        .producer()
                        .with_topic(format!("persistent://{tenant}/{namespace}/{topic}"))
                        .with_options(options.options(*value));
                    let producer = match &options.name {
                        Some(name) => producer.with_name(name.as_str()),
                        None => producer,
                    };
                    place.insert(Box::pin(producer.build()).await?)
                }
            };
            let records = messages.iter().map(|message| settings.record(message));
            let records = records.collect::<Result<Vec<_>, _>>()?;
            receipts.extend(Box::pin(producer.send_all(records)).await?);
            if options.batches() {
                producer.send_batch().await?;
            }
        }
        for receipt in receipts {
            receipt.await?;
        }
        Ok(())
    }
}

impl Settings {
    fn record(&self, message: &Message<'_>) -> Result<Record, Error> {
        let text = |(name, value): (&str, &[u8])| Ok((name.into(), str::from_utf8(value)?.into()));
        Ok(Record {
            payload: message.value.unwrap_or_default().into(),
            properties: message.unique_headers().map(text).collect::<Result<_, Error>>()?,
            partition_key: Some(message.key_text()?.unwrap_or(&self.null_key).into()),
            ..Record::default()
        })
    }
}
