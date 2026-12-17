use std::time::Duration;

use lapin::options::{BasicPublishOptions, ConfirmSelectOptions, QueueDeclareOptions};
use lapin::runtime::default_runtime;
use lapin::tcp::{OwnedIdentity, OwnedTLSConfig};
use lapin::types::{AMQPValue, FieldTable};
use lapin::uri::{AMQPAuthority, AMQPQueryString, AMQPScheme, AMQPUri, AMQPUserInfo};
use lapin::{BasicProperties, Channel, Confirmation, Connection, ConnectionProperties};
use rivule_client::Keystore;
use rivule_config::{Properties, flag};
use serde::Deserialize;

use crate::batch::{Batch, Message};
use crate::error::Error;
use crate::retry::within;

const PREFIX: &str = "debezium.sink.rabbitmq.";
const CONNECTION: &str = "connection.";

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    #[serde(default)]
    exchange: String,
    #[serde(rename = "routingkey", default)]
    key: String,
    #[serde(rename = "routingkey.source", default)]
    source: KeySource,
    #[serde(rename = "autocreateroutingkey", default, deserialize_with = "flag")]
    create: bool,
    #[serde(rename = "routingkeydurable", default = "default::enabled", deserialize_with = "flag")]
    durable: bool,
    #[serde(rename = "deliverymode", default = "default::mode")]
    mode: u8,
    #[serde(rename = "acktimeout", default = "default::timeout")]
    timeout: u64,
    #[serde(rename = "null.value", default = "default::null")]
    null: String,
    #[serde(rename = "routingkeyfromtopicname")]
    _from_topic: Option<String>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum KeySource {
    #[default]
    Static,
    Topic,
    Key,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Login {
    #[serde(default = "default::user")]
    username: String,
    #[serde(default = "default::user")]
    password: String,
    #[serde(rename = "virtual.host", default = "default::vhost")]
    vhost: String,
    #[serde(default = "default::host")]
    host: String,
    port: Option<u16>,
    #[serde(rename = "connection.channel.max")]
    channels: Option<u16>,
    #[serde(rename = "connection.frame.max")]
    frame: Option<u32>,
    #[serde(rename = "connection.heartbeat")]
    heartbeat: Option<u16>,
    #[serde(rename = "connection.timeout")]
    timeout: Option<u64>,
    #[serde(rename = "ssl.enabled", default, deserialize_with = "flag")]
    tls: bool,
    #[serde(rename = "ssl.trust.store")]
    truststore: Option<String>,
    #[serde(rename = "ssl.trust.store.password", default)]
    truststore_password: String,
    #[serde(rename = "ssl.key.store")]
    keystore: Option<String>,
    #[serde(rename = "ssl.key.store.password", default)]
    keystore_password: String,
}

mod default {
    pub const fn enabled() -> bool {
        true
    }

    pub const fn mode() -> u8 {
        2
    }

    pub const fn timeout() -> u64 {
        30_000
    }

    pub fn null() -> String {
        "default".into()
    }

    pub fn user() -> String {
        "guest".into()
    }

    pub fn vhost() -> String {
        "/".into()
    }

    pub fn host() -> String {
        "localhost".into()
    }
}

pub struct RabbitMq {
    channel: Channel,
    _connection: Connection,
    settings: Settings,
}

impl Login {
    fn tls(&self) -> Result<OwnedTLSConfig, Error> {
        let read = |path: &Option<String>, password: &str| {
            path.as_ref().map(|path| Keystore::read(path, password, password)).transpose()
        };
        let identity = read(&self.keystore, &self.keystore_password)?;
        Ok(OwnedTLSConfig {
            identity: identity.map(|store| OwnedIdentity::PKCS8 {
                pem: store.chain.into(),
                key: store.key.into(),
            }),
            cert_chain: read(&self.truststore, &self.truststore_password)?.map(|of| of.trusted),
        })
    }

    async fn connect(self) -> Result<Connection, Error> {
        let tls = self.tls()?;
        let (scheme, port) =
            if self.tls { (AMQPScheme::AMQPS, 5671) } else { (AMQPScheme::AMQP, 5672) };
        let userinfo = AMQPUserInfo { username: self.username, password: self.password };
        let uri = AMQPUri {
            scheme,
            authority: AMQPAuthority { userinfo, host: self.host, port: self.port.unwrap_or(port) },
            vhost: self.vhost,
            query: AMQPQueryString {
                frame_max: self.frame,
                channel_max: self.channels,
                heartbeat: self.heartbeat,
                connection_timeout: self.timeout,
                ..AMQPQueryString::default()
            },
        };
        let properties = ConnectionProperties::default();
        Ok(Connection::connect_uri_with_config(uri, properties, tls, default_runtime()?).await?)
    }
}

impl RabbitMq {
    pub async fn connect(properties: &Properties) -> Result<Self, Error> {
        let settings = properties.section_without::<Settings>(PREFIX, &[CONNECTION])?;
        let login = properties.section::<Login>(&format!("{PREFIX}{CONNECTION}"))?;
        let connection = login.connect().await?;
        let channel = connection.create_channel().await?;
        channel.confirm_select(ConfirmSelectOptions::default()).await?;
        let sink = Self { channel, _connection: connection, settings };
        if sink.settings.create && sink.settings.source != KeySource::Topic {
            sink.declare(&sink.settings.key).await?;
        }
        Ok(sink)
    }

    async fn declare(&self, queue: &str) -> Result<(), Error> {
        let options = QueueDeclareOptions {
            durable: self.settings.durable,
            ..QueueDeclareOptions::default()
        };
        self.channel.queue_declare(queue.into(), options, FieldTable::default()).await?;
        Ok(())
    }

    pub async fn write(&self, batch: &Batch) -> Result<(), Error> {
        let mut confirms = Vec::with_capacity(batch.len());
        let mut declared = "";
        for message in batch.messages() {
            let topic = message.topic;
            let by_topic = self.settings.source == KeySource::Topic && self.settings.create;
            if by_topic && topic != declared {
                self.declare(topic).await?;
                declared = topic;
            }
            confirms.push(self.publish(message).await?);
        }
        let wait = async {
            for confirm in confirms {
                if !matches!(confirm.await?, Confirmation::Ack(_)) {
                    return Err(Error::Rejected(1));
                }
            }
            Ok(())
        };
        match self.settings.timeout {
            0 => wait.await,
            limit => within(Duration::from_millis(limit), wait).await,
        }
    }

    async fn publish(
        &self,
        message: Message<'_>,
    ) -> Result<impl Future<Output = lapin::Result<Confirmation>> + use<>, Error> {
        let Settings { exchange, key, source, mode, null, .. } = &self.settings;
        let key = match source {
            KeySource::Static => key,
            KeySource::Topic => message.topic,
            KeySource::Key => message.key_text()?.unwrap_or_default(),
        };
        let mut headers = FieldTable::default();
        for (name, value) in message.headers() {
            headers.insert(name.into(), AMQPValue::LongString(value.into()));
        }
        let properties = BasicProperties::default().with_delivery_mode(*mode).with_headers(headers);
        let exchange = if exchange.is_empty() { message.topic } else { exchange };
        let payload = message.value.unwrap_or(null.as_bytes());
        let options = BasicPublishOptions::default();
        let sent =
            self.channel.basic_publish(exchange.into(), key.into(), options, payload, properties);
        Ok(sent.await?)
    }
}
