use std::io::ErrorKind::TimedOut;
use std::mem::take;
use std::time::Duration;

use lapin::options::{BasicPublishOptions, ConfirmSelectOptions, QueueDeclareOptions};
use lapin::runtime::default_runtime;
use lapin::tcp::{AsyncTcpStream, RustlsConnector};
use lapin::types::{AMQPValue, FieldTable};
use lapin::uri::{AMQPScheme, AMQPUri};
use lapin::{BasicProperties, Channel, Confirmation, Connection, ConnectionProperties};
use rivule_client::{Keystore, Names, Roots, java_protocols};
use rivule_config::{Properties, flag, java_trim};
use rustls::{DEFAULT_VERSIONS, SupportedProtocolVersion};
use serde::Deserialize;
use tokio::net::lookup_host;
use tokio::time::timeout;

use crate::batch::{Batch, Message};
use crate::error::Error;
use crate::retry::within;

const PREFIX: &str = "debezium.sink.rabbitmq.";
const CONNECTION: &str = "connection.";

#[derive(Debug, Deserialize)]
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
struct Login {
    uri: Option<String>,
    username: Option<String>,
    password: Option<String>,
    #[serde(rename = "virtual.host")]
    vhost: Option<String>,
    host: Option<String>,
    port: Option<u16>,
    #[serde(rename = "connection.channel.max")]
    channels: Option<u16>,
    #[serde(rename = "connection.frame.max")]
    frame: Option<u32>,
    #[serde(rename = "connection.heartbeat")]
    heartbeat: Option<u16>,
    #[serde(rename = "connection.timeout")]
    timeout: Option<u64>,
    #[serde(rename = "handshake.timeout", default = "default::handshake")]
    handshake: u64,
    #[serde(rename = "ssl.enabled", default, deserialize_with = "flag")]
    tls: bool,
    #[serde(rename = "ssl.algorithm")]
    algorithm: Option<String>,
    #[serde(
        rename = "ssl.validate.server.certificate",
        alias = "ssl.validate-server-certificate",
        default,
        deserialize_with = "flag"
    )]
    validate: bool,
    #[serde(
        rename = "ssl.verify.hostname",
        alias = "ssl.verify-hostname",
        default,
        deserialize_with = "flag"
    )]
    names: bool,
    #[serde(rename = "ssl.trust.store", alias = "ssl.trust-store")]
    truststore: Option<String>,
    #[serde(rename = "ssl.trust.store.password", alias = "ssl.trust-store-password")]
    truststore_password: Option<String>,
    #[serde(rename = "ssl.key.store", alias = "ssl.key-store")]
    keystore: Option<String>,
    #[serde(rename = "ssl.key.store.password", alias = "ssl.key-store-password", default)]
    keystore_password: String,
}

const KNOWN: [&str; 25] = [
    "handshake.timeout",
    "uri",
    "username",
    "password",
    "virtual.host",
    "host",
    "port",
    "connection.channel.max",
    "connection.frame.max",
    "connection.heartbeat",
    "connection.timeout",
    "ssl.enabled",
    "ssl.algorithm",
    "ssl.validate.server.certificate",
    "ssl.validate-server-certificate",
    "ssl.verify.hostname",
    "ssl.verify-hostname",
    "ssl.trust.store",
    "ssl.trust-store",
    "ssl.trust.store.password",
    "ssl.trust-store-password",
    "ssl.key.store",
    "ssl.key-store",
    "ssl.key.store.password",
    "ssl.key-store-password",
];

const IDLE: [&str; 23] = [
    "ssl.key.password",
    "ssl.key-password",
    "use.nio",
    "nio.read.byte.buffer.size",
    "nio.write.byte.buffer.size",
    "nio.nb.io.threads",
    "nio.write.enqueuing.timeout.in.ms",
    "nio.write.queue.capacity",
    "max.inbound.message.body.size",
    "ssl.key.store.type",
    "ssl.key-store-type",
    "ssl.trust.store.type",
    "ssl.trust-store-type",
    "ssl.key.store.algorithm",
    "ssl.key-store-algorithm",
    "ssl.trust.store.algorithm",
    "ssl.trust-store-algorithm",
    "shutdown.timeout",
    "connection.recovery.enabled",
    "connection.recovery.interval",
    "topology.recovery.enabled",
    "channel.rpc.timeout",
    "channel.should.check.rpc.response.type",
];

const CLIENT: &str = "client.properties.";
const DEFAULTS: [&str; 6] =
    ["product", "version", "platform", "copyright", "information", "capabilities"];
const FORCED: [&str; 2] = ["product", "version"];
const JAVA_CLIENT: [(&str, &str); 4] = [
    ("product", "RabbitMQ"),
    ("version", "5.34.0"),
    ("copyright", "Copyright (c) 2007-2024 Broadcom Inc. and/or its subsidiaries."),
    ("information", "Licensed under the MPL. See https://www.rabbitmq.com/"),
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Security {
    roots: Roots,
    names: Names,
    protocols: &'static [&'static SupportedProtocolVersion],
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

    pub const fn connection() -> u64 {
        60_000
    }

    pub const fn handshake() -> u64 {
        10_000
    }
}

pub struct RabbitMq {
    channel: Channel,
    _connection: Connection,
    settings: Settings,
}

fn has_port(uri: &str) -> bool {
    let rest = uri.split_once("://").map_or(uri, |(_, rest)| rest);
    let authority = rest.split(['/', '?']).next().unwrap_or_default();
    let host = authority.rsplit_once('@').map_or(authority, |(_, host)| host);
    let host = host.rsplit_once(']').map_or(host, |(_, port)| port);
    host.contains(':')
}

fn given(path: Option<&str>) -> Option<&str> {
    path.filter(|path| !path.is_empty())
}

impl Login {
    fn warn(&self, properties: &Properties, prefix: &str) {
        let stores = given(self.truststore.as_deref()).or_else(|| given(self.keystore.as_deref()));
        for (key, value) in properties.pairs(prefix) {
            let ssl = key.starts_with("ssl.") && key != "ssl.enabled";
            if IDLE.contains(&key) {
                tracing::warn!("{prefix}{key} has no effect");
            } else if ssl && !self.tls {
                tracing::warn!("{prefix}{key} has no effect without {prefix}ssl.enabled=true");
            } else if ssl && value.trim().is_empty() {
                tracing::warn!("{prefix}{key} is empty, it is ignored");
            } else if key.starts_with("ssl.validate") && stores.is_some() {
                tracing::warn!("{prefix}{key} has no effect with a trust or key store");
            } else if !KNOWN.contains(&key) && !key.starts_with(CLIENT) {
                tracing::warn!("{prefix}{key} is not a RabbitMQ connection option, it is ignored");
            }
        }
    }

    fn security(&self, scheme: &AMQPScheme) -> Result<Option<Security>, Error> {
        let names = if self.names { Names::Checked } else { Names::Unchecked };
        let protocols = match self.algorithm.as_deref() {
            Some(algorithm) if self.tls => {
                java_protocols(algorithm).ok_or_else(|| Error::Protocol(algorithm.into()))?
            }
            _ => DEFAULT_VERSIONS,
        };
        let stores = (given(self.truststore.as_deref()), given(self.keystore.as_deref()));
        let (roots, names) = match (self.tls, stores.0.is_some(), stores.1.is_some()) {
            (false, ..) if *scheme == AMQPScheme::AMQPS => (Roots::Any, Names::Unchecked),
            (false, ..) => return Ok(None),
            (true, false, false) if self.validate => (Roots::StoredOrSystem, names),
            (true, false, false) => (Roots::Any, Names::Unchecked),
            (true, true, _) => (Roots::Stored, names),
            (true, false, true) => (Roots::StoredOrSystem, names),
        };
        Ok(Some(Security { roots, names, protocols }))
    }

    fn tls(&self, security: Security) -> Result<RustlsConnector, Error> {
        let trusted =
            given(self.truststore.as_deref()).map(|path| match &self.truststore_password {
                Some(password) => Keystore::read(path, password, password),
                None => Keystore::read_without_password(path),
            });
        let password = &self.keystore_password;
        let keys =
            given(self.keystore.as_deref()).map(|path| Keystore::read(path, password, password));
        let store = Keystore {
            trusted: trusted.transpose()?.map(|store| store.trusted).unwrap_or_default(),
            ..keys.transpose()?.unwrap_or_default()
        };
        let Security { roots, names, protocols } = security;
        Ok(RustlsConnector::from(store.tls_with(roots, names, protocols)?))
    }

    fn parsed(&self) -> Result<AMQPUri, Error> {
        self.uri.as_deref().map_or_else(
            || Ok(AMQPUri::default()),
            |text| text.parse().map_err(|error: String| Error::RabbitUri(error.into())),
        )
    }

    fn fill(self, mut uri: AMQPUri, tls: bool) -> AMQPUri {
        let Self { uri: given, username, password, vhost, host, port, .. } = self;
        let authority = &mut uri.authority;
        let explicit = given.as_deref().is_some_and(has_port);
        authority.port = match port {
            Some(port) => port,
            None if tls && !explicit && uri.scheme == AMQPScheme::AMQP => 5671,
            None => authority.port,
        };
        let user = &mut authority.userinfo;
        user.username = username.unwrap_or_else(|| take(&mut user.username));
        user.password = password.unwrap_or_else(|| take(&mut user.password));
        authority.host = host.unwrap_or_else(|| take(&mut authority.host));
        uri.vhost = vhost.unwrap_or_else(|| take(&mut uri.vhost));
        if tls {
            uri.scheme = AMQPScheme::AMQPS;
        }
        let query = &mut uri.query;
        query.channel_max = self.channels.or(query.channel_max);
        query.frame_max = self.frame.or(query.frame_max);
        query.heartbeat = self.heartbeat.or(query.heartbeat);
        query.connection_timeout =
            self.timeout.or(query.connection_timeout).or(Some(default::connection()));
        uri
    }

    fn client_properties<'p>(
        properties: &'p Properties,
        prefix: &'p str,
    ) -> impl Iterator<Item = (&'p str, &'p str)> {
        let emptied = move |name: &str| {
            let value = properties.get(&format!("{prefix}{CLIENT}{name}"));
            DEFAULTS.contains(&name) && value.is_some_and(|value| java_trim(value).is_empty())
        };
        let given = properties.pairs(prefix).filter_map(move |(key, value)| {
            let name = key.strip_prefix(CLIENT)?;
            if !emptied(name) {
                return Some((name, value));
            }
            let sent = JAVA_CLIENT.iter().any(|(default, _)| *default == name);
            if FORCED.contains(&name) || !sent {
                tracing::warn!("{prefix}{CLIENT}{name} is empty, the client property is kept");
            }
            None
        });
        JAVA_CLIENT
            .into_iter()
            .filter(move |(name, _)| FORCED.contains(name) || !emptied(name))
            .chain(given)
    }

    fn options(properties: &Properties, prefix: &str) -> ConnectionProperties {
        Self::client_properties(properties, prefix)
            .fold(ConnectionProperties::default(), |options, (name, value)| {
                options.with_client_property(name.into(), value.into())
            })
    }

    async fn connect(self, properties: &Properties, prefix: &str) -> Result<Connection, Error> {
        self.warn(properties, prefix);
        let uri = self.parsed()?;
        let security = self.security(&uri.scheme)?;
        let connector = security.map(|security| self.tls(security)).transpose()?;
        let handshake = Duration::from_millis(self.handshake);
        let uri = self.fill(uri, connector.is_some());
        let dial = uri.query.connection_timeout();
        let options = Self::options(properties, prefix);
        let runtime = default_runtime()?;
        let connect = async move |uri: AMQPUri, runtime| {
            let authority = &uri.authority;
            let dialed = async {
                let addresses = lookup_host((&*authority.host, authority.port)).await?;
                AsyncTcpStream::connect(&runtime, addresses.collect::<Vec<_>>()).await
            };
            let stream = match uri.query.connection_timeout() {
                Some(limit) => {
                    timeout(limit, dialed).await.unwrap_or_else(|_| Err(TimedOut.into()))
                }
                None => dialed.await,
            }?;
            Ok(match &connector {
                Some(connector) => stream.into_rustls(connector, &authority.host).await?,
                None => stream,
            })
        };
        let connected = Connection::connector(uri, runtime, connect, options);
        let limit = dial.filter(|_| !handshake.is_zero()).map(|dial| dial + handshake);
        Ok(match limit {
            Some(limit) => timeout(limit, connected).await.map_err(|_| Error::Timeout)??,
            None => connected.await?,
        })
    }
}

impl RabbitMq {
    pub async fn connect(properties: &Properties) -> Result<Self, Error> {
        let settings = properties.lenient::<Settings>(PREFIX, &[CONNECTION])?;
        let prefix = format!("{PREFIX}{CONNECTION}");
        let login = properties.section::<Login>(&prefix)?;
        let connection = login.connect(properties, &prefix).await?;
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

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;
    use std::io::Read;
    use std::net::{TcpListener, TcpStream};
    use std::thread::spawn;
    use std::time::Duration;

    use lapin::uri::{AMQPScheme, AMQPUri};
    use rivule_config::Properties;
    use rustls::crypto::aws_lc_rs::default_provider;
    use rustls::pki_types::pem::PemObject;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer};
    use rustls::{ServerConfig, ServerConnection, StreamOwned};
    use tokio::sync::oneshot::{Receiver, channel};
    use tokio::time::timeout;

    use super::{DEFAULT_VERSIONS, Login, Names, RabbitMq, Roots, Security, has_port};

    const DATA: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/src/rabbit/testdata/");

    fn login(options: &str) -> Result<Login, Box<dyn StdError>> {
        Ok(Properties::parse(options)?.section("")?)
    }

    fn security(options: &str) -> Result<Option<(Roots, Names)>, Box<dyn StdError>> {
        let login = login(options)?;
        let scheme = login.parsed()?.scheme;
        Ok(login.security(&scheme)?.map(|Security { roots, names, .. }| (roots, names)))
    }

    #[test]
    fn certificates_are_checked_only_when_asked_like_the_java_configurator()
    -> Result<(), Box<dyn StdError>> {
        let any = Some((Roots::Any, Names::Unchecked));
        assert_eq!(security("")?, None);
        assert_eq!(security("ssl.verify.hostname=true")?, None);
        assert_eq!(security("uri=amqps://h")?, any);
        assert_eq!(security("ssl.enabled=true\nssl.verify.hostname=true")?, any);
        let system = |names| Some((Roots::StoredOrSystem, names));
        assert_eq!(
            security("ssl.enabled=true\nssl.validate.server.certificate=true")?,
            system(Names::Unchecked)
        );
        let options =
            "ssl.enabled=true\nssl.validate-server-certificate=true\nssl.verify-hostname=true";
        assert_eq!(security(options)?, system(Names::Checked));
        assert_eq!(security("ssl.enabled=true\nssl.key.store=k.p12")?, system(Names::Unchecked));
        let stored = "ssl.enabled=true\nssl.trust.store=t.jks\nssl.verify.hostname=true";
        assert_eq!(security(stored)?, Some((Roots::Stored, Names::Checked)));
        assert_eq!(security("ssl.enabled=true\nssl.trust.store=")?, any);
        Ok(())
    }

    #[test]
    fn only_a_port_after_the_host_is_explicit() {
        assert!(has_port("amqp://u:p@h:1/v"));
        assert!(has_port("amqp://[::1]:5672"));
        assert!(!has_port("amqp://u:p@h/v:1"));
        assert!(!has_port("amqp://[::1]/v"));
        assert!(!has_port("amqp://h?heartbeat=1"));
    }

    #[test]
    fn the_algorithm_picks_the_tls_versions() -> Result<(), Box<dyn StdError>> {
        let protocols = |algorithm: &str| -> Result<_, Box<dyn StdError>> {
            let login = login(&format!("ssl.enabled=true\nssl.algorithm={algorithm}"))?;
            Ok(login.security(&AMQPScheme::AMQP)?.map(|security| security.protocols.len()))
        };
        assert_eq!(protocols("TLSv1.3")?, Some(DEFAULT_VERSIONS.len()));
        assert_eq!(protocols("tls")?, Some(DEFAULT_VERSIONS.len()));
        assert_eq!(protocols("Default")?, Some(DEFAULT_VERSIONS.len()));
        assert_eq!(protocols("TLSv1.2")?, Some(1));
        assert!(protocols("TLSv1.1").is_err());
        assert!(login("ssl.algorithm=nothing")?.security(&AMQPScheme::AMQP)?.is_none());
        Ok(())
    }

    #[test]
    fn client_properties_start_from_javas_defaults() -> Result<(), Box<dyn StdError>> {
        let text = "p.client.properties.product=\np.client.properties.version=9\n\
                    p.client.properties.copyright= \np.client.properties.x=y";
        let properties = Properties::parse(text)?;
        let sent = Login::client_properties(&properties, "p.").collect::<Vec<_>>();
        assert_eq!(
            sent,
            [
                ("product", "RabbitMQ"),
                ("version", "5.34.0"),
                ("information", "Licensed under the MPL. See https://www.rabbitmq.com/"),
                ("version", "9"),
                ("x", "y"),
            ]
        );
        Ok(())
    }

    #[test]
    fn options_override_the_uri_like_the_java_configurator() -> Result<(), Box<dyn StdError>> {
        let filled = |options: &str| -> Result<AMQPUri, Box<dyn StdError>> {
            let login = login(options)?;
            let uri = login.parsed()?;
            let tls = login.security(&uri.scheme)?.is_some();
            Ok(login.fill(uri, tls))
        };
        let plain = filled("")?;
        assert_eq!((&*plain.authority.host, plain.authority.port), ("localhost", 5672));
        assert_eq!((&*plain.authority.userinfo.username, &*plain.vhost), ("guest", "/"));
        assert_eq!(plain.query.connection_timeout, Some(60_000));
        let tls = filled("ssl.enabled=true\nconnection.timeout=0")?;
        assert_eq!((tls.scheme, tls.authority.port), (AMQPScheme::AMQPS, 5671));
        assert_eq!(tls.query.connection_timeout(), None);
        let uri = "uri=amqp://u:p@h:1/v?heartbeat=5&channel_max=9\nhost=k\nconnection.heartbeat=7";
        let given = filled(uri)?;
        assert_eq!((&*given.authority.host, given.authority.port), ("k", 1));
        assert_eq!((&*given.authority.userinfo.password, &*given.vhost), ("p", "v"));
        assert_eq!((given.query.heartbeat, given.query.channel_max), (Some(7), Some(9)));
        let secured = filled("uri=amqp://h/v\nssl.enabled=true")?;
        assert_eq!(secured.authority.port, 5671);
        assert_eq!(filled("uri=amqp://h:5672/v\nssl.enabled=true")?.authority.port, 5672);
        assert_eq!(filled("uri=amqps://h\nport=9")?.authority.port, 9);
        assert!(login("uri=http://h")?.parsed().is_err());
        Ok(())
    }

    const PATIENCE: Duration = Duration::from_secs(300);

    type Header = Option<[u8; 8]>;

    fn header(listener: &TcpListener, config: ServerConfig) -> Header {
        let (socket, _) = listener.accept().ok()?;
        socket.set_read_timeout(Some(PATIENCE)).ok()?;
        let connection = ServerConnection::new(config.into()).ok()?;
        let mut stream = StreamOwned::new(connection, socket);
        let mut header = [0; 8];
        stream.read_exact(&mut header).ok()?;
        Some(header)
    }

    fn server() -> Result<(TcpListener, Receiver<Header>), Box<dyn StdError>> {
        let chain = CertificateDer::pem_file_iter(format!("{DATA}server.crt"))?;
        let key = PrivateKeyDer::from_pem_file(format!("{DATA}server.key"))?;
        let config = ServerConfig::builder_with_provider(default_provider().into())
            .with_safe_default_protocol_versions()?
            .with_no_client_auth()
            .with_single_cert(chain.collect::<Result<_, _>>()?, key)?;
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let accepting = listener.try_clone()?;
        let (sender, received) = channel();
        spawn(move || sender.send(header(&accepting, config)));
        Ok((listener, received))
    }

    async fn handshake(options: &str) -> Result<(Header, bool), Box<dyn StdError>> {
        let (listener, received) = server()?;
        let port = listener.local_addr()?.port();
        let options = format!(
            "debezium.sink.rabbitmq.connection.port={port}\n\
             debezium.sink.rabbitmq.connection.host=127.0.0.1\n\
             debezium.sink.rabbitmq.connection.ssl.enabled=true\n{options}"
        );
        let properties = Properties::parse(&options)?;
        let connected = timeout(PATIENCE, RabbitMq::connect(&properties)).await?.is_ok();
        drop(TcpStream::connect(("127.0.0.1", port))?);
        let header = timeout(PATIENCE, received).await??;
        listener.set_nonblocking(true)?;
        assert!(listener.accept().is_ok(), "the client never dialed the server");
        Ok((header, connected))
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_unchecked_certificate_is_trusted_like_java() -> Result<(), Box<dyn StdError>> {
        assert_eq!(handshake("").await?, (Some(*b"AMQP\x00\x00\x09\x01"), false));
        let checked = "debezium.sink.rabbitmq.connection.ssl.validate.server.certificate=true";
        assert_eq!(handshake(checked).await?, (None, false));
        Ok(())
    }
}
