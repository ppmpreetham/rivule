use std::borrow::Cow;
use std::collections::HashMap;
use std::time::{Duration, Instant};

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use chrono::Utc;
use hmac::{Hmac, KeyInit, Mac};

use fe2o3_amqp::connection::ConnectionHandle;
use fe2o3_amqp::link::delivery::Sendable;
use fe2o3_amqp::sasl_profile::SaslProfile;
use fe2o3_amqp::session::SessionHandle;
use fe2o3_amqp::types::messaging::ApplicationProperties;
use fe2o3_amqp::types::messaging::message::__private::Serializable;
use fe2o3_amqp::types::messaging::{
    Batch as Sections, Body, Data, Message as Event, MessageAnnotations, Outcome,
};
use fe2o3_amqp::types::primitives::Timestamp;
use fe2o3_amqp::types::primitives::{Binary, Value};
use fe2o3_amqp::{Connection, Sender, Session};
use fe2o3_amqp_management::error::Error as ManagementError;
use fe2o3_amqp_management::mgmt_ext::AmqpMessageManagementExt;
use fe2o3_amqp_management::operations::ReadResponse;
use fe2o3_amqp_management::{MgmtClient, Request, Response};
use indexmap::IndexMap;
use rivule_config::{Properties, any_case};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tokio::sync::{mpsc, oneshot};
use tokio::time::sleep_until;
use uuid::Uuid;

use super::batch::{Batch, Message};
use super::error::Error;
use super::retry::{Retry, within};

const PREFIX: &str = "debezium.sink.eventhubs.";
const PARTITION_KEY: &str = "x-opt-partition-key";
const BATCH_FORMAT: u32 = 0x8001_3700;
const LARGEST_KEY: usize = 128;
const OVERHEAD: usize = 8;
const SMALLEST_LIMIT: u64 = 256 * 1024;
const CBS: &str = "$cbs";
const SAS_TOKEN: &str = "servicebus.windows.net:sastoken";
const HUB_TYPE: &str = "com.microsoft:eventhub";
const VALIDITY: i64 = 20 * 60;
const TIMEOUT: Duration = Duration::from_secs(60);
const RETRY: Retry = Retry {
    attempts: 4,
    delay: Duration::from_millis(800),
    longest: Duration::from_secs(60),
    factor: 2.0,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    connectionstring: String,
    hubname: String,
    #[serde(default)]
    partitionid: String,
    #[serde(default)]
    partitionkey: String,
    #[serde(default, deserialize_with = "any_case")]
    dynamicpartitionrouting: Routing,
    #[serde(default)]
    maxbatchsize: usize,
    #[serde(default, deserialize_with = "any_case")]
    hashmessagekeyfunction: Hash,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Routing {
    #[default]
    Default,
    Key,
    PartitionId,
    KeyPartition,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Hash {
    #[default]
    #[serde(rename = "")]
    None,
    Java,
    Md5,
    Sha1,
    Sha256,
}

#[derive(Debug, Default, PartialEq, Eq, Hash)]
struct Target<'a> {
    partition: Option<usize>,
    key: Option<Cow<'a, str>>,
}

#[derive(Default)]
struct Parcel {
    events: Vec<Vec<u8>>,
    members: Vec<usize>,
    size: usize,
}

enum Login {
    Key { user: String, key: String },
    Signature(String),
}

struct Server {
    url: String,
    host: String,
    login: Login,
}

type Ask = (String, oneshot::Sender<Result<(), Error>>);

struct Link {
    _connection: ConnectionHandle<()>,
    session: SessionHandle<()>,
    tokens: mpsc::Sender<Ask>,
    lapsed: mpsc::UnboundedReceiver<String>,
    senders: HashMap<Option<usize>, Sender>,
    partitions: Box<[String]>,
}

struct Cbs {
    client: MgmtClient,
    host: String,
}

struct PutToken<'a> {
    audience: &'a str,
    token: &'a str,
}

struct HubRead<'a> {
    hub: &'a str,
    token: &'a str,
}

impl Request for HubRead<'_> {
    const OPERATION: &'static str = "READ";
    type Response = ReadResponse;
    type Body = ();

    fn manageable_entity_type(&mut self) -> Option<String> {
        Some(HUB_TYPE.into())
    }

    fn encode_application_properties(&mut self) -> Option<ApplicationProperties> {
        let properties = ApplicationProperties::builder().insert("name", self.hub);
        Some(properties.insert("security_token", self.token).build())
    }

    fn encode_body(self) {}
}

fn expiration(token: &str) -> Option<Timestamp> {
    let fields = token.strip_prefix("SharedAccessSignature").unwrap_or(token).split('&');
    let seconds =
        fields.filter_map(|field| field.trim().split_once('=')).find(|(name, _)| *name == "se");
    let seconds = seconds?.1.parse::<i64>().ok()?;
    Some(Timestamp::from_milliseconds(seconds.checked_mul(1000)?))
}

struct Authorized;

impl Request for PutToken<'_> {
    const OPERATION: &'static str = "put-token";
    type Response = Authorized;
    type Body = String;

    fn encode_application_properties(&mut self) -> Option<ApplicationProperties> {
        let properties = ApplicationProperties::builder()
            .insert("type", SAS_TOKEN)
            .insert("name", self.audience.to_owned());
        let properties = match expiration(self.token) {
            Some(expiration) => properties.insert("expiration", expiration),
            None => properties,
        };
        Some(properties.build())
    }

    fn encode_body(self) -> String {
        self.token.to_owned()
    }
}

impl Response for Authorized {
    const STATUS_CODE: u16 = 202;
    type Body = Value;
    type Error = ManagementError;

    fn decode_message(_: Event<Value>) -> Result<Self, ManagementError> {
        Ok(Self)
    }

    fn from_message(mut message: Event<Value>) -> Result<Self, ManagementError> {
        let code = message.status_code().and_then(Result::ok);
        if code.is_some_and(|code| code.0.get() == 200) {
            return Ok(Self);
        }
        Self::verify_status_code(&mut message).map(|_| Self)
    }
}

impl Login {
    fn token(&self, audience: &str) -> Result<Cow<'_, str>, Error> {
        match self {
            Self::Signature(token) => Ok(token.into()),
            Self::Key { user, key } => {
                Ok(signed((user, key), audience, Utc::now().timestamp() + VALIDITY)?.into())
            }
        }
    }
}

fn signed((user, key): (&str, &str), audience: &str, expires: i64) -> Result<String, Error> {
    let encoded = |text: &str| form_urlencoded::byte_serialize(text.as_bytes()).collect::<String>();
    let resource = encoded(audience);
    let mut mac = Hmac::<Sha256>::new_from_slice(key.as_bytes()).map_err(Error::events)?;
    mac.update(format!("{resource}\n{expires}").as_bytes());
    let signature = encoded(&STANDARD.encode(mac.finalize().into_bytes()));
    Ok(format!(
        "SharedAccessSignature sr={resource}&sig={signature}&se={expires}&skn={}",
        encoded(user)
    ))
}

fn renewal(token: &str) -> Option<Instant> {
    let left = expiration(token)?.milliseconds() / 1000 - Utc::now().timestamp();
    let left = u64::try_from(left).ok().filter(|&left| left > 0)?;
    Some(Instant::now() + Duration::from_secs(left * 9 / 10))
}

impl Cbs {
    fn audience(&self, address: &str) -> String {
        format!("amqp://{}/{address}", self.host)
    }

    async fn authorize(&mut self, login: &Login, address: &str) -> Result<Option<Instant>, Error> {
        let audience = self.audience(address);
        let token = login.token(&audience)?;
        let request = PutToken { audience: &audience, token: &token };
        self.client.call(request).await.map_err(Error::events)?;
        Ok(renewal(&token))
    }

    async fn renew(
        mut self,
        login: Login,
        mut asks: mpsc::Receiver<Ask>,
        lapsed: mpsc::UnboundedSender<String>,
    ) {
        let mut due = Vec::<(Instant, String)>::new();
        loop {
            let next = due.iter().enumerate().min_by_key(|(_, (at, _))| *at);
            let next = next.map(|(index, (at, _))| (index, *at));
            let wake = next.map_or_else(Instant::now, |(_, at)| at);
            tokio::select! {
                ask = asks.recv() => {
                    let Some((address, reply)) = ask else { return };
                    due.retain(|(_, of)| *of != address);
                    let done = self.authorize(&login, &address).await;
                    let done = done.map(|renewal| {
                        due.extend(renewal.map(|at| (at, address)));
                    });
                    if let Err(Err(error)) = reply.send(done) {
                        tracing::warn!(%error, "The Event Hubs token was put after the send gave up");
                    }
                }
                () = sleep_until(wake.into()), if next.is_some() => {
                    let Some((index, _)) = next else { continue };
                    let (_, address) = due.swap_remove(index);
                    match self.authorize(&login, &address).await {
                        Ok(renewal) => due.extend(renewal.map(|at| (at, address))),
                        Err(error) => {
                            tracing::warn!(%error, %address, "Token renewal failure. Disposing send link.");
                            if lapsed.send(address).is_err() {
                                return;
                            }
                        }
                    }
                }
            }
        }
    }
}

pub struct EventHubs {
    settings: Settings,
    link: Option<Link>,
}

impl std::str::FromStr for Server {
    type Err = Error;

    fn from_str(text: &str) -> Result<Self, Error> {
        let part = |wanted: &str| {
            let mut parts = text.split(';').filter_map(|part| part.split_once('='));
            parts
                .find(|(name, _)| name.trim().eq_ignore_ascii_case(wanted))
                .map(|(_, of)| of.trim())
        };
        let needed = |name| part(name).ok_or(Error::ConnectionString(name));
        let login = match (
            part("SharedAccessSignature"),
            part("SharedAccessKeyName"),
            part("SharedAccessKey"),
        ) {
            (Some(_), Some(_), _) | (Some(_), _, Some(_)) => return Err(Error::MixedLogin),
            (Some(signature), None, None) => Login::Signature(signature.into()),
            (None, user, key) => Login::Key {
                user: user.ok_or(Error::ConnectionString("SharedAccessKeyName"))?.into(),
                key: key.ok_or(Error::ConnectionString("SharedAccessKey"))?.into(),
            },
        };
        let local =
            part("UseDevelopmentEmulator").is_some_and(|of| of.eq_ignore_ascii_case("true"));
        let endpoint = needed("Endpoint")?;
        let host =
            endpoint.split_once("://").map_or(endpoint, |(_, host)| host).trim_end_matches('/');
        let (scheme, port) = if local { ("amqp", 5672) } else { ("amqps", 5671) };
        Ok(Self {
            url: if host.contains(':') {
                format!("{scheme}://{host}")
            } else {
                format!("{scheme}://{host}:{port}")
            },
            host: host.rsplit_once(':').map_or(host, |(name, _)| name).into(),
            login,
        })
    }
}

impl Hash {
    fn apply(self, key: &str) -> Cow<'_, str> {
        match self {
            Self::None => key.into(),
            Self::Java => super::java_hash(key).to_string().into(),
            Self::Md5 => hex::encode(md5::Md5::digest(key)).into(),
            Self::Sha1 => hex::encode(sha1::Sha1::digest(key)).into(),
            Self::Sha256 => hex::encode(Sha256::digest(key)).into(),
        }
    }
}

fn partition_hash(key: &str) -> i16 {
    let bytes = key.as_bytes();
    let start = 0xdead_beef_u32.wrapping_add(bytes.len() as u32);
    let (mut a, mut b, mut c) = (start, start, start);
    let mut chunks = bytes.chunks(12).peekable();
    while let Some(chunk) = chunks.next() {
        let mut words = [0; 3];
        for (word, part) in words.iter_mut().zip(chunk.chunks(4)) {
            *word = if part.len() == 4 {
                u32::from_le_bytes([part[0], part[1], part[2], part[3]])
            } else {
                let signed =
                    part.iter().enumerate().map(|(at, &byte)| i32::from(byte as i8) << (8 * at));
                signed.fold(0, i32::wrapping_add) as u32
            };
        }
        a = a.wrapping_add(words[0]);
        b = b.wrapping_add(words[1]);
        c = c.wrapping_add(words[2]);
        if chunks.peek().is_none() {
            c = (c ^ b).wrapping_sub(b.rotate_left(14));
            a = (a ^ c).wrapping_sub(c.rotate_left(11));
            b = (b ^ a).wrapping_sub(a.rotate_left(25));
            c = (c ^ b).wrapping_sub(b.rotate_left(16));
            a = (a ^ c).wrapping_sub(c.rotate_left(4));
            b = (b ^ a).wrapping_sub(a.rotate_left(14));
            c = (c ^ b).wrapping_sub(b.rotate_left(24));
            break;
        }
        a = a.wrapping_sub(c) ^ c.rotate_left(4);
        c = c.wrapping_add(b);
        b = b.wrapping_sub(a) ^ a.rotate_left(6);
        a = a.wrapping_add(c);
        c = c.wrapping_sub(b) ^ b.rotate_left(8);
        b = b.wrapping_add(a);
        a = a.wrapping_sub(c) ^ c.rotate_left(16);
        c = c.wrapping_add(b);
        b = b.wrapping_sub(a) ^ a.rotate_left(19);
        a = a.wrapping_add(c);
        c = c.wrapping_sub(b) ^ b.rotate_left(4);
        b = b.wrapping_add(a);
    }
    (c ^ b) as i16
}

fn allowed(key: Cow<'_, str>) -> Result<Cow<'_, str>, Error> {
    let length = key.encode_utf16().count();
    if length > LARGEST_KEY { Err(Error::PartitionKey(length)) } else { Ok(key) }
}

fn event(key: Option<&str>, value: &[u8]) -> Result<Vec<u8>, Error> {
    let event = Event {
        message_annotations: annotations(key),
        body: Body::<Value>::Data(vec![Data(Binary::from(value))].into()),
        ..Event::builder().body(Body::<Value>::Empty).build()
    };
    serde_amqp::to_vec(&Serializable(event)).map_err(Error::events)
}

fn annotations(key: Option<&str>) -> Option<MessageAnnotations> {
    key.map(|key| MessageAnnotations::builder().insert(PARTITION_KEY, key.to_owned()).build())
}

impl Settings {
    fn target<'a>(
        &'a self,
        message: &Message<'a>,
        partitions: usize,
    ) -> Result<(Target<'a>, Option<Cow<'a, str>>), Error> {
        if !self.partitionid.is_empty() {
            let id = self
                .partitionid
                .parse()
                .map_err(|_| Error::NoPartition(self.partitionid.as_str().into()))?;
            return Ok((Target { partition: Some(id), key: None }, None));
        }
        if !self.partitionkey.is_empty() {
            let key = allowed(self.partitionkey.as_str().into())?;
            return Ok((Target { partition: None, key: Some(key) }, None));
        }
        let key =
            message.key_text()?.filter(|_| self.dynamicpartitionrouting != Routing::PartitionId);
        let Some(key) = key else {
            let id = message.partition.filter(|_| self.dynamicpartitionrouting != Routing::Key);
            let id = id.map(|id| {
                usize::try_from(id).map_err(|_| Error::NoPartition(id.to_string().into()))
            });
            return Ok((Target { partition: id.transpose()?, key: None }, None));
        };
        let key = self.hashmessagekeyfunction.apply(key);
        let key = allowed(if key.trim().is_empty() { "default".into() } else { key })?;
        if self.dynamicpartitionrouting != Routing::KeyPartition {
            return Ok((Target { partition: None, key: Some(key) }, None));
        }
        let id = i32::from(partition_hash(&key)).checked_rem(partitions as i32);
        let id = id.ok_or_else(|| Error::NoPartition(key.as_ref().into()))?.unsigned_abs() as usize;
        Ok((Target { partition: Some(id), key: None }, Some(key)))
    }
}

impl Link {
    async fn open(connection: &str, hub: &str) -> Result<Self, Error> {
        let server = connection.parse::<Server>()?;
        let connection = Connection::builder()
            .container_id(Uuid::now_v7().to_string())
            .sasl_profile(SaslProfile::Anonymous)
            .open(server.url.as_str());
        let mut connection = connection.await.map_err(Error::events)?;
        let mut session = Session::begin(&mut connection).await.map_err(Error::events)?;
        let client = MgmtClient::builder().management_node_address(CBS);
        let client = client.client_node_addr("rivule-cbs").attach(&mut session).await;
        let cbs = Cbs { client: client.map_err(Error::events)?, host: server.host.as_str().into() };
        let mut manager =
            MgmtClient::attach(&mut session, "rivule").await.map_err(Error::events)?;
        let token = server.login.token(&cbs.audience(hub))?;
        let read = HubRead { hub, token: &token };
        let answer = manager.call(read).await.map_err(Error::events)?;
        manager.close().await.map_err(Error::events)?;
        let (tokens, asks) = mpsc::channel(1);
        let (renewals, lapsed) = mpsc::unbounded_channel();
        tokio::spawn(cbs.renew(server.login, asks, renewals));
        let mut attributes = answer.entity_attributes.into_iter();
        let ids = attributes.find(|(name, _)| name == "partition_ids");
        let partitions = match ids {
            Some((_, Value::Array(ids))) => {
                ids.into_iter().filter_map(|id| id.try_into().ok()).collect()
            }
            Some((_, Value::List(ids))) => {
                ids.into_iter().filter_map(|id| id.try_into().ok()).collect()
            }
            _ => Box::default(),
        };
        let senders = HashMap::new();
        Ok(Self { _connection: connection, session, tokens, lapsed, senders, partitions })
    }

    fn address(&self, hub: &str, partition: Option<usize>) -> Result<String, Error> {
        Ok(match partition {
            Some(at) => {
                let id = self
                    .partitions
                    .get(at)
                    .ok_or_else(|| Error::NoPartition(at.to_string().into()))?;
                format!("{hub}/Partitions/{id}")
            }
            None => hub.into(),
        })
    }

    async fn sender(&mut self, hub: &str, partition: Option<usize>) -> Result<&mut Sender, Error> {
        while let Ok(address) = self.lapsed.try_recv() {
            let partitions = &self.partitions;
            self.senders.retain(|at, _| match at {
                Some(at) => {
                    partitions.get(*at).is_none_or(|id| address != format!("{hub}/Partitions/{id}"))
                }
                None => address != hub,
            });
        }
        if !self.senders.contains_key(&partition) {
            let address = self.address(hub, partition)?;
            let (reply, authorized) = oneshot::channel();
            let asked = self.tokens.send((address, reply)).await;
            asked.map_err(|_| Error::NoServer)?;
            authorized.await.map_err(|_| Error::NoServer)??;
            let address = self.address(hub, partition)?;
            let name = format!("rivule-{}", Uuid::now_v7().simple());
            let sender = Sender::attach(&mut self.session, name, address).await;
            self.senders.insert(partition, sender.map_err(Error::events)?);
        }
        self.senders.get_mut(&partition).ok_or(Error::NoServer)
    }

    async fn emit(
        &mut self,
        hub: &str,
        target: &Target<'_>,
        parcel: Parcel,
        sent: &mut [bool],
    ) -> Result<(), Error> {
        let Parcel { events, members, .. } = parcel;
        let sections = events.into_iter().map(|event| Data(Binary::from(event)));
        let message = Event {
            message_annotations: annotations(target.key.as_deref()),
            body: Body::<Value>::Data(Sections::from(sections.collect::<Vec<_>>())),
            ..Event::builder().body(Body::<Value>::Empty).build()
        };
        let parcel = Sendable { message, message_format: BATCH_FORMAT, settled: None };
        let sender = self.sender(hub, target.partition).await?;
        match sender.send(parcel).await.map_err(Error::events)? {
            Outcome::Accepted(_) => {
                members.into_iter().for_each(|at| sent[at] = true);
                Ok(())
            }
            refused => Err(Error::events(format!("{refused:?}"))),
        }
    }
}

impl EventHubs {
    pub async fn connect(properties: &Properties) -> Result<Self, Error> {
        let settings = properties.section::<Settings>(PREFIX)?;
        let open = Link::open(&settings.connectionstring, &settings.hubname);
        let link = Some(within(TIMEOUT, Box::pin(open)).await?);
        Ok(Self { settings, link })
    }

    pub async fn write(&mut self, batch: &Batch) -> Result<(), Error> {
        let mut sent = vec![false; batch.len()];
        RETRY.run(async || self.deliver(batch, &mut sent).await, Error::is_remote).await
    }

    async fn deliver(&mut self, batch: &Batch, sent: &mut [bool]) -> Result<(), Error> {
        let delivered = within(TIMEOUT, Box::pin(self.publish(batch, sent))).await;
        if delivered.is_err() {
            self.link = None;
        }
        delivered
    }

    async fn publish(&mut self, batch: &Batch, sent: &mut [bool]) -> Result<(), Error> {
        let Self { settings, link } = self;
        let hub = settings.hubname.as_str();
        let link = match link {
            Some(link) => link,
            none => none.insert(Link::open(&settings.connectionstring, hub).await?),
        };
        let mut parcels = IndexMap::<Target<'_>, Parcel>::new();
        for (at, message) in batch.messages().enumerate() {
            if sent[at] {
                continue;
            }
            let Some(value) = message.value else { continue };
            let (target, key) = settings.target(&message, link.partitions.len())?;
            let event = event(key.as_deref().or(target.key.as_deref()), value)?;
            let limit = link.sender(hub, target.partition).await?;
            let limit = limit.max_message_size();
            let limit = limit.filter(|&limit| limit > 0).unwrap_or(SMALLEST_LIMIT) as usize;
            let limit =
                if settings.maxbatchsize > 0 { limit.min(settings.maxbatchsize) } else { limit };
            let size = event.len() + OVERHEAD;
            if size + LARGEST_KEY + OVERHEAD > limit {
                return Err(Error::TooLarge(size));
            }
            let full = parcels
                .get(&target)
                .is_some_and(|of| of.size + size + LARGEST_KEY + OVERHEAD > limit);
            if full && let Some((_, _, parcel)) = parcels.shift_remove_full(&target) {
                link.emit(hub, &target, parcel, sent).await?;
            }
            let parcel = parcels.entry(target).or_default();
            parcel.size += size;
            parcel.events.push(event);
            parcel.members.push(at);
        }
        for (target, parcel) in parcels {
            link.emit(hub, &target, parcel, sent).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::convert::Infallible;
    use std::error::Error as StdError;

    use fe2o3_amqp::acceptor::{
        ConnectionAcceptor, LinkAcceptor, LinkEndpoint, SaslAnonymousMechanism, SessionAcceptor,
    };
    use fe2o3_amqp::types::messaging::message::__private::Deserializable;
    use fe2o3_amqp::types::messaging::{AmqpValue, MessageId, Properties as Head};
    use fe2o3_amqp::types::primitives::SimpleValue;
    use fe2o3_amqp::types::primitives::{Array, OrderedMap};
    use fe2o3_amqp::{Receiver, Sender};
    use tokio::net::TcpListener;
    use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};

    use super::*;

    type Received = (Option<String>, Option<String>, Vec<(Option<String>, String)>);

    fn key(annotations: Option<MessageAnnotations>) -> Option<String> {
        annotations?.0.into_iter().find_map(|(_, value)| value.try_into().ok())
    }

    fn answer(id: Option<MessageId>, status: (&str, i32)) -> Event<AmqpValue<Value>> {
        Event::builder()
            .properties(Head { correlation_id: id, ..Head::default() })
            .application_properties(
                ApplicationProperties::builder().insert(status.0, status.1).build(),
            )
            .value(Value::Null)
            .build()
    }

    fn valid(token: &str, audience: &str) -> bool {
        let signed = || {
            let expires = expiration(token)?.milliseconds() / 1000;
            Some(signed(("user", "key"), audience, expires).ok()? == token)
        };
        token == TOKEN || token.starts_with(TIMED) || signed() == Some(true)
    }

    async fn authorize(
        mut requests: Receiver,
        mut replies: Sender,
        audiences: UnboundedSender<String>,
    ) -> Result<(), Box<dyn StdError + Send + Sync>> {
        loop {
            let request = requests.recv::<Body<Value>>().await?;
            requests.accept(&request).await?;
            let message = request.into_message();
            let property = |name: &str| {
                let properties = message.application_properties.as_ref()?;
                match properties.get(name)? {
                    SimpleValue::String(text) => Some(text.as_str()),
                    _ => None,
                }
            };
            let audience = property("name").unwrap_or_default();
            let token = match &message.body {
                Body::Value(AmqpValue(Value::String(token))) => token.as_str(),
                _ => "",
            };
            let expires =
                message.application_properties.as_ref().and_then(|of| of.get("expiration"));
            let fine = property("operation") == Some("put-token")
                && property("type") == Some(SAS_TOKEN)
                && valid(token, audience)
                && expires.is_some_and(|at| {
                    Some(at) == expiration(token).map(SimpleValue::Timestamp).as_ref()
                });
            audiences.send(audience.to_owned())?;
            let id = message.properties.and_then(|of| of.message_id);
            let status = if fine { ("status-code", 202) } else { ("status-code", 401) };
            replies.send(answer(id, status)).await?;
        }
    }

    async fn manage(
        receiver: &mut Receiver,
        sender: &mut Sender,
    ) -> Result<(), Box<dyn StdError + Send + Sync>> {
        let request = receiver.recv::<Body<Value>>().await?;
        receiver.accept(&request).await?;
        let request = request.into_message();
        let token = request.application_properties.as_ref().and_then(|of| of.get("security_token"));
        let token = match token {
            Some(SimpleValue::String(token)) => Some(token.as_str()),
            _ => None,
        };
        let id = request.properties.and_then(|of| of.message_id);
        if !token.is_some_and(|token| valid(token, "amqp://127.0.0.1/hub")) {
            sender.send(answer(id, ("statusCode", 401))).await?;
            return Ok(());
        }
        let ids = Array::from(["0", "1", "2"].map(|id| Value::String(id.into())).to_vec());
        let mut attributes = OrderedMap::new();
        attributes.insert("partition_ids".to_owned(), Value::Array(ids));
        let answer = Event::builder()
            .properties(Head { correlation_id: id, ..Head::default() })
            .application_properties(
                ApplicationProperties::builder().insert("statusCode", 200).build(),
            )
            .value(attributes)
            .build();
        sender.send(answer).await?;
        Ok(())
    }

    async fn serve(
        listener: TcpListener,
        out: UnboundedSender<Received>,
        audiences: UnboundedSender<String>,
    ) -> Result<(), Box<dyn StdError + Send + Sync>> {
        let (socket, _) = listener.accept().await?;
        let acceptor = ConnectionAcceptor::builder()
            .container_id("hub")
            .sasl_acceptor(SaslAnonymousMechanism::new());
        let mut connection = acceptor.build().accept(socket).await?;
        let mut audiences = Some(audiences);
        let mut session = SessionAcceptor::new().accept(&mut connection).await?;
        let mut replies = None;
        let mut requests = None;
        let mut cbs = (None, None);
        loop {
            match LinkAcceptor::new().accept(&mut session).await? {
                LinkEndpoint::Sender(link) => {
                    if link.source().as_ref().and_then(|of| of.address.as_deref()) == Some(CBS) {
                        cbs.1 = Some(link);
                    } else {
                        replies = Some(link);
                    }
                }
                LinkEndpoint::Receiver(mut link) => {
                    let address = link.target().as_ref().and_then(|of| of.address.as_deref());
                    if address == Some("$management") {
                        requests = Some(link);
                        continue;
                    }
                    if address == Some(CBS) {
                        cbs.0 = Some(link);
                        continue;
                    }
                    let address = address.map(ToOwned::to_owned);
                    let out = out.downgrade();
                    tokio::spawn(async move {
                        while let Ok(delivery) = link.recv::<Body<Value>>().await {
                            let _ = link.accept(&delivery).await;
                            let message = delivery.into_message();
                            let Body::Data(events) = message.body else { continue };
                            let events = events.into_iter().map(|Data(bytes)| {
                                let event = serde_amqp::from_slice::<
                                    Deserializable<Event<Body<Value>>>,
                                >(&bytes);
                                let event = event.expect("an event").0;
                                let Body::Data(value) = event.body else { panic!("no data") };
                                let value = value.into_iter().next().expect("a value").0;
                                (
                                    key(event.message_annotations),
                                    String::from_utf8_lossy(&value).into_owned(),
                                )
                            });
                            let events = events.collect();
                            let Some(out) = out.upgrade() else { break };
                            let _ = out.send((
                                address.as_deref().map(ToOwned::to_owned),
                                key(message.message_annotations),
                                events,
                            ));
                        }
                    });
                }
            }
            if let (Some(_), Some(_)) = &cbs
                && let (Some(requests), Some(replies), Some(audiences)) =
                    (cbs.0.take(), cbs.1.take(), audiences.take())
            {
                tokio::spawn(authorize(requests, replies, audiences));
            }
            if let (Some(sender), Some(receiver)) = (&mut replies, &mut requests) {
                manage(receiver, sender).await?;
                (replies, requests) = (None, None);
            }
        }
    }

    const KEY: &str = "SharedAccessKeyName=user;SharedAccessKey=key";
    const TOKEN: &str = "SharedAccessSignature sr=hub&sig=s&se=1700000000";
    const TIMED: &str = "SharedAccessSignature sr=hub&sig=t&se=";

    async fn publish(options: &str) -> Result<Vec<Received>, Box<dyn StdError>> {
        let (audiences, _names) = unbounded_channel();
        publish_with(KEY, audiences, options, Duration::ZERO).await
    }

    async fn publish_with(
        login: &str,
        audiences: UnboundedSender<String>,
        options: &str,
        linger: Duration,
    ) -> Result<Vec<Received>, Box<dyn StdError>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let text = format!(
            "{PREFIX}connectionstring=Endpoint=sb://{}/;{login};\
             UseDevelopmentEmulator=true\n{PREFIX}hubname=hub\n{options}",
            listener.local_addr()?
        );
        let (sender, mut receiver) = unbounded_channel();
        let server = tokio::spawn(serve(listener, sender, audiences));
        let mut sink = EventHubs::connect(&Properties::parse(&text)?).await?;
        let mut batch = Batch::default();
        for (key, value) in [(Some("a"), "1"), (Some("b"), "2"), (None, "3"), (Some("a"), "4")] {
            let mut draft = batch.draft("t");
            let put = |text: &'static str| {
                move |out: &mut Vec<u8>| {
                    out.extend_from_slice(text.as_bytes());
                    Ok::<_, Infallible>(())
                }
            };
            key.map_or(Ok(()), |key| draft.key(put(key)))?;
            draft.value(put(value))?;
            draft.finish();
        }
        batch.draft("t").finish();
        batch.seal();
        sink.write(&batch).await?;
        tokio::time::sleep(linger).await;
        drop(sink);
        server.abort();
        let mut received = Vec::new();
        while let Ok(one) = receiver.try_recv() {
            received.push(one);
        }
        Ok(received)
    }

    fn texts(of: &Received) -> String {
        of.2.iter().map(|(_, value)| value.as_str()).collect()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn events_are_batched_by_target() -> Result<(), Box<dyn StdError>> {
        let by_key = publish("").await?;
        let keys = by_key.iter().map(|of| (of.1.as_deref(), texts(of))).collect::<BTreeMap<_, _>>();
        let expected = [(None, "3"), (Some("a"), "14"), (Some("b"), "2")];
        assert!(keys.iter().map(|(key, text)| (*key, text.as_str())).eq(expected));
        assert!(by_key.iter().all(|of| of.0.as_deref() == Some("hub")));
        let by_partition =
            publish(&format!("{PREFIX}dynamicpartitionrouting=KEYPARTITION\n")).await?;
        let place = |key: &str| (i32::from(partition_hash(key)) % 3).unsigned_abs();
        for (address, key, events) in &by_partition {
            assert_eq!(*key, None);
            for (key, _) in events {
                let place = key
                    .as_ref()
                    .map_or_else(|| "hub".into(), |key| format!("hub/Partitions/{}", place(key)));
                assert_eq!(address.as_deref(), Some(place.as_str()));
            }
        }
        assert_eq!(by_partition.iter().map(|of| of.2.len()).sum::<usize>(), 4);
        let fixed = publish(&format!("{PREFIX}partitionid=2\n")).await?;
        assert_eq!(
            (fixed.len(), fixed[0].0.as_deref(), texts(&fixed[0])),
            (1, Some("hub/Partitions/2"), "1234".into())
        );
        assert!(publish(&format!("{PREFIX}partitionid=3\n")).await.is_err());
        let long = format!("{PREFIX}partitionkey={}\n", "k".repeat(129));
        assert!(publish(&long).await.is_err());
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_shared_access_signature_is_put_to_the_cbs_node() -> Result<(), Box<dyn StdError>> {
        let signature = format!("SharedAccessSignature={TOKEN}");
        let (sender, mut audiences) = unbounded_channel();
        let partition = format!("{PREFIX}partitionid=1\n");
        let fixed = publish_with(&signature, sender, &partition, Duration::ZERO).await?;
        assert_eq!((fixed.len(), fixed[0].0.as_deref()), (1, Some("hub/Partitions/1")));
        let mut names = Vec::new();
        while let Ok(name) = audiences.try_recv() {
            names.push(name);
        }
        assert_eq!(names, ["amqp://127.0.0.1/hub/Partitions/1"]);
        let (sender, _audiences) = unbounded_channel();
        let wrong = "SharedAccessSignature=SharedAccessSignature sr=hub&sig=x&se=1700000000";
        assert!(publish_with(wrong, sender, &partition, Duration::ZERO).await.is_err());
        let (sender, mut audiences) = unbounded_channel();
        publish_with(KEY, sender, &partition, Duration::ZERO).await?;
        assert_eq!(audiences.try_recv().ok().as_deref(), Some("amqp://127.0.0.1/hub/Partitions/1"));
        let (sender, _audiences) = unbounded_channel();
        let wrong = "SharedAccessKeyName=user;SharedAccessKey=wrong";
        assert!(publish_with(wrong, sender, &partition, Duration::ZERO).await.is_err());
        assert_eq!(expiration(TOKEN), Some(Timestamp::from_milliseconds(1_700_000_000_000)));
        assert_eq!(expiration("SharedAccessSignature sr=hub&sig=s"), None);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn tokens_are_put_again_on_a_timer_while_the_link_is_idle_like_java()
    -> Result<(), Box<dyn StdError>> {
        let signature = format!("SharedAccessSignature={TIMED}{}", Utc::now().timestamp() + 4);
        let (sender, mut audiences) = unbounded_channel();
        let partition = format!("{PREFIX}partitionid=1\n");
        let linger = Duration::from_millis(3500);
        let sent = publish_with(&signature, sender, &partition, linger).await?;
        assert_eq!(sent.len(), 1);
        let mut puts = 0;
        while let Ok(name) = audiences.try_recv() {
            assert_eq!(name, "amqp://127.0.0.1/hub/Partitions/1");
            puts += 1;
        }
        assert!(puts >= 2, "{puts}");
        Ok(())
    }

    #[test]
    fn keys_sign_tokens_like_the_azure_shared_key_credential() -> Result<(), Error> {
        let audience = "amqp://ns.servicebus.windows.net/hub/Partitions/1";
        let token = signed(("Root Manage", "k3y+/="), audience, 1_700_001_200)?;
        let expected = "SharedAccessSignature \
            sr=amqp%3A%2F%2Fns.servicebus.windows.net%2Fhub%2FPartitions%2F1\
            &sig=1SWdGjmx1NXOy03eViDUsg0E%2FlGaTsc8AarGBNZ%2Fazc%3D&se=1700001200&skn=Root+Manage";
        assert_eq!(token, expected);
        assert_eq!(expiration(&token), Some(Timestamp::from_milliseconds(1_700_001_200_000)));
        let soon = renewal(&signed(("n", "k"), audience, Utc::now().timestamp() + 1000)?);
        let left = soon.map(|at| at.saturating_duration_since(Instant::now()).as_secs());
        assert!(left.is_some_and(|left| (895..=900).contains(&left)), "{left:?}");
        assert_eq!(renewal(TOKEN), None);
        Ok(())
    }

    #[test]
    fn connection_strings_hold_a_key_or_a_signature() {
        let parse = |login: &str| {
            format!("Endpoint=sb://ns.servicebus.windows.net/;{login}").parse::<Server>()
        };
        let signed = parse("SharedAccessSignature=SharedAccessSignature sr=a&sig=b&se=1");
        assert!(matches!(
            signed.map(|server| (server.url, server.host, server.login)),
            Ok((url, host, Login::Signature(token)))
                if url == "amqps://ns.servicebus.windows.net:5671"
                    && host == "ns.servicebus.windows.net"
                    && token == "SharedAccessSignature sr=a&sig=b&se=1"
        ));
        let both = parse("SharedAccessSignature=s;SharedAccessKey=k");
        assert!(matches!(both, Err(Error::MixedLogin)));
        assert!(matches!(
            parse("SharedAccessKey=k"),
            Err(Error::ConnectionString("SharedAccessKeyName"))
        ));
        assert!(matches!(
            parse("SharedAccessKeyName=n"),
            Err(Error::ConnectionString("SharedAccessKey"))
        ));
        assert!(matches!(parse(""), Err(Error::ConnectionString("SharedAccessKeyName"))));
    }

    #[test]
    fn partition_keys_hash_like_azure() {
        for (key, expected) in [
            ("7", -15263),
            ("131", 30562),
            ("7149583486996073602", 12977),
            ("sOdeEAsyQoEuEFPGerWO", -6503),
            ("", 0),
            ("abcdefghijk", -2676),
            ("abcdefghijkl", -2373),
            ("abcdefghijklm", -31855),
            ("abcdefghijklmnopqrstuvwx", 26788),
            ("\u{e9}", 29276),
            ("\u{1F642}key", 11961),
            ("na\u{ef}ve-caf\u{e9}", 32400),
        ] {
            assert_eq!(partition_hash(key), expected, "{key}");
        }
    }
}
