use std::borrow::Cow;
use std::collections::HashMap;
use std::time::Duration;

use fe2o3_amqp::connection::ConnectionHandle;
use fe2o3_amqp::link::delivery::Sendable;
use fe2o3_amqp::sasl_profile::SaslProfile;
use fe2o3_amqp::session::SessionHandle;
use fe2o3_amqp::types::messaging::message::__private::Serializable;
use fe2o3_amqp::types::messaging::{
    Batch as Sections, Body, Data, Message as Event, MessageAnnotations, Outcome,
};
use fe2o3_amqp::types::primitives::{Binary, Value};
use fe2o3_amqp::{Connection, Sender, Session};
use fe2o3_amqp_management::MgmtClient;
use fe2o3_amqp_management::operations::ReadRequest;
use indexmap::IndexMap;
use rivule_config::{Properties, any_case};
use serde::Deserialize;
use sha2::{Digest, Sha256};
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

struct Server {
    url: String,
    user: String,
    key: String,
}

struct Link {
    _connection: ConnectionHandle<()>,
    session: SessionHandle<()>,
    senders: HashMap<Option<usize>, Sender>,
    partitions: Box<[String]>,
}

pub struct EventHubs {
    settings: Settings,
    server: Server,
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
            user: needed("SharedAccessKeyName")?.into(),
            key: needed("SharedAccessKey")?.into(),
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
    async fn open(server: &Server, hub: &str) -> Result<Self, Error> {
        let login = SaslProfile::Plain {
            username: server.user.as_str().into(),
            password: server.key.as_str().into(),
        };
        let connection = Connection::builder()
            .container_id(Uuid::now_v7().to_string())
            .sasl_profile(login)
            .open(server.url.as_str());
        let mut connection = connection.await.map_err(Error::events)?;
        let mut session = Session::begin(&mut connection).await.map_err(Error::events)?;
        let mut manager =
            MgmtClient::attach(&mut session, "rivule").await.map_err(Error::events)?;
        let read = ReadRequest::name(hub, "com.microsoft:eventhub", None);
        let answer = manager.call(read).await.map_err(Error::events)?;
        manager.close().await.map_err(Error::events)?;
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
        Ok(Self { _connection: connection, session, senders: HashMap::new(), partitions })
    }

    async fn sender(&mut self, hub: &str, partition: Option<usize>) -> Result<&mut Sender, Error> {
        if !self.senders.contains_key(&partition) {
            let address = match partition {
                Some(at) => {
                    let id = self
                        .partitions
                        .get(at)
                        .ok_or_else(|| Error::NoPartition(at.to_string().into()))?;
                    format!("{hub}/Partitions/{id}")
                }
                None => hub.into(),
            };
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
        let server = settings.connectionstring.parse::<Server>()?;
        let link = Some(within(TIMEOUT, Box::pin(Link::open(&server, &settings.hubname))).await?);
        Ok(Self { settings, server, link })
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
        let Self { settings, server, link } = self;
        let hub = settings.hubname.as_str();
        let link = match link {
            Some(link) => link,
            none => none.insert(Link::open(server, hub).await?),
        };
        let mut parcels = IndexMap::<Target<'_>, Parcel>::new();
        for (at, message) in batch.messages().enumerate() {
            if sent[at] {
                continue;
            }
            let Some(value) = message.value else { continue };
            let (target, key) = settings.target(&message, link.partitions.len())?;
            let event = event(key.as_deref().or(target.key.as_deref()), value)?;
            let limit = link.sender(hub, target.partition).await?.max_message_size();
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
        ConnectionAcceptor, LinkAcceptor, LinkEndpoint, SaslPlainMechanism, SessionAcceptor,
    };
    use fe2o3_amqp::types::messaging::message::__private::Deserializable;
    use fe2o3_amqp::types::messaging::{ApplicationProperties, Properties as Head};
    use fe2o3_amqp::types::primitives::{Array, OrderedMap};
    use tokio::net::TcpListener;
    use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};

    use super::*;

    type Received = (Option<String>, Option<String>, Vec<(Option<String>, String)>);

    fn key(annotations: Option<MessageAnnotations>) -> Option<String> {
        annotations?.0.into_iter().find_map(|(_, value)| value.try_into().ok())
    }

    async fn serve(
        listener: TcpListener,
        out: UnboundedSender<Received>,
    ) -> Result<(), Box<dyn StdError + Send + Sync>> {
        let (socket, _) = listener.accept().await?;
        let acceptor = ConnectionAcceptor::builder()
            .container_id("hub")
            .sasl_acceptor(SaslPlainMechanism::new("user", "key"))
            .build();
        let mut connection = acceptor.accept(socket).await?;
        let mut session = SessionAcceptor::new().accept(&mut connection).await?;
        let mut replies = None;
        let mut requests = None;
        loop {
            match LinkAcceptor::new().accept(&mut session).await? {
                LinkEndpoint::Sender(link) => replies = Some(link),
                LinkEndpoint::Receiver(mut link) => {
                    let address = link.target().as_ref().and_then(|of| of.address.as_deref());
                    if address == Some("$management") {
                        requests = Some(link);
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
            if let (Some(sender), Some(receiver)) = (&mut replies, &mut requests) {
                let request = receiver.recv::<Body<Value>>().await?;
                receiver.accept(&request).await?;
                let id = request.into_message().properties.and_then(|of| of.message_id);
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
                (replies, requests) = (None, None);
            }
        }
    }

    async fn publish(options: &str) -> Result<Vec<Received>, Box<dyn StdError>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let text = format!(
            "{PREFIX}connectionstring=Endpoint=sb://{}/;SharedAccessKeyName=user;\
             SharedAccessKey=key;UseDevelopmentEmulator=true\n{PREFIX}hubname=hub\n{options}",
            listener.local_addr()?
        );
        let (sender, mut receiver) = unbounded_channel();
        let server = tokio::spawn(serve(listener, sender));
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
