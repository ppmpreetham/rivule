use std::collections::HashMap;
use std::fmt::{Display, Formatter, Result as Formatted, Write};
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use chrono::Utc;
use hmac::{Hmac, KeyInit, Mac};
use rivule_config::{Properties, flag};
use serde::{Deserialize, Serialize, Serializer};
use sha1::Sha1;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufStream};
use tokio::net::TcpStream;
use uuid::Uuid;

use super::batch::{Batch, Message};
use super::error::Error;
use super::java_hash;
use super::retry::{Retry, within};

const PREFIX: &str = "debezium.sink.rocketmq.";
const DEFAULT_TOPIC: &str = "TBW102";
const DEFAULT_QUEUES: usize = 4;
const RETRY: Retry = Retry::constant(3, Duration::from_millis(200));
const VERSION: i32 = 455;
const WRITABLE: u32 = 2;

const SEND: i32 = 310;
const SIGNATURE: usize = 28;
const ROUTE: i32 = 105;
const NO_TOPIC: i32 = 17;
const STORED: [i32; 4] = [0, 10, 11, 12];

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    #[serde(rename = "producer.name.srv.addr")]
    servers: String,
    #[serde(rename = "producer.group")]
    group: String,
    #[serde(rename = "producer.acl.enabled", default, deserialize_with = "flag")]
    acl: bool,
    #[serde(rename = "producer.access.key", default)]
    access_key: String,
    #[serde(rename = "producer.secret.key", default)]
    secret_key: String,
    #[serde(rename = "producer.max.message.size", default = "default::size")]
    size: usize,
    #[serde(rename = "producer.send.msg.timeout", default = "default::timeout")]
    timeout: u64,
}

mod default {
    pub const fn size() -> usize {
        4 * 1024 * 1024
    }

    pub const fn timeout() -> u64 {
        3000
    }
}

#[derive(Clone, Copy)]
enum Value<'a> {
    Text(&'a str),
    Number(i64),
}

impl Display for Value<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Formatted {
        match self {
            Self::Text(text) => f.write_str(text),
            Self::Number(number) => write!(f, "{number}"),
        }
    }
}

impl Serialize for Value<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

type Field<'a> = (&'static str, Value<'a>);

struct Fields<'a> {
    login: Option<[Field<'a>; 2]>,
    own: &'a [Field<'a>],
}

impl Serialize for Fields<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(self.login.iter().flatten().chain(self.own).copied())
    }
}

struct Signer(Hmac<Sha1>);

impl Write for Signer {
    fn write_str(&mut self, text: &str) -> Formatted {
        self.0.update(text.as_bytes());
        Ok(())
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Request<'a> {
    code: i32,
    language: &'static str,
    version: i32,
    opaque: i32,
    flag: i32,
    ext_fields: Fields<'a>,
}

#[derive(Deserialize)]
struct Answer {
    code: i32,
    opaque: i32,
    #[serde(default)]
    remark: Option<Box<str>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Route {
    broker_datas: Vec<Broker>,
    queue_datas: Vec<Queues>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Broker {
    broker_name: String,
    broker_addrs: HashMap<String, String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Queues {
    broker_name: String,
    write_queue_nums: usize,
    perm: u32,
}

#[derive(Debug)]
struct Queue {
    broker: Box<str>,
    address: Box<str>,
    id: usize,
}

struct Link {
    stream: BufStream<TcpStream>,
    opaque: i32,
    frame: Vec<u8>,
    waiting: HashMap<i32, usize>,
}

pub struct RocketMq {
    settings: Settings,
    links: HashMap<Box<str>, Link>,
    topics: HashMap<Box<str>, Box<[Queue]>>,
    properties: String,
}

impl Link {
    async fn open(address: &str) -> Result<Self, Error> {
        let stream = TcpStream::connect(address).await?;
        stream.set_nodelay(true)?;
        let stream = BufStream::new(stream);
        Ok(Self { stream, opaque: 0, frame: Vec::new(), waiting: HashMap::new() })
    }

    async fn send(
        &mut self,
        settings: &Settings,
        code: i32,
        own: &[Field<'_>],
        body: &[u8],
    ) -> Result<i32, Error> {
        let mut signature = [0; SIGNATURE];
        let login = if settings.acl {
            let secret = settings.secret_key.as_bytes();
            let mut signer = Signer(Hmac::new_from_slice(secret).map_err(|_| Error::Secret)?);
            let _ = write!(signer, "{}", settings.access_key);
            own.iter().for_each(|(_, value)| {
                let _ = write!(signer, "{value}");
            });
            signer.0.update(body);
            let digest = signer.0.finalize().into_bytes();
            STANDARD.encode_slice(digest, &mut signature).map_err(|_| Error::Secret)?;
            Some([
                ("AccessKey", Value::Text(&settings.access_key)),
                ("Signature", Value::Text(str::from_utf8(&signature)?)),
            ])
        } else {
            None
        };
        self.opaque += 1;
        let request = Request {
            code,
            language: "JAVA",
            version: VERSION,
            opaque: self.opaque,
            flag: 0,
            ext_fields: Fields { login, own },
        };
        self.frame.clear();
        serde_json::to_writer(&mut self.frame, &request)?;
        let header = self.frame.len() as u32;
        self.stream.write_u32(4 + header + body.len() as u32).await?;
        self.stream.write_u32(header).await?;
        self.stream.write_all(&self.frame).await?;
        self.stream.write_all(body).await?;
        Ok(self.opaque)
    }

    async fn receive(&mut self) -> Result<(Answer, &[u8]), Error> {
        let size = self.stream.read_u32().await? as usize;
        let header = (self.stream.read_u32().await? & 0x00FF_FFFF) as usize;
        self.frame.clear();
        self.frame.resize(size.saturating_sub(4), 0);
        self.stream.read_exact(&mut self.frame).await?;
        let (header, body) = self.frame.split_at(header.min(self.frame.len()));
        Ok((serde_json::from_slice(header)?, body))
    }
}

impl Answer {
    fn refused(self) -> Error {
        Error::Rocket(self.code, self.remark.unwrap_or_default())
    }
}

impl Route {
    fn queues(&self, most: usize) -> Box<[Queue]> {
        let writable = self.queue_datas.iter().filter(|queues| queues.perm & WRITABLE != 0);
        let mut queues = writable
            .filter_map(|queues| {
                let mut brokers = self.broker_datas.iter();
                let broker = brokers.find(|broker| broker.broker_name == queues.broker_name)?;
                Some((queues, broker.broker_addrs.get("0")?))
            })
            .flat_map(|(queues, address)| {
                (0..queues.write_queue_nums.min(most)).map(|id| Queue {
                    broker: queues.broker_name.as_str().into(),
                    address: address.as_str().into(),
                    id,
                })
            })
            .collect::<Box<[_]>>();
        queues.sort_by(|left, right| (&left.broker, left.id).cmp(&(&right.broker, right.id)));
        queues
    }
}

fn property(properties: &mut String, name: &str, value: impl Display) {
    let _ = write!(properties, "{name}\u{1}{value}\u{2}");
}

impl Settings {
    const fn limit(&self) -> Duration {
        Duration::from_millis(self.timeout)
    }

    async fn route(&self, topic: &str) -> Result<Option<Route>, Error> {
        let find = async |server: &str| {
            let mut link = Link::open(server).await?;
            let fields =
                [("acceptStandardJsonOnly", Value::Text("true")), ("topic", Value::Text(topic))];
            link.send(self, ROUTE, &fields, &[]).await?;
            link.stream.flush().await?;
            match link.receive().await? {
                (Answer { code: 0, .. }, body) => Ok(Some(serde_json::from_slice(body)?)),
                (Answer { code: NO_TOPIC, .. }, _) => Ok(None),
                (answer, _) => Err(answer.refused()),
            }
        };
        let mut failure = Error::NoServer;
        for server in self.servers.split(';').map(str::trim) {
            match within(self.limit(), find(server)).await {
                Err(error) => failure = error,
                route => return route,
            }
        }
        Err(failure)
    }

    async fn queues(&self, topic: &str) -> Result<Box<[Queue]>, Error> {
        let queues = match self.route(topic).await? {
            Some(route) => route.queues(usize::MAX),
            None => match self.route(DEFAULT_TOPIC).await? {
                Some(route) => route.queues(DEFAULT_QUEUES),
                None => return Err(Error::NoTopic(topic.into())),
            },
        };
        if queues.is_empty() { Err(Error::NoTopic(topic.into())) } else { Ok(queues) }
    }

    fn fields<'a>(
        &'a self,
        message: &Message<'a>,
        queue: &'a Queue,
        properties: &'a mut String,
    ) -> Result<[Field<'a>; 13], Error> {
        properties.clear();
        for (name, value) in message.unique_headers() {
            property(properties, name, str::from_utf8(value)?);
        }
        property(properties, "KEYS", message.key_text()?.ok_or(Error::NoKey)?);
        property(properties, "UNIQ_KEY", Uuid::now_v7().simple());
        property(properties, "WAIT", true);
        Ok([
            ("a", Value::Text(&self.group)),
            ("b", Value::Text(message.topic)),
            ("c", Value::Text(DEFAULT_TOPIC)),
            ("d", Value::Number(DEFAULT_QUEUES as i64)),
            ("e", Value::Number(queue.id as i64)),
            ("f", Value::Number(0)),
            ("g", Value::Number(Utc::now().timestamp_millis())),
            ("h", Value::Number(0)),
            ("i", Value::Text(properties)),
            ("j", Value::Number(0)),
            ("k", Value::Text("false")),
            ("m", Value::Text("false")),
            ("n", Value::Text(&queue.broker)),
        ])
    }
}

impl RocketMq {
    pub fn new(properties: &Properties) -> Result<Self, Error> {
        let settings = properties.section::<Settings>(PREFIX)?;
        if settings.acl && (settings.access_key.is_empty() || settings.secret_key.is_empty()) {
            return Err(Error::NoAccessKey);
        }
        Ok(Self {
            settings,
            links: HashMap::new(),
            topics: HashMap::new(),
            properties: String::new(),
        })
    }

    pub async fn write(&mut self, batch: &Batch) -> Result<(), Error> {
        let mut pending = batch.messages().filter(|of| of.value.is_some()).collect::<Vec<_>>();
        if let Some(large) =
            pending.iter().filter_map(|of| of.value).find(|value| value.len() > self.settings.size)
        {
            return Err(Error::TooLarge(large.len()));
        }
        RETRY.run(async || self.deliver(&mut pending).await, Error::is_remote).await
    }

    async fn deliver(&mut self, pending: &mut Vec<Message<'_>>) -> Result<(), Error> {
        let sent = self.send(pending).await;
        if sent.is_err() {
            self.links.clear();
            self.topics.clear();
        }
        sent
    }

    async fn send(&mut self, pending: &mut Vec<Message<'_>>) -> Result<(), Error> {
        let Self { settings, links, topics, properties } = self;
        let limit = settings.limit();
        for (at, message) in pending.iter().enumerate() {
            if !topics.contains_key(message.topic) {
                topics.insert(message.topic.into(), settings.queues(message.topic).await?);
            }
            let queues = &topics[message.topic];
            let hash = java_hash(message.key_text()?.ok_or(Error::NoKey)?);
            let queue = &queues[(hash % queues.len() as i32).unsigned_abs() as usize];
            if !links.contains_key(&queue.address) {
                links.insert(
                    queue.address.as_ref().into(),
                    within(limit, Link::open(&queue.address)).await?,
                );
            }
            let Some(link) = links.get_mut(&queue.address) else { continue };
            let fields = settings.fields(message, queue, properties)?;
            let body = message.value.unwrap_or_default();
            let opaque = within(limit, link.send(settings, SEND, &fields, body)).await?;
            link.waiting.insert(opaque, at);
        }
        let mut stored = vec![false; pending.len()];
        let mut failure = Error::NoServer;
        for link in links.values_mut() {
            within(limit, link.stream.flush()).await?;
            while !link.waiting.is_empty() {
                let (answer, _) = within(limit, link.receive()).await?;
                let Some(at) = link.waiting.remove(&answer.opaque) else { continue };
                stored[at] = STORED.contains(&answer.code);
                if !stored[at] {
                    failure = answer.refused();
                }
            }
        }
        let Some(refused) = stored.iter().position(|stored| !stored) else { return Ok(()) };
        pending.drain(..refused);
        Err(failure)
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;

    use serde_json::{Value as Json, from_slice, json, to_writer};
    use tokio::net::TcpListener;

    use super::*;

    async fn serve(listener: TcpListener) -> Result<Vec<u8>, Box<dyn StdError + Send + Sync>> {
        let address = listener.local_addr()?.to_string();
        let route = json!({
            "brokerDatas": [{"brokerName": "b", "brokerAddrs": {"0": address}}],
            "queueDatas": [{"brokerName": "b", "writeQueueNums": 1, "perm": 6}],
        });
        let mut stored = Vec::new();
        let mut seen = 0;
        for _ in 0..4 {
            let (stream, _) = listener.accept().await?;
            let mut link = Link {
                stream: BufStream::new(stream),
                opaque: 0,
                frame: Vec::new(),
                waiting: HashMap::new(),
            };
            while let Ok(size) = link.stream.read_u32().await {
                let header = link.stream.read_u32().await? as usize;
                let mut frame = vec![0; size as usize - 4];
                link.stream.read_exact(&mut frame).await?;
                let request = from_slice::<Json>(&frame[..header])?;
                let is_route = request["code"] == ROUTE;
                let code = if is_route {
                    0
                } else {
                    seen += 1;
                    if seen == 2 { 2 } else { 0 }
                };
                if !is_route && code == 0 {
                    stored.extend_from_slice(&frame[header..]);
                }
                let answer = json!({"code": code, "opaque": request["opaque"]}).to_string();
                let body = if is_route { route.to_string() } else { String::new() };
                let size = 4 + answer.len() + body.len();
                link.stream.write_u32(size as u32).await?;
                link.stream.write_u32(answer.len() as u32).await?;
                link.stream.write_all(answer.as_bytes()).await?;
                link.stream.write_all(body.as_bytes()).await?;
                link.stream.flush().await?;
            }
        }
        Ok(stored)
    }

    #[tokio::test]
    async fn a_refused_message_is_sent_again_with_all_that_follow()
    -> Result<(), Box<dyn StdError + Send + Sync>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let server = tokio::spawn(serve(listener));
        let text = format!("{PREFIX}producer.name.srv.addr={address}\n{PREFIX}producer.group=g\n");
        let mut sink = RocketMq::new(&Properties::parse(&text)?)?;
        let mut batch = Batch::default();
        for value in 1..=3 {
            let mut draft = batch.draft("t");
            draft.key(|out| to_writer(out, "k"))?;
            draft.value(|out| to_writer(out, &value))?;
            draft.finish();
        }
        batch.seal();
        sink.write(&batch).await?;
        drop(sink);
        assert_eq!(server.await??, b"1323");
        Ok(())
    }

    #[test]
    fn keys_hash_like_java() {
        assert_eq!(java_hash("hello"), 99_162_322);
        assert_eq!(java_hash(r#"{"id":1200}"#), -872_358_206);
        assert_eq!(java_hash("\u{1F600}"), 1772899);
    }
}
