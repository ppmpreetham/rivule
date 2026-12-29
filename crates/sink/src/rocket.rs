use std::collections::HashMap;
use std::fmt::{Display, Write};
use std::time::{Duration, Instant};

use chrono::Utc;
use rivule_client::rocket::{Answer, Field, Link, Login, Route, Value, packed, route};
use rivule_config::{Properties, flag};
use serde::Deserialize;
use uuid::Uuid;

use super::batch::{Batch, Message};
use super::error::Error;
use super::retry::{Retry, within};
use super::{Body, java_bytes, java_hash, java_string};

const PREFIX: &str = "debezium.sink.rocketmq.";
const DEFAULT_TOPIC: &str = "TBW102";
const DEFAULT_QUEUES: usize = 4;
const RETRY: Retry = Retry::constant(3, Duration::from_millis(200));
const WRITABLE: u32 = 2;
const ROUTES: Duration = Duration::from_secs(30);

const SEND: i32 = 310;
const ILLEGAL: i32 = 13;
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

#[derive(Debug)]
struct Queue {
    broker: Box<str>,
    address: Box<str>,
    id: usize,
}

struct Pending {
    link: Link,
    waiting: HashMap<i32, usize>,
}

pub struct RocketMq {
    settings: Settings,
    key: Body,
    links: HashMap<Box<str>, Pending>,
    topics: HashMap<Box<str>, Box<[Queue]>>,
    properties: String,
    packing: Vec<u8>,
    routed: Instant,
}

fn refused(answer: &Answer<'_>) -> Error {
    answer.refused().into()
}

trait Writable {
    fn queues(&self, most: usize) -> Box<[Queue]>;
}

impl Writable for Route {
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
    fn login(&self) -> Option<Login<'_>> {
        self.acl.then_some(Login { access_key: &self.access_key, secret_key: &self.secret_key })
    }

    const fn limit(&self) -> Duration {
        Duration::from_millis(self.timeout)
    }

    async fn route(&self, topic: &str) -> Result<Option<Route>, Error> {
        Ok(route(&self.servers, self.login(), topic, self.limit()).await?)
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
        key: &str,
        queue: &'a Queue,
        properties: &'a mut String,
        flag: i64,
    ) -> Result<[Field<'a>; 13], Error> {
        properties.clear();
        for (name, value) in message.unique_headers() {
            property(properties, name, str::from_utf8(value)?);
        }
        property(properties, "KEYS", key);
        property(properties, "UNIQ_KEY", Uuid::now_v7().simple());
        property(properties, "WAIT", true);
        Ok([
            ("a", Value::Text(&self.group)),
            ("b", Value::Text(message.topic)),
            ("c", Value::Text(DEFAULT_TOPIC)),
            ("d", Value::Number(DEFAULT_QUEUES as i64)),
            ("e", Value::Number(queue.id as i64)),
            ("f", Value::Number(flag)),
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
    pub fn new(properties: &Properties, key: Body) -> Result<Self, Error> {
        let settings = properties.section::<Settings>(PREFIX)?;
        if settings.acl && (settings.access_key.is_empty() || settings.secret_key.is_empty()) {
            return Err(Error::NoAccessKey);
        }
        Ok(Self {
            settings,
            key,
            links: HashMap::new(),
            topics: HashMap::new(),
            properties: String::new(),
            packing: Vec::new(),
            routed: Instant::now(),
        })
    }

    pub async fn write(&mut self, batch: &Batch) -> Result<(), Error> {
        let mut pending = batch.messages().collect::<Vec<_>>();
        let mut checked = Ok(());
        if let Some(bad) = pending.iter().position(|message| {
            checked = self.check(message);
            checked.is_err()
        }) {
            pending.truncate(bad);
        }
        if !pending.is_empty() {
            RETRY.run(async || self.deliver(&mut pending).await, Error::is_remote).await?;
        }
        checked
    }

    fn check(&self, message: &Message<'_>) -> Result<(), Error> {
        java_string(message.key, self.key)?;
        match java_bytes(message.value)?.len() {
            0 => Err(Error::Rocket(ILLEGAL, "the message body length is zero".into())),
            size if size > self.settings.size => Err(Error::TooLarge(size)),
            _ => Ok(()),
        }
    }

    async fn deliver(&mut self, pending: &mut Vec<Message<'_>>) -> Result<(), Error> {
        if self.routed.elapsed() >= ROUTES {
            let Self { settings, topics, .. } = &mut *self;
            for (topic, queues) in topics.iter_mut() {
                match settings.queues(topic).await {
                    Ok(fresh) => *queues = fresh,
                    Err(error) => {
                        tracing::warn!(%error, %topic, "the topic route was not refreshed");
                    }
                }
            }
            self.routed = Instant::now();
        }
        let sent = self.send(pending).await;
        if sent.is_err() {
            self.links.clear();
            self.topics.clear();
        }
        sent
    }

    async fn send(&mut self, pending: &mut Vec<Message<'_>>) -> Result<(), Error> {
        let Self { settings, key, links, topics, properties, packing, .. } = self;
        let limit = settings.limit();
        for (at, message) in pending.iter().enumerate() {
            if !topics.contains_key(message.topic) {
                topics.insert(message.topic.into(), settings.queues(message.topic).await?);
            }
            let queues = &topics[message.topic];
            let text = java_string(message.key, *key)?;
            let hash = java_hash(text);
            let queue = &queues[(hash % queues.len() as i32).unsigned_abs() as usize];
            if !links.contains_key(&queue.address) {
                let link =
                    within(limit, async { Ok::<_, Error>(Link::open(&queue.address).await?) })
                        .await?;
                links.insert(
                    queue.address.as_ref().into(),
                    Pending { link, waiting: HashMap::new() },
                );
            }
            let Some(Pending { link, waiting }) = links.get_mut(&queue.address) else { continue };
            let (body, flag) = packed(message.value.unwrap_or_default(), packing);
            let fields = settings.fields(message, text, queue, properties, flag)?;
            let send =
                async { Ok::<_, Error>(link.send(settings.login(), SEND, &fields, body).await?) };
            waiting.insert(within(limit, send).await?, at);
        }
        let mut stored = vec![false; pending.len()];
        let mut failure = Error::NoServer;
        for Pending { link, waiting } in links.values_mut() {
            within(limit, async { Ok::<_, Error>(link.flush().await?) }).await?;
            while !waiting.is_empty() {
                let (answer, _) =
                    within(limit, async { Ok::<_, Error>(link.receive().await?) }).await?;
                let Some(at) = waiting.remove(&answer.opaque) else { continue };
                stored[at] = STORED.contains(&answer.code);
                if !stored[at] {
                    failure = refused(&answer);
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
    use tokio::io::{AsyncReadExt, AsyncWriteExt, BufStream};
    use tokio::net::TcpListener;

    use super::*;

    async fn serve(
        listener: TcpListener,
        connections: usize,
    ) -> Result<Vec<u8>, Box<dyn StdError + Send + Sync>> {
        let address = listener.local_addr()?.to_string();
        let route = json!({
            "brokerDatas": [{"brokerName": "b", "brokerAddrs": {"0": address}}],
            "queueDatas": [{"brokerName": "b", "writeQueueNums": 1, "perm": 6}],
        });
        let mut stored = Vec::new();
        let mut seen = 0;
        for _ in 0..connections {
            let (stream, _) = listener.accept().await?;
            let mut stream = BufStream::new(stream);
            while let Ok(size) = stream.read_u32().await {
                let header = stream.read_u32().await? as usize;
                let mut frame = vec![0; size as usize - 4];
                stream.read_exact(&mut frame).await?;
                let request = from_slice::<Json>(&frame[..header])?;
                let is_route = request["code"] == rivule_client::rocket::ROUTE;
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
                stream.write_u32(size as u32).await?;
                stream.write_u32(answer.len() as u32).await?;
                stream.write_all(answer.as_bytes()).await?;
                stream.write_all(body.as_bytes()).await?;
                stream.flush().await?;
            }
        }
        Ok(stored)
    }

    #[tokio::test]
    async fn a_refused_message_is_sent_again_with_all_that_follow()
    -> Result<(), Box<dyn StdError + Send + Sync>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let server = tokio::spawn(serve(listener, 4));
        let text = format!("{PREFIX}producer.name.srv.addr={address}\n{PREFIX}producer.group=g\n");
        let mut sink = RocketMq::new(&Properties::parse(&text)?, Body::Json)?;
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

    #[tokio::test]
    async fn the_messages_before_a_bad_one_are_sent_like_java()
    -> Result<(), Box<dyn StdError + Send + Sync>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let server = tokio::spawn(serve(listener, 2));
        let text = format!("{PREFIX}producer.name.srv.addr={address}\n{PREFIX}producer.group=g\n");
        let mut sink = RocketMq::new(&Properties::parse(&text)?, Body::Text)?;
        let mut batch = Batch::default();
        for value in [Some("1"), Some(""), Some("3")] {
            let mut draft = batch.draft("t");
            draft.key(|out| to_writer(out, "k"))?;
            if let Some(value) = value {
                draft.value(|out| {
                    out.extend_from_slice(value.as_bytes());
                    Ok::<_, serde_json::Error>(())
                })?;
            }
            draft.finish();
        }
        batch.seal();
        let failed = sink.write(&batch).await.map_err(|error| error.to_string());
        assert_eq!(failed, Err("RocketMQ answered 13: the message body length is zero".into()));
        drop(sink);
        assert_eq!(server.await??, b"1");
        Ok(())
    }

    #[tokio::test]
    async fn a_message_without_a_key_or_value_or_with_a_binary_key_stops_like_java()
    -> Result<(), Box<dyn StdError + Send + Sync>> {
        let text =
            format!("{PREFIX}producer.name.srv.addr=127.0.0.1:1\n{PREFIX}producer.group=g\n");
        for (key, value, body, kind) in [
            (Some("k"), None, Body::Json, "null"),
            (None, Some("1"), Body::Json, "null"),
            (Some("k"), Some("1"), Body::Bytes, "[B"),
        ] {
            let mut sink = RocketMq::new(&Properties::parse(&text)?, body)?;
            let mut batch = Batch::default();
            let mut draft = batch.draft("t");
            if let Some(key) = key {
                draft.key(|out| to_writer(out, key))?;
            }
            if let Some(value) = value {
                draft.value(|out| to_writer(out, value))?;
            }
            draft.finish();
            batch.seal();
            let failed = sink.write(&batch).await;
            assert_eq!(
                failed.map_err(|error| error.to_string()),
                Err(format!("Unexpected data type '{kind}'"))
            );
        }
        Ok(())
    }

    #[test]
    fn keys_hash_like_java() {
        assert_eq!(java_hash("hello"), 99_162_322);
        assert_eq!(java_hash(r#"{"id":1200}"#), -872_358_206);
        assert_eq!(java_hash("\u{1F600}"), 1772899);
    }
}
