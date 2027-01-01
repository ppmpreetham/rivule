use std::collections::HashMap;
use std::fmt::Write;
use std::io::Read;
use std::time::Duration;

use chrono::Utc;
use flate2::read::ZlibDecoder;
use lz4_flex::frame::FrameDecoder;
use rivule_client::rocket::{Answer, Field, Link, Login, RocketError, Route, Value, packed, route};
use rivule_config::flag;
use ruzstd::decoding::StreamingDecoder;
use serde::Deserialize;
use serde_json::value::RawValue;
use tokio::time::{sleep, timeout};
use uuid::Uuid;

use super::{Error, Record, Store, jackson_text};

const DEFAULT_TOPIC: &str = "TBW102";
const QUEUE: i64 = 0;
const SEND: i32 = 310;
const PULL: i32 = 11;
const MAX_OFFSET: i32 = 30;
const MIN_OFFSET: i32 = 31;
const CREATE_TOPIC: i32 = 17;
const CLUSTER: i32 = 106;
const GROUPS: i32 = 201;
const CREATE_GROUP: i32 = 200;
const FOUND: i32 = 0;
const NONE: i32 = 19;
const RETRY: i32 = 20;
const MOVED: i32 = 21;
const DEGRADED: [i32; 3] = [10, 11, 12];
const READABLE: u32 = 4;
const WRITABLE: u32 = 2;
const ADMIN: Duration = Duration::from_secs(5);
const BATCH: i64 = 10;
const LITE_PULL: i64 = 22;

#[derive(Debug, Deserialize)]
pub struct Settings {
    topic: Box<str>,
    #[serde(rename = "name.srv.addr")]
    servers: Box<str>,
    #[serde(rename = "acl.enabled", default, deserialize_with = "flag")]
    acl: bool,
    #[serde(rename = "access.key")]
    access_key: Option<Box<str>>,
    #[serde(rename = "secret.key")]
    secret_key: Option<Box<str>>,
    #[serde(rename = "recovery.attempts", default = "default_attempts")]
    attempts: i32,
    #[serde(rename = "recovery.poll.interval.ms", default = "default_poll")]
    poll: u64,
    #[serde(rename = "store.record.timeout.ms", default = "default_send")]
    send: u64,
}

const fn default_attempts() -> i32 {
    60
}

const fn default_poll() -> u64 {
    1000
}

const fn default_send() -> u64 {
    60_000
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Cluster {
    broker_addr_table: HashMap<Box<str>, Brokers>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Brokers {
    broker_addrs: HashMap<Box<str>, Box<str>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Groups<'a> {
    #[serde(borrow)]
    subscription_group_table: HashMap<&'a str, &'a RawValue>,
}

#[derive(Deserialize)]
struct Offset<'a> {
    offset: &'a str,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Pulled<'a> {
    next_begin_offset: &'a str,
}

struct Queue {
    broker: Box<str>,
    address: Box<str>,
}

pub struct RocketMq {
    settings: Settings,
    group: Box<str>,
    writer: Option<(Queue, Link)>,
    properties: String,
    line: Vec<u8>,
    packing: Vec<u8>,
    scratch: Vec<u8>,
}

fn refused(answer: &Answer<'_>) -> Error {
    Error::Rocket(answer.refused())
}

fn number(text: &str) -> Result<i64, Error> {
    text.parse().map_err(|_| Error::Store(format!("RocketMQ sent the offset {text}").into()))
}

fn standard(json: &[u8], out: &mut Vec<u8>) {
    out.clear();
    let (mut quoted, mut escaped, mut previous, mut skipped) = (false, false, b' ', 0);
    for (at, &byte) in json.iter().enumerate() {
        if skipped > 0 {
            skipped -= 1;
            continue;
        }
        if quoted {
            match byte {
                b'"' if !escaped => quoted = false,
                b'\\' => escaped = !escaped,
                _ => escaped = false,
            }
        } else if byte == b'"' {
            quoted = true;
        } else if byte.is_ascii_digit() && matches!(previous, b'{' | b',') {
            let digits = json[at..].iter().take_while(|byte| byte.is_ascii_digit()).count();
            if json.get(at + digits) == Some(&b':') {
                out.push(b'"');
                out.extend_from_slice(&json[at..at + digits]);
                out.push(b'"');
                previous = b'"';
                skipped = digits - 1;
                continue;
            }
        }
        if !byte.is_ascii_whitespace() {
            previous = byte;
        }
        out.push(byte);
    }
}

struct Message<'a> {
    offset: i64,
    body: Option<&'a [u8]>,
    flags: i32,
}

fn take<const N: usize>(bytes: &mut &[u8]) -> Option<[u8; N]> {
    let (head, rest) = bytes.split_first_chunk::<N>()?;
    *bytes = rest;
    Some(*head)
}

fn skip(bytes: &mut &[u8], count: usize) -> Option<()> {
    *bytes = bytes.get(count..)?;
    Some(())
}

fn inflate(flags: i32, payload: &[u8], out: &mut Vec<u8>) -> Result<(), Error> {
    out.clear();
    let read = match (flags & 0x700) >> 8 {
        0 | 3 => ZlibDecoder::new(payload).read_to_end(out),
        1 => FrameDecoder::new(payload).read_to_end(out),
        2 => StreamingDecoder::new(payload)
            .map_err(std::io::Error::other)
            .and_then(|mut zstd| zstd.read_to_end(out)),
        kind => {
            return Err(Error::Store(format!("Unknown compress type value: {kind}").into()));
        }
    };
    read.map(drop).map_err(|error| Error::Store(format!("{error}").into()))
}

fn message<'a>(bytes: &mut &'a [u8]) -> Option<Message<'a>> {
    let size = usize::try_from(i32::from_be_bytes(take(bytes)?)).ok()?;
    let mut entry = bytes.get(..size.checked_sub(4)?)?;
    *bytes = &bytes[size - 4..];
    skip(&mut entry, 16)?;
    let offset = i64::from_be_bytes(take(&mut entry)?);
    skip(&mut entry, 8)?;
    let flags = i32::from_be_bytes(take(&mut entry)?);
    let born = if flags & 0x10 == 0 { 8 } else { 20 };
    let stored = if flags & 0x20 == 0 { 8 } else { 20 };
    skip(&mut entry, 8 + born + 8 + stored + 4 + 8)?;
    let length = usize::try_from(i32::from_be_bytes(take(&mut entry)?)).ok()?;
    let body = if length > 0 { Some(entry.get(..length)?) } else { None };
    Some(Message { offset, body, flags })
}

impl Settings {
    fn login(&self) -> Option<Login<'_>> {
        let (Some(access_key), Some(secret_key)) = (&self.access_key, &self.secret_key) else {
            return None;
        };
        let given = !access_key.trim().is_empty() || !secret_key.trim().is_empty();
        given.then_some(Login { access_key, secret_key })
    }
}

impl RocketMq {
    pub async fn start(settings: Settings, name: Option<&str>) -> Result<Self, Error> {
        if settings.topic.trim().is_empty() || settings.servers.trim().is_empty() {
            return Err(Error::Store(
                "schema.history.internal.rocketmq.topic and schema.history.internal.rocketmq.name.srv.addr are required".into(),
            ));
        }
        if settings.acl && (settings.access_key.is_none() || settings.secret_key.is_none()) {
            return Err(Error::Store(
                "if schema.history.internal.rocketmq.acl.enabled true,the configuration schema.history.internal.rocketmq.access.key and schema.history.internal.rocketmq.secret.key cannot be empty".into(),
            ));
        }
        let group = name.map_or_else(|| Uuid::new_v4().to_string().into(), Into::into);
        tracing::info!(%group, topic = %settings.topic, "Configure to store the debezium database history to rocketmq topic");
        let store = Self {
            settings,
            group,
            writer: None,
            properties: String::new(),
            line: Vec::new(),
            packing: Vec::new(),
            scratch: Vec::new(),
        };
        if !store.has_group().await? {
            store.create_group().await?;
        }
        Ok(store)
    }

    fn login(&self) -> Option<Login<'_>> {
        self.settings.login().filter(|_| self.settings.acl)
    }

    async fn call<T>(
        &self,
        address: &str,
        code: i32,
        fields: &[Field<'_>],
        body: &[u8],
        read: impl FnOnce(&Answer<'_>, &[u8]) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let work = async {
            let mut link = Link::open(address).await.map_err(Error::from)?;
            let (answer, body) =
                link.call(self.login(), code, fields, body).await.map_err(Error::from)?;
            read(&answer, body)
        };
        timeout(ADMIN, work).await.map_err(|_| Error::Rocket(RocketError::TimedOut))?
    }

    async fn masters(&self) -> Result<Vec<Box<str>>, Error> {
        let mut text = Vec::new();
        let mut failure = Error::Rocket(RocketError::NoServer);
        for server in self.settings.servers.split(';').map(str::trim) {
            let read = |answer: &Answer<'_>, body: &[u8]| match answer.code {
                0 => {
                    standard(body, &mut text);
                    Ok(serde_json::from_slice::<Cluster>(&text)?)
                }
                _ => Err(refused(answer)),
            };
            match self.call(server, CLUSTER, &[], &[], read).await {
                Ok(cluster) => {
                    let masters = cluster.broker_addr_table.into_values();
                    return Ok(masters
                        .filter_map(|mut brokers| brokers.broker_addrs.remove("0"))
                        .collect());
                }
                Err(error) => failure = error,
            }
        }
        Err(failure)
    }

    async fn has_group(&self) -> Result<bool, Error> {
        let mut text = Vec::new();
        for master in self.masters().await? {
            let read = |answer: &Answer<'_>, body: &[u8]| match answer.code {
                0 => {
                    standard(body, &mut text);
                    let groups = serde_json::from_slice::<Groups<'_>>(&text)?;
                    Ok(groups.subscription_group_table.contains_key(&*self.group))
                }
                _ => Err(refused(answer)),
            };
            if self.call(&master, GROUPS, &[], &[], read).await? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn create_group(&self) -> Result<(), Error> {
        let body = serde_json::to_vec(&serde_json::json!({ "groupName": &*self.group }))?;
        for master in self.masters().await? {
            let read = |answer: &Answer<'_>, _: &[u8]| match answer.code {
                0 => Ok(()),
                _ => Err(refused(answer)),
            };
            self.call(&master, CREATE_GROUP, &[], &body, read).await.map_err(|error| {
                Error::Store(format!("create subGroup: {} failed: {error}", self.group).into())
            })?;
        }
        Ok(())
    }

    async fn route(&self) -> Result<Option<Route>, Error> {
        route(&self.settings.servers, self.login(), &self.settings.topic, ADMIN)
            .await
            .map_err(Error::from)
    }

    async fn queue(&self, permission: u32) -> Result<Queue, Error> {
        let topic = &self.settings.topic;
        let route = self
            .route()
            .await?
            .ok_or_else(|| Error::Store(format!("RocketMQ has no topic {topic}").into()))?;
        let count = |queues: &&rivule_client::rocket::Queues| {
            if permission == READABLE { queues.read_queue_nums } else { queues.write_queue_nums }
        };
        route
            .queue_datas
            .iter()
            .filter(|queues| queues.perm & permission != 0 && count(queues) > 0)
            .filter_map(|queues| {
                Some((queues.broker_name.as_str(), route.master(&queues.broker_name)?))
            })
            .min_by_key(|(broker, _)| *broker)
            .map(|(broker, address)| Queue { broker: broker.into(), address: address.into() })
            .ok_or_else(|| Error::Store(format!("RocketMQ has no queue for topic {topic}").into()))
    }

    async fn offset(&self, address: &str, code: i32) -> Result<i64, Error> {
        let fields =
            [("queueId", Value::Number(QUEUE)), ("topic", Value::Text(&self.settings.topic))];
        let read = |answer: &Answer<'_>, _: &[u8]| match answer.code {
            0 => number(answer.field::<Offset<'_>>().map_err(Error::from)?.offset),
            _ => Err(refused(answer)),
        };
        self.call(address, code, &fields, &[], read).await
    }

    async fn end(&self, address: &str, previous: Option<i64>) -> Result<i64, Error> {
        let end = self.offset(address, MAX_OFFSET).await?;
        if previous.is_some_and(|previous| previous != end) {
            tracing::warn!(
                previous,
                end,
                "Detected changed end offset of database schema history topic. Make sure that the same history topic isn't shared by multiple connector instances."
            );
        }
        Ok(end)
    }

    async fn send(&mut self) -> Result<(), Error> {
        if self.writer.is_none() {
            let queue = self.queue(WRITABLE).await?;
            let opened = timeout(ADMIN, Link::open(&queue.address)).await;
            let link = opened.map_err(|_| Error::Rocket(RocketError::TimedOut))??;
            self.writer = Some((queue, link));
        }
        let Self { settings, group, writer, properties, line, packing, .. } = self;
        let (line, flag) = packed(line, packing);
        let login = settings.login().filter(|_| settings.acl);
        let Some((queue, link)) = writer else { return Ok(()) };
        properties.clear();
        let _ =
            write!(properties, "UNIQ_KEY\u{1}{}\u{2}WAIT\u{1}true\u{2}", Uuid::now_v7().simple());
        let fields = [
            ("a", Value::Text(group)),
            ("b", Value::Text(&settings.topic)),
            ("c", Value::Text(DEFAULT_TOPIC)),
            ("d", Value::Number(4)),
            ("e", Value::Number(QUEUE)),
            ("f", Value::Number(flag)),
            ("g", Value::Number(Utc::now().timestamp_millis())),
            ("h", Value::Number(0)),
            ("i", Value::Text(properties)),
            ("j", Value::Number(0)),
            ("k", Value::Text("false")),
            ("m", Value::Text("false")),
            ("n", Value::Text(&queue.broker)),
        ];
        let exchange = async {
            let (answer, _) = link.call(login, SEND, &fields, line).await.map_err(Error::from)?;
            match answer.code {
                0 => Ok(()),
                code if DEGRADED.contains(&code) => {
                    tracing::warn!(topic = %settings.topic, code, "Stored record in topic with a send status other than SEND_OK");
                    Ok(())
                }
                _ => Err(refused(&answer)),
            }
        };
        let limit = Duration::from_millis(settings.send);
        timeout(limit, exchange).await.map_err(|_| Error::Rocket(RocketError::TimedOut))?
    }
}

impl Store for RocketMq {
    async fn record(&mut self, record: &Record<'_>) -> Result<(), Error> {
        self.line.clear();
        record.pretty(&mut self.line, &mut self.scratch);
        let sent = self.send().await;
        if sent.is_err() {
            self.writer = None;
        }
        sent
    }

    async fn recover<E: From<Error>>(
        &mut self,
        each: &mut impl FnMut(Record<'_>) -> Result<(), E>,
    ) -> Result<(), E> {
        let queue = self.queue(READABLE).await?;
        let topic = &*self.settings.topic;
        let poll = Duration::from_millis(self.settings.poll);
        let mut next = self.offset(&queue.address, MIN_OFFSET).await?;
        let (mut last, mut attempts, mut end) = (-1, 0, None);
        let opened = timeout(ADMIN, Link::open(&queue.address)).await;
        let mut link =
            opened.map_err(|_| Error::Rocket(RocketError::TimedOut))?.map_err(Error::from)?;
        let mut inflated = Vec::new();
        let version = Utc::now().timestamp_millis();
        loop {
            if attempts > self.settings.attempts {
                return Err(Error::Store(
                    "The database schema history couldn't be recovered.".into(),
                )
                .into());
            }
            let current = self.end(&queue.address, end).await?;
            end = Some(current);
            let fields = [
                ("commitOffset", Value::Number(0)),
                ("consumerGroup", Value::Text(&self.group)),
                ("expressionType", Value::Text("TAG")),
                ("maxMsgNums", Value::Number(BATCH)),
                ("queueId", Value::Number(QUEUE)),
                ("queueOffset", Value::Number(next)),
                ("subVersion", Value::Number(version)),
                ("subscription", Value::Text("*")),
                (
                    "suspendTimeoutMillis",
                    Value::Number(i64::try_from(self.settings.poll).unwrap_or(i64::MAX)),
                ),
                ("sysFlag", Value::Number(LITE_PULL)),
                ("topic", Value::Text(topic)),
            ];
            let pulled =
                timeout(poll + ADMIN, link.call(self.settings.login(), PULL, &fields, &[])).await;
            let (answer, mut body) =
                pulled.map_err(|_| Error::Rocket(RocketError::TimedOut))?.map_err(Error::from)?;
            let mut processed = 0;
            match answer.code {
                FOUND | NONE | RETRY | MOVED => {
                    let moved = answer.field::<Pulled<'_>>().map_err(Error::from)?;
                    next = number(moved.next_begin_offset)?;
                }
                _ => return Err(refused(&answer).into()),
            }
            if answer.code == RETRY {
                sleep(poll).await;
            }
            while answer.code == FOUND && !body.is_empty() {
                let Some(Message { offset, body: payload, flags }) = message(&mut body) else {
                    return Err(
                        Error::Store("RocketMQ sent a message that cannot be read".into()).into()
                    );
                };
                if offset <= last {
                    continue;
                }
                let payload = match payload {
                    Some(payload) if flags & 1 != 0 => {
                        inflate(flags, payload, &mut inflated)?;
                        Some(&inflated[..])
                    }
                    payload => payload,
                };
                let text = payload.map(jackson_text);
                match text.as_deref().map(Record::parse) {
                    None => tracing::warn!(
                        topic,
                        "Skipping null database history record. This is often not an issue, but if it happens repeatedly please check the topic."
                    ),
                    Some(Ok(record)) if record.is_valid() => each(record)?,
                    Some(Ok(_)) => tracing::warn!(
                        topic,
                        "Skipping invalid database history record. This is often not an issue, but if it happens repeatedly please check the topic."
                    ),
                    Some(Err(error)) => {
                        tracing::error!(%error, topic, "Error while deserializing database history record, skipping it.");
                    }
                }
                last = offset;
                processed += 1;
            }
            attempts = if processed == 0 { attempts + 1 } else { 0 };
            if last >= current - 1 {
                return Ok(());
            }
        }
    }

    async fn exists(&mut self) -> Result<bool, Error> {
        if !self.storage_exists().await? {
            return Ok(false);
        }
        let queue = self.queue(READABLE).await?;
        let end = self.offset(&queue.address, MAX_OFFSET).await?;
        Ok(end > self.offset(&queue.address, MIN_OFFSET).await?)
    }

    async fn storage_exists(&mut self) -> Result<bool, Error> {
        Ok(self.route().await?.is_some())
    }

    async fn initialize(&mut self) -> Result<(), Error> {
        let topic = &*self.settings.topic;
        tracing::info!(topic, "try to create history topic");
        let fields = [
            ("defaultTopic", Value::Text(DEFAULT_TOPIC)),
            ("order", Value::Text("false")),
            ("perm", Value::Number(6)),
            ("readQueueNums", Value::Number(1)),
            ("topic", Value::Text(topic)),
            ("topicFilterType", Value::Text("SINGLE_TAG")),
            ("topicSysFlag", Value::Number(0)),
            ("writeQueueNums", Value::Number(1)),
        ];
        let create = async {
            for master in self.masters().await? {
                let read = |answer: &Answer<'_>, _: &[u8]| match answer.code {
                    0 => Ok(()),
                    _ => Err(refused(answer)),
                };
                self.call(&master, CREATE_TOPIC, &fields, &[], read).await?;
            }
            Ok::<_, Error>(())
        };
        create.await.map_err(|error| {
            Error::Store(
                format!("RocketMQ create schema history topic: {topic}  failed: {error}").into(),
            )
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{inflate, standard};

    const RECORD: &str = r#"{"source":{"server":"s"},"position":{"lsn":1},"ts_ms":5,"databaseName":"db","ddl":"CREATE TABLE t (id int)"}"#;

    fn decoded(flags: i32, hex: &str) -> String {
        let mut out = Vec::new();
        inflate(flags, &hex::decode(hex).expect("hex"), &mut out).expect("inflate");
        String::from_utf8(out).expect("utf-8")
    }

    #[test]
    fn lz4_frames_from_the_java_producer_are_read() {
        let java = "04224d186070736c0000807b22736f75726365223a7b22736572766572223a2273227d2c22706f736974696f6e223a7b226c736e223a317d2c2274735f6d73223a352c2264617461626173654e616d65223a226462222c2264646c223a22435245415445205441424c4520742028696420696e7429227d00000000";
        assert_eq!(decoded(1 | 1 << 8, java), RECORD);
    }

    #[test]
    fn zstd_frames_from_the_java_producer_are_read() {
        let java = "28b52ffd0058fc0200c2c6161b704b3506a4408b43db7898cac0bb8c82af633a3d1b333d0a546108f1c063cbe8029867908170200621074214ce15d5cf899eab251dd4a624bda49f41be4b62df270a72b6ca30676dbdb56df189efb9530da776982b8563b41d0600010000";
        assert_eq!(decoded(1 | 2 << 8, java), RECORD);
    }

    #[test]
    fn unknown_compression_types_fail_like_java() {
        let error = inflate(1 | 5 << 8, b"x", &mut Vec::new()).expect_err("type 5");
        assert_eq!(error.to_string(), "Unknown compress type value: 5");
    }

    #[test]
    fn numeric_keys_from_fastjson_are_quoted() {
        let mut out = Vec::new();
        standard(br#"{"brokerAddrs":{0:"h:1",12:"x"},"n":[1,2],"s":"{3:4}"}"#, &mut out);
        assert_eq!(
            String::from_utf8_lossy(&out),
            r#"{"brokerAddrs":{"0":"h:1","12":"x"},"n":[1,2],"s":"{3:4}"}"#
        );
    }
}
