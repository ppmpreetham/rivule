use std::num::NonZeroUsize;
use std::time::Duration;

use redis::cluster_routing::Slot;
use redis::{Cmd, Pipeline, RedisError, RedisResult, Value, cmd};
use rivule_client::{RedisClient, RedisSettings};
use rivule_config::{Properties, flag};
use serde::Deserialize;
use tokio::time::sleep;

use super::batch::{Batch, Message};
use super::error::Error;

const PREFIX: &str = "debezium.sink.redis.";
const HEARTBEATS: &str = "debezium.source.topic.heartbeat.prefix";
const BATCH: NonZeroUsize = NonZeroUsize::new(500).expect("not zero");
const UNCHANGED: u32 = 3;
const READINGS: &str = "debezium.sink.internal.redis.max.unchanged.memory.readings";

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    #[serde(rename = "null.key", default = "default::null")]
    null_key: String,
    #[serde(rename = "null.value", default = "default::null")]
    null_value: String,
    #[serde(rename = "batch.size", default = "default::batch")]
    batch_size: NonZeroUsize,
    #[serde(rename = "message.format", default)]
    format: Format,
    #[serde(
        rename = "skip.heartbeat.messages",
        default = "default::enabled",
        deserialize_with = "flag"
    )]
    skip_heartbeats: bool,
    #[serde(rename = "memory.limit.mb", default)]
    memory_limit: u64,
    #[serde(rename = "buffer.fill.rate", default = "default::rate")]
    rate: u64,
    #[serde(rename = "retry.max.attempts", default)]
    _attempts: Option<i32>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Format {
    #[default]
    Compact,
    Extended,
}

mod default {
    use std::num::NonZeroUsize;

    pub fn null() -> String {
        "default".into()
    }

    pub const fn batch() -> NonZeroUsize {
        super::BATCH
    }

    pub const fn enabled() -> bool {
        true
    }

    pub const fn rate() -> u64 {
        30_000
    }
}

pub struct Redis {
    client: RedisClient,
    pipeline: Pipeline,
    entry: Cmd,
    ping: Pipeline,
    settings: Settings,
    heartbeats: Box<str>,
    memory: Memory,
    name: String,
}

#[derive(Debug, Default)]
struct Memory {
    limit: u64,
    rate: u64,
    used: u64,
    pending: u64,
    unchanged: u32,
    readings: u32,
}

impl Memory {
    fn fits(&mut self, info: &str, record: u64, records: u64) -> bool {
        let read = |name| {
            let mut lines = info.lines().filter_map(|line| line.split_once(':'));
            lines.find(|(key, _)| *key == name).and_then(|(_, value)| value.parse::<u64>().ok())
        };
        let allowed = read("maxmemory").unwrap_or(self.limit);
        let allowed = if self.limit > 0 { allowed.min(self.limit) } else { allowed };
        if allowed == 0 {
            return true;
        }
        let used = read("used_memory").unwrap_or_default();
        let (before, batch) = (self.pending, record * records);
        if used != self.used {
            (self.used, self.pending, self.unchanged) = (used, batch, 0);
        } else if self.unchanged < self.readings {
            self.unchanged += 1;
            self.pending += batch;
        }
        let fits = used + self.pending + record * self.rate < allowed;
        if !fits {
            self.pending = before;
        }
        fits
    }
}

impl Redis {
    pub async fn connect(properties: &Properties) -> Result<Self, Error> {
        let settings = properties.section_without::<Settings>(PREFIX, &RedisSettings::KEYS)?;
        Ok(Self {
            client: properties
                .section::<RedisSettings>(PREFIX)?
                .connect("debezium:redis:sink")
                .await?,
            pipeline: {
                let mut pipeline = Pipeline::new();
                pipeline.ignore_errors();
                pipeline
            },
            entry: Cmd::new(),
            ping: {
                let mut ping = Pipeline::with_capacity(1);
                ping.cmd("PING").ignore();
                ping
            },
            heartbeats: properties.get(HEARTBEATS).unwrap_or("__debezium-heartbeat").into(),
            memory: Memory {
                limit: settings.memory_limit << 20,
                rate: settings.rate,
                readings: match properties.get(READINGS).map(str::trim) {
                    Some(text) => text
                        .parse()
                        .ok()
                        .filter(|&count| count >= 1)
                        .ok_or(Error::Option(READINGS))?,
                    None => UNCHANGED,
                },
                ..Memory::default()
            },
            settings,
            name: String::new(),
        })
    }

    pub async fn write(&mut self, batch: &Batch) -> Result<(), Error> {
        let Self { client, pipeline, entry, ping, settings, heartbeats, memory, name } = self;
        let skips = |topic: &str| settings.skip_heartbeats && topic.starts_with(&**heartbeats);
        let limit = settings.batch_size.get();
        let mut messages = batch.messages();
        let mut pending = Vec::with_capacity(limit.min(messages.len()));
        let mut results = Vec::with_capacity(pending.capacity());
        while messages.len() > 0 {
            pending.clear();
            pending.extend(messages.by_ref().take(limit).filter(|message| !skips(message.topic)));
            let mut backoff = Backoff::new(client.delays());
            while let Some(first) = pending.first() {
                if !memory.fits(
                    &client.memory().await?,
                    size(settings, first),
                    pending.len() as u64,
                ) {
                    tracing::info!("Stopped consuming records!");
                    sleep(client.wait_delay).await;
                    continue;
                }
                client.run::<()>(ping).await?;
                let target = Target::of(client.is_cluster(), &pending);
                let buffers = (&mut *pipeline, &mut *entry, &mut *name);
                send(client, buffers, settings, (&pending, target), &mut results).await?;
                let mut outcomes = results.drain(..);
                match target {
                    Target::Node => {
                        let mut full = 0;
                        pending.retain(|message| match outcomes.next() {
                            Some(Ok(_)) => false,
                            Some(Err(error)) if out_of_memory(&error) => {
                                full += 1;
                                true
                            }
                            Some(Err(error)) => {
                                tracing::error!(%error, topic = message.topic, "Redis refused a record, it is not sent again");
                                false
                            }
                            None => true,
                        });
                        if full > 0 {
                            tracing::info!(
                                "Redis sink currently full, will retry ({full} command(s) will be retried)"
                            );
                        }
                    }
                    Target::Slot => match outcomes.find_map(Result::err) {
                        None => pending.clear(),
                        Some(error) if error.code() == Some("LOADING") => {
                            tracing::error!(%error, "Redis Cluster is starting");
                        }
                        Some(error) => return Err(error.into()),
                    },
                    Target::Slots => {
                        let mut failure = None;
                        for (message, outcome) in pending.iter().zip(outcomes) {
                            if let Err(error) = outcome {
                                tracing::error!(%error, "Failed to add entry for key: {}", message.topic);
                                failure.get_or_insert(error);
                            }
                        }
                        match failure {
                            Some(error) => return Err(error.into()),
                            None => pending.clear(),
                        }
                    }
                }
                if !pending.is_empty() {
                    backoff.sleep().await;
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Target {
    Node,
    Slot,
    Slots,
}

impl Target {
    fn of(cluster: bool, messages: &[Message<'_>]) -> Self {
        let slot = |message: &Message<'_>| Slot::for_key(message.topic);
        match messages.split_first() {
            _ if !cluster => Self::Node,
            Some((first, rest)) if rest.iter().any(|message| slot(message) != slot(first)) => {
                tracing::warn!(
                    "Cross-slot operation detected, falling back to sequential processing"
                );
                Self::Slots
            }
            _ => Self::Slot,
        }
    }
}

async fn send(
    client: &mut RedisClient,
    (pipeline, entry, name): (&mut Pipeline, &mut Cmd, &mut String),
    settings: &Settings,
    (messages, target): (&[Message<'_>], Target),
    results: &mut Vec<RedisResult<Value>>,
) -> Result<(), RedisError> {
    if target == Target::Slots {
        for message in messages {
            entry.clear();
            add(entry.arg("XADD"), settings, message, name);
            results.push(client.send(entry).await);
        }
        return Ok(());
    }
    pipeline.clear();
    for message in messages {
        let mut entry = cmd("XADD");
        add(&mut entry, settings, message, name);
        pipeline.add_command(entry);
    }
    results.extend(client.write::<Vec<RedisResult<Value>>>(pipeline).await?);
    Ok(())
}

fn out_of_memory(error: &RedisError) -> bool {
    let text = "command not allowed when used memory > 'maxmemory'";
    error.code() == Some("OOM") && error.detail().is_some_and(|detail| detail.contains(text))
}

struct Backoff {
    first: Duration,
    longest: Duration,
    last: Option<Duration>,
}

impl Backoff {
    const fn new((first, longest): (Duration, Duration)) -> Self {
        Self { first, longest, last: None }
    }

    async fn sleep(&mut self) {
        let delay = self.last.map_or(self.first, |last| (last * 2).min(self.longest));
        self.last = Some(delay);
        sleep(delay).await;
    }
}

fn pair<'a>(settings: &'a Settings, message: &Message<'a>) -> (&'a [u8], &'a [u8]) {
    let key = message.key.unwrap_or(settings.null_key.as_bytes());
    (key, message.value.unwrap_or(settings.null_value.as_bytes()))
}

fn size(settings: &Settings, message: &Message<'_>) -> u64 {
    let (key, value) = pair(settings, message);
    let names = match settings.format {
        Format::Compact => 0,
        Format::Extended => {
            let headers = message.unique_headers().map(|(name, value)| name.len() + value.len());
            "key".len() + "value".len() + headers.sum::<usize>()
        }
    };
    (message.topic.len() + key.len() + value.len() + names) as u64
}

fn add(entry: &mut Cmd, settings: &Settings, message: &Message<'_>, name: &mut String) {
    let (key, value) = pair(settings, message);
    let entry = entry.arg(message.topic).arg("*");
    match settings.format {
        Format::Compact => {
            entry.arg(key).arg(value);
        }
        Format::Extended => {
            entry.arg("key").arg(key).arg("value").arg(value);
            for (header, value) in message.unique_headers() {
                name.clear();
                name.extend(header.chars().flat_map(char::to_uppercase));
                entry.arg(&*name).arg(value);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::error::Error as StdError;

    use super::{Batch, Memory, Pipeline, Properties, Redis, Target, add};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufStream};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::oneshot;
    use tokio::task::JoinSet;

    async fn command(socket: &mut BufStream<TcpStream>) -> std::io::Result<Option<String>> {
        let mut line = String::new();
        if socket.read_line(&mut line).await? == 0 {
            return Ok(None);
        }
        let count = line.trim_start_matches('*').trim().parse().unwrap_or(0);
        let mut words = Vec::with_capacity(count);
        for _ in 0..count * 2 {
            line.clear();
            socket.read_line(&mut line).await?;
            words.push(line.trim_end().to_owned());
        }
        let words = words.into_iter().skip(1).step_by(2).collect::<Vec<_>>();
        Ok(Some(words.join(" ")))
    }

    #[tokio::test]
    async fn only_commands_refused_for_memory_are_sent_again() -> Result<(), Box<dyn StdError>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await?;
            let mut socket = BufStream::new(socket);
            let mut added = Vec::new();
            while let Some(command) = command(&mut socket).await? {
                let answer = match &*command {
                    "INFO memory" => "$28\r\nused_memory:1\r\nmaxmemory:0\r\n\r\n",
                    "XADD t * default b" if added.len() == 1 => {
                        "-OOM command not allowed when used memory > 'maxmemory'.\r\n"
                    }
                    "XADD t * default c" => "-ERR refused\r\n",
                    xadd if xadd.starts_with("XADD") => "+1-0\r\n",
                    _ => "+OK\r\n",
                };
                if command.starts_with("XADD") {
                    added.push(command);
                }
                socket.write_all(answer.as_bytes()).await?;
                socket.flush().await?;
                if added.len() == 4 {
                    return Ok::<_, std::io::Error>(added);
                }
            }
            Ok(added)
        });
        let options = format!(
            "debezium.sink.redis.address={address}\n\
             debezium.sink.redis.retry.initial.delay.ms=1\n\
             debezium.sink.redis.retry.max.delay.ms=2"
        );
        let mut sink = Redis::connect(&Properties::parse(&options)?).await?;
        let mut batch = Batch::default();
        for (topic, value) in
            [("t", b"a"), ("__debezium-heartbeat.x", b"h"), ("t", b"b"), ("t", b"c")]
        {
            let mut draft = batch.draft(topic);
            draft.value(|out| {
                out.extend_from_slice(value);
                Ok::<_, Infallible>(())
            })?;
            draft.finish();
        }
        batch.seal();
        sink.write(&batch).await?;
        let sent = ["a", "b", "c", "b"].map(|value| format!("XADD t * default {value}"));
        assert_eq!(server.await??, sent);
        Ok(())
    }

    async fn node(socket: TcpStream, (port, other): (u16, u16)) -> std::io::Result<Vec<String>> {
        let mut socket = BufStream::new(socket);
        let mut seen = Vec::new();
        while let Some(command) = command(&mut socket).await? {
            let answer = match &*command {
                "CLUSTER SLOTS" => format!(
                    "*1\r\n*3\r\n:0\r\n:16383\r\n*3\r\n$9\r\n127.0.0.1\r\n:{port}\r\n$1\r\na\r\n"
                ),
                "INFO memory" => "$28\r\nused_memory:1\r\nmaxmemory:0\r\n\r\n".into(),
                "XADD b * default b" if port != other => {
                    format!("-MOVED 3300 127.0.0.1:{other}\r\n")
                }
                "XADD c * default c" if port != other => format!("-ASK 7365 127.0.0.1:{other}\r\n"),
                xadd if xadd.starts_with("XADD") => "$3\r\n1-0\r\n".into(),
                _ => "+OK\r\n".into(),
            };
            if command.starts_with("XADD") || command == "ASKING" {
                seen.push(command);
            }
            socket.write_all(answer.as_bytes()).await?;
            socket.flush().await?;
        }
        Ok(seen)
    }

    async fn serve(
        listener: TcpListener,
        ports: (u16, u16),
        stop: oneshot::Receiver<()>,
    ) -> std::io::Result<Vec<String>> {
        let mut nodes = JoinSet::new();
        tokio::pin!(stop);
        loop {
            tokio::select! {
                accepted = listener.accept() => {
                    nodes.spawn(node(accepted?.0, ports));
                }
                _ = &mut stop => break,
            }
        }
        let mut seen = Vec::new();
        for commands in nodes.join_all().await {
            seen.extend(commands?);
        }
        Ok(seen)
    }

    #[tokio::test]
    async fn keys_of_several_slots_follow_cluster_redirects_like_jedis()
    -> Result<(), Box<dyn StdError>> {
        let (first, second) =
            (TcpListener::bind("127.0.0.1:0").await?, TcpListener::bind("127.0.0.1:0").await?);
        let (one, two) = (first.local_addr()?.port(), second.local_addr()?.port());
        let (stop_first, first_stopped) = oneshot::channel();
        let (stop_second, second_stopped) = oneshot::channel();
        let first = tokio::spawn(serve(first, (one, two), first_stopped));
        let second = tokio::spawn(serve(second, (two, two), second_stopped));
        let options = format!(
            "debezium.sink.redis.address=127.0.0.1:{one}\n\
             debezium.sink.redis.cluster.enabled=true"
        );
        let mut sink = Redis::connect(&Properties::parse(&options)?).await?;
        let mut batch = Batch::default();
        for topic in ["a", "b", "c"] {
            let mut draft = batch.draft(topic);
            draft.value(|out| {
                out.extend_from_slice(topic.as_bytes());
                Ok::<_, Infallible>(())
            })?;
            draft.finish();
        }
        batch.seal();
        sink.write(&batch).await?;
        drop(sink);
        stop_first.send(()).ok();
        stop_second.send(()).ok();
        let sent = ["a", "b", "c"].map(|key| format!("XADD {key} * default {key}"));
        assert_eq!(first.await??, sent);
        assert_eq!(second.await??, [&*sent[1], "ASKING", &*sent[2]]);
        Ok(())
    }

    fn packed(options: &str) -> Result<String, Box<dyn StdError>> {
        let properties = Properties::parse(options)?;
        let mut batch = Batch::default();
        let mut draft = batch.draft("t");
        draft.header("op", |out| {
            out.push(b'c');
            Ok::<_, Infallible>(())
        })?;
        draft.finish();
        batch.seal();
        let mut pipeline = Pipeline::new();
        let settings = properties.section("")?;
        let name = &mut String::new();
        for message in batch.messages() {
            let mut entry = redis::cmd("XADD");
            add(&mut entry, &settings, &message, name);
            pipeline.add_command(entry);
        }
        Ok(String::from_utf8(pipeline.get_packed_pipeline())?.replace("\r\n", " "))
    }

    #[test]
    fn a_cluster_pipelines_only_keys_of_one_slot_like_jedis() {
        let target = |cluster, topics: &[&str]| {
            let mut batch = Batch::default();
            topics.iter().for_each(|topic| batch.draft(topic).finish());
            batch.seal();
            Target::of(cluster, &batch.messages().collect::<Vec<_>>())
        };
        assert_eq!(target(false, &["a", "b"]), Target::Node);
        assert_eq!(target(true, &["a", "a"]), Target::Slot);
        assert_eq!(target(true, &["{x}a", "{x}b"]), Target::Slot);
        assert_eq!(target(true, &["a", "b"]), Target::Slots);
    }

    #[test]
    fn entries_follow_the_message_format() -> Result<(), Box<dyn StdError>> {
        let compact = "*5 $4 XADD $1 t $1 * $7 default $1 - ";
        assert_eq!(packed("null.value=-")?, compact);
        let extended = "*9 $4 XADD $1 t $1 * $3 key $7 default $5 value $7 default $2 OP $1 c ";
        assert_eq!(packed("message.format=extended")?, extended);
        Ok(())
    }

    #[test]
    fn memory_is_estimated_like_debezium() {
        let info = |used, most| format!("# Memory\r\nused_memory:{used}\r\nmaxmemory:{most}\r\n");
        let mut memory =
            Memory { limit: 1000, rate: 2, readings: super::UNCHANGED, ..Memory::default() };
        assert!(memory.fits(&info(5000, 0), 10, 10));
        assert!(memory.fits(&info(100, 900), 10, 10));
        assert_eq!((memory.used, memory.pending), (100, 100));
        assert!((0..5).all(|_| memory.fits(&info(100, 2000), 10, 10)));
        assert_eq!((memory.pending, memory.unchanged), (400, 3));
        assert!(!memory.fits(&info(900, 2000), 10, 10));
        assert_eq!((memory.used, memory.pending), (900, 400));
    }
}
