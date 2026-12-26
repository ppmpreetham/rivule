use std::fmt::{self, Display, Formatter};
use std::time::Duration;

use arrayvec::ArrayVec;
use chrono::Utc;
use rivule_config::{Properties, flag, items, java_int};
use rivule_core::{Description, Fields, Form, JavaOrder, Schema, Type, java_hash};
use rivule_sink::{Hook, Target};
use serde::ser::SerializeMap;
use serde::{Deserialize, Serialize, Serializer};
use uuid::Uuid;

use super::Error;
use super::channel::{Channel, Layout};
use super::heartbeat::checked_topic;
use super::problems::Problems;
use super::webhook::Webhook;

const BUCKETS: u32 = 16;
const ENTRIES: usize = 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Kind {
    Sink,
    Log,
    Http,
}

#[derive(Deserialize)]
struct Settings {
    #[serde(rename = "topic.prefix")]
    connector: String,
    #[serde(rename = "notification.enabled.channels", default, deserialize_with = "items")]
    channels: Vec<Kind>,
    #[serde(rename = "notification.sink.topic.name", default)]
    topic: Option<String>,
    #[serde(rename = "notification.http.url", default)]
    url: Option<String>,
    #[serde(rename = "notification.http.timeout.ms", default)]
    timeout: Option<String>,
    #[serde(rename = "notification.http.retries", default)]
    retries: Option<String>,
    #[serde(
        rename = "notification.http.allow.private.networks",
        default,
        deserialize_with = "flag"
    )]
    private: bool,
    #[serde(rename = "notification.http.authorization", default)]
    authorization: Option<String>,
}

const TIMEOUT: u64 = 5000;
const RETRIES: u32 = 2;

pub struct Notifier {
    connector: Box<str>,
    log: bool,
    pub(super) sink: Option<Channel>,
    http: Option<Webhook>,
}

#[derive(Debug, Clone, Copy)]
pub enum Aggregate<'a> {
    Initial,
    Incremental(Option<&'a str>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    Started,
    DataCollectionsResolved,
    Paused,
    Resumed,
    Aborted,
    InProgress,
    TableScanCompleted,
    Completed,
    Skipped,
}

#[derive(Debug, Clone, Copy)]
pub enum Key {
    ConnectorName,
    Status,
    TotalRowsScanned,
    ScannedCollection,
    CurrentCollectionInProgress,
    DataCollections,
    MaximumKey,
    LastProcessedKey,
    TotalRows,
    TotalChunks,
    ChunkIndex,
}

#[derive(Debug, Clone, Copy)]
pub enum Value<'a> {
    Text(&'a str),
    Count(u64),
}

pub struct Notice<'a> {
    pub aggregate: Aggregate<'a>,
    pub status: Status,
    pub data: &'a [(Key, Value<'a>)],
}

enum Id<'a> {
    Given(&'a str),
    Random(Uuid),
}

pub struct Note<'a> {
    id: Id<'a>,
    aggregate: Aggregate<'a>,
    status: Status,
    data: ArrayVec<(Key, Value<'a>), ENTRIES>,
    timestamp: i64,
}

pub struct NoteKey<'n>(&'n Id<'n>);

struct Data<'n>(&'n [(Key, Value<'n>)]);

struct Bean<'n>(&'n Note<'n>);

impl Aggregate<'_> {
    const fn name(self) -> &'static str {
        match self {
            Self::Initial => "Initial Snapshot",
            Self::Incremental(_) => "Incremental Snapshot",
        }
    }
}

impl Status {
    pub(super) const fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Aborted | Self::Skipped)
    }

    pub(super) const fn name(self) -> &'static str {
        match self {
            Self::Started => "STARTED",
            Self::DataCollectionsResolved => "DATA_COLLECTIONS_RESOLVED",
            Self::Paused => "PAUSED",
            Self::Resumed => "RESUMED",
            Self::Aborted => "ABORTED",
            Self::InProgress => "IN_PROGRESS",
            Self::TableScanCompleted => "TABLE_SCAN_COMPLETED",
            Self::Completed => "COMPLETED",
            Self::Skipped => "SKIPPED",
        }
    }
}

impl Key {
    const fn name(self) -> &'static str {
        match self {
            Self::ConnectorName => "connector_name",
            Self::Status => "status",
            Self::TotalRowsScanned => "total_rows_scanned",
            Self::ScannedCollection => "scanned_collection",
            Self::CurrentCollectionInProgress => "current_collection_in_progress",
            Self::DataCollections => "data_collections",
            Self::MaximumKey => "maximum_key",
            Self::LastProcessedKey => "last_processed_key",
            Self::TotalRows => "total_rows",
            Self::TotalChunks => "total_chunks",
            Self::ChunkIndex => "chunk_index",
        }
    }

    fn hash(self) -> i32 {
        java_hash(self.name()).unwrap_or_default()
    }
}

impl Display for Value<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Text(text) => f.write_str(text),
            Self::Count(count) => write!(f, "{count}"),
        }
    }
}

impl Serialize for Value<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl Display for Id<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Given(id) => f.write_str(id),
            Self::Random(id) => write!(f, "{id}"),
        }
    }
}

impl Serialize for Id<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl Serialize for Data<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        self.0.iter().try_for_each(|(key, value)| map.serialize_entry(key.name(), value))?;
        map.end()
    }
}

impl Display for Note<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let Self { id, aggregate, status, data, timestamp } = self;
        write!(
            f,
            "{{id='{id}', aggregateType='{}', type='{}', additionalData={{",
            aggregate.name(),
            status.name()
        )?;
        for (at, (key, value)) in data.iter().enumerate() {
            let comma = if at == 0 { "" } else { ", " };
            write!(f, "{comma}{}={value}", key.name())?;
        }
        write!(f, "}}, timestamp={timestamp}}}")
    }
}

impl Serialize for Bean<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Note { id, aggregate, status, data, timestamp } = self.0;
        let mut map = serializer.serialize_map(Some(5))?;
        map.serialize_entry("aggregateType", aggregate.name())?;
        map.serialize_entry("type", status.name())?;
        map.serialize_entry("additionalData", &Data(data))?;
        map.serialize_entry("timestamp", timestamp)?;
        map.serialize_entry("id", id)?;
        map.end()
    }
}

impl Fields for NoteKey<'_> {
    fn write<M: SerializeMap>(&self, _: Form, map: &mut M) -> Result<(), M::Error> {
        map.serialize_entry("id", self.0)
    }
}

impl Fields for Note<'_> {
    fn write<M: SerializeMap>(&self, _: Form, map: &mut M) -> Result<(), M::Error> {
        map.serialize_entry("id", &self.id)?;
        map.serialize_entry("type", self.status.name())?;
        map.serialize_entry("aggregate_type", self.aggregate.name())?;
        map.serialize_entry("additional_data", &Data(&self.data))?;
        map.serialize_entry("timestamp", &self.timestamp)
    }
}

impl<'a> Note<'a> {
    pub const fn key(&self) -> NoteKey<'_> {
        NoteKey(&self.id)
    }

    fn new(notice: &Notice<'a>, connector: &'a str) -> Self {
        let Notice { aggregate, status, data } = *notice;
        let id = match aggregate {
            Aggregate::Incremental(Some(id)) => Id::Given(id),
            _ => Id::Random(Uuid::new_v4()),
        };
        let data = ordered(java_built(aggregate, status), data, connector);
        Self { id, aggregate, status, data, timestamp: Utc::now().timestamp_millis() }
    }
}

const fn java_built(aggregate: Aggregate<'_>, status: Status) -> bool {
    matches!(aggregate, Aggregate::Incremental(_))
        && matches!(status, Status::InProgress | Status::TableScanCompleted)
}

fn ordered<'a>(
    hashed: bool,
    data: &[(Key, Value<'a>)],
    connector: &'a str,
) -> ArrayVec<(Key, Value<'a>), ENTRIES> {
    let mut order = JavaOrder::default();
    let mut entries = ArrayVec::<_, ENTRIES>::new();
    if hashed {
        order.sort(BUCKETS, data.iter().map(|(key, _)| key.hash()));
        entries.extend(order.order().map(|at| data[at]));
    } else {
        entries.extend(data.iter().copied());
    }
    entries.push((Key::ConnectorName, Value::Text(connector)));
    let start = match u32::try_from(data.len()) {
        Ok(0) | Err(_) => BUCKETS,
        Ok(count) => (count * 4 / 3 + 1).next_power_of_two(),
    };
    order.sort(start, entries.iter().map(|(key, _)| key.hash()));
    order.order().map(|at| entries[at]).collect()
}

const TOPIC: &str = "notification.sink.topic.name";
const URL: &str = "notification.http.url";
const TIMEOUT_FIELD: &str = "notification.http.timeout.ms";
const RETRIES_FIELD: &str = "notification.http.retries";

struct Plan {
    settings: Settings,
    topic: Option<String>,
    target: Option<Target>,
    timeout: Duration,
    retries: u32,
}

impl Plan {
    async fn new(properties: &Properties, problems: &mut Problems) -> Result<Self, Error> {
        let mut settings = properties.section::<Settings>("debezium.source.")?;
        let topic = settings.topic.take().filter(|topic| !topic.is_empty());
        let topic = match (settings.channels.contains(&Kind::Sink), topic) {
            (true, None) => {
                problems.report(TOPIC, Error::NotificationTopic);
                None
            }
            (sinks, topic) => topic.filter(|_| sinks),
        };
        let target = if settings.channels.contains(&Kind::Http) {
            problems.check(URL, Target::new(settings.url.as_deref(), settings.private).await)
        } else {
            None
        };
        let timeout = settings.timeout.as_deref().map_or(Some(TIMEOUT), java_int);
        let timeout = timeout.filter(|&timeout| timeout > 0).map(Duration::from_millis);
        if timeout.is_none() {
            problems.invalid(TIMEOUT_FIELD, "A positive, non-zero integer value is expected");
        }
        let retries = settings.retries.as_deref().map_or(Some(RETRIES), java_int);
        if retries.is_none() {
            problems.invalid(RETRIES_FIELD, "An non-negative integer is expected");
        }
        let timeout = timeout.unwrap_or(Duration::from_millis(TIMEOUT));
        Ok(Self { settings, topic, target, timeout, retries: retries.unwrap_or(RETRIES) })
    }
}

pub async fn check_notifications(
    properties: &Properties,
    problems: &mut Problems,
) -> Result<(), Error> {
    Plan::new(properties, problems).await.map(drop)
}

impl Notifier {
    pub async fn open(
        properties: &Properties,
        layout: &Layout,
        slot: usize,
    ) -> Result<Option<Self>, Error> {
        let mut problems = Problems::default();
        let plan = Plan::new(properties, &mut problems).await?;
        problems.finish()?;
        let Plan { settings, topic, target, timeout, retries } = plan;
        if settings.channels.is_empty() {
            return Ok(None);
        }
        let http = match target {
            Some(target) => {
                let authorization = settings.authorization.as_deref();
                let hook = Hook::new(target, timeout, authorization, settings.private)?;
                Some(Webhook::start(hook, retries))
            }
            None => None,
        };
        let sink = match topic {
            Some(topic) => Some(sink(layout, slot, topic).await?),
            None => None,
        };
        let log = settings.channels.contains(&Kind::Log);
        Ok(Some(Self { connector: settings.connector.into(), log, sink, http }))
    }

    pub fn note<'a>(&'a self, notice: &Notice<'a>) -> Note<'a> {
        let note = Note::new(notice, &self.connector);
        if self.log {
            tracing::info!("[Notification Service]  {note}");
        }
        if let Some(http) = &self.http {
            match serde_json::to_vec(&Bean(&note)) {
                Ok(body) => http.send(note.status, body),
                Err(error) => tracing::warn!(
                    "Failed to serialize notification {}: {error}",
                    note.status.name()
                ),
            }
        }
        note
    }

    pub async fn close(self) {
        if let Some(http) = self.http {
            http.close().await;
        }
    }
}

async fn sink(layout: &Layout, slot: usize, topic: String) -> Result<Channel, Error> {
    let topic = checked_topic(topic)?;
    let text = || Schema::from(Type::String);
    let key = Schema::logical(Type::Struct, "io.debezium.connector.common.NotificationKey")
        .field("id", text());
    let row = Schema::logical(Type::Struct, "io.debezium.connector.common.Notification")
        .field("id", text())
        .field("type", text())
        .field("aggregate_type", text())
        .field("additional_data", Schema::string_map().optional())
        .field("timestamp", Schema::from(Type::Int64));
    let table = Description {
        topic: &topic,
        database: None,
        table: None,
        key: Some(key),
        row,
        chunk: None,
    };
    layout.define(slot, table).await
}

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;

    use rivule_config::Properties;
    use rivule_core::Form;
    use serde_json::Value as Json;

    use super::super::Error;
    use super::super::engine::Engine;
    use super::super::header::Plain;
    use super::super::metrics::leaked;
    use super::{Aggregate, Bean, Key, Note, Notice, Status, Value};

    fn note(aggregate: Aggregate<'_>, status: Status, data: &[(Key, Value<'_>)]) -> (String, Json) {
        let note = Note::new(&Notice { aggregate, status, data }, "srv");
        let value = serde_json::to_value(Plain(&note, Form::Java)).unwrap_or_default();
        (note.to_string(), value)
    }

    fn keys(value: &Json) -> Vec<&str> {
        value["additional_data"]
            .as_object()
            .map(|data| data.keys().map(String::as_str).collect())
            .unwrap_or_default()
    }

    #[test]
    fn initial_snapshot_data_follows_the_java_map_order() {
        let data = [
            (Key::ScannedCollection, Value::Text("s1.a")),
            (Key::DataCollections, Value::Text("s1.a,s1.b")),
            (Key::TotalRowsScanned, Value::Count(5)),
            (Key::Status, Value::Text("SUCCEEDED")),
        ];
        let (_, value) = note(Aggregate::Initial, Status::TableScanCompleted, &data);
        let order = [
            "scanned_collection",
            "connector_name",
            "total_rows_scanned",
            "data_collections",
            "status",
        ];
        assert_eq!(keys(&value), order);
        let data = [
            (Key::CurrentCollectionInProgress, Value::Text("s1.a")),
            (Key::DataCollections, Value::Text("s1.a")),
        ];
        let (_, value) = note(Aggregate::Initial, Status::InProgress, &data);
        assert_eq!(
            keys(&value),
            ["current_collection_in_progress", "connector_name", "data_collections"]
        );
    }

    #[test]
    fn incremental_progress_is_copied_from_a_hash_map() {
        let data = [
            (Key::DataCollections, Value::Text("s1.a")),
            (Key::CurrentCollectionInProgress, Value::Text("s1.a")),
            (Key::MaximumKey, Value::Text("5")),
            (Key::LastProcessedKey, Value::Text("2")),
            (Key::TotalRows, Value::Count(5)),
            (Key::TotalChunks, Value::Count(3)),
            (Key::ChunkIndex, Value::Count(1)),
        ];
        let (_, value) = note(Aggregate::Incremental(Some("ex1")), Status::InProgress, &data);
        let order = [
            "chunk_index",
            "last_processed_key",
            "total_rows",
            "current_collection_in_progress",
            "connector_name",
            "total_chunks",
            "maximum_key",
            "data_collections",
        ];
        assert_eq!(keys(&value), order);
        assert_eq!(value["id"], "ex1");
        assert_eq!(value["type"], "IN_PROGRESS");
        assert_eq!(value["aggregate_type"], "Incremental Snapshot");
        let (_, value) = note(Aggregate::Incremental(None), Status::InProgress, &data[..4]);
        let order = [
            "current_collection_in_progress",
            "connector_name",
            "maximum_key",
            "last_processed_key",
            "data_collections",
        ];
        assert_eq!(keys(&value), order);
    }

    #[test]
    fn the_log_line_reads_like_java_to_string() {
        let data = [(Key::DataCollections, Value::Text("s1.a,s1.b"))];
        let (text, value) = note(Aggregate::Incremental(Some("ex1")), Status::Paused, &data);
        let timestamp = value["timestamp"].as_i64().unwrap_or_default();
        let expected = format!(
            "{{id='ex1', aggregateType='Incremental Snapshot', type='PAUSED', additionalData={{connector_name=srv, data_collections=s1.a,s1.b}}, timestamp={timestamp}}}"
        );
        assert_eq!(text, expected);
    }

    #[test]
    fn the_http_body_is_the_java_bean_with_its_id() -> Result<(), serde_json::Error> {
        let data = [(Key::DataCollections, Value::Text("s1.a"))];
        let notice = Notice {
            aggregate: Aggregate::Incremental(Some("ex1")),
            status: Status::Paused,
            data: &data,
        };
        let note = Note::new(&notice, "srv");
        let expected = format!(
            r#"{{"aggregateType":"Incremental Snapshot","type":"PAUSED","additionalData":{{"connector_name":"srv","data_collections":"s1.a"}},"timestamp":{},"id":"ex1"}}"#,
            note.timestamp
        );
        assert_eq!(serde_json::to_string(&Bean(&note))?, expected);
        assert!(
            [Status::Completed, Status::Aborted, Status::Skipped]
                .into_iter()
                .all(Status::is_terminal)
        );
        assert!(!Status::TableScanCompleted.is_terminal());
        Ok(())
    }

    async fn opened(options: &str) -> Result<Option<Error>, Box<dyn StdError>> {
        let text = format!(
            "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n{options}"
        );
        Ok(Engine::open(&Properties::parse(&text)?, "test", leaked()).await.err())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn http_options_are_checked_like_java() -> Result<(), Box<dyn StdError>> {
        let cases = [
            (
                "http",
                "",
                "The 'notification.http.url' value is invalid: HTTP notification URL must be provided when the 'http' notification channel is enabled",
            ),
            (
                "http",
                "url=http://127.0.0.1:1/x",
                "The 'notification.http.url' value is invalid: URL resolves to non-public address: 127.0.0.1",
            ),
            (
                "log",
                "timeout.ms=0",
                "The 'notification.http.timeout.ms' value is invalid: A positive, non-zero integer value is expected",
            ),
            (
                "log",
                "retries=-1",
                "The 'notification.http.retries' value is invalid: An non-negative integer is expected",
            ),
            (
                "log",
                "retries=x",
                "The 'notification.http.retries' value is invalid: An non-negative integer is expected",
            ),
            (
                "log",
                "timeout.ms=2147483648",
                "The 'notification.http.timeout.ms' value is invalid: A positive, non-zero integer value is expected",
            ),
        ];
        for (channels, option, message) in cases {
            let options = format!(
                "debezium.source.notification.enabled.channels={channels}\ndebezium.source.notification.http.{option}\n"
            );
            assert_eq!(
                opened(&options).await?.map(|error| error.to_string()),
                Some(format!("Connector configuration is not valid. {message}"))
            );
        }
        let options = "debezium.source.notification.enabled.channels=sink,http\n\
            debezium.source.notification.http.timeout.ms=0\n\
            debezium.source.notification.http.retries=-1\n";
        assert_eq!(
            opened(options).await?.map(|error| error.to_string()).as_deref(),
            Some(
                "Connector configuration is not valid. \
                The 'notification.http.timeout.ms' value is invalid: A positive, non-zero integer value is expected \
                The 'notification.http.url' value is invalid: HTTP notification URL must be provided when the 'http' notification channel is enabled \
                The 'notification.sink.topic.name' value is invalid: Notification topic name must be provided when kafka notification channel is enabled \
                The 'notification.http.retries' value is invalid: An non-negative integer is expected"
            )
        );
        let options = "debezium.source.notification.enabled.channels= log , http\n\
            debezium.source.notification.http.url=http://127.0.0.1:1/x\n\
            debezium.source.notification.http.allow.private.networks=TRUE\n";
        assert!(opened(options).await?.is_none());
        Ok(())
    }
}
