use std::fmt::{self, Display, Formatter};

use arrayvec::ArrayVec;
use chrono::Utc;
use rivule_config::Properties;
use rivule_core::{Description, Fields, Form, JavaOrder, Schema, Type, java_hash};
use serde::ser::SerializeMap;
use serde::{Deserialize, Serialize, Serializer};
use uuid::Uuid;

use super::Error;
use super::channel::{Channel, Layout};
use super::heartbeat::checked_topic;

const BUCKETS: u32 = 16;
const ENTRIES: usize = 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Kind {
    Sink,
    Log,
}

#[derive(Debug, Deserialize)]
struct Settings {
    #[serde(rename = "topic.prefix")]
    connector: String,
    #[serde(rename = "notification.enabled.channels", default)]
    channels: Vec<Kind>,
    #[serde(rename = "notification.sink.topic.name", default)]
    topic: Option<String>,
}

pub struct Notifier {
    connector: Box<str>,
    log: bool,
    pub(super) sink: Option<Channel>,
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

impl Aggregate<'_> {
    const fn name(self) -> &'static str {
        match self {
            Self::Initial => "Initial Snapshot",
            Self::Incremental(_) => "Incremental Snapshot",
        }
    }
}

impl Status {
    const fn name(self) -> &'static str {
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

impl Notifier {
    pub async fn open(
        properties: &Properties,
        layout: &Layout,
        slot: usize,
    ) -> Result<Option<Self>, Error> {
        let settings = properties.section::<Settings>("debezium.source.")?;
        if settings.channels.is_empty() {
            return Ok(None);
        }
        let sink = if settings.channels.contains(&Kind::Sink) {
            Some(sink(layout, slot, settings.topic).await?)
        } else {
            None
        };
        let log = settings.channels.contains(&Kind::Log);
        Ok(Some(Self { connector: settings.connector.into(), log, sink }))
    }

    pub fn note<'a>(&'a self, notice: &Notice<'a>) -> Note<'a> {
        let note = Note::new(notice, &self.connector);
        if self.log {
            tracing::info!("[Notification Service]  {note}");
        }
        note
    }
}

async fn sink(layout: &Layout, slot: usize, topic: Option<String>) -> Result<Channel, Error> {
    let topic =
        checked_topic(topic.filter(|topic| !topic.is_empty()).ok_or(Error::NotificationTopic)?)?;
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
    use rivule_core::Form;
    use serde_json::Value as Json;

    use super::super::header::Plain;
    use super::{Aggregate, Key, Note, Notice, Status, Value};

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
}
