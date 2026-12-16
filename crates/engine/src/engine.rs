use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::time::{Duration, Instant};

use bumpalo::Bump;
use rivule_config::{Properties, flag};
use rivule_core::{Change, Description, Fields, Operation, Row, Schema, Source};
use rivule_format::{Codec, Format, Plain as PlainFormat};
use rivule_sink::{Batch, Body, Sink};
use rivule_storage::OffsetStore;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize, Serializer};
use serde_json::json;
use uuid::Uuid;

use super::Error;
use super::channel::{Channel, Delete, Layout, List, Notice, Path, Table, Tombstone};
use super::context::Stamp;
use super::header::{Constant, NEW_KEY, OLD_KEY, Plain, write_constants, write_moved};
use super::heartbeat::Heartbeat;
use super::outbox::{Outbox, Outlet};
use super::view::{Enveloped, Flat, Single};

const BATCH: NonZeroUsize = NonZeroUsize::new(2048).expect("not zero");
const KNOWN: [&str; 7] =
    ["source.", "sink.", "format.key", "format.value", "format.header", "transforms", "predicates"];
const OUTLETS: usize = 10_000;

#[derive(Debug, Deserialize)]
struct Settings {
    #[serde(rename = "topic.prefix")]
    prefix: String,
    #[serde(default = "default_name")]
    name: String,
    #[serde(rename = "tombstones.on.delete", default = "enabled", deserialize_with = "flag")]
    tombstones: bool,
    #[serde(rename = "extended.headers.enabled", default = "enabled", deserialize_with = "flag")]
    context: bool,
    #[serde(rename = "max.batch.size", default = "default_batch")]
    batch: NonZeroUsize,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct OffsetSettings {
    #[serde(rename = "flush.interval.ms", default = "default_interval")]
    interval: u64,
}

fn default_name() -> String {
    "kafka".into()
}

const fn enabled() -> bool {
    true
}

const fn default_batch() -> NonZeroUsize {
    BATCH
}

const fn default_interval() -> u64 {
    60_000
}

pub struct Engine {
    layout: Layout,
    sink: Sink,
    store: OffsetStore,
    batch: Batch,
    limit: usize,
    interval: Duration,
    saved: Instant,
    offset_key: Box<str>,
    context: Box<[Constant]>,
    arena: Bump,
    lookup: Vec<u8>,
    outlets: HashMap<Box<[u8]>, Option<Outlet>>,
    heartbeat: Option<Heartbeat>,
}

struct Event<R: Row> {
    op: Operation,
    key: Option<R::Key>,
    moved: Option<(&'static str, R::Key)>,
    before: Option<R>,
    after: Option<R>,
}

struct Changes<R> {
    rows: Option<(R, R)>,
    changed: bool,
}

impl<R: Row> Serialize for Changes<R> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let names = self.rows.into_iter().flat_map(|(old, new)| new.changes(old));
        serializer.collect_seq(
            names.filter(|(_, changed)| *changed == self.changed).map(|(name, _)| name),
        )
    }
}

fn write_notice(
    batch: &mut Batch,
    notice: &Notice,
    partition: Option<i32>,
    key: &impl Fields,
    value: &impl Fields,
) -> Result<(), Error> {
    let mut draft = batch.draft(&notice.address.topic);
    draft.partition(partition);
    notice.address.write(&mut draft, key)?;
    draft.value(|out| notice.value.encode(|form| Plain(value, form), out))?;
    draft.finish();
    Ok(())
}

const fn body(format: &Format) -> Body {
    match format {
        Format::Plain(PlainFormat::Json { .. }) => Body::Json,
        Format::Plain(PlainFormat::Text) => Body::Text,
        Format::Binary(_) | Format::Avro(_) | Format::Protobuf(_) => Body::Bytes,
    }
}

impl Engine {
    pub const SHARED: [&'static str; 9] = [
        "offset.",
        "tombstones.on.delete",
        "max.batch.size",
        "name",
        "extended.headers.enabled",
        "bootstrap.servers",
        "heartbeat.interval.ms",
        "topic.heartbeat.prefix",
        "topic.heartbeat.name",
    ];

    pub async fn open(properties: &Properties, connector: &str) -> Result<Self, Error> {
        let mut options = properties.pairs("debezium.");
        if let Some((key, _)) =
            options.find(|(key, _)| !KNOWN.iter().any(|known| key.starts_with(known)))
        {
            return Err(Error::UnknownOption(key.into()));
        }
        let settings = properties.section::<Settings>("debezium.source.")?;
        let offsets = properties
            .section_without::<OffsetSettings>("debezium.source.offset.", &["storage"])?;
        let layout = Layout::new(properties, settings.tombstones)?;
        let context = [
            ("connectorLogicalName", settings.prefix.as_str()),
            ("taskId", "0"),
            ("connectorName", connector),
            ("runId", &Uuid::now_v7().to_string()),
        ];
        Ok(Self {
            context: if settings.context { layout.context(context).await? } else { [].into() },
            sink: Sink::connect(properties, body(&layout.key), body(&layout.value)).await?,
            store: OffsetStore::open(properties).await?,
            batch: Batch::default(),
            limit: settings.batch.get(),
            interval: Duration::from_millis(offsets.interval),
            saved: Instant::now(),
            offset_key: json!([settings.name, { "server": settings.prefix }]).to_string().into(),
            heartbeat: Heartbeat::open(properties, &layout).await?,
            layout,
            arena: Bump::new(),
            lookup: Vec::new(),
            outlets: HashMap::new(),
        })
    }

    pub async fn load<T: DeserializeOwned>(&mut self) -> Result<Option<T>, Error> {
        let saved = self.store.load(&self.offset_key).await?;
        let saved = saved.map(|bytes| serde_json::from_slice::<Option<T>>(&bytes)).transpose()?;
        Ok(saved.flatten())
    }

    pub async fn commit(&mut self, offset: &impl Serialize) -> Result<(), Error> {
        self.flush().await?;
        self.store.save(&self.offset_key, &serde_json::to_string(offset)?).await?;
        self.saved = Instant::now();
        Ok(())
    }

    #[must_use]
    pub fn until_due(&self) -> Duration {
        self.interval.saturating_sub(self.saved.elapsed())
    }

    #[must_use]
    pub fn until_beat(&self) -> Option<Duration> {
        self.heartbeat.as_ref().map(Heartbeat::until_due)
    }

    pub async fn beat(&mut self) -> Result<(), Error> {
        let Some(heartbeat) = &mut self.heartbeat else { return Ok(()) };
        let (notice, server, beat) = heartbeat.beat();
        write_notice(&mut self.batch, notice, Some(0), &server, &beat)?;
        self.flush().await
    }

    pub async fn notice(
        &self,
        topic: &str,
        key: &Schema<'_>,
        value: &Schema<'_>,
    ) -> Result<Notice, Error> {
        self.layout.notice(topic, key, value).await
    }

    pub async fn notify(
        &mut self,
        notice: &Notice,
        key: &impl Fields,
        value: &impl Fields,
    ) -> Result<bool, Error> {
        write_notice(&mut self.batch, notice, None, key, value)?;
        self.flush_full().await
    }

    async fn flush_full(&mut self) -> Result<bool, Error> {
        let full = self.batch.len() >= self.limit;
        if full {
            self.flush().await?;
        }
        Ok(full)
    }

    pub fn restart(&mut self) {
        self.batch.clear();
        self.rest();
    }

    pub fn rest(&mut self) {
        self.heartbeat.iter_mut().for_each(Heartbeat::rest);
    }

    pub async fn flush(&mut self) -> Result<(), Error> {
        if !self.batch.is_empty() {
            self.sink.write(&mut self.batch).await?;
            self.batch.clear();
        }
        Ok(())
    }

    pub async fn define<S: Source>(&mut self, table: Description<'_>) -> Result<Channel, Error> {
        self.outlets.clear();
        self.layout.channel::<S>(table).await
    }

    pub async fn emit<R: Row, S: Source>(
        &mut self,
        channel: &Channel,
        change: Change<R>,
        source: S,
    ) -> Result<bool, Error> {
        let event = |op, key, before, after| Event { op, key, moved: None, before, after };
        match change {
            Change::Read(row) => {
                let event = event(Operation::Read, row.key(), None, Some(row));
                self.record(channel, &event, source).await?;
            }
            Change::Create(row) => {
                let event = event(Operation::Create, row.key(), None, Some(row));
                self.record(channel, &event, source).await?;
            }
            Change::Update(Some(old), new) if old.key() != new.key() => {
                let moved = |name, key: Option<R::Key>| key.map(|key| (name, key));
                let delete = event(Operation::Delete, old.key(), Some(old), None);
                let delete = Event { moved: moved(NEW_KEY, new.key()), ..delete };
                self.record(channel, &delete, source).await?;
                self.bury(channel, &delete)?;
                let create = event(Operation::Create, new.key(), None, Some(new));
                let create = Event { moved: moved(OLD_KEY, old.key()), ..create };
                self.record(channel, &create, source).await?;
            }
            Change::Update(old, new) => {
                let event = event(Operation::Update, new.key(), old, Some(new));
                self.record(channel, &event, source).await?;
            }
            Change::Delete(row) => {
                let event = event(Operation::Delete, row.key(), Some(row), None);
                self.record(channel, &event, source).await?;
                self.bury(channel, &event)?;
            }
            Change::Truncate => {
                let event = event(Operation::Truncate, None, None, None);
                self.record::<R, S>(channel, &event, source).await?;
            }
        }
        self.flush_full().await
    }

    async fn record<R: Row, S: Source>(
        &mut self,
        channel: &Channel,
        event: &Event<R>,
        source: S,
    ) -> Result<(), Error> {
        let key_header = channel.key_header.as_ref();
        match (&channel.path, event.op, &event.after) {
            (Path::Table(table), Operation::Delete, _) => match &channel.delete {
                Delete::Same => self.write(table, key_header, event, source),
                Delete::Own(table) => self.write(table, key_header, event, source),
                Delete::Dropped => Ok(()),
            },
            (Path::Table(table), ..) => self.write(table, key_header, event, source),
            (Path::Outbox(outbox), Operation::Read | Operation::Create, Some(row)) => {
                self.route::<R, S>(outbox, key_header, row, event.moved).await
            }
            (Path::Outbox(outbox), Operation::Update, _) => outbox.refuse(),
            (Path::Outbox(_), ..) => Ok(()),
        }
    }

    fn bury<R: Row>(&mut self, channel: &Channel, event: &Event<R>) -> Result<(), Error> {
        let Some(Tombstone { address, headers }) = &channel.tombstone else { return Ok(()) };
        let mut draft = self.batch.draft(&address.topic);
        if let Some(key) = event.key {
            address.write(&mut draft, key)?;
        }
        write_moved(&mut draft, event.moved, channel.key_header.as_ref())?;
        write_constants(&self.context, &mut draft)?;
        write_constants(headers, &mut draft)?;
        draft.finish();
        Ok(())
    }

    async fn route<R: Row, S: Source>(
        &mut self,
        outbox: &Outbox,
        key_header: Option<&Codec>,
        row: &R,
        moved: Option<(&'static str, R::Key)>,
    ) -> Result<(), Error> {
        self.arena.reset();
        let event = outbox.read(row, &self.arena)?;
        let shape = event.document.map(|document| document.shape);
        let shape = shape.filter(|_| self.layout.value.depends_on_schema());
        self.lookup.clear();
        let lookup = (outbox.name(), event.route, event.version, event.dead, shape);
        serde_json::to_writer(&mut self.lookup, &lookup)?;
        if !self.outlets.contains_key(self.lookup.as_slice()) {
            let outlet = self.layout.outlet::<R, S>(outbox, &event).await?;
            if self.outlets.len() >= OUTLETS {
                self.outlets.clear();
            }
            self.outlets.insert(self.lookup.as_slice().into(), outlet);
        }
        let Some(outlet) = &self.outlets[self.lookup.as_slice()] else { return Ok(()) };
        let mut draft = self.batch.draft(&outlet.topic);
        write_moved(&mut draft, moved, key_header)?;
        write_constants(&self.context, &mut draft)?;
        outbox.write(&event, outlet, draft)
    }

    fn write<R: Row, S: Source>(
        &mut self,
        table: &Table,
        key_header: Option<&Codec>,
        event: &Event<R>,
        source: S,
    ) -> Result<(), Error> {
        let unwrap = self.layout.transforms.unwrap(table.unwrap);
        if unwrap.is_some_and(|unwrap| unwrap.drops(event.op)) {
            return Ok(());
        }
        let stamp = &Stamp::now(source, event.op);
        let mut draft = self.batch.draft(&table.address.topic);
        if let Some(key) = event.key {
            table.address.write(&mut draft, key)?;
        }
        write_moved(&mut draft, event.moved, key_header)?;
        write_constants(&self.context, &mut draft)?;
        let rows = event.before.zip(event.after);
        for List { name, changed, codec } in &table.lists {
            draft.header(name, |out| codec.encode(|_| Changes { rows, changed: *changed }, out))?;
        }
        let Some(unwrap) = unwrap else {
            let (before, after) = (event.before, event.after);
            draft.value(|out| {
                table.value.encode(|form| Enveloped { before, after, stamp, form }, out)
            })?;
            draft.finish();
            return Ok(());
        };
        for (header, codec) in unwrap.headers.iter().zip(&table.reference_headers) {
            if let Some(codec) = codec {
                draft.header(&header.name, |out| {
                    codec.encode(|_| Single { of: header, stamp }, out)
                })?;
            }
        }
        write_constants(&table.echoes, &mut draft)?;
        if let Some(row) = event.after.or_else(|| event.before.filter(|_| unwrap.rewrites())) {
            let deleted =
                unwrap.rewrites().then_some(if event.after.is_some() { "false" } else { "true" });
            let extras = &unwrap.fields;
            let flat = |form| Flat { row, deleted, extras, stamp, form };
            draft.value(|out| table.value.encode(flat, out))?;
        } else if let Some(codec) = &table.null {
            draft.value(|out| codec.encode(|_| None::<()>, out))?;
        }
        draft.finish();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;
    use std::pin::pin;
    use std::task::{Context, Waker};

    use allocation_counter::measure;
    use rivule_core::{
        Blob, Fields, Form, Iso, Row, Scalar, Type, parse_timestamp, source, unscaled,
    };
    use serde::ser::SerializeMap;

    use super::{Change, Description, Engine, Event, Operation, Path, Properties, Schema};

    source! {
        #[derive(Clone, Copy)]
        pub struct Origin<'a>("test.Source") {
            name: &'a str => Schema::from(Type::String),
        }
    }

    #[derive(Clone, Copy, PartialEq)]
    struct Line(&'static str);

    impl Fields for Line {
        fn write<M: SerializeMap>(&self, form: Form, map: &mut M) -> Result<(), M::Error> {
            let moment = parse_timestamp("2024-01-02 03:04:05.6+00").unwrap_or_default();
            map.serialize_entry("id", &7)?;
            map.serialize_entry("text", self.0)?;
            map.serialize_entry("amount", &unscaled("12.50", 2).map(|bytes| Blob { bytes, form }))?;
            let (date, time) = (Some(moment.date()), moment.time());
            map.serialize_entry("at", &Iso { date, time, width: Some(6) })
        }
    }

    impl Row for Line {
        type Key = Self;

        fn key(self) -> Option<Self> {
            Some(self)
        }

        fn changes(self, old: Self) -> impl Iterator<Item = (impl serde::Serialize, bool)> {
            [("text", self != old)].into_iter()
        }

        fn value(&self, _: usize, _: Form) -> Option<impl serde::Serialize> {
            Some(self.0)
        }

        fn scalar(&self, _: usize) -> Scalar<'_> {
            Scalar::Text(self.0)
        }
    }

    fn schema() -> Schema<'static> {
        Schema::logical(Type::Struct, "t.Line")
            .field("id", Schema::from(Type::Int32))
            .field("text", Schema::from(Type::String))
            .field("amount", Schema::from(Type::Bytes).optional())
            .field("at", Schema::from(Type::String))
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn events_use_no_heap_once_the_batch_has_grown() -> Result<(), Box<dyn StdError>> {
        let text = "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n";
        let mut engine = Engine::open(&Properties::parse(text)?, "test").await?;
        let description =
            Description { topic: "t.a", key: Some(schema()), row: schema().optional() };
        let channel = engine.define::<Origin<'_>>(description).await?;
        let (old, new) = (Line("old"), Line("new \" text"));
        engine.emit(&channel, Change::Update(Some(old), new), Origin { name: "n" }).await?;
        assert_eq!(engine.batch.len(), 3);
        engine.batch.seal();
        engine.batch.clear();
        let event = Event {
            op: Operation::Update,
            key: None,
            moved: None,
            before: Some(old),
            after: Some(new),
        };
        let Path::Table(table) = &channel.path else { return Err("not a table".into()) };
        let heap = measure(|| {
            let _ = engine.write(table, None, &event, Origin { name: "n" });
        });
        assert_eq!((engine.batch.len(), heap.count_total), (1, 0));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn outbox_events_use_no_heap_on_a_known_route() -> Result<(), Box<dyn StdError>> {
        let text = "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
            debezium.transforms=o\n\
            debezium.transforms.o.type=io.debezium.transforms.outbox.EventRouter\n\
            debezium.transforms.o.route.by.field=text\n\
            debezium.transforms.o.table.field.event.key=at\n\
            debezium.transforms.o.table.field.event.payload=text\n\
            debezium.transforms.o.table.expand.json.payload=true\n";
        let mut engine = Engine::open(&Properties::parse(text)?, "test").await?;
        let table = Description { topic: "t.a", key: Some(schema()), row: schema() };
        let channel = engine.define::<Origin<'_>>(table).await?;
        let Path::Outbox(outbox) = &channel.path else { return Err("not an outbox".into()) };
        let row = Line(r#"{"a":[1,null],"b":null}"#);
        engine.route::<_, Origin<'_>>(outbox, None, &row, None).await?;
        engine.batch.seal();
        let message = engine.batch.messages().next().ok_or("no message")?;
        assert_eq!(message.topic, r#"outbox.event.{"a":[1,null],"b":null}"#);
        let value = str::from_utf8(message.value.ok_or("no value")?)?;
        assert!(value.ends_with(r#""payload":{"a":[1,null]}}"#), "{value}");
        engine.batch.clear();
        let mut ready = false;
        let heap = measure(|| {
            let route = pin!(engine.route::<_, Origin<'_>>(outbox, None, &row, None));
            ready = route.poll(&mut Context::from_waker(Waker::noop())).is_ready();
        });
        assert_eq!((ready, engine.batch.len(), heap.count_total), (true, 1, 0));
        engine.emit(&channel, Change::Delete(row), Origin { name: "n" }).await?;
        engine.emit(&channel, Change::Update(Some(row), row), Origin { name: "n" }).await?;
        assert_eq!(engine.batch.len(), 1);
        Ok(())
    }
}
