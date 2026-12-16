use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::time::{Duration, Instant};

use bumpalo::Bump;
use rivule_config::Properties;
use rivule_core::{Change, Description, Fields, Operation, Row, Schema, Source, Type};
use rivule_format::{Codec, Format, Role, Settings as FormatSettings};
use rivule_sink::{Batch, Draft, Sink};
use rivule_storage::OffsetStore;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize, Serializer};
use serde_json::json;
use uuid::Uuid;

use super::Error;
use super::context::{Stamp, envelope_schema, reference_schema};
use super::header::{Constant, NEW_KEY, OLD_KEY, write_context, write_moved};
use super::outbox::{Outbox, Outlet};
use super::transform::{Deletes, Transforms, Unwrap};
use super::view::{Enveloped, Flat, Keyed, Single};

const BATCH: NonZeroUsize = NonZeroUsize::new(2048).expect("not zero");
const KNOWN: [&str; 6] =
    ["source.", "sink.", "format.key", "format.value", "format.header", "transforms"];
const CONTEXT: &str = "__debezium.context.";
const OUTLETS: usize = 10_000;

#[derive(Debug, Deserialize)]
struct Settings {
    #[serde(rename = "topic.prefix")]
    prefix: String,
    #[serde(default = "default_name")]
    name: String,
    #[serde(rename = "tombstones.on.delete", default = "enabled")]
    tombstones: bool,
    #[serde(rename = "extended.headers.enabled", default = "enabled")]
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
    key: Format,
    value: Format,
    header: Format,
    transforms: Transforms,
    sink: Sink,
    store: OffsetStore,
    batch: Batch,
    limit: usize,
    tombstones: bool,
    interval: Duration,
    saved: Instant,
    offset_key: Box<str>,
    context: Box<[Constant]>,
    arena: Bump,
    lookup: Vec<u8>,
    outlets: HashMap<Box<[u8]>, Outlet>,
}

pub struct Channel(Path);

enum Path {
    Table(Box<Table>),
    Outbox(Box<Outbox>),
}

struct Table {
    topic: Box<str>,
    key: Option<Codec>,
    value: Codec,
    null: Option<Codec>,
    identity: Option<(Box<str>, Box<str>)>,
    key_header: Option<Codec>,
    reference_headers: Box<[Option<Codec>]>,
    changed: [Option<Codec>; 2],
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

fn format(properties: &Properties, section: &str) -> Result<Format, Error> {
    Ok(properties.section::<FormatSettings>(section)?.try_into()?)
}

impl Engine {
    pub const SHARED: [&'static str; 6] = [
        "offset.",
        "tombstones.on.delete",
        "max.batch.size",
        "name",
        "extended.headers.enabled",
        "bootstrap.servers",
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
        let (key, value, header) = (
            format(properties, "debezium.format.key")?,
            format(properties, "debezium.format.value")?,
            format(properties, "debezium.format.header")?,
        );
        let context = [
            ("connectorLogicalName", settings.prefix.as_str()),
            ("taskId", "0"),
            ("connectorName", connector),
            ("runId", &Uuid::now_v7().to_string()),
        ];
        if !header.is_text() {
            return Err(Error::BinaryHeader);
        }
        let text = header.codec("", Role::Value, &Type::String.into()).await?;
        let context = context.into_iter().filter(|_| settings.context).map(|(name, value)| {
            let mut bytes = Vec::new();
            text.encode(|_| value, &mut bytes)?;
            Ok((format!("{CONTEXT}{name}").into(), bytes.into()))
        });
        Ok(Self {
            context: context.collect::<Result<_, Error>>()?,
            transforms: Transforms::new(properties)?,
            sink: Sink::connect(properties, value.is_text()).await?,
            store: OffsetStore::open(properties).await?,
            batch: Batch::default(),
            limit: settings.batch.get(),
            tombstones: settings.tombstones,
            interval: Duration::from_millis(offsets.interval),
            saved: Instant::now(),
            offset_key: json!([settings.name, { "server": settings.prefix }]).to_string().into(),
            key,
            value,
            header,
            arena: Bump::new(),
            lookup: Vec::new(),
            outlets: HashMap::new(),
        })
    }

    pub async fn load<T: DeserializeOwned>(&mut self) -> Result<Option<T>, Error> {
        let saved = self.store.load(&self.offset_key).await?;
        Ok(saved.map(|bytes| serde_json::from_slice(&bytes)).transpose()?)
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

    pub async fn flush(&mut self) -> Result<(), Error> {
        if !self.batch.is_empty() {
            self.sink.write(&mut self.batch).await?;
            self.batch.clear();
        }
        Ok(())
    }

    pub async fn define<S: Source>(&mut self, table: Description<'_>) -> Result<Channel, Error> {
        self.outlets.clear();
        let name = format!("{}.Key", table.topic);
        let key = table.key.map(|key| Schema { name: Some(name.into()), ..key });
        let table = Description { key, ..table };
        Ok(Channel(match &self.transforms.outbox {
            Some(settings) => {
                Path::Outbox(Box::new(Outbox::new(settings, table, &self.header).await?))
            }
            None => Path::Table(Box::new(self.table::<S>(table).await?)),
        }))
    }

    async fn table<S: Source>(&self, table: Description<'_>) -> Result<Table, Error> {
        let place = self.transforms.destination(table.topic);
        let key_header = match &table.key {
            Some(key) => Some(self.header.codec("", Role::Value, key).await?),
            None => None,
        };
        let key = table.key.map(|key| {
            let key = Schema { name: Some(place.key_name.into()), ..key };
            place
                .identity
                .iter()
                .fold(key, |key, (name, _)| key.field(&**name, Schema::from(Type::String)))
        });
        let row = Schema { name: Some(place.value_name.into()), ..table.row };
        let (mut references, mut null) = (Vec::new(), None);
        let value = match &self.transforms.unwrap {
            None => {
                let schema = envelope_schema::<S>(&place.envelope_name, &row);
                self.value.codec(&place.topic, Role::Value, &schema).await?
            }
            Some(unwrap) => {
                for header in &unwrap.headers {
                    references.push(match reference_schema::<S>(header) {
                        Some(schema) => Some(self.header.codec("", Role::Value, &schema).await?),
                        None => None,
                    });
                }
                if let (Deletes::Tombstone, Format::Json { schemas: true }) =
                    (unwrap.deletes, &self.value)
                {
                    null = Some(self.value.codec(&place.topic, Role::Value, &row).await?);
                }
                let schema = flat_schema::<S>(unwrap, Schema { optional: false, ..row });
                self.value.codec(&place.topic, Role::Value, &schema).await?
            }
        };
        let mut changed = [None, None];
        if let Some(names) = &self.transforms.changed {
            for (codec, name) in changed.iter_mut().zip([&names.different, &names.same]) {
                if let Some(name) = name {
                    let items = Schema::from(Type::String).optional();
                    let schema = Schema {
                        name: Some(name.as_str().into()),
                        ..Schema::array(items).optional()
                    };
                    *codec = Some(self.header.codec("", Role::Value, &schema).await?);
                }
            }
        }
        Ok(Table {
            key: match &key {
                Some(key) => Some(self.key.codec(&place.topic, Role::Key, key).await?),
                None => None,
            },
            topic: place.topic.into(),
            value,
            null,
            identity: place.identity,
            key_header,
            reference_headers: references.into(),
            changed,
        })
    }

    pub async fn emit<R: Row, S: Source>(
        &mut self,
        channel: &Channel,
        change: Change<R>,
        source: S,
    ) -> Result<bool, Error> {
        match &channel.0 {
            Path::Table(table) => self.change(table, change, source)?,
            Path::Outbox(outbox) => self.route(outbox, change).await?,
        }
        let full = self.batch.len() >= self.limit;
        if full {
            self.flush().await?;
        }
        Ok(full)
    }

    async fn route<R: Row>(&mut self, outbox: &Outbox, change: Change<R>) -> Result<(), Error> {
        let Some((row, old_key)) = outbox.accept(change)? else { return Ok(()) };
        self.arena.reset();
        let event = outbox.read(&row, &self.arena)?;
        let shape = event.document.map(|document| document.shape);
        let shape = shape.filter(|_| self.value.has_schemas());
        self.lookup.clear();
        let lookup = (outbox.topic(), event.route, event.version, shape);
        serde_json::to_writer(&mut self.lookup, &lookup)?;
        if !self.outlets.contains_key(self.lookup.as_slice()) {
            let topic = self.transforms.destination(event.route).topic;
            let outlet = outbox.outlet(&topic, &event, &self.key, &self.value).await?;
            if self.outlets.len() >= OUTLETS {
                self.outlets.clear();
            }
            self.outlets.insert(self.lookup.as_slice().into(), outlet);
        }
        let outlet = &self.outlets[self.lookup.as_slice()];
        let draft = self.batch.draft(&outlet.topic);
        outbox.write(&event, old_key, outlet, &self.context, draft)
    }

    fn change<R: Row, S: Source>(
        &mut self,
        table: &Table,
        change: Change<R>,
        source: S,
    ) -> Result<(), Error> {
        let event = |op, key, before, after| Event { op, key, moved: None, before, after };
        match change {
            Change::Read(row) => {
                self.record(table, &event(Operation::Read, row.key(), None, Some(row)), source)?;
            }
            Change::Create(row) => {
                self.record(table, &event(Operation::Create, row.key(), None, Some(row)), source)?;
            }
            Change::Update(Some(old), new) if old.key() != new.key() => {
                let moved = |name, key: Option<R::Key>| key.map(|key| (name, key));
                let delete = event(Operation::Delete, old.key(), Some(old), None);
                self.delete(table, &Event { moved: moved(NEW_KEY, new.key()), ..delete }, source)?;
                let create = event(Operation::Create, new.key(), None, Some(new));
                self.record(table, &Event { moved: moved(OLD_KEY, old.key()), ..create }, source)?;
            }
            Change::Update(old, new) => {
                self.record(table, &event(Operation::Update, new.key(), old, Some(new)), source)?;
            }
            Change::Delete(row) => {
                self.delete(table, &event(Operation::Delete, row.key(), Some(row), None), source)?;
            }
            Change::Truncate => {
                self.record::<R, S>(table, &event(Operation::Truncate, None, None, None), source)?;
            }
        }
        Ok(())
    }

    fn delete<R: Row, S: Source>(
        &mut self,
        table: &Table,
        event: &Event<R>,
        source: S,
    ) -> Result<(), Error> {
        self.record(table, event, source)?;
        let keeps = self
            .transforms
            .unwrap
            .as_ref()
            .is_none_or(|unwrap| unwrap.deletes == Deletes::RewriteWithTombstone);
        let (Some(key), true) = (event.key, self.tombstones && keeps) else { return Ok(()) };
        let mut draft = self.batch.draft(&table.topic);
        table.key(&mut draft, key)?;
        write_moved(&mut draft, event.moved, table.key_header.as_ref())?;
        write_context(&self.context, &mut draft)?;
        if let Some(unwrap) = &self.transforms.unwrap {
            for (header, codec) in unwrap.headers.iter().zip(&table.reference_headers) {
                if let (Some(codec), "op") = (codec, &*header.field) {
                    draft.header(&header.name, |out| codec.encode(|_| Operation::Delete, out))?;
                }
            }
        }
        draft.finish();
        Ok(())
    }

    fn record<R: Row, S: Source>(
        &mut self,
        table: &Table,
        event: &Event<R>,
        source: S,
    ) -> Result<(), Error> {
        let unwrap = self.transforms.unwrap.as_ref();
        if unwrap.is_some_and(|unwrap| unwrap.drops(event.op)) {
            return Ok(());
        }
        let stamp = &Stamp::now(source, event.op);
        let mut draft = self.batch.draft(&table.topic);
        if let Some(key) = event.key {
            table.key(&mut draft, key)?;
        }
        write_moved(&mut draft, event.moved, table.key_header.as_ref())?;
        write_context(&self.context, &mut draft)?;
        if let Some(names) = &self.transforms.changed {
            let rows = event.before.zip(event.after);
            let lists = [(&names.different, true), (&names.same, false)];
            for ((name, changed), codec) in lists.into_iter().zip(&table.changed) {
                if let (Some(name), Some(codec)) = (name, codec) {
                    draft.header(name, |out| codec.encode(|_| Changes { rows, changed }, out))?;
                }
            }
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

fn flat_schema<'a, S: Source>(unwrap: &'a Unwrap, row: Schema<'a>) -> Schema<'a> {
    let deleted = unwrap.rewrites().then(|| Schema::from(Type::String).optional());
    let row = deleted.into_iter().fold(row, |row, schema| row.field("__deleted", schema));
    unwrap
        .fields
        .iter()
        .filter_map(|extra| Some((&*extra.name, reference_schema::<S>(extra)?)))
        .fold(row, |row, (name, schema)| row.field(name, schema))
}

impl Table {
    fn key(&self, draft: &mut Draft<'_>, key: impl Fields) -> Result<(), Error> {
        let Some(codec) = &self.key else { return Ok(()) };
        let identity = self.identity.as_ref();
        Ok(draft.key(|out| codec.encode(|form| Keyed { key, identity, form }, out))?)
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;
    use std::pin::pin;
    use std::task::{Context, Waker};

    use allocation_counter::measure;
    use rivule_core::{Blob, Fields, Form, Iso, Row, Scalar, parse_timestamp, source, unscaled};
    use serde::ser::SerializeMap;

    use super::{Change, Description, Engine, Event, Operation, Path, Properties, Schema, Type};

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
        let Path::Table(table) = &channel.0 else { return Err("not a table".into()) };
        let heap = measure(|| {
            let _ = engine.record(table, &event, Origin { name: "n" });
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
        let Path::Outbox(outbox) = &channel.0 else { return Err("not an outbox".into()) };
        let row = Line(r#"{"a":[1,null],"b":null}"#);
        engine.route(outbox, Change::Create(row)).await?;
        engine.batch.seal();
        let message = engine.batch.messages().next().ok_or("no message")?;
        assert_eq!(message.topic, r#"outbox.event.{"a":[1,null],"b":null}"#);
        let value = str::from_utf8(message.value.ok_or("no value")?)?;
        assert!(value.ends_with(r#""payload":{"a":[1,null]}}"#), "{value}");
        engine.batch.clear();
        let mut ready = false;
        let heap = measure(|| {
            let route = pin!(engine.route(outbox, Change::Create(row)));
            ready = route.poll(&mut Context::from_waker(Waker::noop())).is_ready();
        });
        assert_eq!((ready, engine.batch.len(), heap.count_total), (true, 1, 0));
        engine.route(outbox, Change::Delete(row)).await?;
        engine.route(outbox, Change::Update(Some(row), row)).await?;
        assert_eq!(engine.batch.len(), 1);
        Ok(())
    }
}
