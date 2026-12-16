use std::num::NonZeroUsize;
use std::time::{Duration, Instant};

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
use super::transform::{Deletes, Transforms, Unwrap};
use super::view::{Enveloped, Flat, Keyed, Plain, Single};

const OLD_KEY: &str = "__debezium.oldkey";
const NEW_KEY: &str = "__debezium.newkey";
const BATCH: NonZeroUsize = NonZeroUsize::new(2048).expect("not zero");
const KNOWN: [&str; 6] =
    ["source.", "sink.", "format.key", "format.value", "format.header", "transforms"];
const CONTEXT: &str = "__debezium.context.";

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

type Constant = (Box<str>, Box<[u8]>);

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
}

pub struct Channel {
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

    pub async fn define<S: Source>(&self, table: Description<'_>) -> Result<Channel, Error> {
        let place = self.transforms.destination(table.topic);
        let original_name = format!("{}.Key", table.topic);
        let original = table.key.map(|key| Schema { name: Some(original_name.into()), ..key });
        let key_header = match &original {
            Some(key) => Some(self.header.codec("", Role::Value, key).await?),
            None => None,
        };
        let key = original.map(|key| {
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
        Ok(Channel {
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
        let event = |op, key, before, after| Event { op, key, moved: None, before, after };
        match change {
            Change::Read(row) => {
                self.record(channel, &event(Operation::Read, row.key(), None, Some(row)), source)?;
            }
            Change::Create(row) => {
                self.record(
                    channel,
                    &event(Operation::Create, row.key(), None, Some(row)),
                    source,
                )?;
            }
            Change::Update(Some(old), new) if old.key() != new.key() => {
                let moved = |name, key: Option<R::Key>| key.map(|key| (name, key));
                let delete = event(Operation::Delete, old.key(), Some(old), None);
                self.delete(
                    channel,
                    &Event { moved: moved(NEW_KEY, new.key()), ..delete },
                    source,
                )?;
                let create = event(Operation::Create, new.key(), None, Some(new));
                self.record(
                    channel,
                    &Event { moved: moved(OLD_KEY, old.key()), ..create },
                    source,
                )?;
            }
            Change::Update(old, new) => {
                self.record(channel, &event(Operation::Update, new.key(), old, Some(new)), source)?;
            }
            Change::Delete(row) => {
                self.delete(
                    channel,
                    &event(Operation::Delete, row.key(), Some(row), None),
                    source,
                )?;
            }
            Change::Truncate => {
                self.record::<R, S>(
                    channel,
                    &event(Operation::Truncate, None, None, None),
                    source,
                )?;
            }
        }
        let full = self.batch.len() >= self.limit;
        if full {
            self.flush().await?;
        }
        Ok(full)
    }

    fn delete<R: Row, S: Source>(
        &mut self,
        channel: &Channel,
        event: &Event<R>,
        source: S,
    ) -> Result<(), Error> {
        self.record(channel, event, source)?;
        let keeps = self
            .transforms
            .unwrap
            .as_ref()
            .is_none_or(|unwrap| unwrap.deletes == Deletes::RewriteWithTombstone);
        let (Some(key), true) = (event.key, self.tombstones && keeps) else { return Ok(()) };
        let mut draft = self.batch.draft(&channel.topic);
        channel.key(&mut draft, key)?;
        channel.moved(&mut draft, event.moved)?;
        write_context(&self.context, &mut draft)?;
        if let Some(unwrap) = &self.transforms.unwrap {
            for (header, codec) in unwrap.headers.iter().zip(&channel.reference_headers) {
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
        channel: &Channel,
        event: &Event<R>,
        source: S,
    ) -> Result<(), Error> {
        let unwrap = self.transforms.unwrap.as_ref();
        if unwrap.is_some_and(|unwrap| unwrap.drops(event.op)) {
            return Ok(());
        }
        let stamp = &Stamp::now(source, event.op);
        let mut draft = self.batch.draft(&channel.topic);
        if let Some(key) = event.key {
            channel.key(&mut draft, key)?;
        }
        channel.moved(&mut draft, event.moved)?;
        write_context(&self.context, &mut draft)?;
        if let Some(names) = &self.transforms.changed {
            let rows = event.before.zip(event.after);
            let lists = [(&names.different, true), (&names.same, false)];
            for ((name, changed), codec) in lists.into_iter().zip(&channel.changed) {
                if let (Some(name), Some(codec)) = (name, codec) {
                    draft.header(name, |out| codec.encode(|_| Changes { rows, changed }, out))?;
                }
            }
        }
        let Some(unwrap) = unwrap else {
            let (before, after) = (event.before, event.after);
            draft.value(|out| {
                channel.value.encode(|form| Enveloped { before, after, stamp, form }, out)
            })?;
            draft.finish();
            return Ok(());
        };
        for (header, codec) in unwrap.headers.iter().zip(&channel.reference_headers) {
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
            draft.value(|out| channel.value.encode(flat, out))?;
        } else if let Some(codec) = &channel.null {
            draft.value(|out| codec.encode(|_| None::<()>, out))?;
        }
        draft.finish();
        Ok(())
    }
}

fn write_context(context: &[Constant], draft: &mut Draft<'_>) -> Result<(), Error> {
    context.iter().try_for_each(|(name, value)| {
        draft.header(name, |out| {
            out.extend_from_slice(value);
            Ok(())
        })
    })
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

impl Channel {
    fn moved(
        &self,
        draft: &mut Draft<'_>,
        moved: Option<(&'static str, impl Fields)>,
    ) -> Result<(), Error> {
        let (Some((name, key)), Some(codec)) = (moved, &self.key_header) else { return Ok(()) };
        Ok(draft.header(name, |out| codec.encode(|form| Plain(key, form), out))?)
    }

    fn key(&self, draft: &mut Draft<'_>, key: impl Fields) -> Result<(), Error> {
        let Some(codec) = &self.key else { return Ok(()) };
        let identity = self.identity.as_ref();
        Ok(draft.key(|out| codec.encode(|form| Keyed { key, identity, form }, out))?)
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;

    use allocation_counter::measure;
    use rivule_core::{Blob, Fields, Form, Iso, Row, parse_timestamp, source, unscaled};
    use serde::ser::SerializeMap;

    use super::{Change, Description, Engine, Event, Operation, Properties, Schema, Type};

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
        let heap = measure(|| {
            let _ = engine.record(&channel, &event, Origin { name: "n" });
        });
        assert_eq!((engine.batch.len(), heap.count_total), (1, 0));
        Ok(())
    }
}
