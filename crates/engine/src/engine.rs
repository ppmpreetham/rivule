use std::borrow::Cow;
use std::collections::HashMap;
use std::iter::repeat_with;
use std::mem::take;
use std::time::{Duration, Instant};

use bumpalo::Bump;
use rivule_config::{Properties, ignored_option};
use rivule_core::{
    Adjuster, Adjustment, Change, Chunk, Description, FieldNamers, Fields, Form, NameKind,
    Operation, Row, Source, Type, java_utf8_in_place,
};
use rivule_format::{Codec, Format, NULL_HEADER, Plain as PlainFormat};
use rivule_sink::{Batch, Body, Demands, Draft, Sink};
use rivule_storage::OffsetStore;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::json;
use uuid::Uuid;

use super::Error;
use super::channel::{
    Announcement, Cast, Channel, Dropping, Known, Layout, List, Path, Paths, Table, Tombstone,
    Trace, chunk_names, late,
};
use super::claim::{Claimed, Oversized, Request};
use super::cloud::{Body as CloudBody, Clouded, Event as Cloud, Unregistered};
use super::context::{Retabled, Stamp, envelope_schema};
use super::edit::{Edited, Edits, STRINGIFIED, Texted};
use super::enforce::{Cut, Cuts, Enforcing, Sizes};
use super::header::{NEW_KEY, OLD_KEY, Plain, write_constants, write_moved};
use super::heartbeat::Heartbeat;
use super::lift::Lifts;
use super::metrics::Meters;
use super::naming::Naming;
use super::neo4j::{CudValue, Verdict};
use super::notification::{Notice, Notifier};
use super::outbox::{Envelopes, Value, cast, java_class};
use super::settings::Settings;
use super::span::{Carried, Tracer, context};
use super::transaction::{self, Block, Collection, Part, Position, Status};
use super::transform::{Input, Names, Unwrap};
use super::tree::Question;
use super::view::{Changes, Extra, Keyed};
use super::view::{Event, Single, View};

const KNOWN: [&str; 7] = [
    "source.",
    "sink.",
    "format.",
    "transforms",
    "predicates",
    "shutdown.after.snapshot",
    "shutdown.on.completion",
];
const ROUTES: usize = 10_000;
const LIST: &str = "java.util.List";

fn known(properties: &Properties, key: &str) -> bool {
    KNOWN.iter().any(|known| match key.strip_prefix(known) {
        Some(_) if known.ends_with('.') => true,
        Some("") => true,
        Some(rest) => rest.strip_prefix('.').is_some_and(|rest| {
            let name = rest.split_once('.').map_or(rest, |(name, _)| name);
            let list = properties.get(&format!("debezium.{known}")).unwrap_or_default();
            rest.contains('.') && list.split(',').any(|listed| listed.trim() == name)
        }),
        None => false,
    })
}
const AVRO_CONVERTERS: [&str; 2] = [
    "io.confluent.connect.avro.AvroConverter",
    "io.apicurio.registry.utils.converter.AvroConverter",
];

const OFFSET_OWNED: [&str; 2] = ["storage", "mismatch.strategy"];

#[derive(Debug, Deserialize)]
struct OffsetSettings {
    #[serde(rename = "flush.interval.ms", default = "default_interval")]
    interval: u64,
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
    committed: bool,
    pending: Vec<u8>,
    pends: bool,
    offset_key: Box<str>,
    arena: Bump,
    lookup: Vec<u8>,
    envelopes: Envelopes,
    topics: HashMap<Box<str>, usize>,
    slots: Vec<Slot>,
    tombstones: bool,
    buries: bool,
    enqueued: usize,
    spilled: bool,
    heartbeat: Option<Heartbeat>,
    transactions: Option<Channel>,
    notifier: Option<Notifier>,
    tracer: Option<Tracer>,
    rechunked: Option<usize>,
    traced: Vec<(usize, Carried)>,
    blocking: bool,
    schema_names: Adjuster,
    field_names: Adjustment,
    scratch: Vec<u8>,
    meters: &'static Meters,
    naming: Naming,
}

#[derive(Default)]
struct Slot {
    shape: u64,
    paths: Paths,
    measured: Option<Measured>,
}

struct Measured {
    sizes: Sizes,
    edits: Edits,
    lifts: Lifts,
}

impl Slot {
    fn paths<'s>(slots: &'s mut [Self], channel: &Channel) -> &'s mut Paths {
        let slot = &mut slots[channel.slot];
        if slot.shape != channel.shape {
            *slot = Self { shape: channel.shape, ..Self::default() };
        }
        &mut slot.paths
    }

    fn measured<'s>(
        slots: &'s mut [Self],
        channel: &Channel,
        sizes: impl FnOnce() -> Sizes,
    ) -> &'s Measured {
        Self::paths(slots, channel);
        slots[channel.slot].measured.get_or_insert_with(|| Measured {
            sizes: sizes(),
            edits: Edits::default(),
            lifts: Lifts::default(),
        })
    }
}

struct Queue<'a> {
    meters: &'static Meters,
    count: &'a mut usize,
    entries: usize,
}

const fn fixed(topic: &str, headers: usize) -> u64 {
    108 + topic.len() as u64 + 100 * headers as u64
}

async fn announce(
    layout: &Layout,
    slots: &mut [Slot],
    batch: &mut Batch,
    queue: Queue<'_>,
    (channel, partition): (&Channel, Option<i32>),
    (key, value): (&impl Fields, &impl Fields),
) -> Result<(), Error> {
    *queue.count += 1;
    queue.meters.enqueued(|| {
        let sizes = || Sizes::new(&channel.row, channel.key.as_ref());
        let measured = Slot::measured(slots, channel, sizes);
        let (key, value) = (Plain(key, Form::Java), Plain(value, Form::Java));
        measured.sizes.size(fixed(&channel.topic, queue.entries), Some(&key), Some(&value))
    });
    let path = layout.announcement(Slot::paths(slots, channel), channel, value).await?;
    let Some(Path::Notice(Announcement { address, value: codec })) = path else { return Ok(()) };
    let mut draft = batch.draft(&address.topic);
    draft.partition(partition);
    address.write(&mut draft, key, None)?;
    if !codec.is_null() {
        draft.value(|out| codec.encode(|form| Plain(value, form), out))?;
        late(&mut draft, codec);
    }
    draft.finish();
    Ok(())
}

async fn close_sink(sink: &Sink) {
    if let Err(error) = sink.close().await {
        tracing::warn!(error = %rivule_sink::Chain(&error), "the sink was not closed");
    }
}

const fn body(format: &Format) -> Body {
    match format {
        Format::Plain(PlainFormat::Json { .. }) | Format::Registered(_) => Body::Json,
        Format::CloudEvents(cloud) if cloud.is_json() => Body::Json,
        Format::Plain(PlainFormat::Text | PlainFormat::Header) | Format::CloudEvents(_) => {
            Body::Text
        }
        Format::Binary(_) | Format::Avro(_) | Format::Protobuf(_) => Body::Bytes,
    }
}

impl Engine {
    pub const SHARED: [&'static str; 33] = [
        "key.converter",
        "value.converter",
        "offset.storage",
        "offset.flush.interval.ms",
        "tombstones.on.delete",
        "max.batch.size",
        "name",
        "extended.headers.enabled",
        "bootstrap.servers",
        "heartbeat.interval.ms",
        "topic.heartbeat.prefix",
        "topic.heartbeat.name",
        "schema.name.adjustment.mode",
        "field.name.adjustment.mode",
        "provide.transaction.metadata",
        "topic.transaction",
        "topic.delimiter",
        "topic.naming.strategy",
        "topic.cache.size",
        "transaction.metadata.factory",
        "notification.enabled.channels",
        "notification.sink.topic.name",
        "notification.http.url",
        "notification.http.timeout.ms",
        "notification.http.retries",
        "notification.http.allow.private.networks",
        "notification.http.authorization",
        "max.queue.size",
        "max.queue.size.in.bytes",
        "custom.metric.tags",
        "statistics.metrics.enabled",
        "advanced.metrics.enable",
        "skip.messages.without.change",
    ];

    pub async fn open(
        properties: &Properties,
        connector: &str,
        meters: &'static Meters,
    ) -> Result<Self, Error> {
        properties
            .pairs("debezium.")
            .filter(|(key, _)| !known(properties, key))
            .for_each(|(key, _)| ignored_option("debezium.", key));
        let settings = properties.section::<Settings>("debezium.source.")?;
        let offsets = properties
            .section_without::<OffsetSettings>("debezium.source.offset.", &OFFSET_OWNED)?;
        let run = Uuid::now_v7().to_string();
        let context = settings.context.then_some([&*settings.prefix, "0", connector, &run]);
        let demands = Demands::new(properties);
        let schema_names = Adjuster::new(settings.schema_names, NameKind::Schema);
        let avro = [&settings.key_converter, &settings.value_converter]
            .into_iter()
            .flatten()
            .any(|class| AVRO_CONVERTERS.contains(&&**class));
        let field_names = match settings.field_names {
            Adjustment::None if avro => Adjustment::Avro,
            names => names,
        };
        let layout =
            Layout::new(properties, context, demands, schema_names.namer(), &settings.prefix)
                .await?;
        let naming = Naming::new(properties)?;
        let sink = Box::pin(Sink::connect(
            properties,
            [&layout.key, &layout.value, &layout.header].map(body),
        ))
        .await?;
        let opened = async {
            Ok::<_, Error>((
                OffsetStore::open(properties).await?,
                Heartbeat::open(properties, &naming, &layout, 0).await?,
                transaction::open(properties, &naming, &layout, 1).await?,
                Tracer::from_env()?,
                Notifier::open(properties, &layout, 2).await?,
            ))
        };
        let (store, heartbeat, transactions, tracer, notifier) = match opened.await {
            Ok(opened) => opened,
            Err(error) => {
                close_sink(&sink).await;
                return Err(error);
            }
        };
        Ok(Self {
            sink,
            store,
            batch: Batch::new(demands.raw_headers.then_some(NULL_HEADER)),
            limit: settings.batch.get(),
            tombstones: settings.tombstones && demands.tombstones,
            buries: settings.tombstones,
            enqueued: 0,
            spilled: false,
            interval: Duration::from_millis(offsets.interval),
            saved: Instant::now(),
            committed: false,
            pending: Vec::new(),
            pends: false,
            offset_key: json!([settings.name, { "server": settings.prefix }]).to_string().into(),
            heartbeat,
            transactions,
            tracer,
            rechunked: None,
            traced: Vec::new(),
            blocking: false,
            notifier,
            naming,
            layout,
            arena: Bump::new(),
            lookup: Vec::new(),
            envelopes: Envelopes::default(),
            topics: HashMap::new(),
            slots: repeat_with(Slot::default).take(3).collect(),
            scratch: Vec::new(),
            schema_names,
            field_names,
            meters,
        })
    }

    pub async fn load<T: DeserializeOwned>(&mut self) -> Result<Option<T>, Error> {
        let saved = self.store.load(&self.offset_key).await?;
        let saved = saved.map(|bytes| serde_json::from_slice::<Option<T>>(&bytes)).transpose()?;
        Ok(saved.flatten())
    }

    pub async fn commit(&mut self, offset: &impl Serialize) -> Result<(), Error> {
        self.pends = false;
        self.flush().await?;
        self.save(&serde_json::to_string(offset)?).await
    }

    async fn save(&mut self, offset: &str) -> Result<(), Error> {
        self.store.save(&self.offset_key, offset).await?;
        self.saved = Instant::now();
        self.committed = true;
        Ok(())
    }

    #[must_use]
    pub fn until_due(&self) -> Duration {
        self.interval.saturating_sub(self.saved.elapsed())
    }

    #[must_use]
    pub const fn tracks_transactions(&self) -> bool {
        self.transactions.is_some()
    }

    #[must_use]
    pub fn until_beat(&self) -> Option<Duration> {
        self.heartbeat.as_ref().map(Heartbeat::until_due)
    }

    pub async fn beat(&mut self, entries: usize) -> Result<(), Error> {
        if self.heartbeat.is_none() {
            return Ok(());
        }
        self.room().await?;
        let Self { layout, slots, batch, meters, enqueued, heartbeat: Some(heartbeat), .. } = self
        else {
            return Ok(());
        };
        let (channel, server, beat) = heartbeat.beat();
        let queue = Queue { meters, count: enqueued, entries };
        announce(layout, slots, batch, queue, (channel, Some(0)), (&server, &beat)).await?;
        self.spilled = false;
        self.flush().await
    }

    pub async fn notify(
        &mut self,
        channel: &Channel,
        (key, value): (&impl Fields, &impl Fields),
        entries: usize,
    ) -> Result<bool, Error> {
        self.room().await?;
        let Self { layout, slots, batch, meters, enqueued, .. } = self;
        let queue = Queue { meters, count: enqueued, entries };
        announce(layout, slots, batch, queue, (channel, None), (key, value)).await?;
        self.flush_full().await
    }

    #[must_use]
    pub const fn notifies(&self) -> bool {
        self.notifier.is_some()
    }

    pub async fn notice<O: Serialize + ?Sized>(
        &mut self,
        notice: Notice<'_>,
        (entries, offset): (usize, Option<&O>),
    ) -> Result<(), Error> {
        if self.notifier.as_ref().is_some_and(|notifier| notifier.sink.is_some()) {
            self.room().await?;
        }
        let Self {
            layout,
            slots,
            batch,
            pending,
            pends,
            meters,
            enqueued,
            notifier: Some(notifier),
            ..
        } = &mut *self
        else {
            return Ok(());
        };
        let note = notifier.note(&notice);
        if let Some(channel) = &notifier.sink {
            let queue = Queue { meters, count: enqueued, entries };
            announce(layout, slots, batch, queue, (channel, None), (&note.key(), &note)).await?;
            if let Some(offset) = offset {
                *pends = false;
                pending.clear();
                serde_json::to_writer(&mut *pending, offset)?;
                *pends = true;
            }
        }
        drop(note);
        self.flush_full().await.map(drop)
    }

    pub async fn close(self) {
        if let Some(notifier) = self.notifier {
            notifier.close().await;
        }
        close_sink(&self.sink).await;
    }

    #[must_use]
    pub fn data_topic(&mut self, schema: &str, table: &str) -> String {
        self.naming.data(schema, table)
    }

    pub const fn set_blocking(&mut self, blocking: bool) {
        self.blocking = blocking;
    }

    #[must_use]
    pub const fn meters(&self) -> &'static Meters {
        self.meters
    }

    async fn flush_full(&mut self) -> Result<bool, Error> {
        let full = self.batch.len() >= self.limit || self.enqueued >= self.limit;
        if full {
            self.flush().await?;
        }
        Ok(take(&mut self.spilled) || full)
    }

    async fn room(&mut self) -> Result<(), Error> {
        if self.enqueued >= self.limit {
            Box::pin(self.flush()).await?;
            self.spilled = true;
        }
        Ok(())
    }

    fn drained(&mut self) {
        self.enqueued = 0;
        self.meters.drained();
    }

    pub fn restart(&mut self) {
        self.batch.clear();
        (self.pends, self.spilled) = (false, false);
        self.drained();
        self.rest();
    }

    pub fn rest(&mut self) {
        self.heartbeat.iter_mut().for_each(Heartbeat::rest);
    }

    pub async fn flush(&mut self) -> Result<(), Error> {
        self.drained();
        if !self.batch.is_empty() {
            Box::pin(self.sink.write(&mut self.batch)).await?;
            self.batch.clear();
        }
        if self.pends && (!self.committed || self.saved.elapsed() >= self.interval) {
            self.pends = false;
            let pending = take(&mut self.pending);
            let saved = self.save(&String::from_utf8_lossy(&pending)).await;
            self.pending = pending;
            return saved;
        }
        Ok(())
    }

    pub fn field_name<'a>(&mut self, column: &'a str) -> Result<Cow<'a, str>, Error> {
        Ok(FieldNamers::shared().adjust(self.field_names, column)?)
    }

    pub async fn define(&mut self, table: Description<'_>) -> Result<Channel, Error> {
        let suffixes =
            ["Value", "Envelope"].into_iter().chain(table.key.is_some().then_some("Key"));
        for suffix in suffixes {
            self.schema_names.adjust(&format!("{}.{suffix}", table.topic))?;
        }
        let known = self.topics.get(table.topic).copied();
        let slot = known.unwrap_or(self.slots.len());
        if known.is_none() {
            self.slots.push(Slot::default());
            self.topics.insert(table.topic.into(), slot);
        }
        self.layout.define(slot, table).await
    }

    pub async fn started(&mut self, mut position: Position<'_>, id: &str) -> Result<bool, Error> {
        self.begin_transaction(&mut position, id).await?;
        self.flush_full().await
    }

    pub async fn committed(&mut self, mut position: Position<'_>) -> Result<bool, Error> {
        if position.context.is_open() {
            self.mark(&mut position, Status::End).await?;
        }
        position.context.end();
        self.flush_full().await
    }

    pub async fn enter(&mut self, part: &mut Part<'_>) -> Result<Option<Block>, Error> {
        if self.transactions.is_none() {
            return Ok(None);
        }
        let Part { position, id, collection } = part;
        if position.context.ends(*id) {
            self.mark(position, Status::End).await?;
            position.context.end();
        }
        let Some(id) = *id else { return Ok(None) };
        self.begin_transaction(position, id).await?;
        position.event(*collection).map(Some)
    }

    async fn begin_transaction(
        &mut self,
        position: &mut Position<'_>,
        id: &str,
    ) -> Result<(), Error> {
        if self.transactions.is_some() && position.starts(id) {
            self.mark(position, Status::Begin).await?;
        }
        Ok(())
    }

    async fn mark(&mut self, position: &mut Position<'_>, status: Status) -> Result<(), Error> {
        if self.transactions.is_none() {
            return Ok(());
        }
        self.room().await?;
        let Self { layout, slots, batch, meters, enqueued, transactions: Some(channel), .. } = self
        else {
            return Ok(());
        };
        let entries = position.entries + position.context.stored();
        let record = position.record(status)?;
        let queue = Queue { meters, count: enqueued, entries };
        announce(layout, slots, batch, queue, (channel, None), (&record.key(), &record)).await
    }

    pub async fn emit<R: Row, S: Source>(
        &mut self,
        channel: &Channel,
        change: Change<R>,
        source: S,
        mut part: Option<Part<'_>>,
    ) -> Result<bool, Error> {
        let event = |op, key, before, after| Event { op, key, moved: None, before, after };
        match change {
            Change::Read(row) => {
                let event = event(Operation::Read, row.key(), None, Some(row));
                self.record(channel, &event, source, part.as_mut()).await?;
            }
            Change::Create(row) => {
                let event = event(Operation::Create, row.key(), None, Some(row));
                self.record(channel, &event, source, part.as_mut()).await?;
            }
            Change::Update(Some(old), new) if old.key() != new.key() => {
                let moved = |name, key: Option<R::Key>| key.map(|key| (name, key));
                let delete = event(Operation::Delete, old.key(), Some(old), None);
                let delete = Event { moved: moved(NEW_KEY, new.key()), ..delete };
                self.record(channel, &delete, source, part.as_mut()).await?;
                self.bury(channel, &delete, source).await?;
                let create = event(Operation::Create, new.key(), None, Some(new));
                let create = Event { moved: moved(OLD_KEY, old.key()), ..create };
                self.record(channel, &create, source, part.as_mut()).await?;
            }
            Change::Update(old, new) => {
                let event = event(Operation::Update, new.key(), old, Some(new));
                self.record(channel, &event, source, part.as_mut()).await?;
            }
            Change::Delete(row) => {
                let event = event(Operation::Delete, row.key(), Some(row), None);
                self.record(channel, &event, source, part.as_mut()).await?;
                self.bury(channel, &event, source).await?;
            }
            Change::Truncate => {
                let event = event(Operation::Truncate, None, None, None);
                self.record::<R, S>(channel, &event, source, part.as_mut()).await?;
            }
        }
        self.flush_full().await
    }

    async fn record<R: Row, S: Source>(
        &mut self,
        channel: &Channel,
        event: &Event<R>,
        source: S,
        part: Option<&mut Part<'_>>,
    ) -> Result<(), Error> {
        let table = part.as_deref().and_then(|part| match part.collection {
            Collection::Named(table) => Some(table),
            Collection::Unnamed(_) => None,
        });
        let transaction = match part {
            Some(part) => self.enter(part).await?,
            None => None,
        };
        let stamp = &Stamp { transaction, ..Stamp::now(source, event.op) };
        self.meters.event(event.op, source.metadata(), stamp.ts_ms);
        if let Some(table) = table {
            self.meters.changed(event.op, table);
        }
        self.enqueue(channel, event, stamp, true).await?;
        let input = if event.op == Operation::Delete { Input::Delete } else { Input::Change };
        let Self {
            layout,
            slots,
            batch,
            arena,
            lookup,
            envelopes,
            tracer,
            scratch,
            rechunked,
            traced,
            blocking,
            ..
        } = self;
        let splits = event.moved.is_some_and(|(name, _)| name == NEW_KEY);
        if splits {
            *rechunked = None;
        }
        let known = Known::new(channel, tracer.as_ref(), *rechunked);
        let paths = Slot::paths(slots, channel);
        let ask = |question, probed: &_| layout.answer((question, probed), event, stamp, known);
        let path = match layout.path::<S>(paths, channel, input, ask).await? {
            Some(Path::Routed(routed)) => {
                if splits {
                    *rechunked = routed.names();
                }
                let ask =
                    |question, probed: &_| layout.answer((question, probed), event, stamp, known);
                layout.reroute::<R, S>(routed, channel, input, event, ask).await?
            }
            path => path,
        };
        if let Some(names) = path.as_deref().and_then(Path::names).filter(|_| splits) {
            *rechunked = names.via();
        }
        let (outbox, routes, row) = match path {
            Some(Path::Table(table)) => {
                let blocking = *blocking;
                let tracer = tracer.as_ref();
                let writing = Writing { layout, batch, scratch, tracer, traced, blocking };
                return emit_table(writing, table, channel, event, (stamp, known.rechunked)).await;
            }
            Some(Path::Outbox(outbox, routes)) => match (event.op, &event.after) {
                (Operation::Read | Operation::Create, Some(row)) => (outbox, routes, row),
                (Operation::Update, _) => return outbox.refuse(),
                (Operation::Truncate, _) => return outbox.truncate::<R, S>(tracer.as_ref(), stamp),
                _ => return outbox.earlier(),
            },
            _ => return Ok(()),
        };
        let carried = tracer.as_ref().map(|it| outbox.trace(it, Some(row), stamp)).transpose()?;
        let outbox = outbox.ready(row)?;
        arena.reset();
        let routed = &outbox.read(row, arena)?;
        let named = outbox.envelope(envelopes, &channel.row, routed, scratch)?;
        let shape = routed.document.map(|it| it.shape).filter(|_| layout.value.depends_on_schema());
        lookup.clear();
        serde_json::to_writer(&mut *lookup, &(routed.route, routed.version, routed.dead, shape))?;
        if routes.len() >= ROUTES && !routes.contains_key(lookup.as_slice()) {
            routes.clear();
        }
        let outlets = routes.entry_ref(lookup.as_slice()).or_default();
        let ask = |question, (): &()| match question {
            Question::Moved => Ok(event.moved.is_some()),
            Question::Traced(name) => Ok(carried.as_ref().is_some_and(|it| it.contains_key(name))),
            Question::Keyless => outbox.keyless(routed, &channel.row),
            Question::Span { .. } | Question::Rechunked => Ok(false),
            Question::Field { step, .. } => {
                let value = Value { outbox, event: routed, form: Form::Java };
                layout.transforms.test(step, &value)
            }
        };
        let traced = (named, tracer.is_some());
        let outlet = layout.outlet::<S>(outlets, outbox, &channel.row, routed, traced, ask).await?;
        let Some(outlet) = outlet else { return Ok(()) };
        let mut draft = batch.draft(&outlet.topic);
        write_moved(&mut draft, event.moved, channel.key_header.as_ref())?;
        write_constants(&layout.context, &mut draft)?;
        write_constants(&outbox.lists, &mut draft)?;
        if let Some(carried) = &carried {
            write_traced(layout, &mut draft, carried)?;
        }
        outbox.write(routed, outlet, draft)
    }

    async fn enqueue<R: Row, S: Source>(
        &mut self,
        channel: &Channel,
        event: &Event<R>,
        stamp: &Stamp<S>,
        valued: bool,
    ) -> Result<(), Error> {
        self.room().await?;
        let (offsets, unset) = stamp.source.sizing();
        self.enqueued += 1;
        let Self { layout, slots, meters, .. } = self;
        meters.enqueued(|| {
            let headers = usize::from(event.moved.is_some()) + offsets;
            let fixed = fixed(&channel.topic, headers + layout.context_text().count());
            let sizes =
                || Sizes::new(&envelope_schema::<S>("", &channel.row), channel.key.as_ref());
            let measured = Slot::measured(slots, channel, sizes);
            let key =
                event.key.map(|key| Keyed { key, identity: None, form: Form::Java, skip: &[] });
            let (edits, lifts) = (&measured.edits, &measured.lifts);
            let extra = Extra { skip: &[], edits, lifts, cuts: &[], stored: true };
            let value = valued.then(|| View::new(event, None, stamp, Form::Java, extra)).flatten();
            let unset = if value.is_some() { unset } else { 0 };
            measured.sizes.size(fixed, key.as_ref(), value.as_ref()).saturating_sub(unset)
        });
        Ok(())
    }

    async fn bury<R: Row, S: Source>(
        &mut self,
        channel: &Channel,
        event: &Event<R>,
        source: S,
    ) -> Result<(), Error> {
        if !self.buries {
            return Ok(());
        }
        let stamp = &Stamp::now(source, event.op);
        self.enqueue(channel, event, stamp, false).await?;
        if !self.tombstones {
            return Ok(());
        }
        let Self { layout, slots, batch, tracer, rechunked, traced, .. } = self;
        let known = Known::new(channel, tracer.as_ref(), *rechunked);
        let ask = |question, probed: &_| layout.answer((question, probed), event, stamp, known);
        let paths = Slot::paths(slots, channel);
        let path = layout.path::<S>(paths, channel, Input::Tombstone, ask).await?;
        let Some(Path::Tombstone(Tombstone { address, headers, partition })) = path else {
            return Ok(());
        };
        let mut draft = batch.draft(&address.topic);
        draft.partition(
            partition
                .iter()
                .rev()
                .find_map(|router| router.partition(event, stamp, (&Edits::default(), true))),
        );
        if let Some(key) = event.key {
            address.write(&mut draft, key, None)?;
        }
        write_moved(&mut draft, event.moved, channel.key_header.as_ref())?;
        write_constants(&layout.context, &mut draft)?;
        write_constants(headers, &mut draft)?;
        let delete = layout.path::<S>(paths, channel, Input::Delete, ask).await?;
        match delete {
            Some(Path::Table(table)) => {
                let additions = (None, &traced[..]);
                write_additions(
                    layout,
                    &mut draft,
                    table,
                    table.shared,
                    (event, stamp),
                    additions,
                )?;
            }
            Some(Path::Gone(_, chunks)) => {
                for (name, value) in chunks.iter().flat_map(|chunk| &chunk.headers) {
                    draft.header(name, |out| {
                        out.extend_from_slice(value);
                        Ok::<_, Error>(())
                    })?;
                }
            }
            _ => {}
        }
        draft.finish();
        Ok(())
    }
}

fn write_traced(layout: &Layout, draft: &mut Draft<'_>, carried: &Carried) -> Result<(), Error> {
    for (name, value) in carried {
        draft.remove_header(name);
        draft.header(name, |out| layout.text.encode(|_| &**value, out))?;
    }
    Ok(())
}

fn uncast<S: Source>(
    unwrap: &Unwrap,
    cast: Option<Cast>,
    stamp: &Stamp<S>,
    scratch: &mut Vec<u8>,
) -> Option<&'static str> {
    match cast? {
        Cast::Context => Some(java_class(Type::String, None)),
        Cast::Header(at, class) => {
            scratch.clear();
            let single = Single { of: unwrap.headers.get(at)?, stamp, form: STRINGIFIED };
            let written = serde_json::to_writer(&mut *scratch, &single);
            (written.is_err() || scratch.as_slice() != b"null").then_some(class)
        }
    }
}

fn write_additions<R: Row, S: Source>(
    layout: &Layout,
    draft: &mut Draft<'_>,
    table: &Table,
    steps: usize,
    (event, stamp): (&Event<R>, &Stamp<S>),
    (valued, traced): (Option<bool>, &[(usize, Carried)]),
) -> Result<(), Error> {
    let kept = |name: &str, source| !table.lifts.moves(name, Some(source), valued);
    let rows = event.before.zip(event.after);
    let unwrap = layout.transforms.unwrap(table.unwrap);
    for step in 0..steps.min(layout.transforms.steps()) {
        let lists = table.lists.iter().filter(|list| list.step == step && kept(&list.name, step));
        for List { name, changed, codec, .. } in lists {
            draft.header(name, |out| codec.encode(|_| Changes { rows, changed: *changed }, out))?;
        }
        for (_, carried) in traced.iter().filter(|(at, _)| *at == step) {
            write_traced(layout, draft, carried)?;
        }
        for chunk in table.chunks.iter().filter(|chunk| chunk.step == step) {
            for (name, value) in chunk.headers.iter().filter(|(name, _)| kept(name, step)) {
                draft.header(name, |out| {
                    out.extend_from_slice(value);
                    Ok::<_, Error>(())
                })?;
            }
        }
        let Some(unwrap) = unwrap.filter(|_| table.unwrap == Some(step)) else { continue };
        for (header, codec) in unwrap.headers.iter().zip(&table.reference_headers) {
            match codec {
                Some((codec, false)) if kept(&header.name, step) => {
                    draft.header(&header.name, |out| {
                        codec.encode(|form| Single { of: header, stamp, form }, out)
                    })?;
                }
                Some((codec, true)) if kept(&header.name, step) => {
                    let text = Single { of: header, stamp, form: STRINGIFIED };
                    draft.header(&header.name, |out| {
                        codec.encode(|form| Texted(&text, form), out)
                    })?;
                }
                _ => {}
            }
        }
    }
    Ok(())
}

fn unclouded(format: &Format, draft: &Draft<'_>) -> Option<&'static str> {
    let Format::CloudEvents(cloud) = format else { return None };
    if !cloud.headed() {
        return Some(r#"Cannot invoke "String.endsWith(String)" because "schemaName" is null"#);
    }
    let headed = ["source", "op"].into_iter().all(|name| draft.last_header(name).is_some());
    headed.then_some("Mismatching schema")
}

fn write_cloud<R: Row, S: Source>(
    draft: &mut Draft<'_>,
    cloud: &Clouded,
    body: CloudBody<'_, R, S>,
    scratch: &mut Vec<u8>,
) -> Result<Option<Unregistered>, Error> {
    scratch.clear();
    if body.empty(cloud) {
        return Ok(None);
    }
    let Some(found) = cloud.found(|name| draft.last_header(name), scratch)? else {
        return Ok(None);
    };
    let named = match found.name(scratch)? {
        None => None,
        Some(name) => {
            let name = name.named();
            match cloud.named(name) {
                Some(named) => Some(named),
                None => return Ok(Some(Unregistered(name.map(Into::into)))),
            }
        }
    };
    let data = body.encode_data(cloud, named, scratch)?;
    let meta = &found.meta(scratch, cloud, named)?;
    body.unordered(cloud, meta)?;
    let encoded = &scratch[data];
    let event = |form| Cloud { cloud, body, form, encoded, meta };
    draft.value(|out| {
        let start = out.len();
        cloud.codec.event.encode(event, out)?;
        if !matches!(cloud.codec.event, Codec::Json(_)) {
            java_utf8_in_place(out, start);
        }
        Ok::<_, Error>(())
    })?;
    Ok(None)
}

enum Pending {
    Claim(Request),
    Name(Option<Box<str>>),
}

async fn claim(layout: &Layout, table: &Table, mut request: Request) -> Result<Claimed, Error> {
    let claim = layout
        .transforms
        .claim(request.step)
        .ok_or(Error::Claim("no claim-check storage".into()))?;
    let enforce = table.enforce.iter().find(|enforce| enforce.step == request.step);
    let claimable = enforce.map_or(&[][..], |enforce| &enforce.claimable[..]);
    let payload = std::mem::take(&mut request.payload);
    let size = payload.len();
    let uri = claim.store.put(&request.key, payload).await.map_err(|error| {
        Error::Claim(
            format!("Failed to store oversized record for topic {}: {error}", table.address.topic)
                .into(),
        )
    })?;
    Claimed::new(&request, size, claimable, &uri)
}

#[derive(Clone, Copy)]
struct Stamps<'s, 'c, S> {
    stamp: &'s Stamp<Retabled<'c, S>>,
    table: &'s Table,
    chunk: Option<&'c Chunk>,
}

impl<'c, S: Source> Stamps<'_, 'c, S> {
    fn at(self, step: usize) -> Stamp<Retabled<'c, S>> {
        match self.table.names {
            Names::Inherited => *self.stamp,
            _ => self.stamp.renamed(chunk_names(self.chunk, self.table.names(step), None)),
        }
    }
}

struct Writing<'a> {
    layout: &'a Layout,
    batch: &'a mut Batch,
    scratch: &'a mut Vec<u8>,
    tracer: Option<&'a Tracer>,
    traced: &'a mut Vec<(usize, Carried)>,
    blocking: bool,
}

#[expect(
    clippy::large_enum_variant,
    reason = "the cuts stay inline so writing an event does not allocate"
)]
enum Enforced<'c> {
    Write(Cuts<'c>),
    Skip,
    Claim(Request),
}

fn enforced<'c, R: Row, S: Source>(
    layout: &Layout,
    (event, stamps, blocking): (&Event<R>, Stamps<'_, '_, S>, bool),
    (claimed, traced): (&'c [Claimed], &[(usize, Carried)]),
) -> Result<Enforced<'c>, Error> {
    let mut cuts = Cuts::new();
    for enforce in &stamps.table.enforce {
        let claimed = claimed.iter().find(|claimed| claimed.step == enforce.step);
        let traced = traced_headers(traced, enforce.step, &stamps.table.lifts);
        let at = (event, stamps, blocking, traced);
        if let Some(stop) = enforce_step(layout, at, enforce, claimed, &mut cuts)? {
            return Ok(stop);
        }
    }
    Ok(Enforced::Write(cuts))
}

fn traced_headers(traced: &[(usize, Carried)], step: usize, lifts: &Lifts) -> usize {
    let earlier = || traced.iter().filter(move |(at, _)| *at < step);
    let names = earlier()
        .enumerate()
        .flat_map(|(order, (at, carried))| carried.keys().map(move |name| (order, *at, name)));
    let last = |(order, _, name): &(usize, usize, &String)| {
        !earlier().skip(order + 1).any(|(_, later)| later.contains_key(*name))
    };
    names.filter(last).filter(|(_, at, name)| !lifts.gone(name, Some(*at), step)).count()
}

fn enforce_step<'c, R: Row, S: Source>(
    layout: &Layout,
    (event, stamps, blocking, traced): (&Event<R>, Stamps<'_, '_, S>, bool, usize),
    enforce: &Enforcing,
    claimed: Option<&'c Claimed>,
    cuts: &mut Cuts<'c>,
) -> Result<Option<Enforced<'c>>, Error> {
    let table = stamps.table;
    let stamp = &stamps.at(enforce.step);
    let (edits, lifts) = (&table.edits, &table.lifts);
    let (offsets, unset) = stamp.source.sizing();
    let headers = usize::from(event.moved.is_some()) + offsets + traced;
    let identity = enforce.identity.as_ref();
    let key = event.key.map(|key| Keyed { key, identity, form: Form::Java, skip: &[] });
    if let Some(claimed) = claimed {
        Cut::merge(cuts, claimed.cuts());
        let extra = Extra { skip: &[], edits, lifts, cuts: &cuts[..], stored: true };
        let value = View::new(event, None, stamp, Form::Java, extra);
        let excess = enforce.excess(headers, unset, key.as_ref(), &value);
        if excess > 0 {
            let (topic, max) = (&enforce.topic, enforce.max());
            let message = format!(
                "Claim-check replacement for topic {topic} still exceeds max.bytes: {} > {max}",
                excess + max
            );
            return Err(Error::Claim(message.into()));
        }
        return Ok(None);
    }
    let now = &cuts[..];
    let extra = Extra { skip: &[], edits, lifts, cuts: now, stored: true };
    let value = View::new(event, None, stamp, Form::Java, extra);
    if enforce.claims() {
        if enforce.excess(headers, unset, key.as_ref(), &value) <= 0 {
            return Ok(None);
        }
        let context = layout.context_text().collect::<smallvec::SmallVec<[_; 4]>>();
        let oversized = Oversized {
            topic: &enforce.topic,
            step: enforce.step,
            claimable: &enforce.claimable,
            identity,
            event,
            stamp,
            blocking,
            extra,
            headers: &context,
        };
        return Ok(oversized.request()?.map(Enforced::Claim));
    }
    let edited = |side| move |row| Edited { row, edits, raw: true, side, cuts: now };
    let rows = [event.before.map(edited(0)), event.after.map(edited(1))];
    match enforce.cuts(headers, unset, key.as_ref(), &value, &rows) {
        Err(Error::EnforceDecimal) => {
            tracing::warn!(
                topic = &*table.address.topic,
                "EnforceRecordSize cannot truncate a decimal or bits column, the event is skipped"
            );
            Ok(Some(Enforced::Skip))
        }
        more => {
            let more = more?;
            Cut::merge(cuts, more);
            Ok(None)
        }
    }
}

async fn emit_table<R: Row, S: Source>(
    writing: Writing<'_>,
    table: &mut Table,
    channel: &Channel,
    event: &Event<R>,
    (stamp, inherited): (&Stamp<S>, Option<usize>),
) -> Result<(), Error> {
    let chunk = channel.chunk.as_ref();
    for link in chunk.iter().flat_map(|chunk| {
        table.lost.iter().filter_map(|&at| chunk.links.get(at).map(|link| chunk.names(link.from)))
    }) {
        tracing::warn!("Unable to find hypertable for chunk '{link}'");
    }
    let stamp = &stamp.retabled(chunk_names(chunk, table.names, inherited));
    if let Some(dropping) = table.dropping.as_deref_mut()
        && dropping.mark(event)
        && !dropping.known()
    {
        writing.layout.variant::<S>(table, channel).await?;
    }
    emit(writing, table, channel, event, stamp).await
}

async fn emit<'c, R: Row, S: Source>(
    writing: Writing<'_>,
    table: &mut Table,
    channel: &'c Channel,
    event: &Event<R>,
    stamp: &Stamp<Retabled<'c, S>>,
) -> Result<(), Error> {
    let Writing { layout, batch, scratch, tracer, traced, blocking } = writing;
    table.edits.warn_skipped(event.before.is_some(), event.after.is_some());
    let stamps = Stamps { stamp, table, chunk: channel.chunk.as_ref() };
    trace(layout, tracer, (event, stamps), traced)?;
    let mut claimed = Vec::new();
    loop {
        let (batch, scratch, traced) = (&mut *batch, &mut *scratch, &mut *traced);
        let writing = Writing { layout, batch, scratch, tracer, traced, blocking };
        match write(writing, table, channel, event, stamp, &claimed)? {
            None => return Ok(()),
            Some(Pending::Name(name)) => {
                let (Format::CloudEvents(format), Some(cloud)) =
                    (&layout.value, table.cloud.as_deref_mut())
                else {
                    return Err(rivule_format::Error::NoRegistry("cloudevents").into());
                };
                let named = format.named(&cloud.codec.data, name.as_deref()).await?;
                cloud.remember(name, named);
            }
            Some(Pending::Claim(request))
                if claimed.iter().any(|claimed: &Claimed| claimed.step == request.step) =>
            {
                return Err(Error::Claim("the claim-check replacement was not written".into()));
            }
            Some(Pending::Claim(request)) => {
                claimed.push(claim(layout, table, request).await?);
            }
        }
    }
}

fn trace<R: Row, S: Source>(
    layout: &Layout,
    tracer: Option<&Tracer>,
    (event, stamps): (&Event<R>, Stamps<'_, '_, S>),
    traced: &mut Vec<(usize, Carried)>,
) -> Result<(), Error> {
    traced.clear();
    let table = stamps.table;
    let untyped = table.traces.iter().find(|trace| !trace.text && trace.column.is_some());
    if let Some(trace) = untyped.filter(|_| event.after.is_some()) {
        let field = layout.transforms.activate(trace.step).map(|settings| settings.field.as_str());
        return Err(Error::TraceField(field.unwrap_or_default().into()));
    }
    for trace in
        tracer.into_iter().flat_map(|tracer| table.traces.iter().map(move |of| (tracer, of)))
    {
        let (tracer, Trace { step, column, .. }) = trace;
        let Some(settings) = layout.transforms.activate(*step) else { continue };
        let scalar = event.after.as_ref().zip(*column).map(|(row, at)| row.scalar(at));
        let text = context(scalar.as_ref());
        if text.is_none() && settings.required() {
            continue;
        }
        let stamp = &stamps.at(*step);
        traced.push((*step, tracer.record(stamp, &settings.operation, text, settings.encoding)?));
    }
    Ok(())
}

fn write<'c, R: Row, S: Source>(
    writing: Writing<'_>,
    table: &Table,
    channel: &'c Channel,
    event: &Event<R>,
    stamp: &Stamp<Retabled<'c, S>>,
    claimed: &[Claimed],
) -> Result<Option<Pending>, Error> {
    let stamps = Stamps { stamp, table, chunk: channel.chunk.as_ref() };
    let Writing { layout, batch, scratch, traced, blocking, .. } = writing;
    if let Some(failure) = table.edits.failure(false) {
        return Err(Error::Stringify(failure.into()));
    }
    let unwrap = layout.transforms.unwrap(table.unwrap);
    if unwrap.is_some_and(|unwrap| unwrap.drops(event.op)) {
        return Ok(None);
    }
    let delete = event.op == Operation::Delete;
    let unvalued = unwrap.and_then(|unwrap| table.edits.unvalued(delete, unwrap.rewrites()));
    if let Some(failure) = unvalued.or_else(|| table.edits.failure(true)) {
        return Err(Error::Stringify(failure.into()));
    }
    let edits = &table.edits;
    let edited = |side| move |row| Edited { row, edits, raw: false, side, cuts: &[] };
    let sides = (event.before.map(edited(0)), event.after.map(edited(1)));
    let cud = match table.cud.as_deref().map(|cud| (cud, cud.verdict(event.op, sides))) {
        None => None,
        Some((_, Ok(Verdict::Drop))) => return Ok(None),
        Some((cud, Ok(Verdict::Emit(row, delete)))) => Some(CudValue { table: cud, row, delete }),
        Some((_, Err(error))) => {
            tracing::error!(%error, "Neo4jCudConverter failed, the event is skipped");
            return Ok(None);
        }
    };
    let cuts = match enforced(layout, (event, stamps, blocking), (claimed, &traced[..]))? {
        Enforced::Write(cuts) => cuts,
        Enforced::Skip => return Ok(None),
        Enforced::Claim(request) => return Ok(Some(Pending::Claim(request))),
    };
    if let Some(class) = unwrap.and_then(|unwrap| uncast(unwrap, table.cast, stamp, scratch)) {
        return Err(Error::DropHeader(cast(class, LIST).into()));
    }
    let dropped = table.dropping.as_deref().and_then(Dropping::current);
    let mut draft = batch.draft(&table.address.topic);
    draft.partition(table.partition.iter().rev().find_map(|router| {
        router.partition(event, &stamps.at(router.step), (&table.edits, false))
    }));
    if let Some(key) = event.key {
        let key_codec = dropped.as_ref().and_then(|dropped| {
            let codec = dropped.variant.and_then(|variant| variant.key.as_ref());
            let codec = codec.or_else(|| table.address.key());
            codec.map(|codec| (codec, dropped.key_mask))
        });
        table.address.write(&mut draft, key, key_codec)?;
    }
    write_moved(&mut draft, event.moved, channel.key_header.as_ref())?;
    let valued = unwrap.is_none_or(|unwrap| event.after.is_some() || unwrap.rewrites());
    for (name, value) in
        layout.context.iter().filter(|(name, _)| !table.lifts.moves(name, None, Some(valued)))
    {
        draft.header(name, |out| {
            out.extend_from_slice(value);
            Ok::<_, Error>(())
        })?;
    }
    let additions = (Some(valued), &traced[..]);
    write_additions(layout, &mut draft, table, usize::MAX, (event, stamp), additions)?;
    write_constants(&table.echoes, &mut draft)?;
    let skip = dropped.as_ref().map_or(&[][..], |dropped| dropped.mask);
    let variant = dropped.as_ref().and_then(|dropped| dropped.variant);
    let codec = variant.map_or(&table.value, |variant| &variant.value);
    let empty = event.before.is_none() && event.after.is_none();
    let codec = table.bare.as_ref().filter(|_| empty).unwrap_or(codec);
    let extra = Extra { skip, edits: &table.edits, lifts: &table.lifts, cuts: &[], stored: false };
    let extra = Extra { cuts: &cuts, ..extra };
    let view = |form| View::new(event, unwrap, stamp, form, extra);
    match (&table.cloud, &cud) {
        (Some(cloud), _) => {
            let body = CloudBody { event, unwrap, stamp, extra };
            if let Some(Unregistered(name)) = write_cloud(&mut draft, cloud, body, scratch)? {
                draft.abandon();
                return Ok(Some(Pending::Name(name)));
            }
        }
        (None, Some(_)) if let Some(failure) = unclouded(&layout.value, &draft) => {
            draft.abandon();
            return Err(rivule_format::Error::CloudEvents(failure.into()).into());
        }
        (None, _) if codec.is_null() => {}
        (None, Some(cud)) => {
            draft.value(|out| codec.encode(|_| cud, out))?;
            late(&mut draft, codec);
        }
        (None, None) if view(Form::Java).is_some() => {
            draft.value(|out| codec.encode(view, out))?;
            late(&mut draft, codec);
        }
        (None, None) => {
            if let Some(codec) = &table.null {
                draft.value(|out| codec.encode(|_| None::<()>, out))?;
            }
        }
    }
    draft.finish();
    Ok(None)
}

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;
    use std::fmt::Write;
    use std::pin::pin;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Waker};

    use allocation_counter::measure;
    use rivule_core::{
        Blob, Chunk, Ewkb, Fields, Form, Geometry, Iso, Link, Parent, Reshape, Row, Scalar, Schema,
        TableName, Type, java_hash, parse_timestamp, source, unscaled,
    };
    use serde::ser::SerializeMap;
    use serde_json::{Value, json, to_value};

    use opentelemetry_sdk::trace::SdkTracerProvider;

    use super::{Change, Channel, Description, Engine, Properties};
    use crate::lift::{Lifts, Moved};
    use crate::metrics::{leaked, measuring};
    use crate::span::{Carried, Tracer};
    use crate::{Collection, Error, Part, Position, Transaction};

    source! {
        #[derive(Clone, Copy)]
        pub struct Origin<'a>("test.Source") {
            name: &'a str => Schema::from(Type::String),
        }
    }

    source! {
        #[derive(Clone, Copy)]
        pub struct Clouded<'a>("io.debezium.connector.test.Source") {
            connector: &'a str => Schema::from(Type::String),
            name: &'a str => Schema::from(Type::String),
            ts_ms: i64 => Schema::from(Type::Int64),
        }
        cloud ["name"]
    }

    source! {
        #[derive(Clone, Copy)]
        pub struct Located<'a>("test.Located") {
            schema: &'a str => Schema::from(Type::String),
            table: &'a str => Schema::from(Type::String),
        }
    }

    source! {
        #[derive(Clone, Copy)]
        pub struct Streamed<'a>("test.Streamed") {
            name: &'a str => Schema::from(Type::String),
            snapshot: &'a str => Schema::from(Type::String).optional(),
        }
        unset |source| {
            if source.snapshot == "false" { &["snapshot"] } else { &[] }
        }
    }

    #[derive(Clone, Copy, PartialEq)]
    struct Defaulted;

    impl Fields for Defaulted {
        fn write<M: SerializeMap>(&self, _: Form, map: &mut M) -> Result<(), M::Error> {
            map.serialize_entry("id", &1)?;
            map.serialize_entry("c", &-3)
        }
    }

    impl Row for Defaulted {
        type Key = Self;

        fn key(self) -> Option<Self> {
            None
        }

        fn changes(self, _: Self) -> impl Iterator<Item = (impl serde::Serialize, bool)> {
            [("c", false)].into_iter()
        }

        fn value(&self, at: usize, _: Form) -> Option<impl serde::Serialize> {
            Some(if at == 0 { 1 } else { -3 })
        }

        fn stored(&self, at: usize, _: Form) -> Option<impl serde::Serialize> {
            (at == 0).then_some(1)
        }

        fn write_stored<M: SerializeMap>(&self, _: Form, map: &mut M) -> Result<(), M::Error> {
            map.serialize_entry("id", &1)?;
            map.serialize_entry("c", &None::<i32>)
        }

        fn scalar(&self, _: usize) -> Scalar<'_> {
            Scalar::Other
        }

        fn reshaped(&self, _: usize, _: Form, _: Reshape<'_>) -> Option<impl serde::Serialize> {
            None::<()>
        }
    }

    async fn written(extra: &str, snapshot: &str) -> Result<String, Box<dyn StdError>> {
        let text = format!(
            "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
            {extra}"
        );
        let mut engine = Engine::open(&Properties::parse(&text)?, "test", leaked()).await?;
        let default = serde_json::value::to_raw_value(&-3).ok();
        let row = Schema::logical(Type::Struct, "t.Defaulted")
            .field("id", Schema::from(Type::Int32))
            .field("c", Schema { default, ..Schema::from(Type::Int32).optional() });
        let description = Description {
            topic: "t.a",
            database: None,
            table: Some("a"),
            key: None,
            row,
            chunk: None,
        };
        let channel = engine.define(description).await?;
        let source = Streamed { name: "n", snapshot };
        engine.emit(&channel, Change::Create(Defaulted), source, None).await?;
        engine.batch.seal();
        let message = engine.batch.messages().next().ok_or("no message")?;
        Ok(String::from_utf8(message.value.ok_or("no value")?.to_vec())?)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn simplestring_prints_raw_struct_values_like_java() -> Result<(), Box<dyn StdError>> {
        let simple = "debezium.format.value=simplestring\n";
        let streamed = written(simple, "false").await?;
        assert!(streamed.contains("source=Struct{name=n},"), "{streamed}");
        assert!(streamed.contains("after=Struct{id=1},"), "{streamed}");
        let snapshot = written(simple, "true").await?;
        assert!(snapshot.contains("source=Struct{name=n,snapshot=true},"), "{snapshot}");
        let unwrap = format!(
            "{simple}debezium.transforms=u\n\
            debezium.transforms.u.type=io.debezium.transforms.ExtractNewRecordState\n"
        );
        assert_eq!(written(&unwrap, "false").await?, "Struct{id=1}");
        let fields = format!("{unwrap}debezium.transforms.u.add.fields=snapshot,name\n");
        assert_eq!(written(&fields, "false").await?, "Struct{id=1,__name=n}");
        assert_eq!(written(&fields, "true").await?, "Struct{id=1,__snapshot=true,__name=n}");
        let json = fields.replace(simple, "");
        let json = serde_json::from_str::<Value>(&written(&json, "false").await?)?;
        assert_eq!(json["payload"]["__snapshot"], json!("false"));
        let rewrite =
            format!("{unwrap}debezium.transforms.u.delete.tombstone.handling.mode=rewrite\n");
        assert_eq!(written(&rewrite, "false").await?, "Struct{id=1,c=-3,__deleted=false}");
        let raw = format!("{rewrite}debezium.transforms.u.replace.null.with.default=false\n");
        assert_eq!(written(&raw, "false").await?, "Struct{id=1,__deleted=false}");
        Ok(())
    }

    async fn opened(
        extra: &str,
    ) -> Result<(Engine, Channel, &'static crate::metrics::Meters), Box<dyn StdError>> {
        let text = format!(
            "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
            {extra}"
        );
        let meters = measuring(1_000_000);
        meters.register();
        let mut engine = Engine::open(&Properties::parse(&text)?, "test", meters).await?;
        let row = Schema::logical(Type::Struct, "t.Defaulted")
            .field("id", Schema::from(Type::Int32))
            .field("c", Schema::from(Type::Int32).optional());
        let description = Description {
            topic: "t.a",
            database: None,
            table: Some("a"),
            key: None,
            row,
            chunk: None,
        };
        let channel = engine.define(description).await?;
        Ok((engine, channel, meters))
    }

    async fn queued(
        extra: &str,
        change: Change<Defaulted>,
    ) -> Result<(bool, usize, &'static crate::metrics::Meters), Box<dyn StdError>> {
        let (mut engine, channel, meters) = opened(extra).await?;
        let source = Streamed { name: "n", snapshot: "true" };
        let full = engine.emit(&channel, change, source, None).await?;
        Ok((full, engine.batch.len(), meters))
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_poll_takes_max_batch_size_records_and_leaves_the_rest_queued()
    -> Result<(), Box<dyn StdError>> {
        let (mut engine, channel, meters) = opened("debezium.source.max.batch.size=2\n").await?;
        let source = Streamed { name: "n", snapshot: "true" };
        let full = engine.emit(&channel, Change::Create(Defaulted), source, None).await?;
        assert_eq!((full, engine.batch.len(), meters.remaining()), (false, 1, 8191));
        let full = engine.emit(&channel, Change::Delete(Defaulted), source, None).await?;
        assert_eq!((full, engine.batch.len(), meters.remaining()), (true, 1, 8191));
        let full = engine.emit(&channel, Change::Create(Defaulted), source, None).await?;
        assert_eq!((full, engine.batch.len(), meters.remaining()), (true, 0, 8192));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn non_change_records_count_their_own_offset_entries() -> Result<(), Box<dyn StdError>> {
        use crate::{Aggregate, Notice, Status};

        let sink = "debezium.source.notification.enabled.channels=sink\n\
            debezium.source.notification.sink.topic.name=notif\n";
        let (mut engine, _, meters) = opened(sink).await?;
        let notice = Notice { aggregate: Aggregate::Initial, status: Status::Started, data: &[] };
        engine.notice(notice, (0, Some(&json!({})))).await?;
        let alone = meters.queued_bytes();
        let notice = Notice { aggregate: Aggregate::Initial, status: Status::Started, data: &[] };
        engine.notice(notice, (7, None::<&Value>)).await?;
        assert_eq!(meters.queued_bytes(), 2 * alone + 700);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn queued_records_are_sized_like_java_approximate_struct_size()
    -> Result<(), Box<dyn StdError>> {
        let (full, written, meters) = queued("", Change::Create(Defaulted)).await?;
        assert_eq!(
            (full, written, meters.remaining(), meters.queued_bytes()),
            (false, 1, 8191, 1069)
        );
        let headless = "debezium.source.extended.headers.enabled=false\n";
        let (_, _, meters) = queued(headless, Change::Create(Defaulted)).await?;
        assert_eq!(meters.queued_bytes(), 669);
        let (_, written, meters) = queued(headless, Change::Delete(Defaulted)).await?;
        assert_eq!((written, meters.remaining(), meters.queued_bytes()), (2, 8190, 669 + 111));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_poll_ends_after_max_batch_size_queued_records_even_if_transforms_drop_some()
    -> Result<(), Box<dyn StdError>> {
        let unwrap = "debezium.source.max.batch.size=2\n\
            debezium.transforms=u\n\
            debezium.transforms.u.type=io.debezium.transforms.ExtractNewRecordState\n";
        let (full, written, meters) = queued(unwrap, Change::Delete(Defaulted)).await?;
        assert_eq!((full, written, meters.remaining(), meters.queued_bytes()), (true, 0, 8192, 0));
        let (full, written, _) =
            queued("debezium.source.max.batch.size=2\n", Change::Create(Defaulted)).await?;
        assert_eq!((full, written), (false, 1));
        Ok(())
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

        fn reshaped(&self, _: usize, _: Form, _: Reshape<'_>) -> Option<impl serde::Serialize> {
            Some(self.0)
        }
    }

    #[derive(Clone, Copy, PartialEq)]
    struct Timed(Scalar<'static>);

    impl Fields for Timed {
        fn write<M: SerializeMap>(&self, _: Form, map: &mut M) -> Result<(), M::Error> {
            map.serialize_entry("text", "x")?;
            map.serialize_entry("stamp", &matches!(self.0, Scalar::Int(_)).then_some(5))
        }
    }

    impl Row for Timed {
        type Key = Self;

        fn key(self) -> Option<Self> {
            Some(self)
        }

        fn changes(self, _: Self) -> impl Iterator<Item = (impl serde::Serialize, bool)> {
            [("text", false)].into_iter()
        }

        fn value(&self, _: usize, _: Form) -> Option<impl serde::Serialize> {
            Some("x")
        }

        fn scalar(&self, at: usize) -> Scalar<'_> {
            if at == 1 { self.0 } else { Scalar::Text("x") }
        }

        fn reshaped(&self, _: usize, _: Form, _: Reshape<'_>) -> Option<impl serde::Serialize> {
            Some("x")
        }
    }

    #[derive(Clone, Copy, PartialEq)]
    struct Shapes;

    const POINT: &str = "0101000020E6100000000000000000F03F0000000000000040";

    impl Fields for Shapes {
        fn write<M: SerializeMap>(&self, form: Form, map: &mut M) -> Result<(), M::Error> {
            map.serialize_entry("g", &Ewkb::parse(POINT, true, form))?;
            map.serialize_entry("v", &[1.0])
        }
    }

    impl Row for Shapes {
        type Key = Self;

        fn key(self) -> Option<Self> {
            None
        }

        fn changes(self, _: Self) -> impl Iterator<Item = (impl serde::Serialize, bool)> {
            [("g", false)].into_iter()
        }

        fn value(&self, _: usize, _: Form) -> Option<impl serde::Serialize> {
            None::<()>
        }

        fn scalar(&self, _: usize) -> Scalar<'_> {
            Scalar::Other
        }

        fn reshaped(
            &self,
            at: usize,
            form: Form,
            reshape: Reshape<'_>,
        ) -> Option<impl serde::Serialize> {
            match (at, reshape) {
                (0, Reshape::Spatial(steps)) => Ewkb::parse(POINT, true, form)
                    .and_then(|ewkb| to_value(ewkb.reshaped(steps)).ok()),
                (1, Reshape::Json) => Some(Value::from("vector")),
                _ => None,
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn shaping_transforms_rewrite_their_columns() -> Result<(), Box<dyn StdError>> {
        let text = "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
            debezium.transforms=s,f,v,p\n\
            debezium.transforms.s.type=io.debezium.transforms.SwapGeometryCoordinates\n\
            debezium.transforms.s.other=ignored\n\
            debezium.transforms.f.type=io.debezium.transforms.GeometryFormatTransformer\n\
            debezium.transforms.v.type=io.debezium.transforms.VectorToJsonConverter\n\
            debezium.transforms.p.type=io.debezium.transforms.partitions.PartitionRouting\n\
            debezium.transforms.p.partition.payload.fields=after.v\n\
            debezium.transforms.p.partition.topic.num=7\n";
        let mut engine = Engine::open(&Properties::parse(text)?, "test", leaked()).await?;
        let vector = Schema {
            items: Some(Box::new(Type::Double.into())),
            ..Schema::logical(Type::Array, "io.debezium.data.DoubleVector")
        };
        let row =
            Schema::from(Type::Struct).field("g", Geometry::schema()).field("v", vector.optional());
        let description = Description {
            topic: "t.a",
            database: None,
            table: Some("a"),
            key: None,
            row: row.optional(),
            chunk: None,
        };
        let channel = engine.define(description).await?;
        engine.emit(&channel, Change::Create(Shapes), Origin { name: "n" }, None).await?;
        engine.batch.seal();
        let message = engine.batch.messages().next().ok_or("no message")?;
        assert_eq!(message.partition, Some((java_hash("vector")? & i32::MAX) % 7));
        let value = serde_json::from_slice::<Value>(message.value.ok_or("no value")?)?;
        let fields = &value["schema"]["fields"][1]["fields"];
        let json = json!({"type": "string", "optional": true, "name": "io.debezium.data.Json", "version": 1, "field": "v"});
        assert_eq!(fields[1], json);
        let after = json!({"g": {"wkb": "AQEAAAAAAAAAAAAAQAAAAAAAAPA/", "srid": 4326, "extensions": null}, "v": "vector"});
        assert_eq!(value["payload"]["after"], after);
        Ok(())
    }

    #[derive(Clone, Copy, PartialEq)]
    struct Counted;

    impl Fields for Counted {
        fn write<M: SerializeMap>(&self, _: Form, map: &mut M) -> Result<(), M::Error> {
            map.serialize_entry("n", &7)
        }
    }

    impl Row for Counted {
        type Key = Self;

        fn key(self) -> Option<Self> {
            None
        }

        fn changes(self, _: Self) -> impl Iterator<Item = (impl serde::Serialize, bool)> {
            [("n", false)].into_iter()
        }

        fn value(&self, _: usize, _: Form) -> Option<impl serde::Serialize> {
            Some(7)
        }

        fn scalar(&self, _: usize) -> Scalar<'_> {
            Scalar::Int(7)
        }

        fn reshaped(&self, _: usize, _: Form, _: Reshape<'_>) -> Option<impl serde::Serialize> {
            None::<()>
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn partitions_hash_the_text_an_earlier_stringify_made() -> Result<(), Box<dyn StdError>> {
        let mut found = Vec::new();
        let both = "after.n,before.n,source.ts_ms";
        for (order, stringified, fields) in [
            ("s,p", both, "after.n"),
            ("p,s", both, "after.n"),
            ("s,p", both, "before.n"),
            ("s,p", both, "change.n"),
            ("s,p", both, "source.ts_ms"),
            ("p,s", both, "source.ts_ms"),
            ("s,p", "source", "source.ts_ms"),
            ("s,p", "after", "after.n"),
        ] {
            let text = format!(
                "debezium.source.topic.prefix=t\n\
                debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
                debezium.transforms={order}\n\
                debezium.transforms.s.type=io.debezium.transforms.StringifyFields\n\
                debezium.transforms.s.fields={stringified}\n\
                debezium.transforms.p.type=io.debezium.transforms.partitions.PartitionRouting\n\
                debezium.transforms.p.partition.payload.fields={fields}\n\
                debezium.transforms.p.partition.topic.num=1000\n"
            );
            let mut engine = Engine::open(&Properties::parse(&text)?, "test", leaked()).await?;
            let row = Schema::from(Type::Struct).field("n", Schema::from(Type::Int32));
            let description = Description {
                topic: "t.a",
                database: None,
                table: Some("a"),
                key: None,
                row: row.optional(),
                chunk: None,
            };
            let channel = engine.define(description).await?;
            let source = Clouded { connector: "c", name: "n", ts_ms: 1234 };
            engine.emit(&channel, Change::Update(Some(Counted), Counted), source, None).await?;
            engine.batch.seal();
            let message = engine.batch.messages().next().ok_or("no message")?;
            found.push(message.partition);
        }
        let text = |text| Ok::<_, std::fmt::Error>(Some((java_hash(text)? & i32::MAX) % 1000));
        let expected =
            [text("7")?, Some(7), text("7")?, text("7")?, text("1234")?, Some(234), None, None];
        assert_eq!(found, expected);
        Ok(())
    }

    #[derive(Clone, Copy, PartialEq)]
    struct Zoned;

    impl Fields for Zoned {
        fn write<M: SerializeMap>(&self, _: Form, map: &mut M) -> Result<(), M::Error> {
            map.serialize_entry("z", "2020-01-01T00:00:00Z")
        }
    }

    impl Row for Zoned {
        type Key = Self;

        fn key(self) -> Option<Self> {
            None
        }

        fn changes(self, _: Self) -> impl Iterator<Item = (impl serde::Serialize, bool)> {
            [("z", false)].into_iter()
        }

        fn value(&self, _: usize, _: Form) -> Option<impl serde::Serialize> {
            Some("2020-01-01T00:00:00Z")
        }

        fn scalar(&self, _: usize) -> Scalar<'_> {
            Scalar::Text("2020-01-01T00:00:00Z")
        }

        fn reshaped(&self, _: usize, _: Form, _: Reshape<'_>) -> Option<impl serde::Serialize> {
            None::<()>
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn partitions_and_routes_see_the_shifted_time() -> Result<(), Box<dyn StdError>> {
        let text = "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
            debezium.transforms=z,p\n\
            debezium.transforms.z.type=io.debezium.transforms.TimezoneConverter\n\
            debezium.transforms.z.converted.timezone=+05:30\n\
            debezium.transforms.p.type=io.debezium.transforms.partitions.PartitionRouting\n\
            debezium.transforms.p.partition.payload.fields=after.z\n\
            debezium.transforms.p.partition.topic.num=1000\n";
        let mut found = Vec::new();
        for text in [text.to_owned(), text.replace("transforms=z,p", "transforms=p,z")] {
            let mut engine = Engine::open(&Properties::parse(&text)?, "test", leaked()).await?;
            let zoned = Schema::logical(Type::String, "io.debezium.time.ZonedTimestamp");
            let row = Schema::from(Type::Struct).field("z", zoned);
            let description = Description {
                topic: "t.a",
                database: None,
                table: Some("a"),
                key: None,
                row: row.optional(),
                chunk: None,
            };
            let channel = engine.define(description).await?;
            engine.emit(&channel, Change::Create(Zoned), Origin { name: "n" }, None).await?;
            engine.batch.seal();
            let message = engine.batch.messages().next().ok_or("no message")?;
            let value = serde_json::from_slice::<Value>(message.value.ok_or("no value")?)?;
            let shifted = value["payload"]["after"]["z"].as_str().unwrap_or_default().to_owned();
            found.push((message.partition, shifted));
        }
        let hashed = |text| Ok::<_, std::fmt::Error>(Some((java_hash(text)? & i32::MAX) % 1000));
        assert_ne!(found[0].1, "2020-01-01T00:00:00Z");
        assert_eq!(found[0].0, hashed(found[0].1.as_str())?);
        assert_eq!(found[1].0, hashed("2020-01-01T00:00:00Z")?);
        Ok(())
    }

    #[derive(Clone, Copy, PartialEq)]
    struct Pointed;

    impl Fields for Pointed {
        fn write<M: SerializeMap>(&self, form: Form, map: &mut M) -> Result<(), M::Error> {
            map.serialize_entry("g", &Ewkb::parse(POINT, true, form))
        }
    }

    impl Row for Pointed {
        type Key = Self;

        fn key(self) -> Option<Self> {
            None
        }

        fn changes(self, _: Self) -> impl Iterator<Item = (impl serde::Serialize, bool)> {
            [("g", false)].into_iter()
        }

        fn value(&self, _: usize, form: Form) -> Option<impl serde::Serialize> {
            Ewkb::parse(POINT, true, form)
        }

        fn scalar(&self, _: usize) -> Scalar<'_> {
            Scalar::Other
        }

        fn reshaped(&self, _: usize, _: Form, _: Reshape<'_>) -> Option<impl serde::Serialize> {
            None::<()>
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn partitions_hash_nested_text_and_skip_what_became_text() -> Result<(), Box<dyn StdError>>
    {
        let mut found = Vec::new();
        for (stringified, fields) in [
            ("ts_ms", "after.g.srid"),
            ("after.g.srid,before.g.srid", "after.g.srid"),
            ("after.g,before.g", "after.g.srid"),
            ("after", "change.g.srid"),
        ] {
            let text = format!(
                "debezium.source.topic.prefix=t\n\
                debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
                debezium.transforms=s,p\n\
                debezium.transforms.s.type=io.debezium.transforms.StringifyFields\n\
                debezium.transforms.s.fields={stringified}\n\
                debezium.transforms.p.type=io.debezium.transforms.partitions.PartitionRouting\n\
                debezium.transforms.p.partition.payload.fields={fields}\n\
                debezium.transforms.p.partition.topic.num=1000\n"
            );
            let mut engine = Engine::open(&Properties::parse(&text)?, "test", leaked()).await?;
            let row = Schema::from(Type::Struct).field("g", Geometry::schema());
            let description = Description {
                topic: "t.a",
                database: None,
                table: Some("a"),
                key: None,
                row: row.optional(),
                chunk: None,
            };
            let channel = engine.define(description).await?;
            let change = Change::Update(Some(Pointed), Pointed);
            engine.emit(&channel, change, Origin { name: "n" }, None).await?;
            engine.batch.seal();
            let message = engine.batch.messages().next().ok_or("no message")?;
            found.push(message.partition);
        }
        let text = Some((java_hash("4326")? & i32::MAX) % 1000);
        assert_eq!(found, [Some(326), text, None, None]);
        Ok(())
    }

    async fn whole_text(last: &str) -> Result<(Option<i32>, String, Value), Box<dyn StdError>> {
        let text = format!(
            "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
            debezium.transforms=a,b,l\n\
            debezium.transforms.a.type=io.debezium.transforms.StringifyFields\n\
            debezium.transforms.a.fields=after.g.srid,before.g.srid\n\
            debezium.transforms.b.type=io.debezium.transforms.StringifyFields\n\
            debezium.transforms.b.fields=after.g,before.g\n\
            {last}"
        );
        let mut engine = Engine::open(&Properties::parse(&text)?, "test", leaked()).await?;
        let row = Schema::from(Type::Struct).field("g", Geometry::schema());
        let description = Description {
            topic: "t.a",
            database: None,
            table: Some("a"),
            key: None,
            row: row.optional(),
            chunk: None,
        };
        let channel = engine.define(description).await?;
        let change = Change::Update(Some(Pointed), Pointed);
        engine.emit(&channel, change, Origin { name: "n" }, None).await?;
        engine.batch.seal();
        let message = engine.batch.messages().next().ok_or("no message")?;
        let value = serde_json::from_slice::<Value>(message.value.ok_or("no value")?)?;
        Ok((message.partition, message.topic.to_owned(), value))
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_column_texted_whole_keeps_its_retyped_fields_when_hashed_or_routed()
    -> Result<(), Box<dyn StdError>> {
        let partition = "debezium.transforms.l.type=io.debezium.transforms.partitions.PartitionRouting\n\
            debezium.transforms.l.partition.payload.fields=after.g\n\
            debezium.transforms.l.partition.topic.num=1000\n";
        let (found, _, value) = whole_text(partition).await?;
        let text = value["payload"]["after"]["g"].as_str().unwrap_or_default().to_owned();
        assert!(text.contains(r#""srid":"4326""#), "{text}");
        assert_eq!(found, Some((java_hash(text.as_str())? & i32::MAX) % 1000));
        let route = "debezium.transforms.l.type=io.debezium.transforms.ExtractNewRecordState\n\
            debezium.transforms.l.route.by.field=g\n";
        let (_, topic, value) = whole_text(route).await?;
        assert_eq!(Some(topic.as_str()), value["payload"]["g"].as_str());
        assert!(topic.contains(r#""srid":"4326""#), "{topic}");
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn fields_added_by_an_earlier_header_to_value_are_stringified()
    -> Result<(), Box<dyn StdError>> {
        let mut found = Vec::new();
        for order in ["c,h,s", "c,s,h"] {
            let text = format!(
                "debezium.source.topic.prefix=t\n\
                debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
                debezium.transforms={order}\n\
                debezium.transforms.c.type=io.debezium.transforms.ExtractChangedRecordState\n\
                debezium.transforms.c.header.unchanged.name=c\n\
                debezium.transforms.h.type=io.debezium.transforms.HeaderToValue\n\
                debezium.transforms.h.headers=c\n\
                debezium.transforms.h.fields=f\n\
                debezium.transforms.h.operation=copy\n\
                debezium.transforms.s.type=io.debezium.transforms.StringifyFields\n\
                debezium.transforms.s.fields=f\n"
            );
            let mut engine = Engine::open(&Properties::parse(&text)?, "test", leaked()).await?;
            let row = Schema::from(Type::Struct).field("n", Schema::from(Type::Int32));
            let description = Description {
                topic: "t.a",
                database: None,
                table: Some("a"),
                key: None,
                row: row.optional(),
                chunk: None,
            };
            let channel = engine.define(description).await?;
            let change = Change::Update(Some(Counted), Counted);
            engine.emit(&channel, change, Origin { name: "n" }, None).await?;
            engine.batch.seal();
            let message = engine.batch.messages().last().ok_or("no message")?;
            let mut value = serde_json::from_slice::<Value>(message.value.ok_or("no value")?)?;
            let fields = value["schema"]["fields"].as_array_mut();
            let field =
                fields.and_then(|fields| fields.iter_mut().find(|field| field["field"] == "f"));
            let kind = field.map(|field| field["type"].take());
            found.push((value["payload"]["f"].take(), kind));
        }
        assert_eq!(
            found,
            [(json!(r#"["n"]"#), Some(json!("string"))), (json!(["n"]), Some(json!("array")))]
        );
        Ok(())
    }

    async fn lifted_value(fields: &str) -> Result<Result<Value, String>, Box<dyn StdError>> {
        let text = format!(
            "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
            debezium.transforms=c,h,i\n\
            debezium.transforms.c.type=io.debezium.transforms.ExtractChangedRecordState\n\
            debezium.transforms.c.header.changed.name=c\n\
            debezium.transforms.c.header.unchanged.name=u\n\
            debezium.transforms.h.type=io.debezium.transforms.HeaderToValue\n\
            debezium.transforms.h.headers=c,u\n\
            debezium.transforms.h.fields={fields}\n\
            debezium.transforms.h.operation=copy\n\
            debezium.transforms.i.type=io.debezium.transforms.HeaderToValue\n\
            debezium.transforms.i.headers=u\n\
            debezium.transforms.i.fields=m.v\n\
            debezium.transforms.i.operation=copy\n"
        );
        let mut engine = Engine::open(&Properties::parse(&text)?, "test", leaked()).await?;
        let row = Schema::from(Type::Struct).field("n", Schema::from(Type::Int32));
        let description = Description {
            topic: "t.a",
            database: None,
            table: Some("a"),
            key: None,
            row: row.optional(),
            chunk: None,
        };
        let emitted = match engine.define(description).await {
            Ok(channel) => {
                let change = Change::Update(Some(Counted), Counted);
                engine.emit(&channel, change, Origin { name: "n" }, None).await
            }
            Err(error) => Err(error),
        };
        if let Err(error) = emitted {
            return Ok(Err(error.to_string()));
        }
        engine.batch.seal();
        let message = engine.batch.messages().last().ok_or("no message")?;
        Ok(Ok(serde_json::from_slice::<Value>(message.value.ok_or("no value")?)?))
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn header_to_value_nests_and_keeps_the_last_value_like_java()
    -> Result<(), Box<dyn StdError>> {
        let value = lifted_value("m.c,m.u").await??;
        let fields = value["schema"]["fields"].as_array().ok_or("no fields")?;
        let names = fields.iter().map(|field| field["field"].as_str()).collect::<Vec<_>>();
        assert_eq!(names.last(), Some(&Some("m")));
        let nested = fields.last().ok_or("no field")?;
        assert_eq!(nested["type"], "struct");
        assert_eq!(nested["optional"], false);
        assert_eq!(nested.get("name"), None);
        let inner = nested["fields"].as_array().ok_or("no nested fields")?;
        let inner = inner.iter().map(|field| field["field"].as_str()).collect::<Vec<_>>();
        assert_eq!(inner, [Some("c"), Some("u"), Some("v")]);
        assert_eq!(value["payload"]["m"], json!({"c": [], "u": ["n"], "v": ["n"]}));

        let value = lifted_value("f,f").await??;
        let fields = value["schema"]["fields"].as_array().ok_or("no fields")?;
        let lifted = fields.iter().filter(|field| field["field"] == "f").collect::<Vec<_>>();
        assert_eq!(lifted.len(), 1);
        assert_eq!(lifted[0]["name"], "c");
        assert_eq!(value["payload"]["f"], json!(["n"]));

        let value = lifted_value("g.,y").await??;
        assert_eq!(value["payload"]["g"], json!([]));
        let fields = value["schema"]["fields"].as_array().ok_or("no fields")?;
        assert_eq!(fields.last().map(|field| &field["optional"]), Some(&json!(true)));
        assert_eq!(value["payload"]["m"], json!({"v": ["n"]}));

        let refused = lifted_value("op.x,m.u").await?.err();
        let primitive =
            "Field 'op' is a primitive type, not a struct. Cannot add nested field 'op.x'.";
        assert_eq!(refused.as_deref(), Some(primitive));
        for fields in ["after.x,y", "m.c,m.c", "m,m.u", "op,y", ".m,y", "m..c,y"] {
            let refused = lifted_value(fields).await?.err().unwrap_or_default();
            assert!(
                refused.starts_with("HeaderToValue cannot add the field"),
                "{fields}: {refused}"
            );
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_span_context_column_that_is_not_text_fails_each_event_with_an_after()
    -> Result<(), Box<dyn StdError>> {
        let text = "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
            debezium.transforms=a\n\
            debezium.transforms.a.type=io.debezium.transforms.tracing.ActivateTracingSpan\n\
            debezium.transforms.a.tracing.span.context.field=n\n";
        let mut engine = Engine::open(&Properties::parse(text)?, "test", leaked()).await?;
        let row = Schema::from(Type::Struct).field("n", Schema::from(Type::Int32));
        let description = Description {
            topic: "t.a",
            database: None,
            table: Some("a"),
            key: None,
            row: row.optional(),
            chunk: None,
        };
        let channel = engine.define(description).await?;
        let origin = Origin { name: "n" };
        let deleted = engine.emit(&channel, Change::Delete(Counted), origin, None).await;
        assert!(deleted.is_ok(), "{deleted:?}");
        let created = engine.emit(&channel, Change::Create(Counted), origin, None).await;
        let failed = created.err().map(|error| error.to_string());
        assert_eq!(failed.as_deref(), Some("Field 'n' is not of type STRING"));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_drop_header_without_a_list_fails_each_event_it_holds_a_value_for()
    -> Result<(), Box<dyn StdError>> {
        let mut found = Vec::new();
        for (headers, header, context) in [
            ("op", "__op", false),
            ("ts_ms", "__ts_ms", false),
            ("transaction.id:tx", "__tx", false),
            ("op", "__debezium.context.taskId", true),
        ] {
            let text = format!(
                "debezium.source.topic.prefix=t\n\
                debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
                debezium.source.extended.headers.enabled={context}\n\
                debezium.transforms=u\n\
                debezium.transforms.u.type=io.debezium.transforms.ExtractNewRecordState\n\
                debezium.transforms.u.add.headers={headers}\n\
                debezium.transforms.u.delete.tombstone.handling.mode=drop\n\
                debezium.transforms.u.drop.fields.header.name={header}\n"
            );
            let mut engine = Engine::open(&Properties::parse(&text)?, "test", leaked()).await?;
            let description = Description {
                topic: "t.a",
                database: None,
                table: Some("a"),
                key: Some(schema()),
                row: schema().optional(),
                chunk: None,
            };
            let channel = engine.define(description).await?;
            let origin = Origin { name: "n" };
            let deleted = engine.emit(&channel, Change::Delete(Line("x")), origin, None).await;
            assert!(deleted.is_ok(), "{deleted:?}");
            let created = engine.emit(&channel, Change::Create(Line("x")), origin, None).await;
            found.push(created.err().map(|error| error.to_string()));
        }
        let cast = |class: &str| {
            Some(format!(
                "class {class} cannot be cast to class java.util.List ({class} and java.util.List are in module java.base of loader 'bootstrap')"
            ))
        };
        let expected =
            [cast("java.lang.String"), cast("java.lang.Long"), None, cast("java.lang.String")];
        assert_eq!(found, expected);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn cloudevents_read_the_source_a_stringify_left() -> Result<(), Box<dyn StdError>> {
        let mut found = Vec::new();
        for fields in ["source", "source.ts_ms", "source.name", "transaction,source.ts_ms"] {
            let text = format!(
                "debezium.source.topic.prefix=t\n\
                debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
                debezium.format.value=cloudevents\n\
                debezium.transforms=s\n\
                debezium.transforms.s.type=io.debezium.transforms.StringifyFields\n\
                debezium.transforms.s.fields={fields}\n"
            );
            let mut engine = Engine::open(&Properties::parse(&text)?, "test", leaked()).await?;
            let description = Description {
                topic: "t.a",
                database: None,
                table: Some("a"),
                key: Some(schema()),
                row: schema().optional(),
                chunk: None,
            };
            let channel = engine.define(description).await?;
            let source = Clouded { connector: "test", name: "n", ts_ms: 1 };
            let emitted = engine.emit(&channel, Change::Create(Line("x")), source, None).await;
            found.push(emitted.err().map(|error| error.to_string()));
        }
        let cast = "class java.lang.String cannot be cast to class java.lang.Long (java.lang.String and java.lang.Long are in module java.base of loader 'bootstrap')";
        let expected = [
            Some("Field 'source' is not of type STRUCT".into()),
            Some(cast.into()),
            None,
            Some("Field 'transaction' is not of type STRUCT".into()),
        ];
        assert_eq!(found, expected);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn cloudevents_cast_a_stringified_transaction_order() -> Result<(), Box<dyn StdError>> {
        let mut found = Vec::new();
        let orders = ["transaction.total_order", "transaction.data_collection_order"];
        for (fields, extensions) in [(orders[0], true), (orders[1], true), (orders[0], false)] {
            let text = format!(
                "debezium.source.topic.prefix=t\n\
                debezium.source.provide.transaction.metadata=true\n\
                debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
                debezium.format.value=cloudevents\n\
                debezium.format.value.extension.attributes.enable={extensions}\n\
                debezium.transforms=s\n\
                debezium.transforms.s.type=io.debezium.transforms.StringifyFields\n\
                debezium.transforms.s.fields={fields}\n"
            );
            let mut engine = Engine::open(&Properties::parse(&text)?, "test", leaked()).await?;
            let description = Description {
                topic: "t.a",
                database: None,
                table: Some("a"),
                key: Some(schema()),
                row: schema().optional(),
                chunk: None,
            };
            let channel = engine.define(description).await?;
            let source = Clouded { connector: "test", name: "n", ts_ms: 1 };
            let change = Change::Create(Line("x"));
            let bare = engine.emit(&channel, change, source, None).await;
            found.push(bare.err().map(|error| error.to_string()));
            let mut context = Transaction::default();
            let position = Position { context: &mut context, suffix: &":1", ts_ms: 2, entries: 0 };
            engine.started(position, "7").await?;
            let part = Some(part(&mut context, Some("7")));
            let carried = engine.emit(&channel, change, source, part).await;
            found.push(carried.err().map(|error| error.to_string()));
        }
        let cast = "class java.lang.String cannot be cast to class java.lang.Long (java.lang.String and java.lang.Long are in module java.base of loader 'bootstrap')";
        let expected = [None, Some(cast.into()), None, Some(cast.into()), None, None];
        assert_eq!(found, expected);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn outbox_routes_read_the_text_an_earlier_stringify_made() -> Result<(), Box<dyn StdError>>
    {
        let mut found = Vec::new();
        for fields in ["after.n,before.n", "ts_ms", "after", "source"] {
            let text = format!(
                "debezium.source.topic.prefix=t\n\
                debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
                debezium.transforms=s,o\n\
                debezium.transforms.s.type=io.debezium.transforms.StringifyFields\n\
                debezium.transforms.s.fields={fields}\n\
                debezium.transforms.o.type=io.debezium.transforms.outbox.EventRouter\n\
                debezium.transforms.o.table.field.event.id=n\n\
                debezium.transforms.o.table.field.event.key=n\n\
                debezium.transforms.o.table.field.event.payload=n\n\
                debezium.transforms.o.route.by.field=n\n"
            );
            let mut engine = Engine::open(&Properties::parse(&text)?, "test", leaked()).await?;
            let row = Schema::from(Type::Struct).field("n", Schema::from(Type::Int32));
            let description = Description {
                topic: "t.a",
                database: None,
                table: Some("a"),
                key: None,
                row: row.optional(),
                chunk: None,
            };
            let channel = engine.define(description).await?;
            let origin = Origin { name: "n" };
            let emitted = engine.emit(&channel, Change::Create(Counted), origin, None).await;
            engine.batch.seal();
            let message = engine.batch.messages().next();
            let routed = message.map(|message| {
                let value = message.value.and_then(|value| serde_json::from_slice(value).ok());
                (message.topic.to_owned(), value.unwrap_or(Value::Null))
            });
            found.push((emitted.err().map(|error| error.to_string()), routed));
        }
        let unread = "Field 'after' is not of type STRUCT";
        let expected = [
            (
                None,
                Some((
                    "outbox.event.7".into(),
                    json!({"schema": {"type": "string", "optional": false}, "payload": "7"}),
                )),
            ),
            (Some("Field 'n' is not of type STRING".into()), None),
            (Some(unread.into()), None),
            (Some("Field 'source' is not of type STRUCT".into()), None),
        ];
        assert_eq!(found, expected);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn routing_by_a_field_reads_the_text_an_earlier_stringify_made()
    -> Result<(), Box<dyn StdError>> {
        let mut found = Vec::new();
        for fields in ["after.n,before.n", "ts_ms"] {
            let text = format!(
                "debezium.source.topic.prefix=t\n\
                debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
                debezium.transforms=s,u\n\
                debezium.transforms.s.type=io.debezium.transforms.StringifyFields\n\
                debezium.transforms.s.fields={fields}\n\
                debezium.transforms.u.type=io.debezium.transforms.ExtractNewRecordState\n\
                debezium.transforms.u.route.by.field=n\n"
            );
            let mut engine = Engine::open(&Properties::parse(&text)?, "test", leaked()).await?;
            let row = Schema::from(Type::Struct).field("n", Schema::from(Type::Int32));
            let description = Description {
                topic: "t.a",
                database: None,
                table: Some("a"),
                key: None,
                row: row.optional(),
                chunk: None,
            };
            let channel = engine.define(description).await?;
            let origin = Origin { name: "n" };
            let emitted = engine.emit(&channel, Change::Create(Counted), origin, None).await;
            engine.batch.seal();
            let topic = engine.batch.messages().next().map(|message| message.topic.to_owned());
            found.push((emitted.is_ok(), topic));
        }
        assert_eq!(found, [(true, Some("7".into())), (false, None)]);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_whole_stringified_block_fails_only_events_that_read_it()
    -> Result<(), Box<dyn StdError>> {
        let unstructured =
            "Only Struct objects supported for [source field insertion], found: java.lang.String";
        let routed = "Only Struct objects supported for [Read record to set topic routing for CREATE / UPDATE], found: java.lang.String";
        let before = "Field 'before' is not of type STRUCT";
        let unlooked = "Cannot look up fields on non-struct type";
        let untexted = "Field 'n' is not of type STRING";
        let cases = [
            ("before", "delete.tombstone.handling.mode=tombstone", (None, None)),
            ("before", "delete.tombstone.handling.mode=rewrite", (None, Some(unstructured))),
            ("before", "delete.tombstone.handling.mode=drop", (None, None)),
            ("after", "delete.tombstone.handling.mode=tombstone", (Some(unstructured), None)),
            ("after", "route.by.field=n", (Some(routed), Some(untexted))),
            ("before", "route.by.field=n", (Some(untexted), Some(before))),
            ("source", "add.fields=name", (Some(unlooked), None)),
            ("source", "add.headers=name", (Some(unlooked), Some(unlooked))),
        ];
        for (fields, option, expected) in cases {
            let text = format!(
                "debezium.source.topic.prefix=t\n\
                debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
                debezium.transforms=s,u\n\
                debezium.transforms.s.type=io.debezium.transforms.StringifyFields\n\
                debezium.transforms.s.fields={fields}\n\
                debezium.transforms.u.type=io.debezium.transforms.ExtractNewRecordState\n\
                debezium.transforms.u.{option}\n"
            );
            let mut engine = Engine::open(&Properties::parse(&text)?, "test", leaked()).await?;
            let row = Schema::from(Type::Struct).field("n", Schema::from(Type::Int32));
            let description = Description {
                topic: "t.a",
                database: None,
                table: Some("a"),
                key: None,
                row: row.optional(),
                chunk: None,
            };
            let channel = engine.define(description).await?;
            let origin = Origin { name: "n" };
            let mut failed: [Option<String>; 2] = [None, None];
            let changes = [Change::Create(Counted), Change::Delete(Counted)];
            for (at, change) in changes.into_iter().enumerate() {
                let emitted = engine.emit(&channel, change, origin, None).await;
                failed[at] = emitted.err().map(|error| error.to_string());
            }
            let found = (failed[0].as_deref(), failed[1].as_deref());
            assert_eq!(found, expected, "{fields} {option}");
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn added_headers_carry_the_text_an_earlier_stringify_made()
    -> Result<(), Box<dyn StdError>> {
        let text = "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
            debezium.transforms=s,u\n\
            debezium.transforms.s.type=io.debezium.transforms.StringifyFields\n\
            debezium.transforms.s.fields=source.ts_ms\n\
            debezium.transforms.u.type=io.debezium.transforms.ExtractNewRecordState\n\
            debezium.transforms.u.add.headers=source.ts_ms,name\n";
        let mut engine = Engine::open(&Properties::parse(text)?, "test", leaked()).await?;
        let row = Schema::from(Type::Struct).field("n", Schema::from(Type::Int32));
        let description = Description {
            topic: "t.a",
            database: None,
            table: Some("a"),
            key: None,
            row: row.optional(),
            chunk: None,
        };
        let channel = engine.define(description).await?;
        let source = Clouded { connector: "c", name: "n", ts_ms: 1234 };
        engine.emit(&channel, Change::Create(Counted), source, None).await?;
        engine.batch.seal();
        let message = engine.batch.messages().next().ok_or("no message")?;
        let mut headers = Vec::new();
        for (name, bytes) in message.headers().filter(|(name, _)| !name.starts_with("__debezium."))
        {
            headers.push((name.to_owned(), serde_json::from_slice::<Value>(bytes)?));
        }
        let text = json!({"schema": {"type": "string", "optional": true}, "payload": "1234"});
        let name = json!({"schema": {"type": "string", "optional": true}, "payload": "n"});
        assert_eq!(headers, [("__source_ts_ms".into(), text), ("__name".into(), name)]);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn field_predicates_see_the_edited_value() -> Result<(), Box<dyn StdError>> {
        let text = "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
            debezium.transforms=b,v,a\n\
            debezium.transforms.b.type=org.apache.kafka.connect.transforms.RegexRouter\n\
            debezium.transforms.b.regex=(.*)\n\
            debezium.transforms.b.replacement=before.$1\n\
            debezium.transforms.b.predicate=p\n\
            debezium.transforms.v.type=io.debezium.transforms.VectorToJsonConverter\n\
            debezium.transforms.a.type=org.apache.kafka.connect.transforms.RegexRouter\n\
            debezium.transforms.a.regex=(.*)\n\
            debezium.transforms.a.replacement=after.$1\n\
            debezium.transforms.a.predicate=p\n\
            debezium.predicates=p\n\
            debezium.predicates.p.type=io.debezium.transforms.predicates.FieldValueMatches\n\
            debezium.predicates.p.field=after.v\n\
            debezium.predicates.p.pattern=vector\n";
        let mut engine = Engine::open(&Properties::parse(text)?, "test", leaked()).await?;
        let vector = Schema {
            items: Some(Box::new(Type::Double.into())),
            ..Schema::logical(Type::Array, "io.debezium.data.DoubleVector")
        };
        let row =
            Schema::from(Type::Struct).field("g", Geometry::schema()).field("v", vector.optional());
        let description = Description {
            topic: "t.a",
            database: None,
            table: Some("a"),
            key: None,
            row: row.optional(),
            chunk: None,
        };
        let channel = engine.define(description).await?;
        engine.emit(&channel, Change::Create(Shapes), Origin { name: "n" }, None).await?;
        engine.batch.seal();
        let topics = engine.batch.messages().map(|message| message.topic.to_owned());
        assert_eq!(topics.collect::<Vec<_>>(), ["after.t.a"]);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn cud_events_carry_the_edited_values() -> Result<(), Box<dyn StdError>> {
        let text = "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
            debezium.transforms=v,n\n\
            debezium.transforms.v.type=io.debezium.transforms.VectorToJsonConverter\n\
            debezium.transforms.n.type=io.debezium.transforms.Neo4jCudConverter\n\
            debezium.transforms.n.output.mode=single\n\
            debezium.transforms.n.table.a.node.labels=A\n\
            debezium.transforms.n.table.a.node.id.properties=v\n";
        let mut engine = Engine::open(&Properties::parse(text)?, "test", leaked()).await?;
        let vector = Schema {
            items: Some(Box::new(Type::Double.into())),
            ..Schema::logical(Type::Array, "io.debezium.data.DoubleVector")
        };
        let row =
            Schema::from(Type::Struct).field("g", Geometry::schema()).field("v", vector.optional());
        let description = Description {
            topic: "t.a",
            database: None,
            table: Some("a"),
            key: None,
            row: row.optional(),
            chunk: None,
        };
        let channel = engine.define(description).await?;
        engine.emit(&channel, Change::Create(Shapes), Origin { name: "n" }, None).await?;
        engine.batch.seal();
        let message = engine.batch.messages().next().ok_or("no message")?;
        let value = serde_json::from_slice::<Value>(message.value.ok_or("no value")?)?;
        let cud = serde_json::from_str::<Value>(value["payload"].as_str().ok_or("no text")?)?;
        assert_eq!(cud["ids"], json!({"v": "vector"}));
        assert_eq!(cud["properties"], json!({}), "{cud}");
        Ok(())
    }

    #[tokio::test]
    async fn field_predicates_after_the_chunk_step_see_the_hypertable()
    -> Result<(), Box<dyn StdError>> {
        let text = "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
            debezium.transforms=b,h,a\n\
            debezium.transforms.b.type=org.apache.kafka.connect.transforms.RegexRouter\n\
            debezium.transforms.b.regex=(.*)\n\
            debezium.transforms.b.replacement=before.$1\n\
            debezium.transforms.b.predicate=p\n\
            debezium.transforms.h.type=io.debezium.connector.postgresql.transforms.timescaledb.TimescaleDb\n\
            debezium.transforms.h.target.topic.prefix=ts\n\
            debezium.transforms.a.type=org.apache.kafka.connect.transforms.RegexRouter\n\
            debezium.transforms.a.regex=(.*)\n\
            debezium.transforms.a.replacement=after.$1\n\
            debezium.transforms.a.predicate=p\n\
            debezium.predicates=p\n\
            debezium.predicates.p.type=io.debezium.transforms.predicates.FieldValueMatches\n\
            debezium.predicates.p.field=source.table\n\
            debezium.predicates.p.pattern=metrics\n";
        let mut engine = Engine::open(&Properties::parse(text)?, "test", leaked()).await?;
        let hypertable = TableName::new("public", "metrics");
        let lines = chunked(&mut engine, Some(Parent { hypertable, aggregate: None })).await?;
        let topics = lines.iter().map(|(topic, ..)| topic.as_str()).collect::<Vec<_>>();
        assert_eq!(
            topics[..3],
            ["after.ts.public.metrics", "after.ts.public.metrics", CHUNK_TOPIC]
        );
        Ok(())
    }

    const CHUNK_TOPIC: &str = "t._timescaledb_internal._hyper_1_2_chunk";

    const CHUNKED: &str = "debezium.source.topic.prefix=t\n\
        debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
        debezium.transforms=c,h\n\
        debezium.transforms.c.type=io.debezium.transforms.ExtractChangedRecordState\n\
        debezium.transforms.c.header.changed.name=changed\n\
        debezium.transforms.h.type=io.debezium.connector.postgresql.transforms.timescaledb.TimescaleDb\n\
        debezium.transforms.h.target.topic.prefix=ts\n\
        debezium.transforms.h.database.hostname=db\n";

    async fn chunked(
        engine: &mut Engine,
        parent: Option<Parent>,
    ) -> Result<Vec<(String, Value, Vec<(String, Value)>)>, Box<dyn StdError>> {
        linked(engine, [Link { transform: 0, from: None, parent }].into()).await
    }

    fn chunk_table(links: Box<[Link]>) -> Description<'static> {
        let name = TableName::new("_timescaledb_internal", "_hyper_1_2_chunk");
        Description {
            topic: "t._timescaledb_internal._hyper_1_2_chunk",
            database: None,
            table: Some("_hyper_1_2_chunk"),
            key: Some(schema()),
            row: schema().optional(),
            chunk: Some(Chunk { name, links }),
        }
    }

    fn metrics() -> Parent {
        Parent { hypertable: TableName::new("public", "metrics"), aggregate: None }
    }

    async fn linked(
        engine: &mut Engine,
        links: Box<[Link]>,
    ) -> Result<Vec<(String, Value, Vec<(String, Value)>)>, Box<dyn StdError>> {
        let description = chunk_table(links);
        let channel = engine.define(description).await?;
        let source = Located { schema: "_timescaledb_internal", table: "_hyper_1_2_chunk" };
        let line = Line("b");
        engine.emit(&channel, Change::Update(Some(line), line), source, None).await?;
        engine.emit(&channel, Change::Delete(line), source, None).await?;
        engine.emit(&channel, Change::Update(Some(Line("a")), line), source, None).await?;
        engine.batch.seal();
        let mut lines = Vec::new();
        for message in engine.batch.messages() {
            let value = message.value.map(serde_json::from_slice::<Value>).transpose()?;
            let mut headers = Vec::new();
            for (name, bytes) in
                message.headers().filter(|(name, _)| !name.starts_with("__debezium."))
            {
                headers.push((
                    name.to_owned(),
                    serde_json::from_slice::<Value>(bytes)?["payload"].take(),
                ));
            }
            lines.push((message.topic.to_owned(), value.unwrap_or_default(), headers));
        }
        engine.batch.clear();
        Ok(lines)
    }

    #[tokio::test]
    async fn chunks_move_to_their_hypertable_or_aggregate() -> Result<(), Box<dyn StdError>> {
        let mut engine = Engine::open(&Properties::parse(CHUNKED)?, "test", leaked()).await?;
        let hypertable = TableName::new("public", "metrics");
        let lines = chunked(&mut engine, Some(Parent { hypertable, aggregate: None })).await?;
        let topics = lines.iter().map(|(topic, ..)| topic.as_str()).collect::<Vec<_>>();
        assert_eq!(topics[..3], ["ts.public.metrics", "ts.public.metrics", CHUNK_TOPIC]);
        assert_eq!(topics[3..], ["ts.public.metrics", CHUNK_TOPIC, CHUNK_TOPIC]);
        let (_, moved, headers) = &lines[5];
        assert_eq!(moved["payload"]["source"], json!({"schema": "public", "table": "metrics"}));
        assert!(headers.iter().all(|(name, _)| name == "changed"));
        let (_, value, headers) = &lines[0];
        assert_eq!(value["payload"]["source"], json!({"schema": "public", "table": "metrics"}));
        assert_eq!(value["schema"]["name"], "t._timescaledb_internal._hyper_1_2_chunk.Envelope");
        let chunk = [
            ("__debezium_timescaledb_chunk_table".to_owned(), json!("_hyper_1_2_chunk")),
            ("__debezium_timescaledb_chunk_schema".to_owned(), json!("_timescaledb_internal")),
        ];
        assert_eq!(headers[1..], chunk);
        assert_eq!(headers[0], ("changed".to_owned(), json!([])));
        assert_eq!(lines[2].1, Value::Null);
        assert_eq!(lines[2].2[1..], chunk);
        let hypertable = TableName::new("_timescaledb_internal", "_materialized_hypertable_3");
        let aggregate = Some(TableName::new("public", "hourly"));
        let lines = chunked(&mut engine, Some(Parent { hypertable, aggregate })).await?;
        let (topic, value, headers) = &lines[1];
        assert_eq!(topic, "ts.public.hourly");
        assert_eq!(value["payload"]["source"], json!({"schema": "public", "table": "hourly"}));
        let names = headers.iter().map(|(name, _)| name.as_str()).collect::<Vec<_>>();
        assert_eq!(
            names[3..],
            ["__debezium_timescaledb_hypertable_table", "__debezium_timescaledb_hypertable_schema"]
        );
        assert_eq!(headers[3].1, json!("_materialized_hypertable_3"));
        Ok(())
    }

    #[tokio::test]
    async fn a_key_change_moves_its_create_half_when_the_delete_half_stayed()
    -> Result<(), Box<dyn StdError>> {
        let text = "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
            debezium.transforms=h\n\
            debezium.transforms.h.type=io.debezium.connector.postgresql.transforms.timescaledb.TimescaleDb\n\
            debezium.transforms.h.target.topic.prefix=ts\n\
            debezium.transforms.h.predicate=k\n\
            debezium.transforms.h.negate=true\n\
            debezium.predicates=k\n\
            debezium.predicates.k.type=org.apache.kafka.connect.transforms.predicates.HasHeaderKey\n\
            debezium.predicates.k.name=__debezium.newkey\n";
        let mut engine = Engine::open(&Properties::parse(text)?, "test", leaked()).await?;
        let hypertable = TableName::new("public", "metrics");
        let lines = chunked(&mut engine, Some(Parent { hypertable, aggregate: None })).await?;
        let topics = lines.iter().map(|(topic, ..)| topic.as_str()).collect::<Vec<_>>();
        assert_eq!(topics[..3], ["ts.public.metrics", "ts.public.metrics", CHUNK_TOPIC]);
        assert_eq!(topics[3..], [CHUNK_TOPIC, CHUNK_TOPIC, "ts.public.metrics"]);
        let (_, created, _) = &lines[5];
        assert_eq!(created["payload"]["source"], json!({"schema": "public", "table": "metrics"}));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_create_half_keeps_the_hypertable_source_the_delete_half_set()
    -> Result<(), Box<dyn StdError>> {
        let text = "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
            debezium.transforms=h\n\
            debezium.transforms.h.type=io.debezium.connector.postgresql.transforms.timescaledb.TimescaleDb\n\
            debezium.transforms.h.target.topic.prefix=ts\n\
            debezium.transforms.h.predicate=k\n\
            debezium.transforms.h.negate=true\n\
            debezium.predicates=k\n\
            debezium.predicates.k.type=org.apache.kafka.connect.transforms.predicates.HasHeaderKey\n\
            debezium.predicates.k.name=__debezium.oldkey\n";
        let mut engine = Engine::open(&Properties::parse(text)?, "test", leaked()).await?;
        let lines = chunked(&mut engine, Some(metrics())).await?;
        let topics = lines.iter().map(|(topic, ..)| topic.as_str()).collect::<Vec<_>>();
        assert_eq!(topics[..3], ["ts.public.metrics", "ts.public.metrics", CHUNK_TOPIC]);
        assert_eq!(topics[3..], ["ts.public.metrics", CHUNK_TOPIC, CHUNK_TOPIC]);
        let (_, created, _) = &lines[5];
        assert_eq!(created["payload"]["source"], json!({"schema": "public", "table": "metrics"}));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_create_half_stays_when_a_later_step_drops_the_moved_delete_half()
    -> Result<(), Box<dyn StdError>> {
        let text = "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
            debezium.transforms=h,o\n\
            debezium.transforms.h.type=io.debezium.connector.postgresql.transforms.timescaledb.TimescaleDb\n\
            debezium.transforms.h.target.topic.prefix=ts\n\
            debezium.transforms.o.type=io.debezium.transforms.outbox.EventRouter\n\
            debezium.transforms.o.predicate=k\n\
            debezium.predicates=k\n\
            debezium.predicates.k.type=org.apache.kafka.connect.transforms.predicates.HasHeaderKey\n\
            debezium.predicates.k.name=__debezium.newkey\n";
        let mut engine = Engine::open(&Properties::parse(text)?, "test", leaked()).await?;
        let lines = chunked(&mut engine, Some(metrics())).await?;
        let topics = lines.iter().map(|(topic, ..)| topic.as_str()).collect::<Vec<_>>();
        assert_eq!(topics, ["ts.public.metrics", "ts.public.metrics", CHUNK_TOPIC, CHUNK_TOPIC]);
        let (_, created, _) = &lines[3];
        assert_eq!(created["payload"]["source"], json!({"schema": "public", "table": "metrics"}));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_tombstone_keeps_the_chunk_headers_of_a_delete_a_later_step_drops()
    -> Result<(), Box<dyn StdError>> {
        let text = "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
            debezium.transforms=h,o\n\
            debezium.transforms.h.type=io.debezium.connector.postgresql.transforms.timescaledb.TimescaleDb\n\
            debezium.transforms.h.target.topic.prefix=ts\n\
            debezium.transforms.o.type=io.debezium.transforms.outbox.EventRouter\n\
            debezium.transforms.o.predicate=k\n\
            debezium.predicates=k\n\
            debezium.predicates.k.type=org.apache.kafka.connect.transforms.predicates.TopicNameMatches\n\
            debezium.predicates.k.pattern=ts\\..*\n";
        let mut engine = Engine::open(&Properties::parse(text)?, "test", leaked()).await?;
        let links = [Link { transform: 0, from: None, parent: Some(metrics()) }];
        let channel = engine.define(chunk_table(links.into())).await?;
        let source = Located { schema: "_timescaledb_internal", table: "_hyper_1_2_chunk" };
        engine.emit(&channel, Change::Delete(Line("b")), source, None).await?;
        engine.batch.seal();
        let messages = engine.batch.messages().collect::<Vec<_>>();
        let [tombstone] = &messages[..] else { return Err("not one message".into()) };
        assert_eq!((tombstone.topic, tombstone.value), (CHUNK_TOPIC, None));
        let names = tombstone.headers().map(|(name, _)| name);
        let names = names.filter(|name| !name.starts_with("__debezium.")).collect::<Vec<_>>();
        let chunk = ["__debezium_timescaledb_chunk_table", "__debezium_timescaledb_chunk_schema"];
        assert_eq!(names, chunk);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn tracing_headers_of_table_events_come_in_step_order() -> Result<(), Box<dyn StdError>> {
        let text = "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
            debezium.transforms=a,h,f\n\
            debezium.transforms.a.type=io.debezium.transforms.tracing.ActivateTracingSpan\n\
            debezium.transforms.h.type=io.debezium.connector.postgresql.transforms.timescaledb.TimescaleDb\n\
            debezium.transforms.h.target.topic.prefix=ts\n\
            debezium.transforms.f.type=org.apache.kafka.connect.transforms.RegexRouter\n\
            debezium.transforms.f.regex=(.*)\n\
            debezium.transforms.f.replacement=seen.$1\n\
            debezium.transforms.f.predicate=p\n\
            debezium.predicates=p\n\
            debezium.predicates.p.type=org.apache.kafka.connect.transforms.predicates.HasHeaderKey\n\
            debezium.predicates.p.name=traceparent\n";
        for traced in [false, true] {
            let mut engine = Engine::open(&Properties::parse(text)?, "test", leaked()).await?;
            let provider = SdkTracerProvider::builder().build();
            engine.tracer = traced.then(|| Tracer::new(&provider));
            let hypertable = TableName::new("public", "metrics");
            let lines = chunked(&mut engine, Some(Parent { hypertable, aggregate: None })).await?;
            let (topic, _, headers) = &lines[0];
            let names = headers.iter().map(|(name, _)| name.as_str()).collect::<Vec<_>>();
            let chunk =
                ["__debezium_timescaledb_chunk_table", "__debezium_timescaledb_chunk_schema"];
            let (tombstone, _, buried) = &lines[2];
            let buried = buried.iter().map(|(name, _)| name.as_str()).collect::<Vec<_>>();
            if traced {
                assert_eq!(topic, "seen.ts.public.metrics");
                assert_eq!(names[..], ["traceparent", chunk[0], chunk[1]]);
                assert_eq!(tombstone, &format!("seen.{CHUNK_TOPIC}"));
                assert_eq!(buried[..], ["traceparent", chunk[0], chunk[1]]);
                assert_eq!(lines[1].2[0], lines[2].2[0]);
            } else {
                assert_eq!(topic, "ts.public.metrics");
                assert_eq!(names[..], chunk);
                assert_eq!(tombstone, CHUNK_TOPIC);
                assert_eq!(buried[..], chunk);
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn unknown_chunks_keep_their_topic_and_source() -> Result<(), Box<dyn StdError>> {
        let mut engine = Engine::open(&Properties::parse(CHUNKED)?, "test", leaked()).await?;
        let lines = chunked(&mut engine, None).await?;
        let (topic, value, headers) = &lines[0];
        assert_eq!(topic, "t._timescaledb_internal._hyper_1_2_chunk");
        let source = json!({"schema": "_timescaledb_internal", "table": "_hyper_1_2_chunk"});
        assert_eq!(value["payload"]["source"], source);
        assert_eq!(headers.len(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn each_timescale_transform_moves_what_it_finds() -> Result<(), Box<dyn StdError>> {
        let text = "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
            debezium.transforms=a,b\n\
            debezium.transforms.a.type=io.debezium.connector.postgresql.transforms.timescaledb.TimescaleDb\n\
            debezium.transforms.a.target.topic.prefix=first\n\
            debezium.transforms.b.type=io.debezium.connector.postgresql.transforms.timescaledb.TimescaleDb\n\
            debezium.transforms.b.target.topic.prefix=second\n";
        let mut engine = Engine::open(&Properties::parse(text)?, "test", leaked()).await?;
        let lost = Link { transform: 0, from: None, parent: None };
        let found = Link { transform: 1, from: None, parent: Some(metrics()) };
        let lines = linked(&mut engine, [lost, found].into()).await?;
        let (topic, value, headers) = &lines[0];
        assert_eq!(topic, "second.public.metrics");
        assert_eq!(value["payload"]["source"], json!({"schema": "public", "table": "metrics"}));
        assert_eq!(headers[0].1, json!("_hyper_1_2_chunk"));
        let hourly = TableName::new("public", "hourly");
        let again = Some(Parent { hypertable: hourly, aggregate: None });
        let first = Link { transform: 0, from: None, parent: Some(metrics()) };
        let chained = Link { transform: 1, from: Some(0), parent: again };
        let lines = linked(&mut engine, [first, chained].into()).await?;
        let (topic, value, headers) = &lines[0];
        assert_eq!(topic, "second.public.hourly");
        assert_eq!(value["payload"]["source"], json!({"schema": "public", "table": "hourly"}));
        let values = headers.iter().map(|(_, value)| value.as_str()).collect::<Vec<_>>();
        let chunks = ["_hyper_1_2_chunk", "_timescaledb_internal", "metrics", "public"];
        assert_eq!(values, chunks.map(Some));
        Ok(())
    }

    #[tokio::test]
    async fn steps_before_the_chunk_step_see_the_chunk() -> Result<(), Box<dyn StdError>> {
        let partition = |order: &str| {
            format!(
                "debezium.source.topic.prefix=t\n\
                debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
                debezium.transforms={order}\n\
                debezium.transforms.h.type=io.debezium.connector.postgresql.transforms.timescaledb.TimescaleDb\n\
                debezium.transforms.p.type=io.debezium.transforms.partitions.PartitionRouting\n\
                debezium.transforms.p.partition.payload.fields=source.table\n\
                debezium.transforms.p.partition.topic.num=1000\n"
            )
        };
        let mut found = Vec::new();
        for order in ["p,h", "h,p"] {
            let mut engine =
                Engine::open(&Properties::parse(&partition(order))?, "test", leaked()).await?;
            let links = [Link { transform: 0, from: None, parent: Some(metrics()) }];
            let channel = engine.define(chunk_table(links.into())).await?;
            let source = Located { schema: "_timescaledb_internal", table: "_hyper_1_2_chunk" };
            engine.emit(&channel, Change::Create(Line("a")), source, None).await?;
            engine.batch.seal();
            let message = engine.batch.messages().next().ok_or("no message")?;
            found.push((message.topic.to_owned(), message.partition));
        }
        let hashed = |table| Ok::<_, std::fmt::Error>(Some((java_hash(table)? & i32::MAX) % 1000));
        let topic = "timescaledb.public.metrics".to_owned();
        assert_eq!(found[0], (topic.as_str().into(), hashed("_hyper_1_2_chunk")?));
        assert_eq!(found[1], (topic, hashed("metrics")?));
        Ok(())
    }

    #[tokio::test]
    async fn chunk_events_use_no_heap_once_known() -> Result<(), Box<dyn StdError>> {
        let mut engine = Engine::open(&Properties::parse(CHUNKED)?, "test", leaked()).await?;
        let description =
            chunk_table([Link { transform: 0, from: None, parent: Some(metrics()) }].into());
        let channel = engine.define(description).await?;
        let source = Located { schema: "_timescaledb_internal", table: "_hyper_1_2_chunk" };
        let line = Line("b");
        engine.emit(&channel, Change::Update(Some(line), line), source, None).await?;
        engine.batch.seal();
        engine.batch.clear();
        let heap = measure(|| {
            let emitted =
                pin!(engine.emit(&channel, Change::Update(Some(line), line), source, None));
            let _ = emitted.poll(&mut Context::from_waker(Waker::noop()));
        });
        assert_eq!((engine.batch.len(), heap.count_total), (1, 0));
        Ok(())
    }

    fn emit(engine: &mut Engine, channel: &Channel, change: Change<Line>) -> u64 {
        let heap = measure(|| {
            let emitted = pin!(engine.emit(channel, change, Origin { name: "n" }, None));
            let _ = emitted.poll(&mut Context::from_waker(Waker::noop()));
        });
        heap.count_total
    }

    fn schema() -> Schema<'static> {
        Schema::logical(Type::Struct, "t.Line")
            .field("id", Schema::from(Type::Int32))
            .field("text", Schema::from(Type::String))
            .field("amount", Schema::from(Type::Bytes).optional())
            .field("at", Schema::from(Type::String))
    }

    async fn enforced_text(steps: &[(&str, &str)]) -> Result<usize, Box<dyn StdError>> {
        let names = steps.iter().map(|(name, _)| *name).collect::<Vec<_>>().join(",");
        let mut text = format!(
            "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
            debezium.transforms={names}\n"
        );
        for (name, options) in steps {
            let step = format!("debezium.transforms.{name}");
            writeln!(text, "{step}.type=io.debezium.transforms.EnforceRecordSize")?;
            writeln!(text, "{step}.min.field.size=100")?;
            for option in options.split(';') {
                writeln!(text, "{step}.{option}")?;
            }
        }
        left_text(&text).await
    }

    async fn left_text(text: &str) -> Result<usize, Box<dyn StdError>> {
        let mut engine = Engine::open(&Properties::parse(text)?, "test", leaked()).await?;
        let description = Description {
            topic: "t.a",
            database: None,
            table: Some("a"),
            key: Some(schema()),
            row: schema().optional(),
            chunk: None,
        };
        let channel = engine.define(description).await?;
        let line = Line("x".repeat(2000).leak());
        engine.emit(&channel, Change::Create(line), Origin { name: "n" }, None).await?;
        engine.batch.seal();
        let message = engine.batch.messages().next().ok_or("no message")?;
        let value = serde_json::from_slice::<Value>(message.value.ok_or("no value")?)?;
        Ok(value["payload"]["after"]["text"].as_str().ok_or("no text")?.len())
    }

    async fn enforced_size(steps: &[(&str, &str)]) -> Result<usize, Box<dyn StdError>> {
        let names = steps.iter().map(|(name, _)| *name).chain(["e"]).collect::<Vec<_>>();
        let mut text = format!(
            "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
            debezium.transforms={}\n\
            debezium.transforms.e.type=io.debezium.transforms.EnforceRecordSize\n\
            debezium.transforms.e.min.field.size=100\n\
            debezium.transforms.e.max.bytes=4000\n",
            names.join(",")
        );
        for (name, options) in steps {
            for option in options.split(';') {
                writeln!(text, "debezium.transforms.{name}.{option}")?;
            }
        }
        Ok(6000 - left_text(&text).await?)
    }

    #[test]
    fn earlier_tracing_headers_count_once_each() {
        let carried = |names: &[&str]| {
            names.iter().map(|name| ((*name).to_owned(), String::new())).collect::<Carried>()
        };
        let traced = [
            (0, carried(&["traceparent"])),
            (1, carried(&["traceparent", "tracestate"])),
            (3, carried(&["other"])),
        ];
        let lifts = Lifts::default();
        assert_eq!(super::traced_headers(&traced, 0, &lifts), 0);
        assert_eq!(super::traced_headers(&traced, 1, &lifts), 1);
        assert_eq!(super::traced_headers(&traced, 2, &lifts), 2);
        assert_eq!(super::traced_headers(&traced, 9, &lifts), 3);
        let moved = Moved { name: "tracestate".into(), step: 2, flat: false };
        let lifts = Lifts { fields: Box::default(), moved: Box::new([moved]) };
        assert_eq!(super::traced_headers(&traced, 2, &lifts), 2);
        assert_eq!(super::traced_headers(&traced, 9, &lifts), 2);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn earlier_steps_count_like_java() -> Result<(), Box<dyn StdError>> {
        let alone = enforced_size(&[]).await?;
        let router = "type=io.debezium.transforms.ByLogicalTableRouter;topic.regex=t.a;topic.replacement=t.b";
        assert_eq!(enforced_size(&[("r", router)]).await? - alone, 8 + 56 + 3);
        let changed = "type=io.debezium.transforms.ExtractChangedRecordState;header.changed.name=c";
        assert_eq!(enforced_size(&[("c", changed)]).await? - alone, 100);
        let lift = |operation| {
            format!(
                "type=io.debezium.transforms.HeaderToValue;headers=c;fields=f;operation={operation}"
            )
        };
        let (moved, copied) = (lift("move"), lift("copy"));
        let steps = [("c", changed), ("h", moved.as_str())];
        assert_eq!(enforced_size(&steps).await? - alone, 8 + 64);
        let steps = [("c", changed), ("h", copied.as_str())];
        assert_eq!(enforced_size(&steps).await? - alone, 100 + 8 + 64);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn each_enforce_step_cuts_what_the_previous_one_left() -> Result<(), Box<dyn StdError>> {
        let left = enforced_text(&[("a", "max.bytes=4000")]).await?;
        assert!(left > 0 && left < 1500, "{left}");
        let size = 2000 - left + 4000;
        let first = format!("max.bytes={};compression.ratio=2", 2 * size - 1000);
        let first = ("a", first.as_str());
        let second = format!("max.bytes={}", size - 1300);
        let second = ("b", second.as_str());
        assert_eq!(enforced_text(&[first]).await?, 1000);
        assert_eq!(enforced_text(&[first, second]).await?, 700);
        assert_eq!(enforced_text(&[first, ("b", "max.bytes=99999")]).await?, 1000);
        assert_eq!(enforced_text(&[second, first]).await?, 700);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn events_use_no_heap_once_the_batch_has_grown() -> Result<(), Box<dyn StdError>> {
        let text = "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n";
        let mut engine = Engine::open(&Properties::parse(text)?, "test", leaked()).await?;
        let description = Description {
            topic: "t.a",
            database: None,
            table: Some("a"),
            key: Some(schema()),
            row: schema().optional(),
            chunk: None,
        };
        let channel = engine.define(description).await?;
        let (old, new) = (Line("old"), Line("new \" text"));
        engine.emit(&channel, Change::Update(Some(old), new), Origin { name: "n" }, None).await?;
        assert_eq!(engine.batch.len(), 3);
        engine.batch.seal();
        engine.batch.clear();
        let heap = emit(&mut engine, &channel, Change::Update(Some(new), new));
        assert_eq!((engine.batch.len(), heap), (1, 0));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn cloudevents_keys_are_null_and_traces_come_from_headers()
    -> Result<(), Box<dyn StdError>> {
        let base = "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
            debezium.format.key=cloudevents\n\
            debezium.format.value=cloudevents\n";
        let description = || Description {
            topic: "t.a",
            database: None,
            table: Some("a"),
            key: Some(schema()),
            row: schema().optional(),
            chunk: None,
        };
        let source = Clouded { connector: "test", name: "n", ts_ms: 1 };
        let mut engine = Engine::open(&Properties::parse(base)?, "test", leaked()).await?;
        let channel = engine.define(description()).await?;
        engine.emit(&channel, Change::Create(Line("x")), source, None).await?;
        engine.batch.seal();
        let message = engine.batch.messages().next().ok_or("no message")?;
        assert!(message.key.is_none());
        let value = serde_json::from_slice::<Value>(message.value.ok_or("no value")?)?;
        assert_eq!(
            (&value["id"], &value["type"]),
            (&json!("name:n"), &json!("io.debezium.connector.test.DataChangeEvent"))
        );
        assert!(value.get("traceparent").is_none());
        let traced =
            format!("{base}debezium.format.value.opentelemetry.tracing.attributes.enable=true\n");
        let mut engine = Engine::open(&Properties::parse(&traced)?, "test", leaked()).await?;
        let channel = engine.define(description()).await?;
        let failed = engine.emit(&channel, Change::Create(Line("x")), source, None).await;
        let error = failed.err().map(|error| error.to_string()).unwrap_or_default();
        assert!(error.contains("traceparent"), "{error}");
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn header_global_cloudevents_without_headers_are_null() -> Result<(), Box<dyn StdError>> {
        let base = "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
            debezium.format.value=cloudevents\n\
            debezium.format.value.metadata.source=header,id:generate,type:generate\n";
        let description = || Description {
            topic: "t.a",
            database: None,
            table: Some("a"),
            key: Some(schema()),
            row: schema().optional(),
            chunk: None,
        };
        let source = Clouded { connector: "test", name: "n", ts_ms: 1 };
        let unwrapped = format!(
            "{base}debezium.transforms=u\n\
            debezium.transforms.u.type=io.debezium.transforms.ExtractNewRecordState\n"
        );
        for text in [base, &unwrapped] {
            let mut engine = Engine::open(&Properties::parse(text)?, "test", leaked()).await?;
            let channel = engine.define(description()).await?;
            engine.emit(&channel, Change::Create(Line("x")), source, None).await?;
            engine.batch.seal();
            let message = engine.batch.messages().next().ok_or("no message")?;
            assert!(message.value.is_none());
        }
        let texted = format!(
            "{unwrapped}debezium.transforms.u.add.headers=name:source,op\n\
            debezium.transforms.u.add.headers.prefix=\n"
        );
        let mut engine = Engine::open(&Properties::parse(&texted)?, "test", leaked()).await?;
        let channel = engine.define(description()).await?;
        let failed = engine.emit(&channel, Change::Create(Line("x")), source, None).await;
        let error = failed.err().map(|error| error.to_string()).unwrap_or_default();
        let cast = "class java.lang.String cannot be cast to class org.apache.kafka.connect.data.Struct (java.lang.String is in module java.base of loader 'bootstrap'; org.apache.kafka.connect.data.Struct is in unnamed module of loader 'app')";
        assert_eq!(error, cast);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn cloudevents_follow_the_changed_record() -> Result<(), Box<dyn StdError>> {
        let base = "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
            debezium.format.value=cloudevents\n";
        let description = || Description {
            topic: "t.a",
            database: None,
            table: Some("a"),
            key: Some(schema()),
            row: schema().optional(),
            chunk: None,
        };
        let source = Clouded { connector: "test", name: "n", ts_ms: 1 };
        let zoned = format!(
            "{base}debezium.transforms=z\n\
            debezium.transforms.z.type=io.debezium.transforms.TimezoneConverter\n\
            debezium.transforms.z.converted.timezone=+05:30\n\
            debezium.transforms.z.include.list=topic:t.a:source.ts_ms\n"
        );
        let mut engine = Engine::open(&Properties::parse(&zoned)?, "test", leaked()).await?;
        let channel = engine.define(description()).await?;
        engine.emit(&channel, Change::Create(Line("x")), source, None).await?;
        engine.batch.seal();
        let message = engine.batch.messages().next().ok_or("no message")?;
        let value = serde_json::from_slice::<Value>(message.value.ok_or("no value")?)?;
        assert_eq!(
            (&value["time"], &value["iodebeziumtsms"]),
            (&json!("1970-01-01T05:30:00.001Z"), &json!("19800001"))
        );
        let cud = "debezium.transforms=n\n\
            debezium.transforms.n.type=io.debezium.transforms.Neo4jCudConverter\n\
            debezium.transforms.n.table.a.node.labels=A\n\
            debezium.transforms.n.table.a.node.id.properties=text\n";
        let headed = "debezium.format.value.metadata.source=header,id:generate,type:generate\n";
        let mut engine =
            Engine::open(&Properties::parse(&format!("{base}{cud}"))?, "test", leaked()).await?;
        let channel = engine.define(description()).await?;
        let failed = engine.emit(&channel, Change::Create(Line("x")), source, None).await;
        let error = failed.err().map(|error| error.to_string()).unwrap_or_default();
        assert!(error.contains(r#"because "schemaName" is null"#), "{error}");
        let text = format!("{base}{headed}{cud}");
        let mut engine = Engine::open(&Properties::parse(&text)?, "test", leaked()).await?;
        let channel = engine.define(description()).await?;
        engine.emit(&channel, Change::Create(Line("x")), source, None).await?;
        engine.batch.seal();
        let message = engine.batch.messages().next().ok_or("no message")?;
        assert!(message.value.is_none());
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn avro_cloudevents_are_decoded_as_utf8_text() -> Result<(), Box<dyn StdError>> {
        use std::io::{BufRead, BufReader, Read, Write as _};

        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        let url = format!("http://{}", listener.local_addr()?);
        let server = std::thread::spawn(move || {
            for id in [1, 2] {
                let (stream, _) = listener.accept()?;
                let mut reader = BufReader::new(stream);
                let mut length = 0;
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line)?;
                    let lower = line.to_ascii_lowercase();
                    if let Some(value) = lower.strip_prefix("content-length:") {
                        length = value.trim().parse().unwrap_or_default();
                    }
                    if line == "\r\n" {
                        break;
                    }
                }
                reader.read_exact(&mut vec![0; length])?;
                let reply = format!("{{\"id\":{id}}}");
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{reply}",
                    reply.len()
                );
                reader.get_mut().write_all(response.as_bytes())?;
            }
            Ok::<_, std::io::Error>(())
        });
        let text = format!(
            "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
            debezium.format.value=cloudevents\n\
            debezium.format.value.serializer.type=avro\n\
            debezium.format.value.data.serializer.type=avro\n\
            debezium.format.value.avro.schema.registry.url={url}\n"
        );
        let mut engine = Engine::open(&Properties::parse(&text)?, "test", leaked()).await?;
        let description = Description {
            topic: "t.a",
            database: None,
            table: Some("a"),
            key: Some(schema()),
            row: schema().optional(),
            chunk: None,
        };
        let channel = engine.define(description).await?;
        let source = Clouded { connector: "test", name: "n", ts_ms: 1 };
        engine.emit(&channel, Change::Create(Line("x")), source, None).await?;
        server.join().map_err(|_| "server panicked")??;
        engine.batch.seal();
        let message = engine.batch.messages().next().ok_or("no message")?;
        let value = str::from_utf8(message.value.ok_or("no value")?)?;
        assert!(value.starts_with("\0\0\0\0\u{2}"), "{value:?}");
        assert!(value.contains('\u{fffd}'), "{value:?}");
        assert!(value.contains("/debezium/test/n"), "{value:?}");
        Ok(())
    }

    #[test]
    fn header_global_cloudevents_read_source_and_op_from_headers() -> Result<(), Box<dyn StdError>>
    {
        use rivule_core::Operation;
        use rivule_format::{CloudCodec, CloudData, CloudMetadata, CloudOrigin};

        use crate::cloud::{Body, Clouded as Cloud, Event as Clouding};
        use crate::context::Stamp;
        use crate::edit::Edits;
        use crate::lift::Lifts;
        use crate::view::{Event, Extra};

        const SOURCE: &[u8] = br#"{"schema":{"type":"struct","fields":[{"type":"string","optional":false,"field":"connector"},{"type":"string","optional":false,"field":"name"},{"type":"string","optional":false,"field":"db"},{"type":"int64","optional":false,"field":"ts_ms"},{"type":"int32","optional":true,"field":"step"}]},"payload":{"connector":"test","name":"h","db":"d","ts_ms":12,"step":3}}"#;
        const OP: &[u8] = br#"{"schema":{"type":"string","optional":false},"payload":"u"}"#;
        const TRANSACTION: &[u8] = br#"{"schema":{"type":"struct","fields":[{"type":"string","optional":false,"field":"id"},{"type":"int64","optional":false,"field":"total_order"},{"type":"int64","optional":false,"field":"data_collection_order"}],"optional":true},"payload":{"id":"7:1","total_order":2,"data_collection_order":1}}"#;
        let metadata = CloudMetadata {
            global: CloudOrigin::Header,
            id: CloudOrigin::Generate,
            kind: CloudOrigin::Generate,
            trace: None,
            name: CloudOrigin::Generate,
        };
        let codec = CloudCodec {
            event: rivule_format::Codec::Json(rivule_core::JsonOptions::KAFKA),
            data: CloudData::Json,
            content_type: "application/json",
            data_schema: None,
            metadata,
        };
        let cloud = Cloud::new::<Clouded<'static>>(codec, true, false);
        let record = Event::<Line> {
            op: Operation::Create,
            key: None,
            moved: None,
            before: None,
            after: Some(Line("x")),
        };
        let stamp = Stamp::now(Clouded { connector: "test", name: "n", ts_ms: 1 }, record.op);
        let (edits, lifts) = (Edits::default(), Lifts::default());
        let extra = Extra { skip: &[], edits: &edits, lifts: &lifts, cuts: &[], stored: false };
        let headers = [("source", SOURCE), ("op", OP), ("transaction", TRANSACTION)];
        let header =
            |name: &str| headers.iter().find(|(key, _)| *key == name).map(|(_, value)| *value);
        let (mut scratch, mut written) = (Vec::with_capacity(4096), Vec::with_capacity(4096));
        let write = |scratch: &mut Vec<u8>, written: &mut Vec<u8>| {
            scratch.clear();
            written.clear();
            let found = cloud.found(header, scratch)?.ok_or("no event")?;
            let meta = &found.meta(scratch, &cloud, None)?;
            let body = Body { event: &record, unwrap: None, stamp: &stamp, extra };
            let event = Clouding { cloud: &cloud, body, form: Form::TEXT, encoded: &[], meta };
            serde_json::to_writer(written, &event)?;
            Ok::<_, Box<dyn StdError>>(())
        };
        write(&mut scratch, &mut written)?;
        let value = serde_json::from_slice::<Value>(&written)?;
        let expected = json!({
            "id": "name:h",
            "source": "/debezium/test/h",
            "type": "io.debezium.connector.test.DataChangeEvent",
            "time": "1970-01-01T00:00:00.012Z",
            "iodebeziumop": "u",
            "iodebeziumconnector": "test",
            "iodebeziumname": "h",
            "iodebeziumtsms": "12",
            "iodebeziumstep": 3,
            "iodebeziumtxid": "7:1",
            "iodebeziumtxtotalorder": "2",
            "iodebeziumtxdatacollectionorder": "1",
        });
        for (key, expected) in expected.as_object().ok_or("not an object")? {
            assert_eq!(&value[key], expected, "{key}");
        }
        let data = &value["data"];
        assert_eq!((&data["op"], &data["after"]["text"]), (&json!("c"), &json!("x")));
        assert_eq!(&data["source"]["name"], &json!("n"));
        let mut failure = None;
        let heap = measure(|| failure = write(&mut scratch, &mut written).err());
        assert!(failure.is_none());
        assert_eq!(heap.count_total, 0);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn routed_and_trimmed_events_use_no_heap_once_known() -> Result<(), Box<dyn StdError>> {
        let text = "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
            debezium.transforms=c,p,u\n\
            debezium.transforms.c.type=io.debezium.transforms.ExtractChangedRecordState\n\
            debezium.transforms.c.header.unchanged.name=Same\n\
            debezium.transforms.u.type=io.debezium.transforms.ExtractNewRecordState\n\
            debezium.transforms.u.route.by.field=text\n\
            debezium.transforms.u.drop.fields.header.name=Same\n\
            debezium.transforms.u.drop.fields.keep.schema.compatible=false\n\
            debezium.transforms.p.type=io.debezium.transforms.partitions.PartitionRouting\n\
            debezium.transforms.p.partition.payload.fields=key.text\n\
            debezium.transforms.p.partition.topic.num=3\n";
        let mut engine = Engine::open(&Properties::parse(text)?, "test", leaked()).await?;
        let description = Description {
            topic: "t.a",
            database: None,
            table: Some("a"),
            key: Some(schema()),
            row: schema(),
            chunk: None,
        };
        let channel = engine.define(description).await?;
        let row = Line("route");
        engine.emit(&channel, Change::Update(Some(row), row), Origin { name: "n" }, None).await?;
        engine.batch.seal();
        let message = engine.batch.messages().next().ok_or("no message")?;
        assert_eq!((message.topic, message.partition), ("route", Some(108_704_329 % 3)));
        engine.batch.clear();
        let heap = emit(&mut engine, &channel, Change::Update(Some(row), row));
        assert_eq!((engine.batch.len(), heap), (1, 0));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn routing_by_the_deleted_field_takes_its_text() -> Result<(), Box<dyn StdError>> {
        let text = "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
            debezium.transforms=u\n\
            debezium.transforms.u.type=io.debezium.transforms.ExtractNewRecordState\n\
            debezium.transforms.u.delete.tombstone.handling.mode=rewrite\n\
            debezium.transforms.u.route.by.field=__deleted\n";
        let mut engine = Engine::open(&Properties::parse(text)?, "test", leaked()).await?;
        let description = Description {
            topic: "t.a",
            database: None,
            table: Some("a"),
            key: Some(schema()),
            row: schema(),
            chunk: None,
        };
        let channel = engine.define(description).await?;
        let row = Line("route");
        engine.emit(&channel, Change::Update(Some(row), row), Origin { name: "n" }, None).await?;
        engine.batch.seal();
        assert_eq!(engine.batch.messages().next().ok_or("no message")?.topic, "false");
        let deleted = engine.emit(&channel, Change::Delete(row), Origin { name: "n" }, None).await;
        let unknown = "__deleted is not a valid field name";
        assert!(matches!(deleted, Err(Error::RouteField(text)) if &*text == unknown));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn routing_by_a_missing_field_fails_as_java() -> Result<(), Box<dyn StdError>> {
        let text = "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
            debezium.transforms=u\n\
            debezium.transforms.u.type=io.debezium.transforms.ExtractNewRecordState\n\
            debezium.transforms.u.route.by.field=__deleted\n";
        let mut engine = Engine::open(&Properties::parse(text)?, "test", leaked()).await?;
        let description = Description {
            topic: "t.a",
            database: None,
            table: Some("a"),
            key: Some(schema()),
            row: schema(),
            chunk: None,
        };
        let channel = engine.define(description).await?;
        let row = Line("route");
        let (origin, unknown) = (Origin { name: "n" }, "__deleted is not a valid field name");
        for change in [Change::Update(Some(row), row), Change::Delete(row)] {
            let routed = engine.emit(&channel, change, origin, None).await;
            assert!(matches!(routed, Err(Error::RouteField(text)) if &*text == unknown));
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn routing_by_a_long_text_keeps_it_whole() -> Result<(), Box<dyn StdError>> {
        let text = "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
            debezium.transforms=u\n\
            debezium.transforms.u.type=io.debezium.transforms.ExtractNewRecordState\n\
            debezium.transforms.u.route.by.field=text\n";
        let mut engine = Engine::open(&Properties::parse(text)?, "test", leaked()).await?;
        let description = Description {
            topic: "t.a",
            database: None,
            table: Some("a"),
            key: Some(schema()),
            row: schema(),
            chunk: None,
        };
        let channel = engine.define(description).await?;
        let long: &'static str = "r".repeat(1500).leak();
        let row = Line(long);
        engine.emit(&channel, Change::Update(Some(row), row), Origin { name: "n" }, None).await?;
        engine.batch.seal();
        assert_eq!(engine.batch.messages().next().ok_or("no message")?.topic, long);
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
        let mut engine = Engine::open(&Properties::parse(text)?, "test", leaked()).await?;
        let table = Description {
            topic: "t.a",
            database: None,
            table: Some("a"),
            key: Some(schema()),
            row: schema(),
            chunk: None,
        };
        let channel = engine.define(table).await?;
        let row = Line(r#"{"a":[1,null],"b":null}"#);
        engine.emit(&channel, Change::Create(row), Origin { name: "n" }, None).await?;
        engine.batch.seal();
        let message = engine.batch.messages().next().ok_or("no message")?;
        assert_eq!(message.topic, r#"outbox.event.{"a":[1,null],"b":null}"#);
        let value = str::from_utf8(message.value.ok_or("no value")?)?;
        assert!(value.ends_with(r#""payload":{"a":[1,null]}}"#), "{value}");
        engine.batch.clear();
        let heap = emit(&mut engine, &channel, Change::Create(row));
        assert_eq!((engine.batch.len(), heap), (1, 0));
        engine.emit(&channel, Change::Delete(row), Origin { name: "n" }, None).await?;
        engine.emit(&channel, Change::Update(Some(row), row), Origin { name: "n" }, None).await?;
        assert_eq!(engine.batch.len(), 1);
        let truncated = engine.emit(&channel, Change::<Line>::Truncate, Origin { name: "n" }, None);
        assert!(matches!(truncated.await, Err(Error::OutboxTruncate)));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn outbox_tables_missing_columns_fail_only_on_creates() -> Result<(), Box<dyn StdError>> {
        let text = "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
            debezium.transforms=o\n\
            debezium.transforms.o.type=io.debezium.transforms.outbox.EventRouter\n\
            debezium.transforms.o.table.op.invalid.behavior=fatal\n";
        let mut engine = Engine::open(&Properties::parse(text)?, "test", leaked()).await?;
        let table = Description {
            topic: "t.a",
            database: None,
            table: Some("a"),
            key: Some(schema()),
            row: schema(),
            chunk: None,
        };
        let channel = engine.define(table).await?;
        let row = Line("x");
        let updated =
            engine.emit(&channel, Change::Update(Some(row), row), Origin { name: "n" }, None);
        assert!(matches!(updated.await, Err(Error::OutboxUpdate)));
        engine.emit(&channel, Change::Delete(row), Origin { name: "n" }, None).await?;
        let created = engine.emit(&channel, Change::Create(row), Origin { name: "n" }, None);
        assert!(
            matches!(created.await, Err(Error::OutboxColumn(text)) if &*text == "Unable to find payload field payload in event")
        );
        assert_eq!(engine.batch.len(), 0);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn outbox_null_timestamps_of_any_type_fall_back() -> Result<(), Box<dyn StdError>> {
        let text = "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
            debezium.transforms=o\n\
            debezium.transforms.o.type=io.debezium.transforms.outbox.EventRouter\n\
            debezium.transforms.o.table.field.event.id=text\n\
            debezium.transforms.o.table.field.event.key=text\n\
            debezium.transforms.o.table.field.event.payload=text\n\
            debezium.transforms.o.route.by.field=text\n\
            debezium.transforms.o.table.field.event.timestamp=stamp\n";
        for (stamp, expected) in [
            (
                Schema::from(Type::Int64),
                "Unsupported field type INT64 (without logical schema name) for event timestamp",
            ),
            (
                Schema::logical(Type::Int64, "io.debezium.time.Date"),
                "Unsupported field type io.debezium.time.Date for event timestamp",
            ),
            (
                Schema::logical(Type::Int64, "org.apache.kafka.connect.data.Timestamp"),
                "class java.util.Date cannot be cast to class java.lang.Long (java.util.Date and java.lang.Long are in module java.base of loader 'bootstrap')",
            ),
        ] {
            let mut engine = Engine::open(&Properties::parse(text)?, "test", leaked()).await?;
            let row = Schema::logical(Type::Struct, "t.Timed")
                .field("text", Schema::from(Type::String))
                .field("stamp", stamp.optional());
            let table = Description {
                topic: "t.a",
                database: None,
                table: Some("a"),
                key: Some(
                    Schema::logical(Type::Struct, "t.Key")
                        .field("text", Schema::from(Type::String)),
                ),
                row,
                chunk: None,
            };
            let channel = engine.define(table).await?;
            let origin = Origin { name: "n" };
            engine.emit(&channel, Change::Create(Timed(Scalar::Null)), origin, None).await?;
            assert_eq!(engine.batch.len(), 1);
            let created =
                engine.emit(&channel, Change::Create(Timed(Scalar::Int(5))), origin, None);
            match created.await {
                Err(Error::OutboxColumn(text)) => assert_eq!(&*text, expected),
                other => return Err(format!("{expected}: {:?}", other.err()).into()),
            }
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn outbox_columns_are_checked_in_java_order() -> Result<(), Box<dyn StdError>> {
        let base = "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
            debezium.transforms=o\n\
            debezium.transforms.o.type=io.debezium.transforms.outbox.EventRouter\n\
            debezium.transforms.o.table.field.event.payload=text\n\
            debezium.transforms.o.table.field.event.key=at\n";
        for (more, expected) in [
            (
                "debezium.transforms.o.table.field.event.timestamp=x\n\
                debezium.transforms.o.table.field.event.id=y\n",
                "Unable to find timestamp field x in event",
            ),
            (
                "debezium.transforms.o.table.field.event.timestamp=text\n",
                "Field 'text' is not of type INT64",
            ),
            ("debezium.transforms.o.table.field.event.id=y\n", "y is not a valid field name"),
            (
                "debezium.transforms.o.route.by.field=id\n\
                debezium.transforms.o.table.fields.additional.placement=z:envelope\n",
                "Field 'id' is not of type STRING",
            ),
            (
                "debezium.transforms.o.route.by.field=text\n\
                debezium.transforms.o.table.fields.additional.placement=w:header,z:envelope\n\
                debezium.transforms.o.table.field.event.key=v\n",
                "Unable to find field z in event",
            ),
            (
                "debezium.transforms.o.route.by.field=text\n\
                debezium.transforms.o.table.fields.additional.placement=w:header\n\
                debezium.transforms.o.table.field.event.key=v\n",
                "w is not a valid field name",
            ),
            (
                "debezium.transforms.o.route.by.field=text\n\
                debezium.transforms.o.table.field.event.key=v\n",
                "v is not a valid field name",
            ),
            (
                "debezium.transforms.o.route.by.field=id\n\
                debezium.transforms.o.table.fields.additional.placement=w:header\n",
                "w is not a valid field name",
            ),
            ("debezium.transforms.o.route.by.field=id\n", "Field 'id' is not of type STRING"),
        ] {
            let text = format!("{base}{more}");
            let mut engine = Engine::open(&Properties::parse(&text)?, "test", leaked()).await?;
            let table = Description {
                topic: "t.a",
                database: None,
                table: Some("a"),
                key: Some(schema()),
                row: schema(),
                chunk: None,
            };
            let channel = engine.define(table).await?;
            let created =
                engine.emit(&channel, Change::Create(Line("x")), Origin { name: "n" }, None);
            match created.await {
                Err(Error::OutboxColumn(text)) => assert_eq!(&*text, expected),
                other => return Err(format!("{expected}: {:?}", other.err()).into()),
            }
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn outbox_events_carry_the_empty_lists_of_an_earlier_change_step()
    -> Result<(), Box<dyn StdError>> {
        let text = "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
            debezium.transforms=c,o,f\n\
            debezium.transforms.c.type=io.debezium.transforms.ExtractChangedRecordState\n\
            debezium.transforms.c.header.changed.name=changed\n\
            debezium.transforms.c.header.unchanged.name=same\n\
            debezium.transforms.o.type=io.debezium.transforms.outbox.EventRouter\n\
            debezium.transforms.o.route.by.field=text\n\
            debezium.transforms.o.table.field.event.key=at\n\
            debezium.transforms.o.table.field.event.payload=text\n\
            debezium.transforms.f.type=org.apache.kafka.connect.transforms.RegexRouter\n\
            debezium.transforms.f.regex=(.*)\n\
            debezium.transforms.f.replacement=seen\n\
            debezium.transforms.f.predicate=p\n\
            debezium.predicates=p\n\
            debezium.predicates.p.type=org.apache.kafka.connect.transforms.predicates.HasHeaderKey\n\
            debezium.predicates.p.name=same\n";
        let mut engine = Engine::open(&Properties::parse(text)?, "test", leaked()).await?;
        let table = Description {
            topic: "t.a",
            database: None,
            table: Some("a"),
            key: Some(schema()),
            row: schema(),
            chunk: None,
        };
        let channel = engine.define(table).await?;
        engine.emit(&channel, Change::Create(Line("r")), Origin { name: "n" }, None).await?;
        engine.batch.seal();
        let message = engine.batch.messages().next().ok_or("no message")?;
        assert_eq!(message.topic, "seen");
        let headers = message.headers().filter(|(name, _)| !name.starts_with("__debezium."));
        let mut seen = Vec::new();
        for (name, bytes) in headers {
            seen.push((name.to_owned(), serde_json::from_slice::<Value>(bytes)?["payload"].take()));
        }
        let names = seen.iter().map(|(name, _)| name.as_str()).collect::<Vec<_>>();
        assert_eq!(names, ["changed", "same", "id"]);
        assert_eq!((&seen[0].1, &seen[1].1), (&json!([]), &json!([])));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn header_predicates_after_the_router_see_the_tracing_headers()
    -> Result<(), Box<dyn StdError>> {
        let text = "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
            debezium.transforms=o,f,b\n\
            debezium.transforms.o.type=io.debezium.transforms.outbox.EventRouter\n\
            debezium.transforms.o.route.by.field=text\n\
            debezium.transforms.o.table.field.event.key=at\n\
            debezium.transforms.o.table.field.event.payload=text\n\
            debezium.transforms.o.tracing.with.context.field.only=false\n\
            debezium.transforms.f.type=org.apache.kafka.connect.transforms.RegexRouter\n\
            debezium.transforms.f.regex=(.*)\n\
            debezium.transforms.f.replacement=seen\n\
            debezium.transforms.f.predicate=p\n\
            debezium.transforms.b.type=org.apache.kafka.connect.transforms.RegexRouter\n\
            debezium.transforms.b.regex=(.*)\n\
            debezium.transforms.b.replacement=baggage\n\
            debezium.transforms.b.predicate=b\n\
            debezium.predicates=p,b\n\
            debezium.predicates.p.type=org.apache.kafka.connect.transforms.predicates.HasHeaderKey\n\
            debezium.predicates.p.name=traceparent\n\
            debezium.predicates.b.type=org.apache.kafka.connect.transforms.predicates.HasHeaderKey\n\
            debezium.predicates.b.name=baggage\n";
        for traced in [false, true] {
            let mut engine = Engine::open(&Properties::parse(text)?, "test", leaked()).await?;
            let provider = SdkTracerProvider::builder().build();
            engine.tracer = traced.then(|| Tracer::new(&provider));
            let table = Description {
                topic: "t.a",
                database: None,
                table: Some("a"),
                key: Some(schema()),
                row: schema(),
                chunk: None,
            };
            let channel = engine.define(table).await?;
            engine.emit(&channel, Change::Create(Line("r")), Origin { name: "n" }, None).await?;
            engine.batch.seal();
            let message = engine.batch.messages().next().ok_or("no message")?;
            assert_eq!(message.topic, if traced { "seen" } else { "outbox.event.r" });
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn outbox_truncates_are_traced_before_they_fail() -> Result<(), Box<dyn StdError>> {
        let text = "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
            debezium.transforms=o\n\
            debezium.transforms.o.type=io.debezium.transforms.outbox.EventRouter\n\
            debezium.transforms.o.tracing.with.context.field.only=false\n";
        let mut engine = Engine::open(&Properties::parse(text)?, "test", leaked()).await?;
        let ended: &'static AtomicUsize = Box::leak(Box::default());
        let provider = SdkTracerProvider::builder().with_span_processor(Ended(ended)).build();
        engine.tracer = Some(Tracer::new(&provider));
        let table = Description {
            topic: "t.a",
            database: None,
            table: Some("a"),
            key: Some(schema()),
            row: schema(),
            chunk: None,
        };
        let channel = engine.define(table).await?;
        let truncated = engine.emit(&channel, Change::<Line>::Truncate, Origin { name: "n" }, None);
        assert!(matches!(truncated.await, Err(Error::OutboxTruncate)));
        assert_eq!(ended.load(Ordering::Relaxed), 2);
        Ok(())
    }

    #[derive(Debug)]
    struct Ended(&'static AtomicUsize);

    impl opentelemetry_sdk::trace::SpanProcessor for Ended {
        fn on_start(&self, _: &mut opentelemetry_sdk::trace::Span, _: &opentelemetry::Context) {}

        fn on_end(&self, _: opentelemetry_sdk::trace::SpanData) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }

        fn force_flush(&self) -> opentelemetry_sdk::error::OTelSdkResult {
            Ok(())
        }

        fn shutdown_with_timeout(
            &self,
            _: std::time::Duration,
        ) -> opentelemetry_sdk::error::OTelSdkResult {
            Ok(())
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn header_predicates_see_an_outbox_header_named_like_a_tracing_header()
    -> Result<(), Box<dyn StdError>> {
        let text = "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
            debezium.transforms=o,f\n\
            debezium.transforms.o.type=io.debezium.transforms.outbox.EventRouter\n\
            debezium.transforms.o.route.by.field=text\n\
            debezium.transforms.o.table.field.event.key=at\n\
            debezium.transforms.o.table.field.event.payload=text\n\
            debezium.transforms.o.table.fields.additional.placement=text:header:traceparent\n\
            debezium.transforms.f.type=org.apache.kafka.connect.transforms.RegexRouter\n\
            debezium.transforms.f.regex=(.*)\n\
            debezium.transforms.f.replacement=seen\n\
            debezium.transforms.f.predicate=p\n\
            debezium.predicates=p\n\
            debezium.predicates.p.type=org.apache.kafka.connect.transforms.predicates.HasHeaderKey\n\
            debezium.predicates.p.name=traceparent\n";
        for traced in [false, true] {
            let mut engine = Engine::open(&Properties::parse(text)?, "test", leaked()).await?;
            let provider = SdkTracerProvider::builder().build();
            engine.tracer = traced.then(|| Tracer::new(&provider));
            let table = Description {
                topic: "t.a",
                database: None,
                table: Some("a"),
                key: Some(schema()),
                row: schema(),
                chunk: None,
            };
            let channel = engine.define(table).await?;
            engine.emit(&channel, Change::Create(Line("r")), Origin { name: "n" }, None).await?;
            engine.batch.seal();
            let message = engine.batch.messages().next().ok_or("no message")?;
            assert_eq!(message.topic, "seen");
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn outbox_envelopes_keep_the_name_of_the_first_route() -> Result<(), Box<dyn StdError>> {
        let text = "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
            debezium.transforms=o\n\
            debezium.transforms.o.type=io.debezium.transforms.outbox.EventRouter\n\
            debezium.transforms.o.route.by.field=text\n\
            debezium.transforms.o.table.field.event.key=at\n\
            debezium.transforms.o.table.field.event.payload=text\n\
            debezium.transforms.o.table.field.event.schema.version=id\n\
            debezium.transforms.o.table.fields.additional.placement=at:envelope\n\
            debezium.transforms.o.table.expand.json.payload=true\n";
        let mut engine = Engine::open(&Properties::parse(text)?, "test", leaked()).await?;
        let table = Description {
            topic: "t.a",
            database: None,
            table: Some("a"),
            key: Some(schema()),
            row: Schema::logical(Type::Struct, "t.a.Value")
                .field("id", Schema::from(Type::Int32).optional())
                .field("text", Schema::from(Type::String))
                .field("at", Schema::from(Type::String)),
            chunk: None,
        };
        let channel = engine.define(table).await?;
        for text in ["1", "2"] {
            engine.emit(&channel, Change::Create(Line(text)), Origin { name: "n" }, None).await?;
        }
        engine.batch.seal();
        let names = engine.batch.messages().map(|message| {
            let value = message.value.map(String::from_utf8_lossy).unwrap_or_default();
            value.contains(r#""name":"t.a.1.Value""#)
        });
        assert_eq!(names.collect::<Vec<_>>(), [true, true]);
        let other = engine.emit(&channel, Change::Create(Line("{}")), Origin { name: "n" }, None);
        assert!(matches!(other.await, Err(Error::OutboxVersion(None))));
        Ok(())
    }

    fn outbox_row(text: Schema<'static>, at: Option<Schema<'static>>) -> Schema<'static> {
        let row = Schema::logical(Type::Struct, "t.a.Value")
            .field("id", Schema::from(Type::String))
            .field("text", text)
            .field("v", Schema::from(Type::Int32).optional());
        match at {
            Some(at) => row.field("at", at),
            None => row,
        }
    }

    async fn outbox_tables(
        options: &str,
        [(a, at_a), (b, at_b)]: [(Schema<'static>, Schema<'static>); 2],
    ) -> Result<Result<bool, Error>, Box<dyn StdError>> {
        outbox_rows(options, [outbox_row(a, Some(at_a)), outbox_row(b, Some(at_b))]).await
    }

    async fn outbox_rows(
        options: &str,
        rows: [Schema<'static>; 2],
    ) -> Result<Result<bool, Error>, Box<dyn StdError>> {
        let text = format!(
            "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
            debezium.transforms=o\n\
            debezium.transforms.o.type=io.debezium.transforms.outbox.EventRouter\n\
            debezium.transforms.o.route.by.field=id\n\
            debezium.transforms.o.table.field.event.key=id\n\
            debezium.transforms.o.table.field.event.payload=text\n\
            debezium.transforms.o.table.fields.additional.placement=at:envelope\n{options}"
        );
        let mut engine = Engine::open(&Properties::parse(&text)?, "test", leaked()).await?;
        let mut outcome = Ok(false);
        for (name, row) in ["a", "b"].into_iter().zip(rows) {
            let table = Description {
                topic: "t.a",
                database: None,
                table: Some(name),
                key: Some(schema()),
                row,
                chunk: None,
            };
            let channel = engine.define(table).await?;
            outcome =
                engine.emit(&channel, Change::Create(Line("1")), Origin { name: "n" }, None).await;
        }
        Ok(outcome)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn outbox_fields_missing_from_one_table_are_checked_by_name_like_java()
    -> Result<(), Box<dyn StdError>> {
        let ignore = "debezium.transforms.o.table.field.additional.missing=ignore\n";
        let string = || Schema::from(Type::String);
        let rows = |first, second| [outbox_row(string(), first), outbox_row(string(), second)];
        let text = |outcome: Result<bool, Error>| outcome.err().map(|error| error.to_string());
        let later = outbox_rows(ignore, rows(None, Some(string().optional())));
        assert_eq!(text(later.await?).as_deref(), Some("at is not a valid field name"));
        let required = outbox_rows(ignore, rows(Some(string()), None));
        assert_eq!(
            text(required.await?).as_deref(),
            Some(
                "Conversion error: null value for field that is required and has no default value"
            )
        );
        let defaulted = Schema { default: serde_json::value::to_raw_value("x").ok(), ..string() };
        assert!(outbox_rows(ignore, rows(Some(defaulted), None)).await?.is_ok());
        let optional = outbox_rows(ignore, rows(Some(string().optional()), None));
        assert!(optional.await?.is_ok());
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn outbox_versions_check_values_against_the_first_schema_as_java()
    -> Result<(), Box<dyn StdError>> {
        let version = "debezium.transforms.o.table.field.event.schema.version=v\n";
        let string = || Schema::from(Type::String);
        let decimal = || Schema::logical(Type::Bytes, "org.apache.kafka.connect.data.Decimal");
        let bytes =
            outbox_tables(version, [(string(), string()), (Schema::from(Type::Bytes), string())]);
        assert!(matches!(bytes.await?, Err(Error::OutboxVersion(None))));
        let optional =
            outbox_tables(version, [(string(), string()), (string().optional(), string())]);
        assert!(optional.await?.is_ok());
        let json = Schema::logical(Type::String, "io.debezium.data.Json");
        assert!(outbox_tables(version, [(string(), string()), (json, string())]).await?.is_ok());
        let at = outbox_tables(version, [(string(), string()), (string(), decimal())]);
        assert!(matches!(at.await?, Err(Error::OutboxVersion(None))));
        let date = Schema::logical(Type::Int32, "org.apache.kafka.connect.data.Date");
        let time = Schema::logical(Type::Int32, "org.apache.kafka.connect.data.Time");
        assert!(outbox_tables(version, [(string(), date), (string(), time)]).await?.is_ok());
        let date = Schema::logical(Type::Int32, "org.apache.kafka.connect.data.Date");
        let stamp = Schema::logical(Type::Int64, "org.apache.kafka.connect.data.Timestamp");
        assert!(outbox_tables(version, [(string(), date), (string(), stamp)]).await?.is_ok());
        let plain = Schema::from(Type::Int32);
        let date = Schema::logical(Type::Int32, "org.apache.kafka.connect.data.Date");
        let dated = outbox_tables(version, [(string(), plain), (string(), date)]);
        assert!(matches!(dated.await?, Err(Error::OutboxVersion(None))));
        let items = |kind| Schema::array(Schema::from(kind).optional());
        let arrays = outbox_tables(
            version,
            [(items(Type::Int32), string()), (items(Type::Int64), string())],
        );
        assert!(matches!(arrays.await?, Err(Error::OutboxVersion(None))));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_table_router_after_the_outbox_names_the_key_class_like_java()
    -> Result<(), Box<dyn StdError>> {
        let text = "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n\
            debezium.transforms=o,r\n\
            debezium.transforms.o.type=io.debezium.transforms.outbox.EventRouter\n\
            debezium.transforms.o.route.by.field=text\n\
            debezium.transforms.o.table.field.event.key=id\n\
            debezium.transforms.o.table.field.event.payload=text\n\
            debezium.transforms.r.type=io.debezium.transforms.ByLogicalTableRouter\n\
            debezium.transforms.r.topic.regex=outbox.event.(.*)\n\
            debezium.transforms.r.topic.replacement=routed\n";
        let mut engine = Engine::open(&Properties::parse(text)?, "test", leaked()).await?;
        let keys = [
            (Schema::from(Type::String), "java.lang.String"),
            (Schema::from(Type::Int64), "java.lang.Long"),
            (Schema::from(Type::Bytes), "java.nio.HeapByteBuffer"),
            (
                Schema::logical(Type::Bytes, "org.apache.kafka.connect.data.Decimal"),
                "java.math.BigDecimal",
            ),
        ];
        for (at, (key, class)) in keys.into_iter().enumerate() {
            let table = Description {
                topic: "t.a",
                database: None,
                table: Some(["a", "b", "c", "d"][at]),
                key: Some(schema()),
                row: Schema::logical(Type::Struct, "t.a.Value")
                    .field("id", key)
                    .field("text", Schema::from(Type::String)),
                chunk: None,
            };
            let channel = engine.define(table).await?;
            let emitted =
                engine.emit(&channel, Change::Create(Line("1")), Origin { name: "n" }, None);
            let error = emitted.await.err().map(|error| error.to_string()).unwrap_or_default();
            let expected =
                format!("Only Struct objects supported for [Updating schema], found: {class}");
            assert_eq!(error, expected);
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn outbox_envelopes_cached_by_payload_check_additional_fields()
    -> Result<(), Box<dyn StdError>> {
        let string = || Schema::from(Type::String);
        let same = outbox_tables("", [(string(), string()), (string(), string().optional())]);
        assert!(same.await?.is_ok());
        let other =
            outbox_tables("", [(string(), string()), (string(), Schema::from(Type::Int64))]);
        assert!(matches!(other.await?, Err(Error::OutboxVersion(None))));
        let payload = outbox_tables(
            "",
            [(string(), string()), (Schema::from(Type::Bytes), Schema::from(Type::Int64))],
        );
        assert!(payload.await?.is_ok());
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn sink_notifications_commit_their_offset_with_the_first_batch()
    -> Result<(), Box<dyn StdError>> {
        use crate::{Aggregate, Notice, Status};

        let path =
            std::env::temp_dir().join(format!("rivule-notice-{}.json", uuid::Uuid::new_v4()));
        let text = format!(
            "debezium.source.topic.prefix=t\n\
            debezium.source.offset.storage.file.filename={}\n\
            debezium.source.notification.enabled.channels=sink\n\
            debezium.source.notification.sink.topic.name=notif\n",
            path.display().to_string().replace('\\', "/")
        );
        let mut engine = Engine::open(&Properties::parse(&text)?, "test", leaked()).await?;
        let notice = |status| Notice { aggregate: Aggregate::Initial, status, data: &[] };
        engine.notice(notice(Status::Started), (0, Some(&json!({})))).await?;
        assert_eq!(engine.batch.len(), 1);
        assert_eq!(engine.load::<Value>().await?, None);
        engine.flush().await?;
        assert_eq!(engine.load::<Value>().await?, Some(json!({})));
        engine
            .notice(notice(Status::InProgress), (7, Some(&json!({"snapshot": "INITIAL"}))))
            .await?;
        engine.flush().await?;
        assert_eq!(engine.load::<Value>().await?, Some(json!({})));
        engine.notice(notice(Status::Aborted), (7, Some(&json!({"snapshot": "INITIAL"})))).await?;
        engine.restart();
        engine.commit(&json!({"lsn": 1})).await?;
        engine.flush().await?;
        assert_eq!(engine.load::<Value>().await?, Some(json!({"lsn": 1})));
        engine.notice(notice(Status::Skipped), (6, None::<&Value>)).await?;
        engine.flush().await?;
        assert_eq!(engine.load::<Value>().await?, Some(json!({"lsn": 1})));
        std::fs::remove_file(&path)?;
        Ok(())
    }

    fn part<'t>(context: &'t mut Transaction, id: Option<&'t str>) -> Part<'t> {
        let position = Position { context, suffix: &":5", ts_ms: 3, entries: 0 };
        Part { position, id, collection: Collection::Named("s.a") }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn transactions_are_announced_around_their_events() -> Result<(), Box<dyn StdError>> {
        let text = "debezium.source.topic.prefix=t\n\
            debezium.source.provide.transaction.metadata=true\n\
            debezium.source.offset.storage=org.apache.kafka.connect.storage.MemoryOffsetBackingStore\n";
        let mut engine = Engine::open(&Properties::parse(text)?, "test", leaked()).await?;
        let description = Description {
            topic: "t.a",
            database: None,
            table: Some("a"),
            key: Some(schema()),
            row: schema().optional(),
            chunk: None,
        };
        let channel = engine.define(description).await?;
        let (mut context, origin, row) = (Transaction::default(), Origin { name: "n" }, Line("r"));
        let change = Change::Update(Some(row), row);
        engine
            .started(Position { context: &mut context, suffix: &":1", ts_ms: 2, entries: 0 }, "7")
            .await?;
        for id in ["7", "8"] {
            engine.emit(&channel, change, origin, Some(part(&mut context, Some(id)))).await?;
        }
        engine.enter(&mut part(&mut context, None)).await?;
        engine
            .committed(Position { context: &mut context, suffix: &":9", ts_ms: 4, entries: 0 })
            .await?;
        engine.batch.seal();
        let values = engine.batch.messages().map(|message| {
            let value = message.value.map(String::from_utf8_lossy).unwrap_or_default();
            format!("{} {value}", message.topic)
        });
        let expected = [
            r#"t.transaction {"schema":{"type":"struct","fields":[{"type":"string","optional":false,"field":"status"},{"type":"string","optional":false,"field":"id"},{"type":"int64","optional":true,"field":"event_count"},{"type":"array","items":{"type":"struct","fields":[{"type":"string","optional":false,"field":"data_collection"},{"type":"int64","optional":false,"field":"event_count"}],"optional":true,"name":"event.collection","version":1},"optional":true,"field":"data_collections"},{"type":"int64","optional":false,"field":"ts_ms"}],"optional":false,"name":"io.debezium.connector.common.TransactionMetadataValue","version":1},"payload":{"status":"BEGIN","id":"7:1","event_count":null,"data_collections":null,"ts_ms":2}}"#,
            r"t.a {",
            r#""status":"END","id":"7:5","event_count":1,"data_collections":[{"data_collection":"s.a","event_count":1}],"ts_ms":3}}"#,
            r#""status":"BEGIN","id":"8:5","event_count":null,"data_collections":null,"ts_ms":3}}"#,
            r#""transaction":{"id":"8:5","total_order":1,"data_collection_order":1}"#,
            r#""status":"END","id":"8:5","event_count":1,"data_collections":[{"data_collection":"s.a","event_count":1}],"ts_ms":3}}"#,
        ];
        let values = values.collect::<Vec<_>>();
        assert_eq!(values.len(), expected.len());
        for (value, expected) in values.iter().zip(expected) {
            assert!(value.contains(expected), "{value}");
        }
        assert!(values[1].contains(r#""transaction":{"id":"7:5","total_order":1,"#));
        engine.batch.clear();
        engine.emit(&channel, change, origin, Some(part(&mut context, Some("9")))).await?;
        let heap = measure(|| {
            let part = Some(part(&mut context, Some("9")));
            let emitted = pin!(engine.emit(&channel, change, origin, part));
            let _ = emitted.poll(&mut Context::from_waker(Waker::noop()));
        });
        assert_eq!((engine.batch.len(), heap.count_total), (3, 0));
        Ok(())
    }
}
