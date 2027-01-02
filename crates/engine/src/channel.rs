use std::hash::{DefaultHasher, Hash, Hasher};
use std::io::{self, Write};

use arrayvec::ArrayVec;
use hashlink::LruCache;
use hashlink::linked_hash_map::RawEntryMut;
use rivule_config::Properties;
use rivule_core::{
    Chunk, Description, Fields, Form, JsonOptions, Namer, Operation, Row, Schema, Source, Type,
};
use rivule_format::{
    CloudData, CloudShape, Codec, Format, JavaSink, Plain, ROLES, Role, Settings, write_java,
};
use rivule_sink::{Demands, Draft};
use serde_json::to_string;
use smallvec::SmallVec;

use super::Error;
use super::cloud::{Clouded, connector};
use super::context::{Stamp, envelope_schema, reference_schema, transaction_schema};
use super::edit::{Edit, Edits, STRINGIFIED, UNLOOKED};
use super::enforce::{Claimable, Enforce, Enforcing};
use super::header::{CHUNK, CONTEXT, Constant, Plain as PlainFields};
use super::lift::{Available, Lift, Lifts, Moved};
use super::neo4j::CudTable;
use super::outbox::{Event as Routed, Outbox, Outlet, Outlets, Planned, Routes, java_class};
use super::partition::Router;
use super::route::{Destination, KeyField, adjusted, identity};
use super::span::{Tracer, context};
use super::stringify::{Targets, Whole};
use super::transform::{Deletes, Input, Names, Place, Plan, Reference, Start, Transforms, Unwrap};
use super::tree::{Question, Tree};
use super::view::{Event, Extra, Keyed, View, bit};

const TEXT: Format = Format::Plain(Plain::Text);
const HEADER: Format = Format::Plain(Plain::Header);
const LEGS: usize = 10_000;
const ROUTE: usize = 1024;
const VARIANTS: usize = 1024;
const BEFORE: &str = "Field 'before' is not of type STRUCT";
const ROUTED: &str = "Only Struct objects supported for [Read record to set topic routing for CREATE / UPDATE], found: java.lang.String";

pub struct Layout {
    pub names: Option<Namer>,
    pub server: Box<str>,
    pub key: Format,
    pub value: Format,
    pub header: Format,
    pub transforms: Transforms,
    demands: Demands,
    pub context: Box<[Constant]>,
    context_text: Box<[(&'static str, Box<str>)]>,
    pub text: Codec,
}

pub struct Channel {
    pub shape: u64,
    pub table: Option<Box<str>>,
    pub database: Option<Box<str>>,
    pub slot: usize,
    pub topic: Box<str>,
    pub key: Option<Schema<'static>>,
    pub row: Schema<'static>,
    pub key_header: Option<Codec>,
    pub chunk: Option<Chunk>,
}

pub type Paths = Tree<Option<Plan>, Option<Path>, 3, Probed>;

pub type Legs = LruCache<String, Tree<Option<Plan>, Option<Path>, 1, Probed>>;

#[derive(Default)]
pub struct Probed {
    edits: Edits,
    names: Names,
}

#[derive(Default)]
struct Spill {
    held: ArrayVec<u8, ROUTE>,
    spilled: Vec<u8>,
}

impl Spill {
    fn bytes(&self) -> &[u8] {
        if self.spilled.is_empty() { &self.held } else { &self.spilled }
    }
}

impl Write for Spill {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.spilled.is_empty() && self.held.try_extend_from_slice(bytes).is_ok() {
            return Ok(bytes.len());
        }
        if self.spilled.is_empty() {
            self.spilled.extend_from_slice(&self.held);
        }
        self.spilled.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl JavaSink for Spill {
    fn mark(&self) -> Option<usize> {
        Some(self.bytes().len())
    }

    fn rewind(&mut self, mark: usize) {
        if self.spilled.is_empty() {
            self.held.truncate(mark);
        } else {
            self.spilled.truncate(mark);
            if self.spilled.is_empty() {
                self.held.clear();
            }
        }
    }
}

#[derive(Clone, Copy)]
enum RouteBy {
    Column(usize, bool, [Option<(usize, usize)>; 2]),
    Deleted,
    Untyped,
    Unknown,
}

pub struct Rerouted {
    base: Plan,
    column: RouteBy,
    edits: Edits,
    name: Box<str>,
    legs: Legs,
}

impl Rerouted {
    pub const fn names(&self) -> Option<usize> {
        self.base.names.via()
    }
}

pub enum Path {
    Routed(Box<Rerouted>),
    Table(Box<Table>),
    Outbox(Planned, Routes),
    Tombstone(Tombstone),
    Notice(Announcement),
    Gone(Names, Box<[Chunked]>),
}

impl Path {
    pub const fn names(&self) -> Option<Names> {
        match self {
            Self::Table(table) => Some(table.names),
            Self::Gone(names, _) => Some(*names),
            Self::Routed(_) | Self::Outbox(..) | Self::Tombstone(_) | Self::Notice(_) => None,
        }
    }
}

pub struct Table {
    pub address: Address,
    pub value: Codec,
    pub cloud: Option<Box<Clouded>>,
    pub null: Option<Codec>,
    pub unwrap: Option<usize>,
    pub shared: usize,
    pub lists: Box<[List]>,
    pub reference_headers: Box<[Option<(Codec, bool)>]>,
    pub echoes: Box<[Constant]>,
    pub dropping: Option<Box<Dropping>>,
    pub cast: Option<Cast>,
    pub partition: Box<[Router]>,
    pub edits: Edits,
    pub lifts: Lifts,
    pub bare: Option<Codec>,
    pub traces: Box<[Trace]>,
    pub enforce: Box<[Enforcing]>,
    pub cud: Option<Box<CudTable>>,
    pub chunks: Box<[Chunked]>,
    pub names: Names,
    pub lost: Box<[usize]>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cast {
    Context,
    Header(usize, &'static str),
}

#[derive(Clone, Copy)]
pub struct Known<'a> {
    pub row: &'a Schema<'a>,
    pub tracer: Option<&'a Tracer>,
    pub rechunked: Option<usize>,
    pub chunk: Option<&'a Chunk>,
}

impl<'a> Known<'a> {
    pub const fn new(
        channel: &'a Channel,
        tracer: Option<&'a Tracer>,
        rechunked: Option<usize>,
    ) -> Self {
        Self { row: &channel.row, tracer, rechunked, chunk: channel.chunk.as_ref() }
    }
}

pub struct Chunked {
    pub step: usize,
    pub link: usize,
    pub headers: Box<[Constant]>,
}

pub struct Trace {
    pub column: Option<usize>,
    pub step: usize,
    pub text: bool,
}

pub struct Dropping {
    changed: bool,
    droppable: Box<[u64]>,
    keys: Box<[Option<usize>]>,
    value_name: Box<str>,
    key_name: Option<Box<str>>,
    mask: Vec<u64>,
    key_mask: Vec<u64>,
    variants: LruCache<Box<[u64]>, Variant>,
    schemaless: bool,
}

pub struct Variant {
    pub value: Codec,
    pub key: Option<Codec>,
}

pub struct Dropped<'a> {
    pub variant: Option<&'a Variant>,
    pub mask: &'a [u64],
    pub key_mask: &'a [u64],
}

fn set(mask: &mut [u64], at: usize) {
    if let Some(word) = mask.get_mut(at / 64) {
        *word |= 1 << (at % 64);
    }
}

impl Dropping {
    pub fn mark<R: Row>(&mut self, event: &Event<R>) -> bool {
        self.key_mask.iter_mut().for_each(|word| *word = 0);
        let droppable = &self.droppable;
        if !dropped(event, self.changed, |at| bit(droppable, at), &mut self.mask) {
            return false;
        }
        for (at, row) in self.keys.iter().enumerate() {
            if row.is_some_and(|row| bit(&self.mask, row)) {
                set(&mut self.key_mask, at);
            }
        }
        self.mask.iter().any(|&word| word != 0)
    }

    pub fn known(&mut self) -> bool {
        self.schemaless || self.variants.get(self.mask.as_slice()).is_some()
    }

    pub fn current(&self) -> Option<Dropped<'_>> {
        if !self.mask.iter().any(|&word| word != 0) {
            return None;
        }
        let variant = self.variants.peek(self.mask.as_slice());
        if variant.is_none() && !self.schemaless {
            return None;
        }
        Some(Dropped { variant, mask: &self.mask, key_mask: &self.key_mask })
    }
}

fn dropped<R: Row>(
    event: &Event<R>,
    changed: bool,
    droppable: impl Fn(usize) -> bool,
    mask: &mut [u64],
) -> bool {
    mask.iter_mut().for_each(|word| *word = 0);
    let (Operation::Update, Some(before), Some(after)) = (event.op, event.before, event.after)
    else {
        return false;
    };
    for (at, (_, differs)) in after.changes(before).enumerate() {
        if differs == changed && droppable(at) {
            set(mask, at);
        }
    }
    mask.iter().any(|&word| word != 0)
}

pub struct List {
    pub step: usize,
    pub name: Box<str>,
    pub changed: bool,
    pub codec: Codec,
}

pub struct Announcement {
    pub address: Address,
    pub value: Codec,
}

pub struct Address {
    pub topic: Box<str>,
    key: Option<Codec>,
    identity: Option<(Box<str>, Box<str>)>,
}

pub struct Tombstone {
    pub address: Address,
    pub headers: Box<[Constant]>,
    pub partition: Box<[Router]>,
}

fn format(properties: &Properties, section: &str) -> Result<Format, Error> {
    Ok(properties.layered::<Settings>("debezium.format", section, &ROLES)?.try_into()?)
}

impl Layout {
    fn enforcing<S: Source>(
        &self,
        plan: &Plan,
        (key, chunk): (Option<&Schema<'_>>, Option<&Chunk>),
        (row, lifts): (&Schema<'_>, &Lifts),
    ) -> Box<[Enforcing]> {
        let steps = plan.enforce.iter().filter_map(|(at, topic, keyed)| {
            Some((*at, &**topic, keyed.as_ref(), self.transforms.enforce(*at)?))
        });
        steps.map(|step| self.enforcing_at::<S>(plan, (key, chunk), (row, lifts), step)).collect()
    }

    fn enforcing_at<S: Source>(
        &self,
        plan: &Plan,
        (key, chunk): (Option<&Schema<'_>>, Option<&Chunk>),
        (row, lifts): (&Schema<'_>, &Lifts),
        (step, topic, keyed, settings): (usize, &str, Option<&KeyField>, Enforce),
    ) -> Enforcing {
        let envelope = envelope_schema::<S>(&plan.place.envelope_name, row);
        let envelope = lifted::<S>(envelope, lifts, (false, step));
        let key = key.map(|key| {
            let named = renamed(key, key.name.as_deref().unwrap_or_default());
            keyed
                .iter()
                .fold(named, |named, (name, _)| named.field(&**name, Schema::from(Type::String)))
        });
        let kept = |name: &str, source| !lifts.gone(name, source, step);
        let context = self.context_text.iter().filter(|(name, _)| kept(name, None)).count();
        let changed = plan.changed.iter().filter(|&&at| at < step);
        let changed = changed.filter_map(|&at| Some((at, self.transforms.changed(at)?)));
        let lists = changed.flat_map(|(at, of)| [(&of.different, at), (&of.same, at)]);
        let lists =
            lists.filter(|(name, at)| name.as_deref().is_some_and(|name| kept(name, Some(*at))));
        let chunked = applied(chunk, &plan.chunks);
        let chunked = chunked.filter(|(at, (name, _))| *at < step && kept(name, Some(*at)));
        let headers = context + lists.count() + chunked.count();
        let fixed = 108 + topic.len() as u64 + 100 * headers as u64;
        let claimable = (step, topic.into(), self.claimable(step, topic, row), identity(keyed));
        Enforcing::new(settings, &envelope, key.as_ref(), fixed, claimable)
    }

    fn claimable(&self, step: usize, topic: &str, row: &Schema<'_>) -> Box<[Claimable]> {
        let Some(claim) = self.transforms.claim(step) else { return Box::default() };
        let fields = row.fields.iter().flatten().enumerate();
        let matched = fields.filter(|(_, field)| claim.matches(topic, &field.name));
        let sides = matched.flat_map(|(at, field)| {
            let schema = field.schema.as_ref();
            let bytes = schema.r#type == Type::Bytes;
            let supported = schema.r#type == Type::String || bytes && schema.name.is_none();
            let kind = schema.r#type.name();
            [0, 1].map(|side| Claimable {
                side,
                at,
                name: field.name.as_ref().into(),
                kind,
                bytes,
                supported,
            })
        });
        sides.collect()
    }

    pub fn context_text(&self) -> impl Iterator<Item = (&str, &str)> {
        self.context_text.iter().map(|(name, text)| (*name, &**text))
    }

    pub async fn new(
        properties: &Properties,
        context: Option<[&str; 4]>,
        demands: Demands,
        names: Option<Namer>,
        server: &str,
    ) -> Result<Self, Error> {
        Settings::ignore_unknown(properties);
        let header =
            properties.layered::<Settings>("debezium.format", "debezium.format.header", &ROLES)?;
        let bytes = header.keeps_header_bytes();
        let header = Format::try_from(header.without_apicurio())?;
        if !matches!(header, Format::Plain(_)) {
            return Err(Error::Header);
        }
        let text = if demands.raw_headers { &HEADER } else { &header };
        let text = text.codec("", Role::Value, &Type::String.into()).await?;
        let named = || context.into_iter().flat_map(|values| CONTEXT.into_iter().zip(values));
        let context_text = named().map(|(name, value)| (name, value.into())).collect();
        let context = named().map(|(name, value)| {
            let mut bytes = Vec::new();
            text.encode(|_| value, &mut bytes)?;
            Ok::<_, Error>((name.into(), bytes.into()))
        });
        let key = format(properties, "debezium.format.key")?.with_header_bytes(bytes);
        Ok(Self {
            names,
            server: server.into(),
            context: context.collect::<Result<_, _>>()?,
            context_text,
            text,
            demands,
            key,
            value: if demands.schemas {
                Format::Plain(Plain::Json { schemas: true, options: JsonOptions::KAFKA })
            } else {
                format(properties, "debezium.format.value")?.with_header_bytes(bytes)
            },
            header,
            transforms: Transforms::new(properties)?,
        })
    }

    pub fn answer<R: Row, S: Source>(
        &self,
        (question, probed): (Question, &Probed),
        event: &Event<R>,
        stamp: &Stamp<S>,
        known: Known<'_>,
    ) -> Result<bool, Error> {
        match question {
            Question::Moved => Ok(event.moved.is_some()),
            Question::Traced(_) | Question::Keyless => Ok(false),
            Question::Rechunked => Ok(known.rechunked.is_some()),
            Question::Span { step, header } => {
                let (Some(tracer), Some(settings)) = (known.tracer, self.transforms.activate(step))
                else {
                    return Ok(false);
                };
                let fields = known.row.fields.as_deref().unwrap_or_default();
                let text = |field: &rivule_core::Field<'_>| {
                    field.name == settings.field && field.schema.as_ref().r#type == Type::String
                };
                let column = fields.iter().position(text);
                let scalar = event.after.as_ref().zip(column).map(|(row, at)| row.scalar(at));
                match context(scalar.as_ref()) {
                    None if settings.required() => Ok(false),
                    text => tracer.carries(text, settings.encoding, header),
                }
            }
            Question::Field { step, unwrap, drops } => {
                let unwrap = self.transforms.unwrap(unwrap);
                let fields = known.row.fields.as_deref().unwrap_or_default();
                let mut skip = SmallVec::<[u64; 32]>::new();
                if let Some((changed, drop)) =
                    drops.zip(unwrap.and_then(|unwrap| unwrap.drop.as_ref()))
                {
                    skip.resize(fields.len().div_ceil(64), 0);
                    let droppable = |at: usize| {
                        !drop.compatible
                            || fields.get(at).is_some_and(|field| field.schema.as_ref().optional)
                    };
                    dropped(event, changed, droppable, &mut skip);
                }
                let (edits, lifts) = (&probed.edits, &Lifts::default());
                let extra = Extra { skip: &skip, edits, lifts, cuts: &[], stored: false };
                let names = chunk_names(known.chunk, probed.names, known.rechunked);
                let stamp = &stamp.retabled(names);
                let view = View::new(event, unwrap, stamp, Form::Java, extra);
                view.map_or(Ok(false), |view| self.transforms.test(step, &view))
            }
        }
    }

    pub async fn header_codec(&self, schema: &Schema<'_>) -> Result<Codec, Error> {
        let raw = self.demands.raw_headers.then_some(&HEADER);
        self.codec(raw, &self.header, "", Role::Value, schema).await
    }

    pub async fn key_codec(&self, topic: &str, schema: &Schema<'_>) -> Result<Codec, Error> {
        self.codec(self.demands.raw_text.then_some(&HEADER), &self.key, topic, Role::Key, schema)
            .await
    }

    pub async fn payload_codec(&self, topic: &str, schema: &Schema<'_>) -> Result<Codec, Error> {
        let raw = self.demands.raw_text && schema.r#type == Type::String;
        self.codec(raw.then_some(&TEXT), &self.value, topic, Role::Value, schema).await
    }

    async fn codec(
        &self,
        raw: Option<&Format>,
        format: &Format,
        topic: &str,
        role: Role,
        schema: &Schema<'_>,
    ) -> Result<Codec, Error> {
        if let Some(raw) = raw
            && let Ok(codec) = raw.codec(topic, role, schema).await
        {
            return Ok(codec);
        }
        Ok(format.codec(topic, role, schema).await?)
    }

    fn headers(&self) -> impl Iterator<Item = &str> {
        self.context.iter().map(|(name, _)| &**name)
    }

    pub async fn define(&self, slot: usize, table: Description<'_>) -> Result<Channel, Error> {
        let Description { topic, database, table, key, row, chunk } = table;
        let key = key.map(|key| Schema {
            name: key.name.or_else(|| Some(adjusted(self.names, format!("{topic}.Key")).into())),
            ..key
        });
        let key_header = match &key {
            Some(key) => Some(self.header_codec(key).await?),
            None => None,
        };
        let mut shape = DefaultHasher::new();
        to_string(&(&key, &row, &chunk))?.hash(&mut shape);
        Ok(Channel {
            shape: shape.finish(),
            table: table.map(Into::into),
            database: database.map(Into::into),
            slot,
            topic: topic.into(),
            key,
            row,
            key_header,
            chunk,
        })
    }

    pub async fn path<'t, S: Source>(
        &self,
        paths: &'t mut Paths,
        channel: &Channel,
        input: Input,
        ask: impl FnMut(Question, &Probed) -> Result<bool, Error>,
    ) -> Result<Option<&'t mut Path>, Error> {
        let walk = |answers: &[bool]| {
            let headers = self.headers().collect::<Vec<_>>();
            let start = Start::new::<S>(&channel.topic, input, &headers)
                .table(channel.table.as_deref())
                .chunk(channel.chunk.as_ref())
                .names(self.names);
            self.transforms.follow(start, answers)
        };
        let build = async |plan: &Option<Plan>| match plan {
            Some(plan) => self.build::<S>(plan, channel).await.map(Some),
            None => Ok(None),
        };
        let prepare = |plan: Option<&Option<Plan>>| self.probed::<S>(plan, channel);
        Ok(paths.find(input as usize, ask, walk, (prepare, build)).await?.as_mut())
    }

    fn probed<S: Source>(
        &self,
        plan: Option<&Option<Plan>>,
        channel: &Channel,
    ) -> Result<Probed, Error> {
        let Some(Some(plan)) = plan.filter(|plan| plan.as_ref().is_some_and(|plan| !plan.gone))
        else {
            return Ok(Probed::default());
        };
        let edits = self.edits::<S>(plan, &channel.row, channel.table.as_deref(), None)?;
        Ok(Probed { edits, names: plan.names })
    }

    async fn build<S: Source>(&self, plan: &Plan, channel: &Channel) -> Result<Path, Error> {
        if plan.gone {
            return Ok(Path::Gone(plan.names, self.chunked(plan, channel.chunk.as_ref())?));
        }
        let Channel { key, row, .. } = channel;
        let key = key.as_ref();
        let route = plan.reroute.and_then(|at| self.transforms.unwrap(Some(at)));
        if let Some(name) = route.and_then(|unwrap| unwrap.route.as_deref()) {
            let edits = self.edits::<S>(plan, row, channel.table.as_deref(), None)?;
            let step = plan.reroute.unwrap_or_default();
            let whole = ["before", "after"].map(|place| {
                let texted = edits.texted(&format!("{place}.{name}"), step);
                texted.then(|| edits.paths().locate(&[place, name])).flatten()
            });
            let text = |(at, field): (usize, &rivule_core::Field<'_>)| {
                let raw = field.schema.as_ref().r#type == Type::String;
                let retyped = |side| edits.edited(side, at, step).is_some_and(|(_, text)| text);
                let any = raw || retyped(0) || retyped(1) || whole.iter().any(Option::is_some);
                if any { RouteBy::Column(at, raw, whole) } else { RouteBy::Untyped }
            };
            let deleted = name == "__deleted" && route.is_some_and(Unwrap::rewrites);
            let mut fields = row.fields.iter().flatten().enumerate();
            let column = match fields.find(|(_, field)| field.name == name) {
                Some(found) => text(found),
                None if deleted => RouteBy::Deleted,
                None => RouteBy::Unknown,
            };
            let base = plan.retopic(&plan.place.topic);
            let name = name.into();
            return Ok(Path::Routed(Box::new(Rerouted {
                base,
                column,
                edits,
                name,
                legs: Legs::new(LEGS),
            })));
        }
        if plan.dead {
            let address = self.address(&plan.place, key).await?;
            let headers = self.echoes::<S>(&plan.echoes).await?;
            let partition = self.router::<S>(plan, channel, &Edits::default());
            return Ok(Path::Tombstone(Tombstone { address, headers, partition }));
        }
        if let Some((step, settings)) = plan.outbox.zip(self.transforms.outbox(plan.outbox)) {
            let name = &plan.place.value_name;
            let lists = self.empty_lists(&plan.changed).await?;
            let edits = self.edits::<S>(plan, row, channel.table.as_deref(), None)?;
            let edited = edits.schema(renamed(row, name));
            let outbox =
                Outbox::plan(settings, (step, lists), name, (&edited, edits), self).await?;
            return Ok(Path::Outbox(outbox, Routes::new()));
        }
        let table = self.table::<S>(plan, channel).await?;
        let partition = self.router::<S>(plan, channel, &table.edits);
        Ok(Path::Table(Box::new(Table { partition, ..table })))
    }

    pub async fn reroute<'t, R: Row, S: Source>(
        &self,
        routed: &'t mut Rerouted,
        channel: &Channel,
        input: Input,
        event: &Event<R>,
        ask: impl FnMut(Question, &Probed) -> Result<bool, Error>,
    ) -> Result<Option<&'t mut Path>, Error> {
        let Rerouted { base, column, edits, name, legs } = routed;
        if let Some(failure) = edits.failure(false) {
            return Err(Error::Stringify(failure.into()));
        }
        if self.transforms.unwrap(base.unwrap).is_some_and(|unwrap| unwrap.drops(event.op)) {
            return Ok(None);
        }
        let unknown = || Error::RouteField(format!("{name} is not a valid field name").into());
        let untyped = || Error::RouteField(format!("Field '{name}' is not of type STRING").into());
        let deleted = event.op == Operation::Delete;
        if edits.unstructured(!deleted) {
            return Err(Error::Stringify(if deleted { BEFORE } else { ROUTED }.into()));
        }
        let mut text = Spill::default();
        match (*column, deleted) {
            (RouteBy::Unknown, _) | (RouteBy::Deleted, true) => return Err(unknown()),
            (RouteBy::Untyped, _) => return Err(untyped()),
            (RouteBy::Column(column, raw, whole), _) => {
                let (row, side) = if deleted { (event.before, 0) } else { (event.after, 1) };
                let step = base.reroute.unwrap_or_default();
                let edited = edits.edited(side, column, step);
                let retyped = edited.is_some_and(|(_, retyped)| retyped);
                match (row.as_ref(), edited, whole[side]) {
                    (None, ..) => {}
                    (Some(_), _, None) if !raw && !retyped => return Err(untyped()),
                    (Some(row), _, Some(knot)) => {
                        if let Some(value) = row.value(column, STRINGIFIED) {
                            let paths = edits.paths();
                            let whole = Whole { value: &value, paths, knot, form: Form::Java };
                            write_java(&whole, &mut text)?;
                        }
                    }
                    (Some(row), Some((len, _)), None) => {
                        if row.value(column, Form::Java).is_some() {
                            let value = edits.column(row, (side, column, len), Form::Java);
                            write_java(&value, &mut text)?;
                        }
                    }
                    (Some(row), None, None) => {
                        if let Some(value) = row.value(column, Form::Java) {
                            write_java(&value, &mut text)?;
                        }
                    }
                }
            }
            (RouteBy::Deleted, false) => text.held.extend(*b"false"),
        }
        let text = str::from_utf8(text.bytes()).unwrap_or_default();
        let topic = if text.trim_matches(|char| char <= ' ').is_empty() {
            base.place.topic.as_str()
        } else {
            text
        };
        let leg = match legs.raw_entry_mut().from_key(topic) {
            RawEntryMut::Occupied(mut occupied) => {
                occupied.to_back();
                occupied.into_mut()
            }
            RawEntryMut::Vacant(vacant) => vacant.insert(topic.into(), Tree::default()).1,
        };
        let walk = |answers: &[bool]| {
            let unwrap = self.transforms.unwrap(base.unwrap).into_iter();
            let added = unwrap
                .flat_map(|unwrap| &unwrap.headers)
                .filter(|of| reference_schema::<S>(of).is_some());
            let lists = base.changed.iter().filter_map(|&at| self.transforms.changed(at));
            let lists =
                lists.flat_map(|of| [&of.different, &of.same]).flatten().map(String::as_str);
            let chunked = applied(channel.chunk.as_ref(), &base.chunks).map(|(_, header)| header);
            let headers = self.headers().chain(lists).chain(added.map(|of| &*of.name));
            let headers = headers.chain(chunked.map(|(name, _)| name)).collect::<Vec<_>>();
            self.transforms.follow(Start::reroute::<S>(topic, input, base, &headers), answers)
        };
        let build = async |plan: &Option<Plan>| match plan {
            Some(plan) => self.build::<S>(plan, channel).await.map(Some),
            None => Ok(None),
        };
        let prepare = |plan: Option<&Option<Plan>>| self.probed::<S>(plan, channel);
        Ok(leg.find(0, ask, walk, (prepare, build)).await?.as_mut())
    }

    pub async fn announcement<'t>(
        &self,
        paths: &'t mut Paths,
        channel: &Channel,
        value: &impl Fields,
    ) -> Result<Option<&'t mut Path>, Error> {
        let ask = |question, _: &Probed| match question {
            Question::Moved
            | Question::Traced(_)
            | Question::Span { .. }
            | Question::Rechunked
            | Question::Keyless => Ok(false),
            Question::Field { step, .. } => {
                self.transforms.test(step, &PlainFields(value, Form::Java))
            }
        };
        let walk =
            |answers: &[bool]| self.transforms.follow(Start::notice(&channel.topic), answers);
        let build = async |plan: &Option<Plan>| {
            let Some(Plan { place, .. }) = plan else { return Ok(None) };
            Ok(Some(Path::Notice(Announcement {
                address: self.address(place, channel.key.as_ref()).await?,
                value: self.value.codec(&place.topic, Role::Value, &channel.row).await?,
            })))
        };
        let prepare = |_: Option<&Option<Plan>>| Ok(Probed::default());
        Ok(paths.find(0, ask, walk, (prepare, build)).await?.as_mut())
    }

    pub async fn outlet<'t, S: Source>(
        &self,
        routes: &'t mut Outlets,
        outbox: &Outbox,
        row: &Schema<'static>,
        event: &Routed<'_, impl Row>,
        (named, traced): (&str, bool),
        ask: impl FnMut(Question, &()) -> Result<bool, Error>,
    ) -> Result<Option<&'t mut Outlet>, Error> {
        let walk = |answers: &[bool]| {
            let topic = self.transforms.route(outbox.step, event.route);
            let headers = self.headers().chain(outbox.headers()).collect::<Vec<_>>();
            let start = Start::outbox(&topic, (outbox.step, event.dead, traced), &headers);
            self.transforms.follow(start, answers)
        };
        let build = async |plan: &Option<Plan>| {
            let Some(plan) = plan else { return Ok(None) };
            let echoes = self.echoes::<S>(&plan.echoes).await?;
            let topic = &plan.place.topic;
            let event = (event, !plan.unkeyed);
            outbox.outlet(topic, named, echoes, row, event, self).await.map(Some)
        };
        let prepare = |_: Option<&Option<Plan>>| Ok(());
        Ok(routes.find(0, ask, walk, (prepare, build)).await?.as_mut())
    }

    async fn empty_lists(&self, changed: &[usize]) -> Result<Box<[Constant]>, Error> {
        let mut lists = Vec::new();
        for names in changed.iter().filter_map(|&at| self.transforms.changed(at)) {
            for name in [&names.different, &names.same].into_iter().flatten() {
                let mut bytes = Vec::new();
                self.header_codec(&list_schema(name))
                    .await?
                    .encode(|_| &[] as &[&str], &mut bytes)?;
                lists.push((name.as_str().into(), bytes.into()));
            }
        }
        Ok(lists.into())
    }

    async fn echoes<S: Source>(&self, unwraps: &[usize]) -> Result<Box<[Constant]>, Error> {
        let mut echoes = Vec::new();
        let unwraps = unwraps.iter().filter_map(|&at| self.transforms.unwrap(Some(at)));
        for header in unwraps.flat_map(Unwrap::echoes) {
            if let Some(schema) = reference_schema::<S>(header) {
                let mut bytes = Vec::new();
                let codec = self.header_codec(&schema).await?;
                codec.encode(|_| Operation::Delete, &mut bytes)?;
                echoes.push((header.name.as_ref().into(), bytes.into()));
            }
        }
        Ok(echoes.into())
    }

    async fn address(
        &self,
        place: &Destination,
        key: Option<&Schema<'_>>,
    ) -> Result<Address, Error> {
        let key = key.map(|key| {
            let name = place.key_name.as_deref().or(key.name.as_deref()).unwrap_or_default();
            let named = renamed(key, name);
            let identity = place.identity.iter();
            identity
                .fold(named, |named, (name, _)| named.field(&**name, Schema::from(Type::String)))
        });
        Ok(Address {
            topic: place.topic.as_str().into(),
            key: match &key {
                Some(key) => Some(self.key_codec(&place.topic, key).await?),
                None => None,
            },
            identity: place
                .identity
                .as_ref()
                .map(|(name, value)| (name.as_ref().into(), value.as_ref().into())),
        })
    }

    fn chunked(&self, plan: &Plan, chunk: Option<&Chunk>) -> Result<Box<[Chunked]>, Error> {
        let Some(chunk) = chunk else { return Ok(Box::default()) };
        let chunked = plan.chunks.iter().map(|&(step, link)| {
            let mut headers = Vec::new();
            for (name, value) in chunk_headers(chunk, link) {
                let mut bytes = Vec::new();
                self.text.encode(|_| value, &mut bytes)?;
                headers.push((name.into(), bytes.into()));
            }
            Ok(Chunked { step, link, headers: headers.into() })
        });
        chunked.collect()
    }

    async fn table<S: Source>(&self, plan: &Plan, channel: &Channel) -> Result<Table, Error> {
        let key = channel.key.as_ref();
        let row = &channel.row;
        let table = channel.table.as_deref();
        let (database, chunk) = (channel.database.as_deref(), channel.chunk.as_ref());
        let Plan { place, unwrap: unwrap_at, shared, changed, echoes, .. } = plan;
        let address = self.address(place, key).await?;
        let raised = self.raised::<S>(plan, channel);
        let mut edits = self.edits::<S>(plan, row, table, raised.as_ref().ok())?;
        let (dropping, cast) = self.dropping::<S>(plan, key, row, &edits);
        let traces = self.traces(plan, row, &edits);
        let row = edits.schema(renamed(row, &place.value_name));
        let (mut references, mut null) = (Vec::new(), None);
        let lifts;
        let mut bare = None;
        if plan.cud.zip(plan.enforce.first()).is_some_and(|(step, (at, ..))| *at < step) {
            return Err(Error::Neo4j(
                "Neo4jCudConverter after EnforceRecordSize is not supported".into(),
            ));
        }
        let cud = plan
            .cud
            .and_then(|step| self.transforms.cud(step))
            .and_then(|cud| cud.compile(table?, &row))
            .map(Box::new);
        let schema = match self.transforms.unwrap(*unwrap_at) {
            _ if cud.is_some() => {
                lifts = Lifts::default();
                Schema::from(Type::String)
            }
            None => {
                let schema = envelope_schema::<S>(&place.envelope_name, &row);
                lifts = raised?;
                if lifts.fields.iter().any(Lift::describes) {
                    let schema = envelope_schema::<S>(&place.envelope_name, &row);
                    let schema = lifted::<S>(schema, &lifts, (true, usize::MAX));
                    let schema = edits.value_schema(schema);
                    bare = Some(self.value.codec(&place.topic, Role::Value, &schema).await?);
                }
                lifted::<S>(schema, &lifts, (false, usize::MAX))
            }
            Some(unwrap) => {
                for header in &unwrap.headers {
                    let texted = edits.texted(&header.path(), unwrap_at.unwrap_or_default());
                    let text = Schema::from(Type::String).optional();
                    references.push(match reference_schema::<S>(header) {
                        Some(_) if texted => Some((self.header_codec(&text).await?, true)),
                        Some(schema) => Some((self.header_codec(&schema).await?, false)),
                        None => None,
                    });
                }
                if unwrap.deletes == Deletes::Tombstone && self.value.writes_null() {
                    let nulled = retyped(&edits, &row);
                    null = Some(self.value.codec(&place.topic, Role::Value, &nulled).await?);
                }
                let flat = Schema { optional: false, ..renamed(&row, &place.value_name) };
                let schema = flat_schema::<S>(unwrap, flat);
                lifts = raised?;
                lifted::<S>(schema, &lifts, (false, usize::MAX))
            }
        };
        let enforce = self.enforcing::<S>(plan, (key, chunk), (&row, &lifts));
        let schema = edits.value_schema(schema);
        let shapes = (&schema, bare.is_some());
        let cloud = self.cloud::<S>(plan, (&cud, &dropping, &mut edits), shapes, database).await?;
        let value = self.value.codec(&place.topic, Role::Value, &schema).await?;
        let mut lists = Vec::new();
        for (step, names) in
            changed.iter().filter_map(|&at| Some((at, self.transforms.changed(at)?)))
        {
            for (name, changed) in [(&names.different, true), (&names.same, false)] {
                let Some(name) = name else { continue };
                let codec = self.header_codec(&list_schema(name)).await?;
                lists.push(List { step, name: name.as_str().into(), changed, codec });
            }
        }
        Ok(Table {
            address,
            value,
            cloud,
            null,
            unwrap: *unwrap_at,
            shared: *shared,
            lists: lists.into(),
            reference_headers: references.into(),
            echoes: self.echoes::<S>(echoes).await?,
            dropping,
            cast,
            partition: Box::default(),
            edits,
            lifts,
            bare,
            traces,
            enforce,
            cud,
            chunks: self.chunked(plan, chunk)?,
            names: plan.names,
            lost: plan.lost[..].into(),
        })
    }

    async fn cloud<S: Source>(
        &self,
        plan: &Plan,
        (cud, dropping, edits): (&Option<Box<CudTable>>, &Option<Box<Dropping>>, &mut Edits),
        (value, bare): (&Schema<'_>, bool),
        database: Option<&str>,
    ) -> Result<Option<Box<Clouded>>, Error> {
        let Format::CloudEvents(cloud) = &self.value else { return Ok(None) };
        let headed = cloud.headed();
        if cud.is_some() || self.transforms.unwrap(plan.unwrap).is_some() && !headed {
            return Ok(None);
        }
        if headed && edits.shifts_source() {
            return Err(Error::Format(rivule_format::Error::CloudEvents(
                "cloudevents with a header global metadata source after a TimezoneConverter on source fields is not supported".into(),
            )));
        }
        if headed && bare {
            return Err(Error::Format(rivule_format::Error::CloudEvents(
                "cloudevents with a header global metadata source after a HeaderToValue that describes the value is not supported".into(),
            )));
        }
        if S::CLOUD_ID.is_empty() {
            return Err(Error::Format(rivule_format::Error::CloudEvents(
                "No usable CloudEvents converters for this connector".into(),
            )));
        }
        let (source, transaction) = (S::schema(), transaction_schema());
        let shape = CloudShape {
            connector: connector(&source),
            server: &self.server,
            database: database.unwrap_or_default(),
            source: &source,
            transaction: &transaction,
            value,
        };
        let codec = cloud.codec(&plan.place.topic, &shape).await?;
        if dropping.is_some() && !matches!(codec.data, CloudData::Json) {
            return Err(Error::Format(rivule_format::Error::CloudEvents(
                "cloudevents after DropFields is only supported with JSON data without schemas"
                    .into(),
            )));
        }
        let clouded = Clouded::new::<S>(codec, cloud.extensions, cloud.names_events());
        if let Some(failure) = clouded.unread(edits) {
            edits.fail(failure.into(), false);
        }
        Ok(Some(Box::new(clouded)))
    }

    fn traces(&self, plan: &Plan, row: &Schema<'_>, edits: &Edits) -> Box<[Trace]> {
        let fields = row.fields.as_deref().unwrap_or_default();
        let traces = plan.traces.iter().filter_map(|&step| {
            let settings = self.transforms.activate(step)?;
            let column = fields.iter().position(|field| field.name == settings.field);
            let text = column.is_none_or(|at| {
                let retyped = edits.edited(1, at, step).is_some_and(|(_, retyped)| retyped);
                retyped || fields[at].schema.as_ref().r#type == Type::String
            });
            Some(Trace { column, step, text })
        });
        traces.collect()
    }

    fn raised<S: Source>(&self, plan: &Plan, channel: &Channel) -> Result<Lifts, Error> {
        let (row, table, chunk) = (&channel.row, channel.table.as_deref(), channel.chunk.as_ref());
        let named = renamed(row, &plan.place.value_name);
        let schema = match self.transforms.unwrap(plan.unwrap) {
            None => envelope_schema::<S>(&plan.place.envelope_name, &named),
            Some(unwrap) => flat_schema::<S>(unwrap, Schema { optional: false, ..named }),
        };
        self.lifts::<S>(plan, &schema, row, table, chunk)
    }

    fn lifts<S: Source>(
        &self,
        plan: &Plan,
        value: &Schema<'_>,
        original: &Schema<'_>,
        table: Option<&str>,
        chunk: Option<&Chunk>,
    ) -> Result<Lifts, Error> {
        if plan.lifts.is_empty() {
            return Ok(Lifts::default());
        }
        let context =
            self.context_text.iter().map(|(name, text)| (*name, &**text)).collect::<Vec<_>>();
        let (mut fields, mut moved) = (Vec::new(), Vec::new());
        let flat = plan.unwrap.is_some();
        for &(at, stage) in &plan.lifts {
            if self.transforms.describes(at) {
                if stage == flat {
                    if fields.iter().any(|lift: &Lift| &*lift.field == "sourceSchema") {
                        return Err(Error::LiftField("sourceSchema".into()));
                    }
                    let id = table.unwrap_or_default();
                    fields.push(Lift::source_schema((id, at), value, original)?);
                }
                continue;
            }
            let Some(lift) = self.transforms.lift(at) else { continue };
            let unwrap = plan.unwrap.filter(|&step| step < at);
            let unwrap =
                self.transforms.unwrap(unwrap).into_iter().flat_map(|unwrap| &unwrap.headers);
            let gone = |name: &str, source: Option<usize>| {
                moved.iter().any(|done: &Moved| {
                    *done.name == *name
                        && done.step < at
                        && source.is_none_or(|source| done.step > source)
                })
            };
            let source = plan.unwrap;
            let known =
                unwrap.filter(|of| reference_schema::<S>(of).is_some() && !gone(&of.name, source));
            let references = known.map(Reference::copy).collect::<Vec<_>>();
            let lists = plan.changed.iter().filter(|&&step| step < at);
            let lists = lists.filter_map(|&step| Some((step, self.transforms.changed(step)?)));
            let lists = lists.flat_map(|(step, of)| {
                [(of.different.as_deref(), true, step), (of.same.as_deref(), false, step)]
            });
            let lists = lists.filter_map(|(name, changed, step)| {
                let name = name?;
                (!gone(name, Some(step))).then_some((name, changed))
            });
            let lists = lists.collect::<Vec<_>>();
            let context = context.iter().filter(|(name, _)| !gone(name, None)).copied();
            let chunked = applied(chunk, &plan.chunks)
                .filter(|(step, (name, _))| *step < at && !gone(name, Some(*step)));
            let context = context.chain(chunked.map(|(_, header)| header)).collect::<Vec<_>>();
            let available = Available { context: &context, references: &references, lists: &lists };
            let value = (stage == flat).then_some(value);
            lift.lift::<S>(&available, value, &mut fields, &mut moved, (at, stage))?;
        }
        Ok(Lifts { fields: fields.into(), moved: moved.into() })
    }

    fn edits<S: Source>(
        &self,
        plan: &Plan,
        row: &Schema<'_>,
        table: Option<&str>,
        lifts: Option<&Lifts>,
    ) -> Result<Edits, Error> {
        if plan.edits.is_empty() {
            return Ok(Edits::default());
        }
        let mut edits = Edits::new(row.fields.as_ref().map_or(0, Vec::len));
        let unwrap = self.transforms.unwrap(plan.unwrap);
        let (mut targets, mut flattened) = (Vec::new(), false);
        for (at, flat, topic) in &plan.edits {
            edits.at(*at);
            let edited = edits.schema(renamed(row, ""));
            if let Some(converter) = self.transforms.timezone(*at) {
                let shifts = converter.shifts(topic, table, &edited, &S::schema());
                for (side, list) in [(0, shifts.before), (1, shifts.after)] {
                    for (column, shift) in list {
                        edits.push(side, column, Edit::Zone(shift))?;
                    }
                }
                for (field, shift) in shifts.source {
                    edits.shift_source(field, shift)?;
                }
                edits.skip(shifts.skipped);
            }
            if let Some(shaping) = self.transforms.shaping(*at) {
                let fields = edited.fields.as_deref().unwrap_or_default();
                let targets = fields.iter().enumerate();
                let targets = targets.filter(|(_, field)| shaping.targets(field.schema.as_ref()));
                edits.shape(shaping, targets.map(|(column, _)| column))?;
                continue;
            }
            let Some(stringify) = self.transforms.stringify(*at) else { continue };
            if edits.fails() {
                continue;
            }
            if *flat && !flattened {
                flattened = true;
                targets = flatten(targets, unwrap, &mut edits);
            }
            let named = edits.schema(renamed(row, &plan.place.value_name));
            let stage = match unwrap.filter(|_| *flat) {
                Some(unwrap) => flat_schema::<S>(unwrap, Schema { optional: false, ..named }),
                None => envelope_schema::<S>(&plan.place.envelope_name, &named),
            };
            let stage = match lifts {
                Some(lifts) => lifted::<S>(stage, lifts, (false, *at)),
                None => stage,
            };
            let stage = paths(&targets).schema(stage);
            let leaves = match stringify.retype(&stage) {
                Ok(retyped) => retyped.leaves,
                Err(failure) => {
                    edits.fail(failure, *flat);
                    continue;
                }
            };
            let fields = edited.fields.as_deref().unwrap_or_default();
            let column = |name: &str| fields.iter().position(|field| field.name == name);
            for leaf in leaves {
                let found = match (*flat, &leaf[..]) {
                    (true, [name]) => column(name).map(|at| (at, [0, 1].as_slice())),
                    (false, ["before", name]) => column(name).map(|at| (at, [0].as_slice())),
                    (false, ["after", name]) => column(name).map(|at| (at, [1].as_slice())),
                    _ => None,
                };
                let under = |target: &[Box<str>]| {
                    target.len() > leaf.len() && leaf.iter().zip(target).all(|(a, b)| *a == &**b)
                };
                let found = found.filter(|_| !targets.iter().any(|target| under(target)));
                let Some((column, sides)) = found else {
                    if !*flat {
                        edits.text(leaf.join(".").into());
                    }
                    targets.push(leaf.iter().map(|part| (*part).into()).collect());
                    continue;
                };
                let edit = Edit::of(fields[column].schema.as_ref());
                for &side in sides {
                    edits.push(side, column, edit)?;
                }
            }
        }
        if !flattened && plan.unwrap.is_some() {
            targets = flatten(targets, unwrap, &mut edits);
        }
        edits.retype(paths(&targets));
        Ok(edits)
    }

    fn router<S: Source>(&self, plan: &Plan, channel: &Channel, edits: &Edits) -> Box<[Router]> {
        let steps = plan.partitions.iter().filter_map(|&(at, keys)| {
            let partitioning = self.transforms.partitioning(at)?;
            Some(partitioning.resolve::<S>(channel.key.as_ref(), &channel.row, (at, keys), edits))
        });
        steps.collect()
    }

    fn dropping<S: Source>(
        &self,
        plan: &Plan,
        key: Option<&Schema<'_>>,
        row: &Schema<'_>,
        edits: &Edits,
    ) -> (Option<Box<Dropping>>, Option<Cast>) {
        let Some(at) = plan.unwrap else { return (None, None) };
        let Some(unwrap) = self.transforms.unwrap(Some(at)) else { return (None, None) };
        let Some(drop) = &unwrap.drop else { return (None, None) };
        if self.headers().any(|name| name == &*drop.header) {
            return (None, Some(Cast::Context));
        }
        let Some(changed) = self.transforms.drops(&plan.changed, at) else {
            let mut added = unwrap.headers.iter().enumerate().filter_map(|(step, of)| {
                let schema = reference_schema::<S>(of)?;
                let class = if edits.texted(&of.path(), at) {
                    java_class(Type::String, None)
                } else {
                    java_class(schema.r#type, schema.name.as_deref())
                };
                Some((step, of, class))
            });
            let found = added.find(|(_, of, _)| of.name == drop.header);
            return (None, found.map(|(step, _, class)| Cast::Header(step, class)));
        };
        let fields = row.fields.as_deref().unwrap_or_default();
        let words = fields.len().div_ceil(64);
        let mut droppable = vec![0; words];
        for (at, field) in fields.iter().enumerate() {
            if !drop.compatible || field.schema.as_ref().optional {
                set(&mut droppable, at);
            }
        }
        let keys =
            key.filter(|_| drop.key).and_then(|key| key.fields.as_deref()).unwrap_or_default();
        let keys = keys.iter().map(|key| {
            let optional = !drop.compatible || key.schema.as_ref().optional;
            fields.iter().position(|field| field.name == key.name).filter(|_| optional)
        });
        let keys = keys.collect::<Box<[_]>>();
        let place = &plan.place;
        let dropping = Box::new(Dropping {
            changed,
            droppable: droppable.into(),
            key_mask: vec![0; keys.len().div_ceil(64)],
            keys,
            value_name: place.value_name.as_str().into(),
            key_name: key.map(|key| {
                place.key_name.as_deref().or(key.name.as_deref()).unwrap_or_default().into()
            }),
            mask: vec![0; words],
            variants: LruCache::new(VARIANTS),
            schemaless: !self.value.depends_on_schema() && !self.key.depends_on_schema(),
        });
        (Some(dropping), None)
    }

    pub async fn variant<S: Source>(
        &self,
        table: &mut Table,
        channel: &Channel,
    ) -> Result<(), Error> {
        let Some(dropping) = table.dropping.as_deref_mut() else { return Ok(()) };
        let Some(unwrap) = self.transforms.unwrap(table.unwrap) else { return Ok(()) };
        let topic = &table.address.topic;
        let row = table.edits.schema(renamed(&channel.row, &dropping.value_name));
        let mut value = flat_schema::<S>(unwrap, Schema { optional: false, ..row });
        let mut at = 0;
        value.fields.get_or_insert_default().retain(|_| {
            at += 1;
            !bit(&dropping.mask, at - 1)
        });
        let value = table.edits.value_schema(lifted::<S>(value, &table.lifts, (false, usize::MAX)));
        let value = self.payload_codec(topic, &value).await?;
        let key = match (&channel.key, &dropping.key_name) {
            (Some(key), Some(name)) if dropping.key_mask.iter().any(|&word| word != 0) => {
                let mut key = renamed(key, name);
                let identity = table.address.identity.iter();
                key = identity
                    .fold(key, |key, (name, _)| key.field(&**name, Schema::from(Type::String)));
                let mut at = 0;
                key.fields.get_or_insert_default().retain(|_| {
                    at += 1;
                    !bit(&dropping.key_mask, at - 1)
                });
                Some(self.key_codec(topic, &key).await?)
            }
            _ => None,
        };
        dropping.variants.insert(dropping.mask.as_slice().into(), Variant { value, key });
        Ok(())
    }
}

fn lifted<'a, S: Source>(schema: Schema<'a>, lifts: &Lifts, at: (bool, usize)) -> Schema<'a> {
    lifts.schema::<S>(schema, at)
}

fn retyped<'a>(edits: &Edits, row: &'a Schema<'a>) -> Schema<'a> {
    edits.value_schema(renamed(row, row.name.as_deref().unwrap_or_default()))
}

fn renamed<'a>(schema: &'a Schema<'_>, name: &'a str) -> Schema<'a> {
    let named = Schema {
        name: Some(name.into()),
        optional: schema.optional,
        version: schema.version,
        ..Type::Struct.into()
    };
    let fields = schema.fields.iter().flatten();
    fields.fold(named, |named, field| named.field(&*field.name, field.schema.as_ref()))
}

fn paths(targets: &[Box<[Box<str>]>]) -> Targets {
    let mut paths = Targets::default();
    for target in targets {
        paths.insert(&target.iter().map(|part| &**part).collect::<SmallVec<[_; 4]>>());
    }
    paths
}

fn flatten(
    targets: Vec<Box<[Box<str>]>>,
    unwrap: Option<&Unwrap>,
    edits: &mut Edits,
) -> Vec<Box<[Box<str>]>> {
    let extras = unwrap.map_or(&[][..], |unwrap| &unwrap.fields);
    let mut flat = Vec::new();
    for target in targets {
        let parts = target.iter().map(|part| &**part).collect::<SmallVec<[_; 4]>>();
        let (place, field) = match parts[..] {
            ["before" | "after", _, ..] => {
                flat.push(target[1..].iter().map(|part| part.as_ref().into()).collect());
                continue;
            }
            ["source", ref rest @ ..] => (Place::Source, rest),
            ["transaction", ref rest @ ..] => (Place::Transaction, rest),
            [whole @ ("before" | "after")] => {
                edits.unstruct(whole == "after");
                continue;
            }
            ref field => (Place::Envelope, field),
        };
        let read = extras.iter().filter(|extra| extra.place == place);
        match field {
            [] => {
                let headers = unwrap.into_iter().flat_map(|unwrap| &unwrap.headers);
                let headed =
                    place != Place::Envelope && headers.into_iter().any(|of| of.place == place);
                if headed {
                    edits.fail(UNLOOKED.into(), false);
                } else if read.into_iter().next().is_some() {
                    edits.look();
                }
            }
            [field] => {
                let named = read.filter(|extra| *extra.field == **field);
                flat.extend(named.map(|extra| [extra.name.as_ref().into()].into()));
            }
            _ => {}
        }
    }
    flat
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

impl Address {
    pub const fn key(&self) -> Option<&Codec> {
        self.key.as_ref()
    }

    pub fn write(
        &self,
        draft: &mut Draft<'_>,
        key: impl Fields,
        dropped: Option<(&Codec, &[u64])>,
    ) -> Result<(), Error> {
        let (codec, skip) = match (dropped, &self.key) {
            (Some((codec, skip)), _) => (codec, skip),
            (None, Some(codec)) => (codec, &[][..]),
            (None, None) => return Ok(()),
        };
        if codec.is_null() {
            return Ok(());
        }
        let identity = self.identity.as_ref();
        draft.key(|out| codec.encode(|form| Keyed { key, identity, form, skip }, out))?;
        late(draft, codec);
        Ok(())
    }
}

pub fn late(draft: &mut Draft<'_>, codec: &Codec) {
    for (name, value) in codec.headers() {
        draft.late_header(name, value);
    }
}

pub fn chunk_headers(chunk: &Chunk, link: usize) -> impl Iterator<Item = (&'static str, &str)> {
    let found = chunk.links.get(link);
    let parented = found.and_then(|found| Some((chunk.names(found.from), found.parent.as_ref()?)));
    parented.into_iter().flat_map(|(from, parent)| {
        let names = [from, &parent.hypertable];
        let values = names.into_iter().flat_map(|name| [&*name.table, &*name.schema]);
        let count = if parent.aggregate.is_some() { CHUNK.len() } else { 2 };
        CHUNK.into_iter().zip(values).take(count)
    })
}

fn applied<'c>(
    chunk: Option<&'c Chunk>,
    chunks: &'c [(usize, usize)],
) -> impl Iterator<Item = (usize, (&'static str, &'c str))> {
    chunks.iter().flat_map(move |&(step, link)| {
        let headers = chunk.into_iter().flat_map(move |chunk| chunk_headers(chunk, link));
        headers.map(move |header| (step, header))
    })
}

pub fn chunk_names(
    chunk: Option<&Chunk>,
    names: Names,
    inherited: Option<usize>,
) -> Option<[&str; 2]> {
    let via = match names {
        Names::Inherited => inherited,
        names => names.via(),
    };
    let target = chunk?.names(Some(via?));
    Some([&*target.schema, &*target.table])
}

impl Table {
    pub fn names(&self, step: usize) -> Names {
        let applied = self.chunks.iter().rev().find(|chunked| chunked.step < step);
        match (self.names, applied) {
            (Names::Inherited, _) => Names::Inherited,
            (_, Some(chunked)) => Names::Link(chunked.link),
            (_, None) => Names::Own,
        }
    }
}

fn list_schema(name: &str) -> Schema<'_> {
    let list = Schema::array(Schema::from(Type::String).optional()).optional();
    Schema { name: Some(name.into()), ..list }
}

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;
    use std::io::Write as _;

    use allocation_counter::measure;
    use rivule_format::{JavaSink as _, write_java};
    use serde::Serialize;

    use super::Spill;

    #[derive(Serialize)]
    struct Long {
        #[serde(rename = "field_name_longer_than_sixty_four_bytes_which_postgres_never_allows_x1")]
        none: Option<i32>,
        #[serde(rename = "field_name_longer_than_sixty_four_bytes_which_postgres_never_allows_x2")]
        some: Option<i32>,
    }

    #[test]
    fn a_spill_rewinds_held_and_spilled_bytes() -> Result<(), Box<dyn StdError>> {
        let mut spill = Spill::default();
        spill.write_all(b"ab")?;
        spill.write_all(&[b'x'; 2000])?;
        spill.rewind(2);
        assert_eq!(spill.bytes(), b"ab");
        spill.rewind(0);
        spill.write_all(b"c")?;
        assert_eq!(spill.bytes(), b"c");
        Ok(())
    }

    #[test]
    fn long_field_names_in_a_spill_use_no_heap() -> Result<(), Box<dyn StdError>> {
        let value = [Long { none: None, some: Some(3) }];
        let mut spill = Spill::default();
        let mut result = Ok(());
        let heap = measure(|| result = write_java(&value, &mut spill));
        result?;
        let expected =
            "[Struct{field_name_longer_than_sixty_four_bytes_which_postgres_never_allows_x2=3}]";
        assert_eq!((str::from_utf8(spill.bytes())?, heap.count_total), (expected, 0));
        Ok(())
    }
}
