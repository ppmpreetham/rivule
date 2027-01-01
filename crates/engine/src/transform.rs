use std::borrow::Cow;
use std::slice::Iter;

use rivule_config::{Properties, any_case, flag, java_split, java_trim};
use rivule_core::{Chunk, Link, Namer, Operation, Source};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use super::Error;
use super::context::reference_schema;
use super::edit::{Format, Shaping};
use super::enforce::{Claim, Enforce, EnforceSettings};
use super::header::{CHUNK, NEW_KEY, OLD_KEY};
use super::lift::{HeaderToValue, SchemaSettings};
use super::neo4j::{Cud, CudSettings};
use super::outbox::Settings as OutboxSettings;
use super::partition::Partitioning;
use super::predicate::{Condition, Predicate};
use super::route::{Destination, KeyField, Pattern, RegexSettings, Route, identity};
use super::span::{ActivateSettings, HEADERS as TRACE_HEADERS};
use super::stringify::Stringify;
use super::transaction::FIELDS;
use super::tree::{Question, Walk};
use super::zone::Converter;

const ENVELOPE: [&str; 4] = ["op", "ts_ms", "ts_us", "ts_ns"];
const SRIDS: [i32; 3] = [4326, 3857, 4269];
pub const PHYSICAL_TABLE: &str = "__dbz__physicalTableIdentifier";
const SOURCE_IDENTIFIER: &str = "__dbz__sourceIdentifier";
const TIMESCALE_OPTIONS: [&str; 3] = ["type", "schema.list", "target.topic.prefix"];
const TIMESCALE_PREFIX: &str = "timescaledb";

pub const TIMESCALE_SECTIONS: [&str; 2] = ["database.", "driver."];
pub const TIMESCALE_CLASS: &str =
    "io.debezium.connector.postgresql.transforms.timescaledb.TimescaleDb";

#[derive(Debug, Default)]
pub struct Transforms(Box<[Step]>);

#[derive(Debug)]
struct Step {
    when: Option<Condition>,
    action: Action,
}

#[derive(Debug)]
enum Action {
    Route(Route),
    Unwrap(Unwrap),
    Changed(Changed),
    Outbox(Box<OutboxSettings>, Pattern),
    Partition(Partitioning),
    Stringify(Stringify),
    Timezone(Box<Converter>),
    Lift(HeaderToValue),
    Activate(ActivateSettings),
    Describe,
    Enforce(Enforce, Option<Box<Claim>>),
    Cud(Box<Cud>),
    Shape(Shaping),
    Chunk(Box<str>, usize),
}

#[derive(Debug, PartialEq, Eq)]
pub struct Plan {
    pub place: Destination,
    pub dead: bool,
    pub shared: usize,
    pub unwrap: Option<usize>,
    pub drops: Option<bool>,
    pub changed: Vec<usize>,
    pub outbox: Option<usize>,
    pub echoes: Vec<usize>,
    pub reroute: Option<usize>,
    pub nulled: bool,
    pub partitions: Vec<(usize, bool)>,
    pub edits: Vec<(usize, bool, Box<str>)>,
    pub lifts: Vec<(usize, bool)>,
    pub traces: Vec<usize>,
    pub enforce: Vec<(usize, Box<str>, Option<KeyField>)>,
    pub cud: Option<usize>,
    pub chunks: Vec<(usize, usize)>,
    pub names: Names,
    pub lost: Vec<usize>,
    pub unkeyed: bool,
    pub gone: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Names {
    #[default]
    Own,
    Link(usize),
    Inherited,
}

impl Names {
    #[must_use]
    pub const fn via(self) -> Option<usize> {
        match self {
            Self::Link(at) => Some(at),
            Self::Own | Self::Inherited => None,
        }
    }
}

impl Plan {
    fn start(topic: &str, names: Option<Namer>, dead: bool, steps: usize) -> Self {
        Self {
            place: Destination::new(topic, names),
            dead,
            shared: steps,
            unwrap: None,
            drops: None,
            changed: Vec::new(),
            outbox: None,
            echoes: Vec::new(),
            reroute: None,
            nulled: false,
            partitions: Vec::new(),
            edits: Vec::new(),
            lifts: Vec::new(),
            traces: Vec::new(),
            enforce: Vec::new(),
            cud: None,
            chunks: Vec::new(),
            names: Names::Own,
            lost: Vec::new(),
            unkeyed: false,
            gone: false,
        }
    }

    fn dropped(self) -> Walk<Option<Self>> {
        let gone = self.names.via().is_some();
        Walk::Done(gone.then_some(Self { gone, ..self }))
    }

    fn inherits(
        &mut self,
        start: Start<'_, '_>,
        answers: &mut Iter<'_, bool>,
    ) -> Result<bool, Question> {
        if start.chunk.is_none() || self.names == Names::Inherited {
            return Ok(true);
        }
        let inherits = start.moved == Some(OLD_KEY)
            && self.names == Names::Own
            && *answers.next().ok_or(Question::Moved)?
            && *answers.next().ok_or(Question::Rechunked)?;
        if inherits {
            self.names = Names::Inherited;
        }
        Ok(inherits)
    }

    fn rechunk(
        &mut self,
        (prefix, transform): (&str, usize),
        start: Start<'_, '_>,
        at: usize,
        headers: &mut Vec<&str>,
    ) {
        let Some(chunk) = start.chunk else { return };
        let Some((link, Link { parent, .. })) = chunk.link(transform, self.names.via()) else {
            return;
        };
        let Some(parent) = parent else {
            self.lost.push(link);
            return;
        };
        let target = parent.target();
        self.place = self.place.retopic(&format!("{prefix}{}.{}", target.schema, target.table));
        self.chunks.push((at, link));
        self.names = Names::Link(link);
        let added = if parent.aggregate.is_some() { CHUNK.len() } else { 2 };
        headers.extend(&CHUNK[..added]);
    }

    fn asked(self, question: Question) -> Walk<Option<Self>> {
        match question {
            Question::Field { .. } if !self.edits.is_empty() || self.names != Names::Own => {
                Walk::Probe(question, Some(self))
            }
            question => Walk::Ask(question),
        }
    }

    pub fn retopic(&self, topic: &str) -> Self {
        Self {
            place: self.place.retopic(topic),
            dead: self.dead,
            shared: self.shared,
            unwrap: self.unwrap,
            drops: self.drops,
            changed: self.changed[..].into(),
            outbox: self.outbox,
            echoes: self.echoes[..].into(),
            reroute: self.reroute,
            nulled: self.nulled,
            partitions: self.partitions[..].into(),
            lifts: self.lifts[..].into(),
            traces: self.traces[..].into(),
            enforce: self
                .enforce
                .iter()
                .map(|(at, topic, keyed)| (*at, topic.as_ref().into(), identity(keyed.as_ref())))
                .collect(),
            cud: self.cud,
            chunks: self.chunks[..].into(),
            names: self.names,
            lost: self.lost[..].into(),
            unkeyed: self.unkeyed,
            gone: self.gone,
            edits: self
                .edits
                .iter()
                .map(|(at, flat, topic)| (*at, *flat, topic.as_ref().into()))
                .collect(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Input {
    Change,
    Delete,
    Tombstone,
}

impl Condition {
    fn applies(
        &self,
        plan: &Plan,
        value: Value,
        (moved, traced): (Option<&str>, bool),
        headers: &[&str],
        answers: &mut Iter<'_, bool>,
        at: usize,
    ) -> Result<bool, Question> {
        let mut ask = |question| answers.next().copied().ok_or(question);
        let tracing =
            |name: &str| TRACE_HEADERS.into_iter().find(|header| traced && *header == name);
        let holds = match &self.predicate {
            Predicate::Topic(pattern) => Ok(pattern.is_match(&plan.place.topic)),
            Predicate::Tombstone => Ok(value == Value::Null),
            Predicate::Header(name) if moved == Some(&**name) => ask(Question::Moved),
            Predicate::Header(name) if headers.contains(&&**name) => Ok(true),
            Predicate::Header(name) if let Some(header) = tracing(name) => {
                ask(Question::Traced(header))
            }
            Predicate::Header(name)
                if let Some(header) =
                    TRACE_HEADERS.into_iter().find(|header| *header == &**name)
                    && !plan.traces.is_empty() =>
            {
                let mut found = false;
                for &step in &plan.traces {
                    if ask(Question::Span { step, header })? {
                        found = true;
                        break;
                    }
                }
                Ok(found)
            }
            Predicate::Header(name) => Ok(headers.contains(&&**name)),
            Predicate::Field(_) if value == Value::Null => Ok(false),
            Predicate::Field(_) => {
                ask(Question::Field { step: at, unwrap: plan.unwrap, drops: plan.drops })
            }
        }?;
        Ok(holds != self.negate)
    }
}

#[derive(Clone, Copy)]
pub struct Start<'a, 's> {
    pub topic: &'a str,
    pub table: Option<&'a str>,
    pub chunk: Option<&'a Chunk>,
    pub names: Option<Namer>,
    pub headers: &'s [&'s str],
    from: usize,
    value: Value,
    delete: bool,
    moved: Option<&'s str>,
    traced: bool,
    known: fn(&Reference) -> bool,
    follows_delete: bool,
    lends: bool,
    dead: bool,
    base: Option<&'s Plan>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Value {
    Envelope,
    Flat,
    Null,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Deletes {
    Drop,
    #[default]
    Tombstone,
    Rewrite,
    RewriteWithTombstone,
    DeleteToTombstone,
}

#[derive(Debug, Deserialize)]
struct UnwrapSettings {
    #[serde(rename = "type")]
    _type: String,
    #[serde(rename = "delete.tombstone.handling.mode", default, deserialize_with = "any_case")]
    deletes: Deletes,
    #[serde(rename = "add.fields.prefix", default = "prefix")]
    field_prefix: String,
    #[serde(rename = "add.fields", default)]
    fields: String,
    #[serde(rename = "add.headers.prefix", default = "prefix")]
    header_prefix: String,
    #[serde(rename = "add.headers", default)]
    headers: String,
    #[serde(rename = "route.by.field", default)]
    _route: String,
    #[serde(rename = "drop.fields.header.name", default)]
    _drop: String,
    #[serde(rename = "drop.fields.from.key", default, deserialize_with = "flag")]
    drop_key: bool,
    #[serde(
        rename = "drop.fields.keep.schema.compatible",
        default = "yes",
        deserialize_with = "flag"
    )]
    compatible: bool,
    #[serde(rename = "replace.null.with.default", default = "yes", deserialize_with = "flag")]
    replace_null: bool,
}

const fn yes() -> bool {
    true
}

const CLAIM_STORAGE: &str = "claim.check.storage.";

fn shaping_option<'p>(
    properties: &'p Properties,
    section: &str,
    class: &str,
    option: &str,
) -> Option<&'p str> {
    let known = ["type", option];
    properties
        .pairs(section)
        .filter(|(key, _)| !known.contains(key) && !Condition::KEYS.contains(key))
        .for_each(|(key, _)| tracing::warn!("{class} ignores the unknown option {key}"));
    properties.get(&format!("{section}{option}"))
}

fn sections(properties: &Properties) -> impl Iterator<Item = String> {
    let names = properties.get("debezium.transforms").unwrap_or_default().split(',');
    let names = names.map(str::trim).filter(|name| !name.is_empty());
    names.map(|name| format!("debezium.transforms.{name}."))
}

pub fn timescale_sections(properties: &Properties) -> impl Iterator<Item = String> {
    sections(properties)
        .filter(|section| properties.get(&format!("{section}type")) == Some(TIMESCALE_CLASS))
}

#[must_use]
pub fn timescale_option(key: &str) -> bool {
    TIMESCALE_OPTIONS.contains(&key) || Condition::KEYS.contains(&key)
}

fn timescale(properties: &Properties, section: &str) -> Action {
    let prefix = properties.get(&format!("{section}target.topic.prefix"));
    let prefix = prefix.map(java_trim).filter(|prefix| !prefix.is_empty());
    Action::Chunk(format!("{}.", prefix.unwrap_or(TIMESCALE_PREFIX)).into(), 0)
}

fn srids(text: &str) -> Result<Box<[i32]>, Error> {
    java_split(text, ',')
        .map(java_trim)
        .map(|item| item.parse().map_err(|_| Error::Option("srids")))
        .collect()
}

#[derive(Debug, Deserialize)]
pub struct Changed {
    #[serde(rename = "type")]
    _type: String,
    #[serde(rename = "header.changed.name")]
    pub different: Option<String>,
    #[serde(rename = "header.unchanged.name")]
    pub same: Option<String>,
}

impl Changed {
    fn named(self) -> Self {
        let named = |name: Option<String>| name.filter(|name| !java_trim(name).is_empty());
        Self { different: named(self.different), same: named(self.same), ..self }
    }
}

#[derive(Debug)]
pub struct Unwrap {
    pub deletes: Deletes,
    pub fields: Box<[Reference]>,
    pub headers: Box<[Reference]>,
    pub route: Option<Box<str>>,
    pub drop: Option<Drop>,
    pub replaces_null: bool,
}

#[derive(Debug)]
pub struct Drop {
    pub header: Box<str>,
    pub key: bool,
    pub compatible: bool,
}

#[derive(Debug)]
pub struct Reference {
    pub place: Place,
    pub field: Box<str>,
    pub name: Box<str>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Place {
    Envelope,
    Source,
    Transaction,
}

fn prefix() -> String {
    "__".into()
}

impl Reference {
    pub fn copy(&self) -> Self {
        Self {
            place: self.place,
            field: self.field.as_ref().into(),
            name: self.name.as_ref().into(),
        }
    }

    pub fn path(&self) -> String {
        match self.place {
            Place::Envelope => self.field.as_ref().into(),
            Place::Source => format!("source.{}", self.field),
            Place::Transaction => format!("transaction.{}", self.field),
        }
    }

    fn list(prefix: &str, list: &str) -> Box<[Self]> {
        list.split(',')
            .map(str::trim)
            .filter(|text| !text.is_empty())
            .map(|text| Self::new(prefix, text))
            .collect()
    }

    pub fn new(prefix: &str, text: &str) -> Self {
        let (path, alias) =
            text.split_once(':').map_or((text, None), |(path, name)| (path, Some(name)));
        let (parent, field) =
            path.split_once('.').map_or((None, path), |(parent, field)| (Some(parent), field));
        let place = match parent {
            Some("transaction") => Place::Transaction,
            None if ENVELOPE.contains(&field) => Place::Envelope,
            None if FIELDS.contains(&field) => Place::Transaction,
            _ => Place::Source,
        };
        let name = match (alias, parent) {
            (Some(alias), _) => format!("{prefix}{alias}"),
            (None, Some(parent)) => format!("{prefix}{parent}_{field}"),
            (None, None) => format!("{prefix}{field}"),
        };
        Self { place, field: field.into(), name: name.into() }
    }
}

fn exists<S: Source>(of: &Reference) -> bool {
    reference_schema::<S>(of).is_some()
}

impl<'a, 's> Start<'a, 's> {
    pub const fn notice(topic: &'a str) -> Self {
        Self {
            topic,
            table: None,
            chunk: None,
            names: None,
            headers: &[],
            from: 0,
            value: Value::Flat,
            delete: false,
            moved: None,
            traced: false,
            known: |_| false,
            follows_delete: false,
            lends: false,
            dead: false,
            base: None,
        }
    }

    pub const fn table(self, table: Option<&'a str>) -> Self {
        Self { table, ..self }
    }

    pub const fn chunk(self, chunk: Option<&'a Chunk>) -> Self {
        Self { chunk, ..self }
    }

    pub const fn names(self, names: Option<Namer>) -> Self {
        Self { names, ..self }
    }

    pub fn new<S: Source>(topic: &'a str, input: Input, headers: &'s [&'s str]) -> Self {
        let change = Self {
            headers,
            value: Value::Envelope,
            moved: Some(NEW_KEY),
            known: exists::<S>,
            ..Self::notice(topic)
        };
        match input {
            Input::Change => Self { moved: Some(OLD_KEY), ..change },
            Input::Delete => Self { delete: true, ..change },
            Input::Tombstone => {
                Self { value: Value::Null, follows_delete: true, dead: true, ..change }
            }
        }
    }

    pub fn reroute<S: Source>(
        topic: &'a str,
        input: Input,
        base: &'s Plan,
        headers: &'s [&'s str],
    ) -> Self {
        Self {
            from: base.reroute.map_or(0, |at| at + 1),
            value: if base.nulled { Value::Null } else { Value::Flat },
            base: Some(base),
            ..Self::new::<S>(topic, input, headers)
        }
    }

    pub const fn outbox(
        topic: &'a str,
        (step, dead, traced): (usize, bool, bool),
        headers: &'s [&'s str],
    ) -> Self {
        let value = if dead { Value::Null } else { Value::Flat };
        let moved = Some(OLD_KEY);
        Self { headers, from: step + 1, value, moved, traced, dead, ..Self::notice(topic) }
    }
}

impl Unwrap {
    pub const fn rewrites(&self) -> bool {
        matches!(self.deletes, Deletes::Rewrite | Deletes::RewriteWithTombstone)
    }

    const fn nulls(&self) -> bool {
        matches!(self.deletes, Deletes::Tombstone | Deletes::DeleteToTombstone)
    }

    const fn keeps_tombstones(&self) -> bool {
        matches!(self.deletes, Deletes::RewriteWithTombstone)
    }

    pub fn echoes(&self) -> impl Iterator<Item = &Reference> {
        self.headers.iter().filter(|header| &*header.field == "op")
    }

    pub fn drops(&self, op: Operation) -> bool {
        op == Operation::Truncate || op == Operation::Delete && self.deletes == Deletes::Drop
    }
}

impl Step {
    fn enter(
        &self,
        plan: &mut Plan,
        (start, value): (Start<'_, '_>, Value),
        answers: &mut Iter<'_, bool>,
        headers: &mut Vec<&str>,
        at: usize,
    ) -> Result<bool, Question> {
        let applies = match &self.when {
            Some(condition) => {
                condition.applies(plan, value, (start.moved, start.traced), headers, answers, at)?
            }
            None => true,
        };
        if let (Action::Chunk(prefix, transform), Value::Envelope) = (&self.action, value) {
            if plan.inherits(start, answers)? {
                return Ok(applies);
            }
            if applies {
                plan.rechunk((prefix, *transform), start, at, headers);
            }
        }
        Ok(applies)
    }

    fn new(properties: &Properties, section: &str) -> Result<Self, Error> {
        let class = properties
            .get(&format!("{section}type"))
            .ok_or_else(|| Error::NoType(section.into()))?;
        Ok(Self {
            when: Condition::new(properties, section)?,
            action: Action::new(properties, section, class)?,
        })
    }
}

impl Action {
    fn new(properties: &Properties, section: &str, class: &str) -> Result<Self, Error> {
        fn read<T: DeserializeOwned>(of: &Properties, section: &str) -> Result<T, Error> {
            Ok(of.lenient(section, &Condition::KEYS)?)
        }
        Ok(match class {
            "io.debezium.transforms.outbox.EventRouter" => {
                let settings = read::<OutboxSettings>(properties, section)?;
                let topic = Pattern::new(&settings.regex, &settings.replacement)?;
                Self::Outbox(Box::new(settings), topic)
            }
            "io.debezium.transforms.ByLogicalTableRouter" => {
                let raw = |key: &str| properties.get(&format!("{section}{key}"));
                Self::Route(Route::new(&read(properties, section)?, PHYSICAL_TABLE, raw)?)
            }
            "io.debezium.transforms.ToLogicalTopicRouter" => {
                let raw = |key: &str| properties.get(&format!("{section}{key}"));
                Self::Route(Route::new(&read(properties, section)?, SOURCE_IDENTIFIER, raw)?)
            }
            "org.apache.kafka.connect.transforms.RegexRouter" => {
                Self::Route(read::<RegexSettings>(properties, section)?.try_into()?)
            }
            "io.debezium.transforms.ExtractNewRecordState" => {
                let settings = read::<UnwrapSettings>(properties, section)?;
                let raw = |key: &str| properties.get(&format!("{section}{key}"));
                let route = raw("route.by.field").filter(|text| !text.is_empty());
                let drop =
                    raw("drop.fields.header.name").filter(|text| !java_trim(text).is_empty());
                Self::Unwrap(Unwrap {
                    deletes: settings.deletes,
                    fields: Reference::list(&settings.field_prefix, &settings.fields),
                    headers: Reference::list(&settings.header_prefix, &settings.headers),
                    route: route.map(Into::into),
                    drop: drop.map(|header| Drop {
                        header: header.into(),
                        key: settings.drop_key,
                        compatible: settings.compatible,
                    }),
                    replaces_null: settings.replace_null,
                })
            }
            "io.debezium.transforms.partitions.PartitionRouting" => {
                Self::Partition(Partitioning::new(&read(properties, section)?)?)
            }
            "io.debezium.transforms.SwapGeometryCoordinates" => {
                let text = shaping_option(properties, section, "SwapGeometryCoordinates", "srids");
                Self::Shape(Shaping::Swap(text.map_or(Ok(SRIDS.into()), srids)?))
            }
            "io.debezium.transforms.GeometryFormatTransformer" => {
                let text =
                    shaping_option(properties, section, "GeometryFormatTransformer", "format");
                let format = text.map_or(Some(Format::Wkb), Format::parse);
                Self::Shape(Shaping::Format(format.ok_or(Error::Option("format"))?))
            }
            "io.debezium.transforms.VectorToJsonConverter" => {
                shaping_option(properties, section, "VectorToJsonConverter", "type");
                Self::Shape(Shaping::Vector)
            }
            "io.debezium.transforms.tracing.ActivateTracingSpan" => {
                Self::Activate(read(properties, section)?)
            }
            "io.debezium.transforms.Neo4jCudConverter" => {
                let settings: CudSettings =
                    properties.section_without(section, &Condition::KEYS)?;
                Self::Cud(Box::new(Cud::new(&settings, properties.pairs(section))?))
            }
            "io.debezium.transforms.EnforceRecordSize" => {
                let storage = format!("{section}{CLAIM_STORAGE}");
                let excluded = [&Condition::KEYS[..], &[CLAIM_STORAGE][..]].concat();
                let settings: EnforceSettings = properties.lenient(section, &excluded)?;
                let enforce = Enforce::new(&settings)?;
                let claim = if enforce.claim {
                    let class = properties.get(&format!("{storage}class"));
                    let storage = properties.lenient(&storage, &["class"])?;
                    Some(Box::new(Claim::new(&settings, class, &storage)?))
                } else {
                    None
                };
                Self::Enforce(enforce, claim)
            }
            "io.debezium.transforms.ExtractSchemaToNewRecord" => {
                read::<SchemaSettings>(properties, section)?.check()?;
                Self::Describe
            }
            "io.debezium.transforms.HeaderToValue" => {
                Self::Lift(HeaderToValue::new(&read(properties, section)?)?)
            }
            "io.debezium.transforms.TimezoneConverter" => {
                Self::Timezone(Box::new(Converter::new(&read(properties, section)?)?))
            }
            "io.debezium.transforms.StringifyFields" => {
                Self::Stringify(Stringify::new(&read(properties, section)?)?)
            }
            "io.debezium.transforms.ExtractChangedRecordState" => {
                Self::Changed(read::<Changed>(properties, section)?.named())
            }
            TIMESCALE_CLASS => timescale(properties, section),
            other => return Err(Error::UnknownTransform(other.into())),
        })
    }
}

impl Transforms {
    pub fn new(properties: &Properties) -> Result<Self, Error> {
        let predicates = properties.get("debezium.predicates").unwrap_or_default().split(',');
        for name in predicates.map(str::trim).filter(|name| !name.is_empty()) {
            Predicate::check(properties, name)?;
        }
        let mut chunks = 0..;
        let steps = sections(properties).map(|section| {
            let mut step = Step::new(properties, &section)?;
            if let Action::Chunk(_, transform) = &mut step.action {
                *transform = chunks.next().unwrap_or_default();
            }
            Ok(step)
        });
        steps.collect::<Result<_, _>>().map(Self)
    }

    pub fn route<'a>(&self, outbox: usize, route: &'a str) -> Cow<'a, str> {
        match self.0.get(outbox).map(|step| &step.action) {
            Some(Action::Outbox(_, pattern)) => pattern.apply(route).map(Into::into),
            _ => None,
        }
        .unwrap_or_else(|| route.into())
    }

    pub fn test(&self, step: usize, value: &impl Serialize) -> Result<bool, Error> {
        match self.0.get(step).and_then(|step| step.when.as_ref()).map(|when| &when.predicate) {
            Some(Predicate::Field(field)) => field.test(value),
            _ => Ok(false),
        }
    }

    pub fn follow(
        &self,
        start: Start<'_, '_>,
        answers: &[bool],
    ) -> Result<Walk<Option<Plan>>, Error> {
        let (mut headers, mut answers) = (start.headers.to_vec(), answers.iter());
        let mut traces = None;
        if start.follows_delete {
            let delete = Start { value: Value::Envelope, delete: true, lends: true, ..start };
            match self.walk(delete, &mut answers, &mut headers, None)? {
                Walk::Done(plan) => {
                    traces = plan.filter(|plan| !plan.gone).map(
                        |Plan { mut traces, shared, .. }| {
                            traces.retain(|&step| step < shared);
                            traces
                        },
                    );
                }
                asked => return Ok(asked),
            }
        }
        self.walk(start, &mut answers, &mut headers, traces)
    }

    fn walk<'h>(
        &'h self,
        start: Start<'_, 'h>,
        answers: &mut Iter<'_, bool>,
        headers: &mut Vec<&'h str>,
        traces: Option<Vec<usize>>,
    ) -> Result<Walk<Option<Plan>>, Error> {
        let Start { from, mut value, delete, .. } = start;
        let mut plan = self.begin(start, traces);
        for (at, step) in self.0.iter().enumerate().skip(from) {
            match step.enter(&mut plan, (start, value), answers, headers, at) {
                Ok(true) => {}
                Ok(false) => continue,
                Err(question) => return Ok(plan.asked(question)),
            }
            match (&step.action, value) {
                (Action::Route(route), _)
                    if from > 0
                        && start.base.is_none()
                        && route.logical
                        && route.matches(&plan.place.topic) =>
                {
                    match answers.next() {
                        None => return Ok(Walk::Ask(Question::Keyless)),
                        Some(false) => return Err(Error::OutboxCombined("an outbox event key")),
                        Some(true) => plan.unkeyed = true,
                    }
                    plan.place = route.apply(plan.place, false);
                }
                (Action::Route(route), _) => {
                    let renames = route.logical && route.renames(&plan.place.topic);
                    if renames && start.lends {
                        plan.shared = plan.shared.min(at);
                        return Ok(Walk::Done(Some(plan)));
                    }
                    plan.shared = if renames { plan.shared.min(at) } else { plan.shared };
                    plan.place = route.apply(plan.place, value == Value::Envelope);
                }
                (Action::Unwrap(unwrap), Value::Envelope) => {
                    plan.unwrap = Some(at);
                    plan.drops = self.drops(&plan.changed, at);
                    value = if delete && unwrap.nulls() { Value::Null } else { Value::Flat };
                    let known = |of: &&Reference| (start.known)(of);
                    headers.extend(unwrap.headers.iter().filter(known).map(|of| &*of.name));
                    if unwrap.route.is_some() {
                        plan.reroute = Some(at);
                        plan.nulled = value == Value::Null;
                        return Ok(Walk::Done(Some(plan)));
                    }
                }
                (Action::Unwrap(unwrap), Value::Null) if unwrap.keeps_tombstones() => {
                    plan.echoes.push(at);
                    headers.extend(unwrap.echoes().map(|of| &*of.name));
                }
                (Action::Unwrap(_) | Action::Outbox(..), Value::Null) => return Ok(plan.dropped()),
                (Action::Outbox(..), Value::Envelope) if delete => return Ok(plan.dropped()),
                (Action::Outbox(..), Value::Envelope) => {
                    plan.outbox = Some(at);
                    break;
                }
                (Action::Changed(changed), Value::Envelope) => {
                    plan.changed.push(at);
                    let names = [&changed.different, &changed.same];
                    headers.extend(names.into_iter().flatten().map(|name| &**name));
                }
                (Action::Stringify(_) | Action::Shape(_), Value::Envelope | Value::Flat)
                | (Action::Timezone(_), Value::Envelope) => {
                    let topic = plan.place.topic.as_str().into();
                    plan.edits.push((at, value == Value::Flat, topic));
                }
                (Action::Activate(_), Value::Envelope) => plan.traces.push(at),
                (Action::Describe, Value::Envelope) => plan.lifts.push((at, false)),
                (Action::Cud(cud), Value::Null) if !cud.tombstones => return Ok(plan.dropped()),
                (Action::Cud(cud), Value::Envelope) if cud.maps(start.table) => {
                    plan.cud = Some(at);
                    break;
                }
                (Action::Enforce(..), Value::Envelope) => {
                    let keyed = identity(plan.place.identity.as_ref());
                    plan.enforce.push((at, plan.place.topic.as_str().into(), keyed));
                }
                (Action::Lift(_), Value::Envelope | Value::Flat) => {
                    plan.lifts.push((at, value == Value::Flat));
                }
                (Action::Partition(_), Value::Envelope | Value::Null) => {
                    plan.partitions.push((at, value == Value::Null));
                }
                (
                    Action::Changed(_)
                    | Action::Stringify(_)
                    | Action::Timezone(_)
                    | Action::Lift(_)
                    | Action::Activate(_)
                    | Action::Describe
                    | Action::Enforce(..)
                    | Action::Cud(_)
                    | Action::Shape(_)
                    | Action::Chunk(..),
                    _,
                )
                | (_, Value::Flat) => {}
            }
        }
        Ok(Walk::Done(Some(plan)))
    }

    fn begin(&self, start: Start<'_, '_>, traces: Option<Vec<usize>>) -> Plan {
        let plan = match start.base {
            Some(base) => Plan { dead: false, reroute: None, ..base.retopic(start.topic) },
            None => Plan::start(start.topic, start.names, start.dead, self.0.len()),
        };
        match traces {
            Some(traces) => Plan { traces, ..plan },
            None => plan,
        }
    }

    pub fn steps(&self) -> usize {
        self.0.len()
    }

    pub fn drops(&self, changed: &[usize], at: usize) -> Option<bool> {
        let drop = self.unwrap(Some(at))?.drop.as_ref()?;
        let lists = changed.iter().filter(|&&step| step < at);
        let lists = lists.filter_map(|&step| self.changed(step));
        let mut lists = lists.flat_map(|of| [(&of.different, true), (&of.same, false)]);
        let found = lists.find(|(name, _)| name.as_deref() == Some(&*drop.header));
        found.map(|(_, changed)| changed)
    }

    pub fn unwrap(&self, at: Option<usize>) -> Option<&Unwrap> {
        match &self.0.get(at?)?.action {
            Action::Unwrap(unwrap) => Some(unwrap),
            _ => None,
        }
    }

    pub fn changed(&self, at: usize) -> Option<&Changed> {
        match &self.0.get(at)?.action {
            Action::Changed(changed) => Some(changed),
            _ => None,
        }
    }

    pub fn activate(&self, at: usize) -> Option<&ActivateSettings> {
        match &self.0.get(at)?.action {
            Action::Activate(settings) => Some(settings),
            _ => None,
        }
    }

    pub fn cud(&self, at: usize) -> Option<&Cud> {
        match &self.0.get(at)?.action {
            Action::Cud(cud) => Some(cud),
            _ => None,
        }
    }

    pub fn enforce(&self, at: usize) -> Option<Enforce> {
        match &self.0.get(at)?.action {
            Action::Enforce(enforce, _) => Some(*enforce),
            _ => None,
        }
    }

    pub fn claim(&self, at: usize) -> Option<&Claim> {
        match &self.0.get(at)?.action {
            Action::Enforce(_, claim) => claim.as_deref(),
            _ => None,
        }
    }

    pub fn describes(&self, at: usize) -> bool {
        self.0.get(at).is_some_and(|step| matches!(step.action, Action::Describe))
    }

    pub fn lift(&self, at: usize) -> Option<&HeaderToValue> {
        match &self.0.get(at)?.action {
            Action::Lift(lift) => Some(lift),
            _ => None,
        }
    }

    pub fn timezone(&self, at: usize) -> Option<&Converter> {
        match &self.0.get(at)?.action {
            Action::Timezone(converter) => Some(converter),
            _ => None,
        }
    }

    pub fn shaping(&self, at: usize) -> Option<&Shaping> {
        match &self.0.get(at)?.action {
            Action::Shape(shaping) => Some(shaping),
            _ => None,
        }
    }

    pub fn stringify(&self, at: usize) -> Option<&Stringify> {
        match &self.0.get(at)?.action {
            Action::Stringify(stringify) => Some(stringify),
            _ => None,
        }
    }

    pub fn partitioning(&self, at: usize) -> Option<&Partitioning> {
        match &self.0.get(at)?.action {
            Action::Partition(partitioning) => Some(partitioning),
            _ => None,
        }
    }

    pub fn outbox(&self, at: Option<usize>) -> Option<&OutboxSettings> {
        match &self.0.get(at?)?.action {
            Action::Outbox(settings, _) => Some(settings),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use rivule_core::{Chunk, Link, Parent, Schema, TableName, Type, source};

    use super::{
        Format, Input, Names, Place, Plan, Properties, Question, Reference, Shaping, Start,
        Transforms, Walk, srids,
    };

    source! {
        #[derive(Clone, Copy)]
        pub struct Origin<'a>("test.Source") {
            name: &'a str => Schema::from(Type::String),
        }
    }

    fn plan(of: &Transforms, topic: &str, input: Input) -> Option<Plan> {
        done(of, Start::new::<Origin<'_>>(topic, input, &["context"]))
    }

    fn done(of: &Transforms, start: Start<'_, '_>) -> Option<Plan> {
        match of.follow(start, &[]).expect("plan") {
            Walk::Done(plan) => plan,
            Walk::Ask(question) | Walk::Probe(question, _) => panic!("{question:?}"),
        }
    }

    #[test]
    fn references_follow_debezium_names() {
        let references = Reference::list("__", "op, source.ts_ms,db:database,transaction.id");
        let named = references.iter().map(|of| (of.place, &*of.field, &*of.name));
        assert!(named.eq([
            (Place::Envelope, "op", "__op"),
            (Place::Source, "ts_ms", "__source_ts_ms"),
            (Place::Source, "db", "__database"),
            (Place::Transaction, "id", "__transaction_id"),
        ]));
    }

    #[test]
    fn blank_changed_header_names_add_no_header() {
        let text = "debezium.transforms=c\n\
            debezium.transforms.c.type=io.debezium.transforms.ExtractChangedRecordState\n\
            debezium.transforms.c.header.changed.name= \n\
            debezium.transforms.c.header.unchanged.name=same\n";
        let properties = Properties::parse(text).expect("properties");
        let transforms = Transforms::new(&properties).expect("transforms");
        let changed = transforms.changed(0).expect("changed");
        assert_eq!((changed.different.as_deref(), changed.same.as_deref()), (None, Some("same")));
    }

    #[test]
    fn routes_rename_the_topic_and_mark_the_key() {
        let text = "debezium.transforms=r\n\
            debezium.transforms.r.type=io.debezium.transforms.ByLogicalTableRouter\n\
            debezium.transforms.r.topic.regex=(.*)shard_\\\\d\n\
            debezium.transforms.r.topic.replacement=$1all_shards\n";
        let properties = Properties::parse(text).expect("properties");
        let transforms = Transforms::new(&properties).expect("transforms");
        let place = plan(&transforms, "s.a.shard_1", Input::Change).expect("kept").place;
        assert_eq!(
            (&*place.topic, place.key_name.as_deref()),
            ("s.a.all_shards", Some("s.a.all_shards.Key"))
        );
        assert_eq!(place.identity.as_ref().map(|(_, value)| &**value), Some("s.a.shard_1"));
        let other = plan(&transforms, "s.a.other", Input::Change).expect("kept").place;
        assert_eq!(other.topic, "s.a.other");
    }

    #[test]
    fn logical_routes_keep_spaces_and_kafka_routes_trim_them() {
        let text = "debezium.transforms=r,k\n\
            debezium.transforms.r.type=io.debezium.transforms.ToLogicalTopicRouter\n\
            debezium.transforms.r.topic.regex=(a|ab)(.*)\n\
            debezium.transforms.r.topic.replacement=$1x $2 \n\
            debezium.transforms.r.logical.destination.cache.size=4\n\
            debezium.transforms.k.type=org.apache.kafka.connect.transforms.RegexRouter\n\
            debezium.transforms.k.regex=(.*) \n\
            debezium.transforms.k.replacement=$1y \n";
        let properties = Properties::parse(text).expect("properties");
        let transforms = Transforms::new(&properties).expect("transforms");
        let place = plan(&transforms, "abc", Input::Change).expect("kept").place;
        assert_eq!(place.topic, "ax bc y");
        let text = "debezium.transforms=r\n\
            debezium.transforms.r.type=io.debezium.transforms.ByLogicalTableRouter\n\
            debezium.transforms.r.topic.regex=(.*)\n\
            debezium.transforms.r.topic.replacement=x\n\
            debezium.transforms.r.key.field.regex=(.*)\n";
        assert!(Transforms::new(&Properties::parse(text).expect("properties")).is_err());
        let cached = |kind: &str, option: &str| {
            let text = format!(
                "debezium.transforms=r\n\
                debezium.transforms.r.type=io.debezium.transforms.{kind}\n\
                debezium.transforms.r.topic.regex=(.*)\n\
                debezium.transforms.r.topic.replacement=x\n\
                debezium.transforms.r.{option}\n"
            );
            Transforms::new(&Properties::parse(&text).expect("properties")).is_ok()
        };
        assert!(cached("ByLogicalTableRouter", "logical.destination.cache.size=-3"));
        assert!(!cached("ByLogicalTableRouter", "logical.destination.cache.size=1.5"));
        assert!(!cached("ByLogicalTableRouter", "logical.table.cache.size=abc"));
        assert!(cached("ToLogicalTopicRouter", "logical.table.cache.size=abc"));
        assert!(!cached("ToLogicalTopicRouter", "logical.destination.cache.size=abc"));
    }

    #[test]
    fn predicates_pick_the_transforms_of_each_topic() {
        let text = "debezium.transforms=outbox,unwrap,route\n\
            debezium.transforms.outbox.type=io.debezium.transforms.outbox.EventRouter\n\
            debezium.transforms.outbox.predicate=events\n\
            debezium.transforms.unwrap.type=io.debezium.transforms.ExtractNewRecordState\n\
            debezium.transforms.route.type=org.apache.kafka.connect.transforms.RegexRouter\n\
            debezium.transforms.route.regex=(.*)\n\
            debezium.transforms.route.replacement=x.$1\n\
            debezium.transforms.route.predicate=dead\n\
            debezium.transforms.route.negate=true\n\
            debezium.predicates=events, dead\n\
            debezium.predicates.events.type=\
            org.apache.kafka.connect.transforms.predicates.TopicNameMatches\n\
            debezium.predicates.events.pattern=s\\\\.outbox\n\
            debezium.predicates.dead.type=\
            org.apache.kafka.connect.transforms.predicates.RecordIsTombstone\n";
        let properties = Properties::parse(text).expect("properties");
        let transforms = Transforms::new(&properties).expect("transforms");
        let plan = |topic, input| plan(&transforms, topic, input);
        let outbox = plan("s.outbox", Input::Change).expect("kept");
        assert_eq!((outbox.outbox, outbox.unwrap), (Some(0), None));
        assert!(plan("s.outbox", Input::Delete).is_none());
        let table = plan("s.outbox2", Input::Change).expect("kept");
        assert_eq!((table.outbox, table.unwrap), (None, Some(1)));
        assert_eq!(table.place.topic, "x.s.outbox2");
        let delete = plan("s.outbox2", Input::Delete).expect("kept");
        assert_eq!((&*delete.place.topic, delete.unwrap), ("s.outbox2", Some(1)));
        assert!(plan("s.outbox2", Input::Tombstone).is_none());
        let topic = &transforms.route(0, "Order");
        let outlet = |dead| done(&transforms, Start::outbox(topic, (0, dead, false), &[]));
        assert_eq!(outlet(false).expect("kept").place.topic, "x.outbox.event.Order");
        assert!(outlet(true).is_none());
    }

    #[test]
    fn unknown_options_are_ignored_and_known_ones_checked_like_java() {
        let built = |kind: &str, options: &str| {
            let options = options.replace(';', "\ndebezium.transforms.t.");
            let text = format!(
                "debezium.transforms=t\n\
                debezium.transforms.t.type=io.debezium.transforms.{kind}\n\
                debezium.transforms.t.{options}\n"
            );
            Transforms::new(&Properties::parse(&text).expect("properties")).is_ok()
        };
        assert!(built("ExtractNewRecordState", "drop.tombstones=false;Other=1"));
        assert!(!built("ExtractNewRecordState", "delete.tombstone.handling.mode=keep;x=1"));
        assert!(built("ExtractChangedRecordState", "header.changed.name=c;unknown=1"));
        assert!(built("outbox.EventRouter", "table.op.invalid.behavior=warn;x=1"));
        assert!(built("HeaderToValue", "headers=h;fields=f;operation=copy;x=1"));
        assert!(built("TimezoneConverter", "converted.timezone=UTC;x.y=1"));
        assert!(built("StringifyFields", "fields=after.a;x=1"));
        assert!(!built("StringifyFields", "fields.to.stringify=after.a"));
        assert!(built("tracing.ActivateTracingSpan", "x=1"));
        assert!(built("ExtractSchemaToNewRecord", "x=1"));
        assert!(built(
            "partitions.PartitionRouting",
            "partition.payload.fields=after.id;partition.topic.num=2;x=1"
        ));
        assert!(built("ByLogicalTableRouter", "topic.regex=(.*);topic.replacement=x;x=1"));
        assert!(built("EnforceRecordSize", "max.bytes=100;x=1"));
        assert!(!built("EnforceRecordSize", "max.byte=100"));
    }

    #[test]
    fn a_predicate_must_be_declared() {
        let text = "debezium.transforms=u\n\
            debezium.transforms.u.type=io.debezium.transforms.ExtractNewRecordState\n\
            debezium.transforms.u.predicate=p\n";
        let properties = Properties::parse(text).expect("properties");
        assert!(Transforms::new(&properties).is_err());
    }

    #[test]
    fn fields_and_moved_keys_fork_the_plan() {
        let text = "debezium.transforms=route,unwrap,last\n\
            debezium.transforms.route.type=org.apache.kafka.connect.transforms.RegexRouter\n\
            debezium.transforms.route.regex=.*\n\
            debezium.transforms.route.replacement=moved\n\
            debezium.transforms.route.predicate=moved\n\
            debezium.transforms.unwrap.type=io.debezium.transforms.ExtractNewRecordState\n\
            debezium.transforms.unwrap.add.headers=op\n\
            debezium.transforms.unwrap.predicate=paid\n\
            debezium.transforms.last.type=org.apache.kafka.connect.transforms.RegexRouter\n\
            debezium.transforms.last.regex=(.*)\n\
            debezium.transforms.last.replacement=$1.flat\n\
            debezium.transforms.last.predicate=flat\n\
            debezium.predicates=moved,paid,flat\n\
            debezium.predicates.moved.type=\
            org.apache.kafka.connect.transforms.predicates.HasHeaderKey\n\
            debezium.predicates.moved.name=__debezium.oldkey\n\
            debezium.predicates.paid.type=io.debezium.transforms.predicates.FieldValueMatches\n\
            debezium.predicates.paid.field=after.state\n\
            debezium.predicates.paid.pattern=paid\n\
            debezium.predicates.flat.type=\
            org.apache.kafka.connect.transforms.predicates.HasHeaderKey\n\
            debezium.predicates.flat.name=__op\n";
        let properties = Properties::parse(text).expect("properties");
        let transforms = Transforms::new(&properties).expect("transforms");
        let walk = |input, answers: &[bool]| {
            let start = Start::new::<Origin<'_>>("t", input, &[]);
            transforms.follow(start, answers).expect("plan")
        };
        let field = Question::Field { step: 1, unwrap: None, drops: None };
        assert!(matches!(walk(Input::Change, &[]), Walk::Ask(Question::Moved)));
        assert!(matches!(walk(Input::Change, &[true]), Walk::Ask(asked) if asked == field));
        assert!(matches!(walk(Input::Delete, &[]), Walk::Ask(asked) if asked == field));
        let topic = |answers: &[bool]| match walk(Input::Change, answers) {
            Walk::Done(plan) => plan.map(|plan| plan.place.topic),
            Walk::Ask(_) | Walk::Probe(..) => None,
        };
        assert_eq!(topic(&[false, false]).as_deref(), Some("t"));
        assert_eq!(topic(&[false, true]).as_deref(), Some("t.flat"));
        assert_eq!(topic(&[true, false]).as_deref(), Some("moved"));
        assert_eq!(topic(&[true, true]).as_deref(), Some("moved.flat"));
        assert!(matches!(walk(Input::Tombstone, &[]), Walk::Ask(asked) if asked == field));
        let tombstone = |answer| match walk(Input::Tombstone, &[answer]) {
            Walk::Done(plan) => plan.map(|plan| plan.place.topic),
            Walk::Ask(_) | Walk::Probe(..) => None,
        };
        assert_eq!(tombstone(false).as_deref(), Some("t"));
        assert_eq!(tombstone(true).as_deref(), Some("t.flat"));
    }

    fn transforms(text: &str) -> Transforms {
        Transforms::new(&Properties::parse(text).expect("properties")).expect("transforms")
    }

    fn walked(of: &Transforms, start: Start<'_, '_>, answers: &[bool]) -> Walk<Option<Plan>> {
        of.follow(start, answers).expect("plan")
    }

    fn topic(walk: Walk<Option<Plan>>) -> Option<String> {
        match walk {
            Walk::Done(plan) => plan.map(|plan| plan.place.topic),
            Walk::Ask(question) | Walk::Probe(question, _) => panic!("{question:?}"),
        }
    }

    #[test]
    fn a_field_predicate_after_dropped_fields_knows_the_list() {
        let of = transforms(
            "debezium.transforms=c,u,r\n\
            debezium.transforms.c.type=io.debezium.transforms.ExtractChangedRecordState\n\
            debezium.transforms.c.header.unchanged.name=same\n\
            debezium.transforms.u.type=io.debezium.transforms.ExtractNewRecordState\n\
            debezium.transforms.u.drop.fields.header.name=same\n\
            debezium.transforms.r.type=org.apache.kafka.connect.transforms.RegexRouter\n\
            debezium.transforms.r.regex=.*\n\
            debezium.transforms.r.replacement=paid\n\
            debezium.transforms.r.predicate=paid\n\
            debezium.predicates=paid\n\
            debezium.predicates.paid.type=io.debezium.transforms.predicates.FieldValueMatches\n\
            debezium.predicates.paid.field=state\n\
            debezium.predicates.paid.pattern=paid\n",
        );
        let start = Start::new::<Origin<'_>>("t", Input::Change, &[]);
        let asked = Question::Field { step: 2, unwrap: Some(1), drops: Some(false) };
        assert!(matches!(walked(&of, start, &[]), Walk::Ask(question) if question == asked));
        assert_eq!(of.drops(&[0], 1), Some(false));
        assert_eq!(of.drops(&[], 1), None);
    }

    #[test]
    fn header_predicates_see_the_tracing_headers_of_table_events() {
        let of = transforms(
            "debezium.transforms=a,b,r\n\
            debezium.transforms.a.type=io.debezium.transforms.tracing.ActivateTracingSpan\n\
            debezium.transforms.b.type=io.debezium.transforms.tracing.ActivateTracingSpan\n\
            debezium.transforms.r.type=org.apache.kafka.connect.transforms.RegexRouter\n\
            debezium.transforms.r.regex=.*\n\
            debezium.transforms.r.replacement=traced\n\
            debezium.transforms.r.predicate=state\n\
            debezium.predicates=state\n\
            debezium.predicates.state.type=\
            org.apache.kafka.connect.transforms.predicates.HasHeaderKey\n\
            debezium.predicates.state.name=tracestate\n",
        );
        let start = || Start::new::<Origin<'_>>("t", Input::Change, &[]);
        let first = Question::Span { step: 0, header: "tracestate" };
        let second = Question::Span { step: 1, header: "tracestate" };
        assert!(matches!(walked(&of, start(), &[]), Walk::Ask(question) if question == first));
        assert!(
            matches!(walked(&of, start(), &[false]), Walk::Ask(question) if question == second)
        );
        assert_eq!(topic(walked(&of, start(), &[true])).as_deref(), Some("traced"));
        assert_eq!(topic(walked(&of, start(), &[false, true])).as_deref(), Some("traced"));
        assert_eq!(topic(walked(&of, start(), &[false, false])).as_deref(), Some("t"));
        let tombstone = Start::new::<Origin<'_>>("t", Input::Tombstone, &[]);
        assert!(matches!(walked(&of, tombstone, &[]), Walk::Ask(Question::Span { .. })));
        assert_eq!(
            topic(walked(&of, tombstone, &[false, false, false, false])).as_deref(),
            Some("t")
        );
    }

    #[test]
    fn the_create_half_of_a_key_change_follows_its_delete_half() {
        let of = transforms(
            "debezium.transforms=ts\n\
            debezium.transforms.ts.type=\
            io.debezium.connector.postgresql.transforms.timescaledb.TimescaleDb\n",
        );
        let hypertable = TableName::new("public", "h");
        let parent = Some(Parent { hypertable, aggregate: None });
        let chunk = Chunk {
            name: TableName::new("_timescaledb_internal", "c"),
            links: [Link { transform: 0, from: None, parent }].into(),
        };
        let start = || Start::new::<Origin<'_>>("t", Input::Change, &[]).chunk(Some(&chunk));
        assert!(matches!(walked(&of, start(), &[]), Walk::Ask(Question::Moved)));
        assert!(matches!(walked(&of, start(), &[true]), Walk::Ask(Question::Rechunked)));
        let plan = |answers: &[bool]| match walked(&of, start(), answers) {
            Walk::Done(Some(plan)) => (plan.place.topic, plan.chunks, plan.names),
            other => panic!("{other:?}"),
        };
        assert_eq!(plan(&[true, true]), ("t".into(), vec![], Names::Inherited));
        let moved = ("timescaledb.public.h".into(), vec![(0, 0)], Names::Link(0));
        assert_eq!(plan(&[true, false]), moved);
        assert_eq!(plan(&[false]), moved);
    }

    #[test]
    fn each_timescale_step_follows_its_own_links() {
        let of = transforms(
            "debezium.transforms=a,b,c\n\
            debezium.transforms.a.type=\
            io.debezium.connector.postgresql.transforms.timescaledb.TimescaleDb\n\
            debezium.transforms.b.type=\
            io.debezium.connector.postgresql.transforms.timescaledb.TimescaleDb\n\
            debezium.transforms.b.target.topic.prefix=second\n\
            debezium.transforms.c.type=\
            io.debezium.connector.postgresql.transforms.timescaledb.TimescaleDb\n",
        );
        let parent = |schema, table| {
            Some(Parent { hypertable: TableName::new(schema, table), aggregate: None })
        };
        let chunk = Chunk {
            name: TableName::new("_timescaledb_internal", "c"),
            links: [
                Link { transform: 0, from: None, parent: None },
                Link { transform: 1, from: None, parent: parent("public", "h") },
                Link { transform: 2, from: Some(1), parent: parent("public", "g") },
                Link { transform: 2, from: None, parent: None },
            ]
            .into(),
        };
        let start = Start::new::<Origin<'_>>("t", Input::Delete, &[]).chunk(Some(&chunk));
        let Walk::Done(Some(plan)) = walked(&of, start, &[]) else { panic!() };
        let created = Start::new::<Origin<'_>>("t", Input::Change, &[]).chunk(Some(&chunk));
        let Walk::Done(Some(inherited)) = walked(&of, created, &[true, true]) else { panic!() };
        assert_eq!((inherited.names, inherited.lost), (Names::Inherited, vec![]));
        assert_eq!(plan.place.topic, "timescaledb.public.g");
        assert_eq!(
            (plan.chunks, plan.names, plan.lost),
            (vec![(1, 1), (2, 2)], Names::Link(2), vec![0])
        );
    }

    #[test]
    fn a_table_router_after_the_outbox_needs_a_missing_key() {
        let of = transforms(
            "debezium.transforms=o,r\n\
            debezium.transforms.o.type=io.debezium.transforms.outbox.EventRouter\n\
            debezium.transforms.r.type=io.debezium.transforms.ByLogicalTableRouter\n\
            debezium.transforms.r.topic.regex=outbox\\\\.event\\\\.(.*)\n\
            debezium.transforms.r.topic.replacement=all.$1\n",
        );
        let start = |topic| Start::outbox(topic, (0, false, false), &[]);
        let order = "outbox.event.Order";
        assert!(matches!(walked(&of, start(order), &[]), Walk::Ask(Question::Keyless)));
        assert_eq!(topic(walked(&of, start(order), &[true])).as_deref(), Some("all.Order"));
        assert!(of.follow(start(order), &[false]).is_err());
        let unkeyed = |topic, answers: &[bool]| match walked(&of, start(topic), answers) {
            Walk::Done(Some(plan)) => plan.unkeyed,
            other => panic!("{other:?}"),
        };
        assert!(unkeyed(order, &[true]) && !unkeyed("other", &[]));
        assert_eq!(topic(walked(&of, start("other"), &[])).as_deref(), Some("other"));
    }

    #[test]
    fn shaping_options_are_read_as_java() {
        let listed = |text| srids(text).ok().map(<[i32]>::into_vec);
        for (text, expected) in [
            ("4326,", Some(vec![4326])),
            ("4326,,", Some(vec![4326])),
            ("+4326", Some(vec![4326])),
            ("4326 , -1", Some(vec![4326, -1])),
            (",", Some(vec![])),
            ("\t4326\u{b}", Some(vec![4326])),
            ("", None),
            (" ", None),
            (",4326", None),
            ("abc", None),
        ] {
            assert_eq!(listed(text), expected, "{text:?}");
        }
        for (text, expected) in [
            ("WKB", Some(Format::Wkb)),
            (" ewkb ", Some(Format::Ewkb)),
            ("", None),
            ("e wkb", None),
        ] {
            assert_eq!(Format::parse(text), expected, "{text:?}");
        }
        let text = "debezium.transforms=s,f\n\
            debezium.transforms.s.type=io.debezium.transforms.SwapGeometryCoordinates\n\
            debezium.transforms.f.type=io.debezium.transforms.GeometryFormatTransformer\n";
        let transforms =
            Transforms::new(&Properties::parse(text).expect("properties")).expect("transforms");
        let swap = transforms.shaping(0);
        assert!(matches!(swap, Some(Shaping::Swap(srids)) if **srids == [4326, 3857, 4269]));
        assert!(matches!(transforms.shaping(1), Some(Shaping::Format(Format::Wkb))));
    }
}
