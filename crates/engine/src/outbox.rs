use bumpalo::Bump;
use hashlink::LruCache;
use rivule_config::{any_case, flag};
use rivule_core::{
    Adjustment, Field as Column, FieldNamers, Form, Node, Row, Scalar, Schema, Source, Type,
};
use rivule_format::Codec;
use rivule_sink::Draft;
use serde::ser::SerializeMap;
use serde::{Deserialize, Serialize, Serializer};

use super::Error;
use super::channel::{Layout, late};
use super::context::Stamp;
use super::document::{Document, EmptyArrays, Expansion, Nulls};
use super::header::{Constant, write_constants};
use super::span::{Carried, Encoding, Tracer, context};
use super::transform::Plan;
use super::tree::Tree;

const PAYLOAD: &str = "payload";
const CONNECT_TIMESTAMP: &str = "org.apache.kafka.connect.data.Timestamp";
const DATE_CAST: &str = "class java.util.Date cannot be cast to class java.lang.Long (java.util.Date and java.lang.Long are in module java.base of loader 'bootstrap')";
const TIMES: [&str; 3] = [
    "io.debezium.time.Timestamp",
    "io.debezium.time.MicroTimestamp",
    "io.debezium.time.NanoTimestamp",
];

#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Settings {
    #[serde(rename = "type")]
    _type: String,
    #[serde(rename = "table.field.event.id")]
    id: String,
    #[serde(rename = "table.field.event.key")]
    key: String,
    #[serde(rename = "table.field.event.type")]
    _event_type: String,
    #[serde(rename = "table.field.event.timestamp")]
    timestamp: Option<String>,
    #[serde(rename = "table.field.event.payload")]
    payload: String,
    #[serde(rename = "table.field.event.schema.version")]
    version: Option<String>,
    #[serde(rename = "table.fields.additional.placement")]
    additional: String,
    #[serde(rename = "table.field.additional.missing", deserialize_with = "any_case")]
    missing: Missing,
    #[serde(rename = "table.op.invalid.behavior", deserialize_with = "any_case")]
    invalid: Invalid,
    #[serde(rename = "table.expand.json.payload", deserialize_with = "flag")]
    expand: bool,
    #[serde(rename = "field.name.adjustment.mode")]
    names: Option<Box<str>>,
    #[serde(rename = "table.json.payload.null.behavior", deserialize_with = "any_case")]
    nulls: Nulls,
    #[serde(rename = "table.json.payload.empty.array.behavior", deserialize_with = "any_case")]
    empty_arrays: EmptyArrays,
    #[serde(rename = "route.by.field")]
    route: String,
    #[serde(rename = "route.topic.regex")]
    pub regex: String,
    #[serde(rename = "route.topic.replacement")]
    pub replacement: String,
    #[serde(rename = "route.tombstone.on.empty.payload", deserialize_with = "flag")]
    tombstones: bool,
    #[serde(rename = "tracing.span.context.field")]
    trace_field: String,
    #[serde(rename = "tracing.span.context.format", deserialize_with = "any_case")]
    trace_encoding: Encoding,
    #[serde(rename = "tracing.operation.name")]
    trace_operation: String,
    #[serde(rename = "tracing.with.context.field.only", deserialize_with = "flag")]
    trace_required: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Missing {
    #[default]
    Error,
    Ignore,
}

#[derive(Debug, Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Invalid {
    #[default]
    Warn,
    Error,
    Fatal,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            _type: String::new(),
            id: "id".into(),
            key: "aggregateid".into(),
            _event_type: String::new(),
            timestamp: None,
            payload: PAYLOAD.into(),
            version: None,
            additional: String::new(),
            missing: Missing::default(),
            invalid: Invalid::default(),
            expand: false,
            names: None,
            nulls: Nulls::default(),
            empty_arrays: EmptyArrays::default(),
            route: "aggregatetype".into(),
            regex: "(?<routedByValue>.*)".into(),
            replacement: "outbox.event.${routedByValue}".into(),
            tombstones: false,
            trace_field: "tracingspancontext".into(),
            trace_encoding: Encoding::default(),
            trace_operation: "debezium-read".into(),
            trace_required: true,
        }
    }
}

struct Field {
    name: Box<str>,
    at: usize,
}

impl Invalid {
    fn refuse(self) -> Result<(), Error> {
        match self {
            Self::Warn => tracing::warn!("an update of an outbox row was ignored"),
            Self::Error => tracing::error!("an update of an outbox row was ignored"),
            Self::Fatal => return Err(Error::OutboxUpdate),
        }
        Ok(())
    }
}

pub struct Planned {
    invalid: Invalid,
    stamp: Option<(usize, Box<str>)>,
    outbox: Result<Box<Outbox>, Box<str>>,
    trace: Trace,
}

impl Planned {
    pub fn refuse(&self) -> Result<(), Error> {
        self.invalid.refuse()
    }

    pub fn trace<R: Row, S: Source>(
        &self,
        tracer: &Tracer,
        row: Option<&R>,
        stamp: &Stamp<S>,
    ) -> Result<Carried, Error> {
        let Trace { at, encoding, operation, required } = &self.trace;
        let scalar = at.zip(row).map(|(at, row)| row.scalar(at));
        match context(scalar.as_ref()) {
            None if *required => Ok(Carried::new()),
            text => tracer.record(stamp, operation, text, *encoding),
        }
    }

    pub fn truncate<R: Row, S: Source>(
        &self,
        tracer: Option<&Tracer>,
        stamp: &Stamp<S>,
    ) -> Result<(), Error> {
        if let Some(tracer) = tracer {
            self.trace::<R, S>(tracer, None, stamp)?;
        }
        Err(Error::OutboxTruncate)
    }

    pub fn ready<R: Row>(&self, row: &R) -> Result<&Outbox, Error> {
        match (&self.stamp, &self.outbox) {
            (Some((at, unsupported)), _) if row.scalar(*at) != Scalar::Null => {
                Err(Error::OutboxColumn(Box::from(&**unsupported)))
            }
            (_, Ok(outbox)) => Ok(outbox),
            (_, Err(column)) => Err(Error::OutboxColumn(Box::from(&**column))),
        }
    }
}

pub struct Outbox {
    name: Box<str>,
    pub step: usize,
    pub lists: Box<[Constant]>,
    route: usize,
    key: usize,
    payload: usize,
    version: Option<usize>,
    partition: Option<usize>,
    fields: Option<Box<[Field]>>,
    headers: Box<[(Field, Codec)]>,
    expansion: Option<(Expansion, Adjustment)>,
    tombstones: bool,
}

struct Trace {
    at: Option<usize>,
    encoding: Encoding,
    operation: Box<str>,
    required: bool,
}

const ENVELOPES: usize = 10_000;

#[derive(Default)]
pub struct Envelopes {
    versions: hashbrown::HashMap<(usize, Option<i32>), Envelope>,
    schemas: hashbrown::HashMap<usize, LruCache<Box<[u8]>, Box<str>>>,
}

struct Envelope {
    route: Box<str>,
    payload: Box<[u8]>,
    expanded: bool,
}

pub type Outlets = Tree<Option<Plan>, Option<Outlet>, 1>;
pub type Routes = hashbrown::HashMap<Vec<u8>, Outlets>;

pub struct Outlet {
    pub topic: Box<str>,
    pub headers: Box<[Constant]>,
    key: Codec,
    keyed: bool,
    value: Codec,
}

fn names(mode: Option<&str>) -> Result<Adjustment, Error> {
    let Some(mode) = mode else { return Ok(Adjustment::None) };
    let mode = serde_json::Value::String(mode.trim().to_ascii_lowercase());
    serde_json::from_value(mode).map_err(|_| Error::Option("field.name.adjustment.mode"))
}

pub struct Event<'a, R> {
    row: &'a R,
    pub route: &'a str,
    pub version: Option<i32>,
    partition: Option<i32>,
    pub document: Option<Document<'a>>,
    tombstone: bool,
    pub dead: bool,
}

impl<R: Row> Event<'_, R> {
    pub fn keyless(&self, outbox: &Outbox) -> bool {
        self.row.scalar(outbox.key) == Scalar::Null
    }
}

pub struct Value<'a, R> {
    pub outbox: &'a Outbox,
    pub event: &'a Event<'a, R>,
    pub form: Form,
}

struct Payload<'a, R>(&'a Value<'a, R>);

#[derive(Clone, Copy, PartialEq, Eq)]
enum Place {
    Header,
    Envelope,
    Partition,
}

#[derive(Clone, Copy)]
enum Role {
    Payload,
    Timestamp,
    Envelope,
    Field,
}

fn position(row: &Schema<'_>, name: &str, kind: Option<Type>, role: Role) -> Result<usize, Error> {
    let Some(at) = row.fields.iter().flatten().position(|field| field.name == name) else {
        return Err(Error::OutboxColumn(
            match role {
                Role::Payload => format!("Unable to find payload field {name} in event"),
                Role::Timestamp => format!("Unable to find timestamp field {name} in event"),
                Role::Envelope => format!("Unable to find field {name} in event"),
                Role::Field => format!("{name} is not a valid field name"),
            }
            .into(),
        ));
    };
    match kind {
        Some(kind) if column(row, at).schema.as_ref().r#type != kind => {
            let kind = serde_json::to_value(kind)?;
            let kind = kind.as_str().unwrap_or_default().to_ascii_uppercase();
            Err(Error::OutboxColumn(format!("Field '{name}' is not of type {kind}").into()))
        }
        _ => Ok(at),
    }
}

fn stamp(settings: &Settings, row: &Schema<'_>) -> Result<Option<(usize, Box<str>)>, Error> {
    position(row, &settings.payload, None, Role::Payload)?;
    let Some(name) = &settings.timestamp else { return Ok(None) };
    let at = position(row, name, Some(Type::Int64), Role::Timestamp)?;
    Ok(match column(row, at).schema.as_ref().name.as_deref() {
        Some(name) if TIMES.contains(&name) => None,
        Some(CONNECT_TIMESTAMP) => Some((at, DATE_CAST.into())),
        Some(name) => {
            Some((at, format!("Unsupported field type {name} for event timestamp").into()))
        }
        None => Some((
            at,
            "Unsupported field type INT64 (without logical schema name) for event timestamp".into(),
        )),
    })
}

fn column<'s, 'a>(row: &'s Schema<'a>, at: usize) -> &'s Column<'a> {
    &row.fields.as_deref().unwrap_or_default()[at]
}

impl Outbox {
    pub async fn new(
        settings: &Settings,
        (step, lists): (usize, Box<[Constant]>),
        name: &str,
        row: &Schema<'static>,
        layout: &Layout,
    ) -> Result<Self, Error> {
        let schema = |at| column(row, at).schema.as_ref();
        let mut placements = Vec::new();
        for text in settings.additional.split(',').filter(|text| !text.trim().is_empty()) {
            let mut parts = text.split(':').map(str::trim);
            let column = parts.next().unwrap_or_default();
            let place = parts.next().map(str::to_ascii_lowercase);
            let place = match place.as_deref().filter(|_| text.matches(':').count() < 3) {
                Some("header") => Place::Header,
                Some("envelope") => Place::Envelope,
                Some("partition") => Place::Partition,
                _ => return Err(Error::Placement(text.into())),
            };
            placements.push((column, place, parts.next().unwrap_or(column)));
        }
        let payload = position(row, &settings.payload, None, Role::Payload)?;
        let id = Field { name: "id".into(), at: position(row, &settings.id, None, Role::Field)? };
        let enveloped = placements.iter().any(|&(_, place, _)| place == Place::Envelope);
        let version = settings.version.as_deref().filter(|_| enveloped);
        let version =
            version.map(|name| position(row, name, Some(Type::Int32), Role::Field)).transpose()?;
        let route = || position(row, &settings.route, Some(Type::String), Role::Field);
        let routed = enveloped.then(route).transpose()?;
        let ignores = |column| {
            settings.missing == Missing::Ignore
                && row.fields.iter().flatten().all(|field| field.name != column)
        };
        let mut fields = Vec::new();
        for &(column, _, alias) in
            placements.iter().filter(|(_, place, _)| *place == Place::Envelope)
        {
            if !ignores(column) {
                let at = position(row, column, None, Role::Envelope)?;
                fields.push(Field { name: alias.into(), at });
            }
        }
        let (mut headers, mut partition) = (vec![id], None);
        for &(column, place, alias) in &placements {
            match place {
                _ if ignores(column) => {}
                Place::Envelope => {}
                Place::Header => headers.push(Field {
                    name: alias.into(),
                    at: position(row, column, None, Role::Field)?,
                }),
                Place::Partition => {
                    partition = Some(position(row, column, Some(Type::Int32), Role::Field)?);
                }
            }
        }
        let key = position(row, &settings.key, None, Role::Field)?;
        let route = routed.map_or_else(route, Ok)?;
        let mut encoded = Vec::with_capacity(headers.len());
        for field in headers {
            let codec = layout.header_codec(schema(field.at)).await?;
            encoded.push((field, codec));
        }
        Ok(Self {
            name: name.into(),
            step,
            lists,
            route,
            key,
            payload,
            version,
            partition,
            fields: enveloped.then(|| fields.into()),
            headers: encoded.into(),
            expansion: if settings.expand {
                let expansion =
                    Expansion { nulls: settings.nulls, empty_arrays: settings.empty_arrays };
                Some((expansion, names(settings.names.as_deref())?))
            } else {
                None
            },
            tombstones: settings.tombstones,
        })
    }

    pub async fn plan(
        settings: &Settings,
        step: (usize, Box<[Constant]>),
        name: &str,
        row: &Schema<'static>,
        layout: &Layout,
    ) -> Result<Planned, Error> {
        let invalid = settings.invalid;
        let outbox = match Self::new(settings, step, name, row, layout).await {
            Ok(outbox) => Ok(Box::new(outbox)),
            Err(Error::OutboxColumn(column)) => Err(column),
            Err(error) => return Err(error),
        };
        let (stamp, outbox) = match stamp(settings, row) {
            Ok(stamp) => (stamp, outbox),
            Err(Error::OutboxColumn(column)) => (None, Err(column)),
            Err(error) => return Err(error),
        };
        let trace = Trace {
            at: position(row, &settings.trace_field, Some(Type::String), Role::Field).ok(),
            encoding: settings.trace_encoding,
            operation: settings.trace_operation.as_str().into(),
            required: settings.trace_required,
        };
        Ok(Planned { invalid, stamp, outbox, trace })
    }

    pub fn read<'a, R: Row>(
        &self,
        row: &'a R,
        arena: &'a Bump,
        namers: &mut FieldNamers,
    ) -> Result<Event<'a, R>, Error> {
        let text = |scalar| match scalar {
            Scalar::Text(text) => Some(text),
            Scalar::Hashed(hex) => Some(&*arena.alloc_str(&hex)),
            _ => None,
        };
        let route = text(row.scalar(self.route)).ok_or(Error::OutboxRoute)?;
        let number = |at: Option<usize>| match row.scalar(at?) {
            Scalar::Int(value) => value.try_into().ok(),
            _ => None,
        };
        let payload = row.scalar(self.payload);
        let null = payload == Scalar::Null;
        let payload = text(payload);
        let blank = null || payload.is_some_and(|text| text.bytes().all(|byte| byte <= b' '));
        let document = self.expansion.and_then(|(expansion, names)| match payload {
            Some(text) => expansion
                .parse(text, arena, namers.get(names))
                .inspect_err(|error| tracing::warn!(%error, "an outbox payload stays text"))
                .ok(),
            None if null => None,
            None => {
                tracing::warn!("an outbox payload is not text, so it was not expanded");
                None
            }
        });
        Ok(Event {
            row,
            route,
            version: number(self.version),
            partition: number(self.partition),
            document,
            tombstone: blank && self.tombstones,
            dead: blank && self.tombstones || self.fields.is_none() && null,
        })
    }

    pub fn envelope<'e, R: Row>(
        &self,
        envelopes: &'e mut Envelopes,
        row: &Schema<'static>,
        event: &Event<'_, R>,
        scratch: &mut Vec<u8>,
    ) -> Result<&'e str, Error> {
        if self.fields.is_none() {
            return Ok("");
        }
        scratch.clear();
        match &event.document {
            Some(document) => serde_json::to_writer(&mut *scratch, &document.shape)?,
            None => {
                serde_json::to_writer(&mut *scratch, column(row, self.payload).schema.as_ref())?;
            }
        }
        let payload = scratch.as_slice();
        let Envelopes { versions, schemas } = envelopes;
        if self.version.is_none() {
            let known = schemas.entry(self.step).or_insert_with(|| LruCache::new(ENVELOPES));
            if !known.contains_key(payload) {
                known.insert(payload.into(), event.route.into());
            }
            return Ok(known.get(payload).map_or("", |route| &**route));
        }
        let expanded = event.document.is_some();
        let envelope = versions.entry((self.step, event.version)).or_insert_with(|| Envelope {
            route: event.route.into(),
            payload: payload.into(),
            expanded,
        });
        let null = event.row.scalar(self.payload) == Scalar::Null;
        if !null && (expanded || envelope.expanded) && *envelope.payload != *payload {
            return Err(Error::OutboxVersion(event.version));
        }
        Ok(&envelope.route)
    }

    pub fn headers(&self) -> impl Iterator<Item = &str> {
        let lists = self.lists.iter().map(|(name, _)| &**name);
        lists.chain(self.headers.iter().map(|(field, _)| &*field.name))
    }

    pub async fn outlet<R>(
        &self,
        topic: &str,
        named: &str,
        headers: Box<[Constant]>,
        row: &Schema<'static>,
        (event, keyed): (&Event<'_, R>, bool),
        layout: &Layout,
    ) -> Result<Outlet, Error> {
        let schema = |at| column(row, at).schema.as_ref();
        let payload = event.document.map_or_else(
            || Node::from(schema(self.payload)),
            |document| document.shape.schema(Some(&column(row, self.payload).name)).into(),
        );
        let whole = if let Some(fields) = &self.fields {
            let name = match self.name.rsplit_once('.') {
                Some((space, last)) => format!("{space}.{named}.{last}"),
                None => format!("{named}.{}", self.name),
            };
            let envelope =
                Schema { name: Some(name.into()), version: event.version, ..Type::Struct.into() };
            fields
                .iter()
                .fold(envelope.field(PAYLOAD, payload), |schema, Field { name, at }| {
                    schema.field(&**name, column(row, *at).schema.as_ref())
                })
                .into()
        } else {
            payload
        };
        Ok(Outlet {
            topic: topic.into(),
            headers,
            key: layout.key_codec(topic, schema(self.key)).await?,
            keyed,
            value: layout.payload_codec(topic, whole.as_ref()).await?,
        })
    }

    pub fn write<R: Row>(
        &self,
        event: &Event<'_, R>,
        outlet: &Outlet,
        mut draft: Draft<'_>,
    ) -> Result<(), Error> {
        let value = |at| move |form| event.row.value(at, form);
        draft.partition(event.partition);
        let is_null = |at| event.row.scalar(at) == Scalar::Null;
        if outlet.keyed && !outlet.key.is_null() && (outlet.key.writes_null() || !is_null(self.key))
        {
            draft.key(|out| outlet.key.encode(value(self.key), out))?;
            late(&mut draft, &outlet.key);
        }
        for (Field { name, at }, codec) in &self.headers {
            draft.header(name, |out| codec.encode(value(*at), out))?;
        }
        if !outlet.value.is_null()
            && (!event.dead || !event.tombstone && outlet.value.writes_null())
        {
            let value = |form| Value { outbox: self, event, form };
            draft.value(|out| outlet.value.encode(value, out))?;
            late(&mut draft, &outlet.value);
        }
        write_constants(&outlet.headers, &mut draft)?;
        draft.finish();
        Ok(())
    }
}

impl<R: Row> Serialize for Payload<'_, R> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Value { outbox, event, form } = self.0;
        match &event.document {
            Some(document) => document.with(*form).serialize(serializer),
            None => event.row.value(outbox.payload, *form).serialize(serializer),
        }
    }
}

impl<R: Row> Serialize for Value<'_, R> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Some(fields) = &self.outbox.fields else {
            return Payload(self).serialize(serializer);
        };
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry(PAYLOAD, &Payload(self))?;
        for Field { name, at } in fields {
            map.serialize_entry(name, &self.event.row.value(*at, self.form))?;
        }
        map.end()
    }
}
