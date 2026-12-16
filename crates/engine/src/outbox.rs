use bumpalo::Bump;
use rivule_core::{Change, Description, Field as Column, Form, Node, Row, Scalar, Schema, Type};
use rivule_format::{Codec, Format, Role};
use rivule_sink::Draft;
use serde::ser::SerializeMap;
use serde::{Deserialize, Serialize, Serializer};

use super::Error;
use super::document::{Document, EmptyArrays, Expansion, Nulls};
use super::header::{Constant, OLD_KEY, write_context, write_moved};

const PAYLOAD: &str = "payload";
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
    #[serde(rename = "table.field.additional.missing")]
    missing: Missing,
    #[serde(rename = "table.op.invalid.behavior")]
    invalid: Invalid,
    #[serde(rename = "table.expand.json.payload")]
    expand: bool,
    #[serde(rename = "table.json.payload.null.behavior")]
    nulls: Nulls,
    #[serde(rename = "table.json.payload.empty.array.behavior")]
    empty_arrays: EmptyArrays,
    #[serde(rename = "route.by.field")]
    route: String,
    #[serde(rename = "route.topic.regex")]
    pub regex: String,
    #[serde(rename = "route.topic.replacement")]
    pub replacement: String,
    #[serde(rename = "route.tombstone.on.empty.payload")]
    tombstones: bool,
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
enum Invalid {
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
            nulls: Nulls::default(),
            empty_arrays: EmptyArrays::default(),
            route: "aggregatetype".into(),
            regex: "(?<routedByValue>.*)".into(),
            replacement: "outbox.event.${routedByValue}".into(),
            tombstones: false,
        }
    }
}

struct Field {
    name: Box<str>,
    at: usize,
}

pub struct Outbox {
    topic: Box<str>,
    row: Schema<'static>,
    route: usize,
    key: usize,
    payload: usize,
    version: Option<usize>,
    partition: Option<usize>,
    fields: Option<Box<[Field]>>,
    headers: Box<[(Field, Codec)]>,
    key_header: Option<Codec>,
    expansion: Option<Expansion>,
    invalid: Invalid,
    tombstones: bool,
}

type Accepted<R> = Option<(R, Option<<R as Row>::Key>)>;

pub struct Outlet {
    pub topic: Box<str>,
    key: Codec,
    value: Codec,
}

pub struct Event<'a, R> {
    row: &'a R,
    pub route: &'a str,
    pub version: Option<i32>,
    partition: Option<i32>,
    pub document: Option<Document<'a>>,
    tombstone: bool,
}

struct Value<'a, R> {
    outbox: &'a Outbox,
    event: &'a Event<'a, R>,
    form: Form,
}

struct Payload<'a, R>(&'a Value<'a, R>);

fn position(row: &Schema<'_>, name: &str, kind: Option<Type>) -> Result<usize, Error> {
    let fits = |schema: &Schema<'_>| kind.is_none_or(|kind| schema.r#type == kind);
    let mut fields = row.fields.iter().flatten();
    fields
        .position(|field| field.name == name && fits(field.schema.as_ref()))
        .ok_or_else(|| Error::OutboxColumn(name.into()))
}

fn column<'s>(row: &'s Schema<'static>, at: usize) -> &'s Column<'static> {
    &row.fields.as_deref().unwrap_or_default()[at]
}

impl Outbox {
    pub async fn new(
        settings: &Settings,
        table: Description<'_>,
        header: &Format,
    ) -> Result<Self, Error> {
        let row = table.row;
        let schema = |at| column(&row, at).schema.as_ref();
        if let Some(name) = &settings.timestamp {
            let at = position(&row, name, Some(Type::Int64))?;
            if !schema(at).name.as_deref().is_some_and(|name| TIMES.contains(&name)) {
                return Err(Error::OutboxColumn(name.as_str().into()));
            }
        }
        let id = Field { name: "id".into(), at: position(&row, &settings.id, None)? };
        let (mut headers, mut fields, mut partition) = (vec![id], None::<Vec<_>>, None);
        for text in settings.additional.split(',').filter(|text| !text.trim().is_empty()) {
            let mut parts = text.split(':').map(str::trim);
            let column = parts.next().unwrap_or_default();
            let place = parts.next().map(str::to_ascii_lowercase);
            let place = place.as_deref().filter(|_| text.matches(':').count() < 3);
            let kind = (place == Some("partition")).then_some(Type::Int32);
            if place == Some("envelope") {
                fields.get_or_insert_default();
            }
            if settings.missing == Missing::Ignore && position(&row, column, None).is_err() {
                continue;
            }
            let at = position(&row, column, kind)?;
            let field = Field { name: parts.next().unwrap_or(column).into(), at };
            match place {
                Some("header") => headers.push(field),
                Some("envelope") => fields.get_or_insert_default().push(field),
                Some("partition") => partition = Some(at),
                _ => return Err(Error::Placement(text.into())),
            }
        }
        let mut encoded = Vec::with_capacity(headers.len());
        for field in headers {
            let codec = header.codec("", Role::Value, schema(field.at)).await?;
            encoded.push((field, codec));
        }
        let version = settings.version.as_deref().filter(|_| fields.is_some());
        Ok(Self {
            topic: table.topic.into(),
            route: position(&row, &settings.route, Some(Type::String))?,
            key: position(&row, &settings.key, None)?,
            payload: position(&row, &settings.payload, None)?,
            version: version.map(|name| position(&row, name, Some(Type::Int32))).transpose()?,
            partition,
            fields: fields.map(Into::into),
            headers: encoded.into(),
            key_header: match &table.key {
                Some(key) => Some(header.codec("", Role::Value, key).await?),
                None => None,
            },
            expansion: settings.expand.then_some(Expansion {
                nulls: settings.nulls,
                empty_arrays: settings.empty_arrays,
            }),
            invalid: settings.invalid,
            tombstones: settings.tombstones,
            row,
        })
    }

    pub fn accept<R: Row>(&self, change: Change<R>) -> Result<Accepted<R>, Error> {
        match change {
            Change::Read(row) | Change::Create(row) => return Ok(Some((row, None))),
            Change::Update(Some(old), new) if old.key() != new.key() => {
                return Ok(Some((new, old.key())));
            }
            Change::Delete(_) | Change::Truncate => {}
            Change::Update(..) => match self.invalid {
                Invalid::Warn => tracing::warn!("an update of an outbox row was ignored"),
                Invalid::Error => tracing::error!("an update of an outbox row was ignored"),
                Invalid::Fatal => return Err(Error::OutboxUpdate),
            },
        }
        Ok(None)
    }

    pub fn read<'a, R: Row>(&self, row: &'a R, arena: &'a Bump) -> Result<Event<'a, R>, Error> {
        let Scalar::Text(route) = row.scalar(self.route) else { return Err(Error::OutboxRoute) };
        let number = |at: Option<usize>| match row.scalar(at?) {
            Scalar::Int(value) => value.try_into().ok(),
            _ => None,
        };
        let payload = row.scalar(self.payload);
        let blank = match payload {
            Scalar::Null => true,
            Scalar::Text(text) => text.bytes().all(|byte| byte <= b' '),
            _ => false,
        };
        let document = self.expansion.and_then(|expansion| match payload {
            Scalar::Text(text) => expansion
                .parse(text, arena)
                .inspect_err(|error| tracing::warn!(%error, "an outbox payload stays text"))
                .ok(),
            Scalar::Null => None,
            _ => {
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
        })
    }

    pub const fn topic(&self) -> &str {
        &self.topic
    }

    fn schema(&self, at: usize) -> &Schema<'_> {
        column(&self.row, at).schema.as_ref()
    }

    pub async fn outlet<R>(
        &self,
        topic: &str,
        event: &Event<'_, R>,
        key: &Format,
        value: &Format,
    ) -> Result<Outlet, Error> {
        let payload = event.document.map_or_else(
            || Node::from(self.schema(self.payload)),
            |document| document.shape.schema(Some(&column(&self.row, self.payload).name)).into(),
        );
        let schema = if let Some(fields) = &self.fields {
            let envelope = Schema {
                name: Some(format!("{}.{}.Value", self.topic, event.route).into()),
                version: event.version,
                ..Type::Struct.into()
            };
            fields
                .iter()
                .fold(envelope.field(PAYLOAD, payload), |schema, Field { name, at }| {
                    schema.field(&**name, self.schema(*at))
                })
                .into()
        } else {
            payload
        };
        Ok(Outlet {
            topic: topic.into(),
            key: key.codec(topic, Role::Key, self.schema(self.key)).await?,
            value: value.codec(topic, Role::Value, schema.as_ref()).await?,
        })
    }

    pub fn write<R: Row>(
        &self,
        event: &Event<'_, R>,
        old_key: Option<R::Key>,
        outlet: &Outlet,
        context: &[Constant],
        mut draft: Draft<'_>,
    ) -> Result<(), Error> {
        let value = |at| move |form| event.row.value(at, form);
        draft.partition(event.partition);
        let is_null = |at| event.row.scalar(at) == Scalar::Null;
        if outlet.key.is_text() || !is_null(self.key) {
            draft.key(|out| outlet.key.encode(value(self.key), out))?;
        }
        let moved = old_key.map(|key| (OLD_KEY, key));
        write_moved(&mut draft, moved, self.key_header.as_ref())?;
        write_context(context, &mut draft)?;
        for (Field { name, at }, codec) in &self.headers {
            draft.header(name, |out| codec.encode(value(*at), out))?;
        }
        let bare = self.fields.is_none() && is_null(self.payload);
        if !event.tombstone && (outlet.value.is_text() || !bare) {
            let value = |form| Value { outbox: self, event, form };
            draft.value(|out| outlet.value.encode(value, out))?;
        }
        draft.finish();
        Ok(())
    }
}

impl<R: Row> Serialize for Payload<'_, R> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Value { outbox, event, form } = self.0;
        match &event.document {
            Some(document) => document.serialize(serializer),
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
