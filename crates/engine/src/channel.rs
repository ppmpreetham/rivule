use std::hash::{DefaultHasher, Hash, Hasher};

use rivule_config::Properties;
use rivule_core::{Description, Fields, Form, Operation, Row, Schema, Source, Type};
use rivule_format::{Codec, Format, Plain, Role, Settings};
use rivule_sink::{Demands, Draft};
use serde_json::to_string;

use super::Error;
use super::context::{Stamp, envelope_schema, reference_schema};
use super::header::{CONTEXT, Constant, Plain as PlainFields};
use super::outbox::{Event as Routed, Outbox, Outlet, Outlets, Routes};
use super::route::Destination;
use super::transform::{Deletes, Input, Plan, Start, Transforms, Unwrap};
use super::tree::{Question, Tree};
use super::view::{Event, Keyed, View};

const TEXT: Format = Format::Plain(Plain::Text);

pub struct Layout {
    pub key: Format,
    pub value: Format,
    header: Format,
    pub transforms: Transforms,
    demands: Demands,
    pub context: Box<[Constant]>,
    pub text: Codec,
}

pub struct Channel {
    pub shape: u64,
    pub slot: usize,
    pub topic: Box<str>,
    pub key: Option<Schema<'static>>,
    pub row: Schema<'static>,
    pub key_header: Option<Codec>,
}

pub type Paths = Tree<Option<Plan>, Option<Path>, 3>;

pub enum Path {
    Table(Box<Table>),
    Outbox(Box<Outbox>, Routes),
    Tombstone(Tombstone),
    Notice(Announcement),
}

pub struct Table {
    pub address: Address,
    pub value: Codec,
    pub null: Option<Codec>,
    pub unwrap: Option<usize>,
    pub shared: usize,
    pub lists: Box<[List]>,
    pub reference_headers: Box<[Option<Codec>]>,
    pub echoes: Box<[Constant]>,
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
}

fn format(properties: &Properties, section: &str) -> Result<Format, Error> {
    Ok(properties.section::<Settings>(section)?.try_into()?)
}

impl Layout {
    pub async fn new(
        properties: &Properties,
        context: Option<[&str; 4]>,
        demands: Demands,
    ) -> Result<Self, Error> {
        let header = format(properties, "debezium.format.header")?;
        if !matches!(header, Format::Plain(Plain::Json { .. })) {
            return Err(Error::Header);
        }
        let text = if demands.raw_headers { &TEXT } else { &header };
        let text = text.codec("", Role::Value, &Type::String.into()).await?;
        let context = context.into_iter().flat_map(|values| CONTEXT.into_iter().zip(values));
        let context = context.map(|(name, value)| {
            let mut bytes = Vec::new();
            text.encode(|_| value, &mut bytes)?;
            Ok::<_, Error>((name.into(), bytes.into()))
        });
        Ok(Self {
            context: context.collect::<Result<_, _>>()?,
            text,
            demands,
            key: format(properties, "debezium.format.key")?,
            value: if demands.schemas {
                Format::Plain(Plain::Json { schemas: true })
            } else {
                format(properties, "debezium.format.value")?
            },
            header,
            transforms: Transforms::new(properties)?,
        })
    }

    pub fn answer<R: Row, S: Source>(
        &self,
        question: Question,
        event: &Event<R>,
        stamp: &Stamp<S>,
    ) -> Result<bool, Error> {
        match question {
            Question::Moved => Ok(event.moved.is_some()),
            Question::Field { step, unwrap } => {
                let view = View::new(event, self.transforms.unwrap(unwrap), stamp, Form::Java);
                view.map_or(Ok(false), |view| self.transforms.test(step, &view))
            }
        }
    }

    pub async fn header_codec(&self, schema: &Schema<'_>) -> Result<Codec, Error> {
        self.codec(self.demands.raw_headers, &self.header, "", Role::Value, schema).await
    }

    pub async fn key_codec(&self, topic: &str, schema: &Schema<'_>) -> Result<Codec, Error> {
        self.codec(self.demands.raw_text, &self.key, topic, Role::Key, schema).await
    }

    pub async fn payload_codec(&self, topic: &str, schema: &Schema<'_>) -> Result<Codec, Error> {
        let raw = self.demands.raw_text && schema.r#type == Type::String;
        self.codec(raw, &self.value, topic, Role::Value, schema).await
    }

    async fn codec(
        &self,
        raw: bool,
        format: &Format,
        topic: &str,
        role: Role,
        schema: &Schema<'_>,
    ) -> Result<Codec, Error> {
        if raw && let Ok(codec) = TEXT.codec(topic, role, schema).await {
            return Ok(codec);
        }
        Ok(format.codec(topic, role, schema).await?)
    }

    fn headers(&self) -> impl Iterator<Item = &str> {
        self.context.iter().map(|(name, _)| &**name)
    }

    pub async fn define(&self, slot: usize, table: Description<'_>) -> Result<Channel, Error> {
        let Description { topic, key, row } = table;
        let key = key.map(|key| Schema {
            name: key.name.or_else(|| Some(format!("{topic}.Key").into())),
            ..key
        });
        let key_header = match &key {
            Some(key) => Some(self.header_codec(key).await?),
            None => None,
        };
        let mut shape = DefaultHasher::new();
        to_string(&(&key, &row))?.hash(&mut shape);
        Ok(Channel { shape: shape.finish(), slot, topic: topic.into(), key, row, key_header })
    }

    pub async fn path<'t, S: Source>(
        &self,
        paths: &'t mut Paths,
        channel: &Channel,
        input: Input,
        ask: impl FnMut(Question) -> Result<bool, Error>,
    ) -> Result<Option<&'t mut Path>, Error> {
        let walk = |answers: &[bool]| {
            let headers = self.headers().collect::<Vec<_>>();
            self.transforms.follow(Start::new::<S>(&channel.topic, input, &headers), answers)
        };
        let build = async |plan: &Option<Plan>| match plan {
            Some(plan) => self.build::<S>(plan, channel).await.map(Some),
            None => Ok(None),
        };
        Ok(paths.find(input as usize, ask, walk, build).await?.as_mut())
    }

    async fn build<S: Source>(&self, plan: &Plan, channel: &Channel) -> Result<Path, Error> {
        let Channel { key, row, .. } = channel;
        let key = key.as_ref();
        if plan.dead {
            let address = self.address(&plan.place, key).await?;
            let headers = self.echoes::<S>(&plan.echoes).await?;
            return Ok(Path::Tombstone(Tombstone { address, headers }));
        }
        Ok(match plan.outbox.zip(self.transforms.outbox(plan.outbox)) {
            Some((step, settings)) => {
                let name = &plan.place.value_name;
                let outbox = Outbox::new(settings, step, name, row, self).await?;
                Path::Outbox(outbox.into(), Routes::new())
            }
            None => Path::Table(self.table::<S>(plan, key, row).await?.into()),
        })
    }

    pub async fn announcement<'t>(
        &self,
        paths: &'t mut Paths,
        channel: &Channel,
        value: &impl Fields,
    ) -> Result<Option<&'t mut Path>, Error> {
        let ask = |question| match question {
            Question::Moved => Ok(false),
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
        Ok(paths.find(0, ask, walk, build).await?.as_mut())
    }

    pub async fn outlet<'t, S: Source>(
        &self,
        routes: &'t mut Outlets,
        outbox: &Outbox,
        row: &Schema<'static>,
        event: &Routed<'_, impl Row>,
        ask: impl FnMut(Question) -> Result<bool, Error>,
    ) -> Result<Option<&'t mut Outlet>, Error> {
        let walk = |answers: &[bool]| {
            let topic = self.transforms.route(outbox.step, event.route);
            let headers = self.headers().chain(outbox.headers()).collect::<Vec<_>>();
            let start = Start::outbox(&topic, outbox.step, event.dead, &headers);
            self.transforms.follow(start, answers)
        };
        let build = async |plan: &Option<Plan>| {
            let Some(plan) = plan else { return Ok(None) };
            let echoes = self.echoes::<S>(&plan.echoes).await?;
            let topic = &plan.place.topic;
            outbox.outlet(topic, echoes, row, event, self).await.map(Some)
        };
        Ok(routes.find(0, ask, walk, build).await?.as_mut())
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

    async fn table<S: Source>(
        &self,
        plan: &Plan,
        key: Option<&Schema<'_>>,
        row: &Schema<'static>,
    ) -> Result<Table, Error> {
        let Plan { place, unwrap: unwrap_at, shared, changed, echoes, .. } = plan;
        let address = self.address(place, key).await?;
        let row = renamed(row, &place.value_name);
        let (mut references, mut null) = (Vec::new(), None);
        let value = match self.transforms.unwrap(*unwrap_at) {
            None => {
                let schema = envelope_schema::<S>(&place.envelope_name, &row);
                self.value.codec(&place.topic, Role::Value, &schema).await?
            }
            Some(unwrap) => {
                for header in &unwrap.headers {
                    references.push(match reference_schema::<S>(header) {
                        Some(schema) => Some(self.header_codec(&schema).await?),
                        None => None,
                    });
                }
                if unwrap.deletes == Deletes::Tombstone && self.value.writes_null() {
                    null = Some(self.value.codec(&place.topic, Role::Value, &row).await?);
                }
                let schema = flat_schema::<S>(unwrap, Schema { optional: false, ..row });
                self.value.codec(&place.topic, Role::Value, &schema).await?
            }
        };
        let mut lists = Vec::new();
        for (step, names) in
            changed.iter().filter_map(|&at| Some((at, self.transforms.changed(at)?)))
        {
            for (name, changed) in [(&names.different, true), (&names.same, false)] {
                let Some(name) = name else { continue };
                let items = Schema::from(Type::String).optional();
                let list = Schema::array(items).optional();
                let list = Schema { name: Some(name.as_str().into()), ..list };
                let codec = self.header_codec(&list).await?;
                lists.push(List { step, name: name.as_str().into(), changed, codec });
            }
        }
        Ok(Table {
            address,
            value,
            null,
            unwrap: *unwrap_at,
            shared: *shared,
            lists: lists.into(),
            reference_headers: references.into(),
            echoes: self.echoes::<S>(echoes).await?,
        })
    }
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
    pub fn write(&self, draft: &mut Draft<'_>, key: impl Fields) -> Result<(), Error> {
        let Some(codec) = &self.key else { return Ok(()) };
        let identity = self.identity.as_ref();
        Ok(draft.key(|out| codec.encode(|form| Keyed { key, identity, form }, out))?)
    }
}
