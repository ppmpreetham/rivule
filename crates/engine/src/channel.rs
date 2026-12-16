use rivule_config::Properties;
use rivule_core::{Description, Fields, Operation, Row, Schema, Source, Type};
use rivule_format::{Codec, Format, Plain, Role, Settings};
use rivule_sink::Draft;

use super::Error;
use super::context::{envelope_schema, reference_schema};
use super::header::Constant;
use super::outbox::{Event, Outbox, Outlet};
use super::route::Destination;
use super::transform::{Deletes, Input, Plan, Transforms, Unwrap};
use super::view::Keyed;

const CONTEXT: &str = "__debezium.context.";

pub struct Layout {
    pub key: Format,
    pub value: Format,
    header: Format,
    pub transforms: Transforms,
    tombstones: bool,
}

pub struct Channel {
    pub path: Path,
    pub delete: Delete,
    pub tombstone: Option<Tombstone>,
    pub key_header: Option<Codec>,
}

pub enum Path {
    Table(Box<Table>),
    Outbox(Box<Outbox>),
}

pub enum Delete {
    Same,
    Dropped,
    Own(Box<Table>),
}

pub struct Table {
    pub address: Address,
    pub value: Codec,
    pub null: Option<Codec>,
    pub unwrap: Option<usize>,
    pub lists: Box<[List]>,
    pub reference_headers: Box<[Option<Codec>]>,
    pub echoes: Box<[Constant]>,
}

pub struct List {
    pub name: Box<str>,
    pub changed: bool,
    pub codec: Codec,
}

pub struct Notice {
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
    pub fn new(properties: &Properties, tombstones: bool) -> Result<Self, Error> {
        let header = format(properties, "debezium.format.header")?;
        if !matches!(header, Format::Plain(Plain::Json { .. })) {
            return Err(Error::Header);
        }
        Ok(Self {
            key: format(properties, "debezium.format.key")?,
            value: format(properties, "debezium.format.value")?,
            header,
            transforms: Transforms::new(properties)?,
            tombstones,
        })
    }

    pub async fn context(&self, entries: [(&str, &str); 4]) -> Result<Box<[Constant]>, Error> {
        let text = self.header.codec("", Role::Value, &Type::String.into()).await?;
        let entries = entries.into_iter().map(|(name, value)| {
            let mut bytes = Vec::new();
            text.encode(|_| value, &mut bytes)?;
            Ok((format!("{CONTEXT}{name}").into(), bytes.into()))
        });
        entries.collect()
    }

    pub async fn outlet<R: Row, S: Source>(
        &self,
        outbox: &Outbox,
        event: &Event<'_, R>,
    ) -> Result<Option<Outlet>, Error> {
        let Some(plan) = self.transforms.outlet(outbox.step, event.route, event.dead)? else {
            return Ok(None);
        };
        let echoes = self.echoes::<S>(&plan.echoes).await?;
        outbox.outlet(&plan.place.topic, echoes, event, &self.key, &self.value).await.map(Some)
    }

    pub async fn channel<S: Source>(&self, table: Description<'_>) -> Result<Channel, Error> {
        let name = format!("{}.Key", table.topic);
        let key = table.key.map(|key| Schema { name: Some(name.into()), ..key });
        let key = key.as_ref();
        let plan = |input| self.transforms.plan(table.topic, input);
        let change = plan(Input::Change)?.ok_or(Error::Dropped)?;
        let delete = match plan(Input::Delete)? {
            None => Delete::Dropped,
            Some(delete) if delete == change => Delete::Same,
            Some(delete) => Delete::Own(Box::new(self.table::<S>(delete, key, &table.row).await?)),
        };
        let tombstone = match plan(Input::Tombstone)?.filter(|_| self.tombstones) {
            Some(plan) => Some(Tombstone {
                address: self.address(&plan.place, key).await?,
                headers: self.echoes::<S>(&plan.echoes).await?,
            }),
            None => None,
        };
        let key_header = match key {
            Some(key) => Some(self.header.codec("", Role::Value, key).await?),
            None => None,
        };
        let path = match change.outbox.zip(self.transforms.outbox(change.outbox)) {
            Some((step, settings)) => {
                let name = &change.place.value_name;
                let outbox = Outbox::new(settings, step, name, table.row, &self.header).await?;
                Path::Outbox(Box::new(outbox))
            }
            None => Path::Table(Box::new(self.table::<S>(change, key, &table.row).await?)),
        };
        Ok(Channel { path, delete, tombstone, key_header })
    }

    pub async fn notice(
        &self,
        topic: &str,
        key: &Schema<'_>,
        value: &Schema<'_>,
    ) -> Result<Notice, Error> {
        let plan = self.transforms.plan(topic, Input::Notice)?.ok_or(Error::Dropped)?;
        let mut place = plan.place;
        if !place.renamed {
            place.key_name = key.name.as_deref().unwrap_or_default().into();
        }
        Ok(Notice {
            address: self.address(&place, Some(key)).await?,
            value: self.value.codec(&place.topic, Role::Value, value).await?,
        })
    }

    async fn echoes<S: Source>(&self, unwraps: &[usize]) -> Result<Box<[Constant]>, Error> {
        let mut echoes = Vec::new();
        let unwraps = unwraps.iter().filter_map(|&at| self.transforms.unwrap(Some(at)));
        let headers = unwraps.flat_map(|unwrap| &unwrap.headers);
        for header in headers.filter(|header| &*header.field == "op") {
            if let Some(schema) = reference_schema::<S>(header) {
                let mut bytes = Vec::new();
                let codec = self.header.codec("", Role::Value, &schema).await?;
                codec.encode(|_| Operation::Delete, &mut bytes)?;
                echoes.push((header.name.as_ref().into(), bytes.into()));
            }
        }
        Ok(echoes.into())
    }

    async fn address(
        &self,
        place: &Destination<'_>,
        key: Option<&Schema<'_>>,
    ) -> Result<Address, Error> {
        let key = key.map(|key| {
            let named = renamed(key, &place.key_name);
            let identity = place.identity.iter();
            identity
                .fold(named, |named, (name, _)| named.field(&**name, Schema::from(Type::String)))
        });
        Ok(Address {
            topic: place.topic.as_ref().into(),
            key: match &key {
                Some(key) => Some(self.key.codec(&place.topic, Role::Key, key).await?),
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
        plan: Plan<'_>,
        key: Option<&Schema<'_>>,
        row: &Schema<'static>,
    ) -> Result<Table, Error> {
        let Plan { place, unwrap: unwrap_at, changed, echoes, .. } = plan;
        let address = self.address(&place, key).await?;
        let row = renamed(row, &place.value_name);
        let (mut references, mut null) = (Vec::new(), None);
        let value = match self.transforms.unwrap(unwrap_at) {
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
                if unwrap.deletes == Deletes::Tombstone && self.value.writes_null() {
                    null = Some(self.value.codec(&place.topic, Role::Value, &row).await?);
                }
                let schema = flat_schema::<S>(unwrap, Schema { optional: false, ..row });
                self.value.codec(&place.topic, Role::Value, &schema).await?
            }
        };
        let mut lists = Vec::new();
        for names in changed.into_iter().filter_map(|at| self.transforms.changed(at)) {
            for (name, changed) in [(&names.different, true), (&names.same, false)] {
                let Some(name) = name else { continue };
                let items = Schema::from(Type::String).optional();
                let list = Schema::array(items).optional();
                let list = Schema { name: Some(name.as_str().into()), ..list };
                let codec = self.header.codec("", Role::Value, &list).await?;
                lists.push(List { name: name.as_str().into(), changed, codec });
            }
        }
        Ok(Table {
            address,
            value,
            null,
            unwrap: unwrap_at,
            lists: lists.into(),
            reference_headers: references.into(),
            echoes: self.echoes::<S>(&echoes).await?,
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
