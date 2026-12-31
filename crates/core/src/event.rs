use std::fmt::{self, Display, Formatter};

use arrayvec::ArrayString;
use serde::Serialize;
use serde::ser::SerializeMap;

use super::{Form, Schema, Spatial, Type};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum Operation {
    #[serde(rename = "r")]
    Read,
    #[serde(rename = "c")]
    Create,
    #[serde(rename = "u")]
    Update,
    #[serde(rename = "d")]
    Delete,
    #[serde(rename = "t")]
    Truncate,
    #[serde(rename = "m")]
    Message,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SnapshotRecord {
    #[default]
    False,
    First,
    FirstInDataCollection,
    True,
    LastInDataCollection,
    Last,
    Incremental,
}

impl SnapshotRecord {
    #[must_use]
    pub fn schema() -> Schema<'static> {
        let allowed =
            "true,first,first_in_data_collection,last_in_data_collection,last,false,incremental";
        let schema = Schema::logical(Type::String, "io.debezium.data.Enum")
            .parameter("allowed", allowed)
            .optional();
        Schema { default: serde_json::value::to_raw_value(&Self::False).ok(), ..schema }
    }
}

#[derive(Debug, Clone, Copy)]
pub enum Change<R> {
    Read(R),
    Create(R),
    Update(Option<R>, R),
    Delete(R),
    Truncate,
}

pub trait Fields {
    fn write<M: SerializeMap>(&self, form: Form, map: &mut M) -> Result<(), M::Error>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scalar<'a> {
    Null,
    Int(i64),
    Text(&'a str),
    Hashed(ArrayString<128>),
    Other,
}

impl<T: Fields> Fields for &T {
    fn write<M: SerializeMap>(&self, form: Form, map: &mut M) -> Result<(), M::Error> {
        (*self).write(form, map)
    }
}

pub trait Row: Fields + Copy {
    type Key: Fields + Copy + PartialEq;

    fn key(self) -> Option<Self::Key>;

    fn changes(self, old: Self) -> impl Iterator<Item = (impl Serialize, bool)>;

    fn value(&self, at: usize, form: Form) -> Option<impl Serialize>;

    fn stored(&self, at: usize, form: Form) -> Option<impl Serialize> {
        self.value(at, form)
    }

    fn write_stored<M: SerializeMap>(&self, form: Form, map: &mut M) -> Result<(), M::Error> {
        self.write(form, map)
    }

    fn scalar(&self, at: usize) -> Scalar<'_>;

    fn reshaped(&self, at: usize, form: Form, reshape: Reshape<'_>) -> Option<impl Serialize>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reshape<'a> {
    Spatial(&'a [Spatial<'a>]),
    Json,
}

pub trait Source: Serialize + Copy {
    const CLOUD_ID: &'static [&'static str] = &[];

    fn schema() -> Schema<'static>;

    fn write_field<M: SerializeMap>(
        &self,
        field: &str,
        name: &str,
        map: &mut M,
    ) -> Result<(), M::Error>;

    fn write_all<M: SerializeMap>(&self, map: &mut M) -> Result<(), M::Error>;

    fn sizing(&self) -> (usize, u64) {
        (0, 0)
    }

    fn metadata(&self) -> Metadata {
        Metadata::default()
    }

    fn unset(&self) -> &'static [&'static str] {
        &[]
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Metadata {
    pub millis: Option<i64>,
    pub transaction: Option<u64>,
    pub incremental: bool,
}

#[derive(Debug)]
pub struct Description<'a> {
    pub topic: &'a str,
    pub database: Option<&'a str>,
    pub table: Option<&'a str>,
    pub key: Option<Schema<'static>>,
    pub row: Schema<'static>,
    pub chunk: Option<Chunk>,
}

#[derive(Debug, PartialEq, Eq, Hash, Serialize)]
pub struct TableName {
    pub schema: Box<str>,
    pub table: Box<str>,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct Chunk {
    pub name: TableName,
    pub links: Box<[Link]>,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct Link {
    pub transform: usize,
    pub from: Option<usize>,
    pub parent: Option<Parent>,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct Parent {
    pub hypertable: TableName,
    pub aggregate: Option<TableName>,
}

impl TableName {
    #[must_use]
    pub fn new(schema: &str, table: &str) -> Self {
        Self { schema: schema.into(), table: table.into() }
    }
}

impl Display for TableName {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}.{}", self.schema, self.table)
    }
}

impl Parent {
    #[must_use]
    pub fn target(&self) -> &TableName {
        self.aggregate.as_ref().unwrap_or(&self.hypertable)
    }
}

impl Chunk {
    #[must_use]
    pub fn names(&self, via: Option<usize>) -> &TableName {
        Self::followed(&self.name, &self.links, via).unwrap_or(&self.name)
    }

    #[must_use]
    pub fn followed<'a>(
        name: &'a TableName,
        links: &'a [Link],
        via: Option<usize>,
    ) -> Option<&'a TableName> {
        match via {
            None => Some(name),
            Some(at) => links.get(at)?.parent.as_ref().map(Parent::target),
        }
    }

    #[must_use]
    pub fn link(&self, transform: usize, via: Option<usize>) -> Option<(usize, &Link)> {
        let names = self.names(via);
        let mut links = self.links.iter().enumerate();
        links.find(|(_, link)| link.transform == transform && *self.names(link.from) == *names)
    }
}
