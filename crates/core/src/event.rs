use serde::Serialize;
use serde::ser::SerializeMap;

use super::{Form, Schema, Type};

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

pub trait Row: Fields + Copy {
    type Key: Fields + Copy + PartialEq;

    fn key(self) -> Option<Self::Key>;

    fn changes(self, old: Self) -> impl Iterator<Item = (impl Serialize, bool)>;
}

pub trait Source: Serialize + Copy {
    fn schema() -> Schema<'static>;

    fn write_field<M: SerializeMap>(
        &self,
        field: &str,
        name: &str,
        map: &mut M,
    ) -> Result<(), M::Error>;
}

#[derive(Debug)]
pub struct Description<'a> {
    pub topic: &'a str,
    pub key: Option<Schema<'a>>,
    pub row: Schema<'a>,
}
