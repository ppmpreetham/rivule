use chrono::Utc;
use rivule_core::{Form, Operation, Schema, Source, Type};
use serde::ser::SerializeMap;
use serde::{Serialize, Serializer};

use super::edit::Position;

use super::transaction::{Block, FIELDS};
use super::transform::{Place, Reference};

#[derive(Debug, Clone, Copy)]
pub struct Stamp<S> {
    pub source: S,
    pub op: Operation,
    pub ts_ms: i64,
    pub ts_us: i64,
    pub ts_ns: Option<i64>,
    pub transaction: Option<Block>,
}

const RETABLED: [&str; 2] = ["schema", "table"];

#[derive(Debug, Clone, Copy)]
pub struct Retabled<'r, S> {
    source: S,
    names: Option<[&'r str; 2]>,
}

struct Renamed<'m, 'r, M> {
    map: &'m mut M,
    names: [&'r str; 2],
    at: Option<usize>,
}

impl<S: Source> Serialize for Retabled<'_, S> {
    fn serialize<Z: Serializer>(&self, serializer: Z) -> Result<Z::Ok, Z::Error> {
        if self.names.is_none() {
            return self.source.serialize(serializer);
        }
        let mut map = serializer.serialize_map(None)?;
        self.write_all(&mut map)?;
        map.end()
    }
}

impl<S: Source> Source for Retabled<'_, S> {
    const CLOUD_ID: &'static [&'static str] = S::CLOUD_ID;

    fn schema() -> Schema<'static> {
        S::schema()
    }

    fn write_field<M: SerializeMap>(
        &self,
        field: &str,
        name: &str,
        map: &mut M,
    ) -> Result<(), M::Error> {
        match (self.names, RETABLED.iter().position(|known| *known == field)) {
            (Some(names), Some(at)) => map.serialize_entry(name, names[at]),
            _ => self.source.write_field(field, name, map),
        }
    }

    fn write_all<M: SerializeMap>(&self, map: &mut M) -> Result<(), M::Error> {
        match self.names {
            Some(names) => self.source.write_all(&mut Renamed { map, names, at: None }),
            None => self.source.write_all(map),
        }
    }

    fn sizing(&self) -> (usize, u64) {
        self.source.sizing()
    }

    fn unset(&self) -> &'static [&'static str] {
        self.source.unset()
    }
}

impl<M: SerializeMap> SerializeMap for Renamed<'_, '_, M> {
    type Ok = ();
    type Error = M::Error;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), M::Error> {
        self.at = key.serialize(Position(&RETABLED)).ok().flatten();
        self.map.serialize_key(key)
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), M::Error> {
        match self.at {
            Some(at) => self.map.serialize_value(self.names[at]),
            None => self.map.serialize_value(value),
        }
    }

    fn end(self) -> Result<(), M::Error> {
        Ok(())
    }
}

impl<'r, S: Source> Stamp<Retabled<'r, S>> {
    #[must_use]
    pub const fn renamed(self, names: Option<[&'r str; 2]>) -> Self {
        let Retabled { source, .. } = self.source;
        Self { source: Retabled { source, names }, ..self }
    }
}

impl<S: Source> Stamp<S> {
    pub const fn retabled(self, names: Option<[&str; 2]>) -> Stamp<Retabled<'_, S>> {
        let Self { source, op, ts_ms, ts_us, ts_ns, transaction } = self;
        Stamp { source: Retabled { source, names }, op, ts_ms, ts_us, ts_ns, transaction }
    }

    pub fn now(source: S, op: Operation) -> Self {
        let now = Utc::now();
        Self {
            source,
            op,
            ts_ms: now.timestamp_millis(),
            ts_us: now.timestamp_micros(),
            ts_ns: now.timestamp_nanos_opt(),
            transaction: None,
        }
    }

    pub fn write_as<M: SerializeMap>(
        &self,
        of: &Reference,
        form: Form,
        map: &mut M,
    ) -> Result<(), M::Error> {
        if (form == Form::String || form.keeps_null())
            && of.place == Place::Source
            && self.source.unset().contains(&&*of.field)
        {
            return map.serialize_entry(&of.name, &None::<()>);
        }
        self.write(of, map)
    }

    pub fn write<M: SerializeMap>(&self, of: &Reference, map: &mut M) -> Result<(), M::Error> {
        match (of.place, &*of.field) {
            (Place::Envelope, "op") => map.serialize_entry(&of.name, &self.op),
            (Place::Envelope, "ts_ms") => map.serialize_entry(&of.name, &self.ts_ms),
            (Place::Envelope, "ts_us") => map.serialize_entry(&of.name, &self.ts_us),
            (Place::Envelope, _) => map.serialize_entry(&of.name, &self.ts_ns),
            (Place::Source, field) => self.source.write_field(field, &of.name, map),
            (Place::Transaction, field) => {
                Block::write(self.transaction.as_ref(), field, &of.name, map)
            }
        }
    }
}

#[must_use]
pub fn transaction_schema() -> Schema<'static> {
    let [id, total, order] = FIELDS;
    Schema::logical(Type::Struct, "event.block")
        .optional()
        .field(id, Schema::from(Type::String))
        .field(total, Schema::from(Type::Int64))
        .field(order, Schema::from(Type::Int64))
}

pub fn envelope_schema<'a, S: Source>(name: &'a str, row: &'a Schema<'a>) -> Schema<'a> {
    let time = || Schema::from(Type::Int64).optional();
    let schema = Schema::logical(Type::Struct, name)
        .field("before", row)
        .field("after", row)
        .field("source", S::schema())
        .field("transaction", transaction_schema())
        .field("op", Schema::from(Type::String))
        .field("ts_ms", time())
        .field("ts_us", time())
        .field("ts_ns", time());
    Schema { version: Some(2), ..schema }
}

pub fn reference_schema<S: Source>(of: &Reference) -> Option<Schema<'static>> {
    let found = match (of.place, &*of.field) {
        (Place::Envelope, "op") => Type::String,
        (Place::Envelope, _) => Type::Int64,
        (Place::Source, field) => return S::schema().take(field).map(bare),
        (Place::Transaction, field) => return transaction_schema().take(field).map(bare),
    };
    Some(Schema::from(found).optional())
}

fn bare(schema: Schema<'_>) -> Schema<'_> {
    Schema { default: None, ..schema.optional() }
}
