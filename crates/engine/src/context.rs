use chrono::Utc;
use rivule_core::{Operation, Schema, Source, Type};
use serde::ser::SerializeMap;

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

impl<S: Source> Stamp<S> {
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
