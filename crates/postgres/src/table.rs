use serde::{Serialize, Serializer};
use serde_json::value::{RawValue, to_raw_value};

use super::config::Config;
use super::error::Error;
use super::kind::Kind;
use super::literal::default_text;
use super::pgoutput::{Datum, Tuple};
use super::value::{Value, placeholder};

#[derive(Debug)]
pub struct Table {
    pub schema: Box<str>,
    pub name: Box<str>,
    pub topic: Box<str>,
    pub columns: Box<[Column]>,
    pub keys: Box<[usize]>,
}

#[derive(Debug)]
pub struct Column {
    pub name: Box<str>,
    pub visible: bool,
    pub field: Option<Field>,
}

#[derive(Debug)]
pub struct Field {
    kind: Kind,
    array: bool,
    absent: Box<RawValue>,
    unchanged: Box<RawValue>,
}

impl Field {
    pub fn new(
        (kind, array): (Kind, bool),
        optional: bool,
        default: Option<&str>,
        config: &Config,
    ) -> Result<Self, Error> {
        let default = default.and_then(|expression| default_text(kind, array, expression));
        let value = default.as_deref().and_then(|text| Value::new(kind, array, text, config));
        let (zero, text) = if array { (kind, "{}") } else { kind.zero() };
        let absent = match value {
            Some(value) => to_raw_value(&value)?,
            None if optional => to_raw_value(&())?,
            None => to_raw_value(&Value::new(zero, array, text, config))?,
        };
        Ok(Self {
            kind,
            array,
            absent,
            unchanged: to_raw_value(&placeholder(kind, array, config))?,
        })
    }

    fn value<'a>(&'a self, datum: Datum<'a>, config: &'a Config) -> Value<'a> {
        match datum {
            Datum::Null => Value::Raw(&self.absent),
            Datum::Text(_) if self.kind == Kind::Unstreamed => Value::Raw(&self.absent),
            Datum::Unchanged => Value::Raw(&self.unchanged),
            Datum::Text(text) => {
                Value::new(self.kind, self.array, text, config).unwrap_or_else(|| {
                    tracing::warn!(kind = ?self.kind, "cannot convert a value, null is used");
                    Value::Null
                })
            }
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Row<'a> {
    pub table: &'a Table,
    pub config: &'a Config,
    pub tuple: Tuple<'a>,
    pub old: Option<Tuple<'a>>,
}

impl<'a> Row<'a> {
    pub fn key(self) -> Option<Key<'a>> {
        (!self.table.keys.is_empty()).then_some(Key(self))
    }

    fn data(self) -> impl Iterator<Item = Datum<'a>> {
        let mut old = self.old.map(Tuple::data);
        self.tuple.data().map(move |datum| match (datum, old.as_mut().and_then(Iterator::next)) {
            (Datum::Unchanged, Some(text @ Datum::Text(_))) => text,
            _ => datum,
        })
    }
}

impl Serialize for Row<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let columns =
            self.table.columns.iter().zip(self.data()).filter(|(column, _)| column.visible);
        serializer.collect_map(columns.filter_map(|(column, datum)| {
            Some((&column.name, column.field.as_ref()?.value(datum, self.config)))
        }))
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Key<'a>(Row<'a>);

impl<'a> Key<'a> {
    fn data(self) -> impl Iterator<Item = (&'a Column, Datum<'a>)> {
        let row = self.0;
        row.table
            .keys
            .iter()
            .filter_map(move |&at| Some((row.table.columns.get(at)?, row.data().nth(at)?)))
    }
}

impl Serialize for Key<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(self.data().filter_map(|(column, datum)| {
            Some((&column.name, column.field.as_ref()?.value(datum, self.0.config)))
        }))
    }
}

impl PartialEq for Key<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.data().map(|(_, datum)| datum).eq(other.data().map(|(_, datum)| datum))
    }
}
