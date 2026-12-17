use rivule_core::{Fields, Form, Operation, Row, Source};
use serde::ser::{Error, SerializeMap};
use serde::{Serialize, Serializer};

use super::context::Stamp;
use super::header::Plain;
use super::transform::{Reference, Unwrap};

pub struct Keyed<'a, K> {
    pub key: K,
    pub identity: Option<&'a (Box<str>, Box<str>)>,
    pub form: Form,
}

impl<K: Fields> Serialize for Keyed<'_, K> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(None)?;
        self.key.write(self.form, &mut map)?;
        if let Some((name, value)) = self.identity {
            map.serialize_entry(name, value)?;
        }
        map.end()
    }
}

pub struct Event<R: Row> {
    pub op: Operation,
    pub key: Option<R::Key>,
    pub moved: Option<(&'static str, R::Key)>,
    pub before: Option<R>,
    pub after: Option<R>,
}

pub enum View<'a, R, S> {
    Enveloped(Enveloped<'a, R, S>),
    Flat(Flat<'a, R, S>),
}

impl<'a, R: Row, S: Source> View<'a, R, S> {
    pub fn new(
        event: &Event<R>,
        unwrap: Option<&'a Unwrap>,
        stamp: &'a Stamp<S>,
        form: Form,
    ) -> Option<Self> {
        let &Event { before, after, .. } = event;
        let Some(unwrap) = unwrap else {
            return Some(Self::Enveloped(Enveloped { before, after, stamp, form }));
        };
        let row = after.or_else(|| before.filter(|_| unwrap.rewrites()))?;
        let deleted = if after.is_some() { "false" } else { "true" };
        let deleted = unwrap.rewrites().then_some(deleted);
        Some(Self::Flat(Flat { row, deleted, extras: &unwrap.fields, stamp, form }))
    }
}

impl<R: Row, S: Source> Serialize for View<'_, R, S> {
    fn serialize<Z: Serializer>(&self, serializer: Z) -> Result<Z::Ok, Z::Error> {
        match self {
            Self::Enveloped(view) => view.serialize(serializer),
            Self::Flat(view) => view.serialize(serializer),
        }
    }
}

pub struct Enveloped<'a, R, S> {
    before: Option<R>,
    after: Option<R>,
    stamp: &'a Stamp<S>,
    form: Form,
}

impl<R: Fields + Copy, S: Source> Serialize for Enveloped<'_, R, S> {
    fn serialize<Z: Serializer>(&self, serializer: Z) -> Result<Z::Ok, Z::Error> {
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("before", &self.before.map(|row| Plain(row, self.form)))?;
        map.serialize_entry("after", &self.after.map(|row| Plain(row, self.form)))?;
        map.serialize_entry("source", &self.stamp.source)?;
        map.serialize_entry("transaction", &None::<()>)?;
        map.serialize_entry("op", &self.stamp.op)?;
        map.serialize_entry("ts_ms", &self.stamp.ts_ms)?;
        map.serialize_entry("ts_us", &self.stamp.ts_us)?;
        map.serialize_entry("ts_ns", &self.stamp.ts_ns)?;
        map.end()
    }
}

pub struct Flat<'a, R, S> {
    row: R,
    deleted: Option<&'static str>,
    extras: &'a [Reference],
    stamp: &'a Stamp<S>,
    form: Form,
}

impl<R: Fields, S: Source> Serialize for Flat<'_, R, S> {
    fn serialize<Z: Serializer>(&self, serializer: Z) -> Result<Z::Ok, Z::Error> {
        let mut map = serializer.serialize_map(None)?;
        self.row.write(self.form, &mut map)?;
        if let Some(deleted) = self.deleted {
            map.serialize_entry("__deleted", deleted)?;
        }
        self.extras.iter().try_for_each(|extra| self.stamp.write(extra, &mut map))?;
        map.end()
    }
}

pub struct Single<'a, S> {
    pub of: &'a Reference,
    pub stamp: &'a Stamp<S>,
}

impl<S: Source> Serialize for Single<'_, S> {
    fn serialize<Z: Serializer>(&self, serializer: Z) -> Result<Z::Ok, Z::Error> {
        let mut only = Only { serializer: Some(serializer), value: None };
        self.stamp.write(self.of, &mut only)?;
        only.end()
    }
}

struct Only<Z: Serializer> {
    serializer: Option<Z>,
    value: Option<Z::Ok>,
}

impl<Z: Serializer> SerializeMap for Only<Z> {
    type Ok = Z::Ok;
    type Error = Z::Error;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, _: &T) -> Result<(), Z::Error> {
        Ok(())
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Z::Error> {
        self.value =
            self.serializer.take().map(|serializer| value.serialize(serializer)).transpose()?;
        Ok(())
    }

    fn end(self) -> Result<Z::Ok, Z::Error> {
        self.value.ok_or_else(|| Z::Error::custom("the field does not exist"))
    }
}
