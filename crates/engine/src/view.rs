use rivule_core::{Fields, Form, Source};
use serde::ser::{Error, SerializeMap};
use serde::{Serialize, Serializer};

use super::context::Stamp;
use super::transform::Reference;

pub struct Plain<T>(pub T, pub Form);

impl<T: Fields> Serialize for Plain<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(None)?;
        self.0.write(self.1, &mut map)?;
        map.end()
    }
}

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

pub struct Enveloped<'a, R, S> {
    pub before: Option<R>,
    pub after: Option<R>,
    pub stamp: &'a Stamp<S>,
    pub form: Form,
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
    pub row: R,
    pub deleted: Option<&'static str>,
    pub extras: &'a [Reference],
    pub stamp: &'a Stamp<S>,
    pub form: Form,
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
