use rivule_core::{Fields, Form, Operation, Row, Source};
use serde::ser::{Error, SerializeMap};
use serde::{Serialize, Serializer};

use super::context::Stamp;
use super::edit::{Edited, Edits, STRINGIFIED, Sourced};
use super::enforce::Cut;
use super::header::Plain;
use super::lift::Lifts;
use super::stringify::Retype;
use super::transform::{Reference, Unwrap};

pub fn bit(mask: &[u64], at: usize) -> bool {
    mask.get(at / 64).is_some_and(|word| word >> (at % 64) & 1 == 1)
}

pub struct Skip<'m, M> {
    map: &'m mut M,
    mask: &'m [u64],
    at: usize,
    skipping: bool,
}

impl<'m, M> Skip<'m, M> {
    pub const fn new(map: &'m mut M, mask: &'m [u64]) -> Self {
        Self { map, mask, at: 0, skipping: false }
    }
}

impl<M: SerializeMap> SerializeMap for Skip<'_, M> {
    type Ok = ();
    type Error = M::Error;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), M::Error> {
        self.skipping = bit(self.mask, self.at);
        self.at += 1;
        if self.skipping { Ok(()) } else { self.map.serialize_key(key) }
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), M::Error> {
        if self.skipping { Ok(()) } else { self.map.serialize_value(value) }
    }

    fn end(self) -> Result<(), M::Error> {
        Ok(())
    }
}

pub struct Changes<R> {
    pub rows: Option<(R, R)>,
    pub changed: bool,
}

impl<R: Row> Serialize for Changes<R> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let names = self.rows.into_iter().flat_map(|(old, new)| new.changes(old));
        serializer.collect_seq(
            names.filter(|(_, changed)| *changed == self.changed).map(|(name, _)| name),
        )
    }
}

pub struct Keyed<'a, K> {
    pub key: K,
    pub identity: Option<&'a (Box<str>, Box<str>)>,
    pub form: Form,
    pub skip: &'a [u64],
}

impl<K: Fields> Serialize for Keyed<'_, K> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(None)?;
        self.key.write(self.form, &mut Skip::new(&mut map, self.skip))?;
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
        extra: Extra<'a>,
    ) -> Option<Self> {
        let &Event { before, after, .. } = event;
        let Some(unwrap) = unwrap else {
            return Some(Self::Enveloped(Enveloped { before, after, stamp, form, extra }));
        };
        let row = after.or_else(|| before.filter(|_| unwrap.rewrites()))?;
        let deleted = if after.is_some() { "false" } else { "true" };
        let deleted = unwrap.rewrites().then_some(deleted);
        let side = usize::from(after.is_some());
        Some(Self::Flat(Flat {
            row,
            deleted,
            replaces_null: unwrap.replaces_null,
            extras: &unwrap.fields,
            stamp,
            form,
            extra,
            side,
            rows: before.zip(after),
        }))
    }
}

impl<R: Row, S: Source> View<'_, R, S> {
    const fn extra(&self) -> Extra<'_> {
        match self {
            Self::Enveloped(view) => view.extra,
            Self::Flat(view) => view.extra,
        }
    }

    const fn form(&self) -> Form {
        match self {
            Self::Enveloped(view) => view.form,
            Self::Flat(view) => view.form,
        }
    }

    const fn reformed(&self, form: Form) -> Self {
        match self {
            Self::Enveloped(view) => Self::Enveloped(Enveloped { form, ..*view }),
            Self::Flat(view) => Self::Flat(Flat { form, ..*view }),
        }
    }
}

impl<R: Row, S: Source> Serialize for View<'_, R, S> {
    fn serialize<Z: Serializer>(&self, serializer: Z) -> Result<Z::Ok, Z::Error> {
        let paths = self.extra().edits.paths();
        if paths.is_empty() {
            return Bare(self).serialize(serializer);
        }
        let reference = self.reformed(STRINGIFIED);
        let (value, reference, form) = (&Bare(self), &Bare(&reference), self.form());
        Retype { value, reference, paths, form }.serialize(serializer)
    }
}

struct Bare<'v, V>(&'v V);

impl<R: Row, S: Source> Serialize for Bare<'_, View<'_, R, S>> {
    fn serialize<Z: Serializer>(&self, serializer: Z) -> Result<Z::Ok, Z::Error> {
        match self.0 {
            View::Enveloped(view) => view.serialize(serializer),
            View::Flat(view) => view.serialize(serializer),
        }
    }
}

pub struct Enveloped<'a, R, S> {
    before: Option<R>,
    after: Option<R>,
    stamp: &'a Stamp<S>,
    form: Form,
    extra: Extra<'a>,
}

#[derive(Clone, Copy)]
pub struct Extra<'a> {
    pub skip: &'a [u64],
    pub edits: &'a Edits,
    pub lifts: &'a Lifts,
    pub cuts: &'a [Cut<'a>],
    pub stored: bool,
}

impl<R: Row, S: Source> Serialize for Enveloped<'_, R, S> {
    fn serialize<Z: Serializer>(&self, serializer: Z) -> Result<Z::Ok, Z::Error> {
        let mut map = serializer.serialize_map(None)?;
        let raw = self.form == Form::String || self.extra.stored;
        let edits = self.extra.edits;
        let cuts = self.extra.cuts;
        let edited = |side| move |row| Plain(Edited { row, edits, raw, side, cuts }, self.form);
        map.serialize_entry("before", &self.before.map(edited(0)))?;
        map.serialize_entry("after", &self.after.map(edited(1)))?;
        map.serialize_entry(
            "source",
            &Sourced { source: &self.stamp.source, edits, form: self.form },
        )?;
        map.serialize_entry("transaction", &self.stamp.transaction)?;
        map.serialize_entry("op", &self.stamp.op)?;
        map.serialize_entry("ts_ms", &self.stamp.ts_ms)?;
        map.serialize_entry("ts_us", &self.stamp.ts_us)?;
        map.serialize_entry("ts_ns", &self.stamp.ts_ns)?;
        let bare = self.before.is_none() && self.after.is_none();
        let rows = self.before.zip(self.after);
        self.extra.lifts.write(rows, self.stamp, self.form, &mut map, bare)?;
        map.end()
    }
}

pub struct Flat<'a, R, S> {
    row: R,
    deleted: Option<&'static str>,
    replaces_null: bool,
    extras: &'a [Reference],
    stamp: &'a Stamp<S>,
    form: Form,
    extra: Extra<'a>,
    side: usize,
    rows: Option<(R, R)>,
}

impl<R: Row, S: Source> Serialize for Flat<'_, R, S> {
    fn serialize<Z: Serializer>(&self, serializer: Z) -> Result<Z::Ok, Z::Error> {
        let mut map = serializer.serialize_map(None)?;
        let Extra { skip, edits, lifts, cuts, .. } = self.extra;
        let dropping = skip.iter().any(|&word| word != 0);
        let lifting = !lifts.fields.is_empty();
        let inserted = self.deleted.is_some() && self.replaces_null;
        let copied = inserted || dropping || lifting;
        let raw = self.form == Form::String && !copied;
        let edited = Edited { row: self.row, edits, raw, side: self.side, cuts };
        let form = if copied { self.form.replacing_null() } else { self.form };
        edited.write(form, &mut Skip::new(&mut map, skip))?;
        if let Some(deleted) = self.deleted {
            map.serialize_entry("__deleted", deleted)?;
        }
        let reread = lifting || dropping && self.side == 1;
        let form = if reread { Form::Java } else { self.form };
        let mut extras = self.extras.iter();
        extras.try_for_each(|extra| self.stamp.write_as(extra, form, &mut map))?;
        lifts.write(self.rows, self.stamp, self.form, &mut map, false)?;
        map.end()
    }
}

pub struct Single<'a, S> {
    pub of: &'a Reference,
    pub stamp: &'a Stamp<S>,
    pub form: Form,
}

impl<S: Source> Serialize for Single<'_, S> {
    fn serialize<Z: Serializer>(&self, serializer: Z) -> Result<Z::Ok, Z::Error> {
        let mut only = Only { serializer: Some(serializer), value: None };
        self.stamp.write_as(self.of, self.form, &mut only)?;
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
