use std::fmt::{Display, Formatter, Result as Formatted};
use std::io::Write;

use arrayvec::ArrayVec;
use rivule_config::java_trim;
use rivule_core::{Fields, Form, Row, Schema, Source, Type};
use rivule_format::{write_java, write_json};
use serde::Deserialize;
use serde::ser::SerializeMap;
use serde::{Serialize, Serializer};
use serde_serializer_quick_unsupported::serializer_unsupported;

use super::Error;
use super::enforce::{Cut, CutMap};
use super::zone::Shift;

const DECIMAL: &str = "org.apache.kafka.connect.data.Decimal";
const CHAIN: usize = 3;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StringifySettings {
    #[serde(rename = "type")]
    _type: String,
    fields: String,
}

#[derive(Debug)]
pub struct Stringify {
    paths: Box<[Box<[Box<str>]>]>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Edit {
    Json,
    Decimal,
    Zone(Shift),
}

pub type Chain = ArrayVec<Edit, CHAIN>;

#[derive(Debug, Default)]
pub struct Edits {
    sides: [Box<[Chain]>; 2],
    source: Vec<(Box<str>, Chain)>,
    any: bool,
}

pub struct Edited<'a, R> {
    pub row: R,
    pub edits: &'a Edits,
    pub raw: bool,
    pub side: usize,
    pub cuts: &'a [Cut<'a>],
}

pub struct Sourced<'a, S> {
    pub source: &'a S,
    pub edits: &'a Edits,
}

struct ShiftMap<'m, M> {
    map: &'m mut M,
    shifts: &'m [(Box<str>, Chain)],
    chain: Option<&'m Chain>,
}

struct Named<'a>(&'a [(Box<str>, Chain)]);

struct EditMap<'m, M, R> {
    map: &'m mut M,
    row: &'m R,
    chains: &'m [Chain],
    at: usize,
    chain: Option<&'m Chain>,
}

struct Text<'a, T>(&'a T, Edit);

struct Sink<'f, 'g>(&'f mut Formatter<'g>);

impl Stringify {
    pub fn new(settings: &StringifySettings) -> Result<Self, Error> {
        let items = || settings.fields.split(',').map(java_trim).filter(|item| !item.is_empty());
        let blank = |item: &&str| item.split('.').any(|part| java_trim(part).is_empty());
        let bad = items().filter(blank).collect::<Vec<_>>();
        if !bad.is_empty() {
            return Err(Error::Stringify(bad.join(", ").into()));
        }
        let paths =
            items().map(|item| item.split('.').map(|part| java_trim(part).into()).collect());
        Ok(Self { paths: paths.collect() })
    }

    pub fn targets(&self, row: &Schema<'_>, flat: bool) -> Result<Box<[usize]>, Error> {
        let columns = row.fields.as_deref().unwrap_or_default();
        let column = |name: &str| columns.iter().position(|field| field.name == name);
        let mut sides: [Vec<usize>; 2] = [Vec::new(), Vec::new()];
        for path in &self.paths {
            let (side, name) = match (flat, &path[..]) {
                (true, [name]) => (0, name),
                (false, [side, name]) if &**side == "before" => (0, name),
                (false, [side, name]) if &**side == "after" => (1, name),
                (false, [side]) if matches!(&**side, "before" | "after" | "source") => {
                    return Err(Error::Stringify(path.join(".").into()));
                }
                (false, [side, ..]) if &**side == "source" => {
                    return Err(Error::Stringify(path.join(".").into()));
                }
                (true, [name, _, ..]) if column(name).is_some() => {
                    return Err(Error::Stringify(path.join(".").into()));
                }
                (false, [side, name, _, ..])
                    if matches!(&**side, "before" | "after") && column(name).is_some() =>
                {
                    return Err(Error::Stringify(path.join(".").into()));
                }
                _ => continue,
            };
            let Some(at) = column(name) else { continue };
            if columns[at].schema.as_ref().r#type != Type::String {
                sides[side].push(at);
            }
        }
        for side in &mut sides {
            side.sort_unstable();
            side.dedup();
        }
        let [before, after] = sides;
        if !flat && before != after {
            return Err(Error::StringifyShared);
        }
        Ok(before.into())
    }
}

impl Edit {
    pub fn of(schema: &Schema<'_>) -> Self {
        if schema.name.as_deref() == Some(DECIMAL) { Self::Decimal } else { Self::Json }
    }

    const fn form(self) -> Form {
        match self {
            Self::Json | Self::Zone(_) => Form::Text,
            Self::Decimal => Form::Java,
        }
    }

    fn schema(self, schema: &Schema<'_>) -> Option<Schema<'static>> {
        let text = Schema::from(Type::String);
        match self {
            Self::Zone(_) => None,
            Self::Json | Self::Decimal => {
                Some(if schema.optional { text.optional() } else { text })
            }
        }
    }
}

impl Edits {
    pub fn new(columns: usize) -> Self {
        let side = || (0..columns).map(|_| Chain::new()).collect();
        Self { sides: [side(), side()], source: Vec::new(), any: false }
    }

    pub fn push(&mut self, side: usize, at: usize, edit: Edit) -> Result<(), Error> {
        if let Some(chain) = self.sides.get_mut(side).and_then(|chains| chains.get_mut(at)) {
            chain.try_push(edit).map_err(|_| Error::Edits)?;
            self.any = true;
        }
        Ok(())
    }

    pub fn shift_source(&mut self, field: Box<str>, shift: Shift) -> Result<(), Error> {
        let at = self.source.iter().position(|(name, _)| *name == field);
        let at = at.unwrap_or_else(|| {
            self.source.push((field, Chain::new()));
            self.source.len() - 1
        });
        self.source[at].1.try_push(Edit::Zone(shift)).map_err(|_| Error::Edits)?;
        self.any = true;
        Ok(())
    }

    pub const fn shifts_source(&self) -> bool {
        !self.source.is_empty()
    }

    pub const fn is_empty(&self) -> bool {
        !self.any
    }

    pub fn schema<'a>(&self, row: Schema<'a>) -> Schema<'a> {
        if self.is_empty() {
            return row;
        }
        let mut row = row;
        for (field, chain) in row.fields.iter_mut().flatten().zip(&self.sides[1]) {
            for edit in chain {
                if let Some(schema) = edit.schema(field.schema.as_ref()) {
                    field.schema = schema.into();
                }
            }
        }
        row
    }
}

impl<R: Row> Fields for Edited<'_, R> {
    fn write<M: SerializeMap>(&self, form: Form, map: &mut M) -> Result<(), M::Error> {
        if self.cuts.iter().any(|cut| cut.side() == self.side) {
            let (cuts, side) = (self.cuts, self.side);
            let mut cut = CutMap { map, cuts, side, form, at: 0, cut: None };
            return self.emit(form, &mut cut);
        }
        self.emit(form, map)
    }
}

impl<R: Row> Edited<'_, R> {
    fn emit<M: SerializeMap>(&self, form: Form, map: &mut M) -> Result<(), M::Error> {
        if self.edits.is_empty() {
            return if self.raw {
                self.row.write_stored(form, map)
            } else {
                self.row.write(form, map)
            };
        }
        let chains = &self.edits.sides[self.side.min(1)];
        let mut edited = EditMap { map, row: &self.row, chains, at: 0, chain: None };
        if self.raw {
            self.row.write_stored(form, &mut edited)
        } else {
            self.row.write(form, &mut edited)
        }
    }
}

impl<M: SerializeMap, R: Row> SerializeMap for EditMap<'_, M, R> {
    type Ok = ();
    type Error = M::Error;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), M::Error> {
        self.chain = self.chains.get(self.at).filter(|chain| !chain.is_empty());
        self.at += 1;
        self.map.serialize_key(key)
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), M::Error> {
        let Some(chain) = self.chain else { return self.map.serialize_value(value) };
        let Some(&first) = chain.first() else { return self.map.serialize_value(value) };
        let edited = self.row.stored(self.at - 1, first.form());
        self.map.serialize_value(&edited.as_ref().map(|value| Applied { value, chain }))
    }

    fn end(self) -> Result<(), M::Error> {
        Ok(())
    }
}

struct Applied<'a, T: ?Sized> {
    value: &'a T,
    chain: &'a [Edit],
}

impl<T: Serialize + ?Sized> Serialize for Applied<'_, T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.chain.split_last() {
            None => self.value.serialize(serializer),
            Some((&Edit::Zone(shift), rest)) => {
                shift.write(&Applied { value: self.value, chain: rest }, serializer)
            }
            Some((&edit, rest)) => {
                let inner = Applied { value: self.value, chain: rest };
                serializer.collect_str(&Text(&inner, edit))
            }
        }
    }
}

impl<T: Serialize> Display for Text<'_, T> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Formatted {
        let mut sink = Sink(f);
        let written = match self.1 {
            Edit::Json => write_json(self.0, &mut sink),
            Edit::Decimal | Edit::Zone(_) => write_java(self.0, &mut sink),
        };
        written.map_err(|_| std::fmt::Error)
    }
}

impl Write for Sink<'_, '_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let text = str::from_utf8(bytes).map_err(std::io::Error::other)?;
        self.0.write_str(text).map_err(std::io::Error::other)?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<S: Source> Serialize for Sourced<'_, S> {
    fn serialize<Z: Serializer>(&self, serializer: Z) -> Result<Z::Ok, Z::Error> {
        if self.edits.source.is_empty() {
            return self.source.serialize(serializer);
        }
        let mut map = serializer.serialize_map(None)?;
        let mut shifted = ShiftMap { map: &mut map, shifts: &self.edits.source, chain: None };
        self.source.write_all(&mut shifted)?;
        map.end()
    }
}

impl<M: SerializeMap> SerializeMap for ShiftMap<'_, M> {
    type Ok = ();
    type Error = M::Error;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), M::Error> {
        self.chain = key.serialize(Named(self.shifts)).ok().flatten();
        self.map.serialize_key(key)
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), M::Error> {
        match self.chain {
            Some(chain) => self.map.serialize_value(&Applied { value, chain }),
            None => self.map.serialize_value(value),
        }
    }

    fn end(self) -> Result<(), M::Error> {
        Ok(())
    }
}

impl<'a> Serializer for Named<'a> {
    type Ok = Option<&'a Chain>;
    type Error = Unnamed;

    serializer_unsupported! {
        err = (Unnamed);
        bool i8 i16 i32 i64 u8 u16 u32 u64 f32 f64 char bytes none some unit unit_struct
        unit_variant newtype_struct newtype_variant seq tuple tuple_struct tuple_variant map
        struct struct_variant i128 u128
    }

    fn serialize_str(self, name: &str) -> Result<Option<&'a Chain>, Unnamed> {
        Ok(self.0.iter().find(|(field, _)| **field == *name).map(|(_, chain)| chain))
    }
}

#[derive(Debug)]
struct Unnamed;

impl Display for Unnamed {
    fn fmt(&self, f: &mut Formatter<'_>) -> Formatted {
        f.write_str("not a field name")
    }
}

impl std::error::Error for Unnamed {}

impl serde::ser::Error for Unnamed {
    fn custom<T: Display>(_: T) -> Self {
        Self
    }
}

#[cfg(test)]
mod tests {
    use super::{Stringify, StringifySettings};
    use crate::Error;

    fn paths(fields: &str) -> Result<Stringify, Error> {
        Stringify::new(&StringifySettings { _type: String::new(), fields: fields.into() })
    }

    #[test]
    fn every_bad_path_is_reported_and_empty_lists_do_nothing() {
        assert!(paths(",").is_ok_and(|stringify| stringify.paths.is_empty()));
        let bad = paths("after..a, ok, before. ").err().map(|error| error.to_string());
        assert_eq!(bad.as_deref(), Some("StringifyFields cannot use the path after..a, before."));
    }
}
