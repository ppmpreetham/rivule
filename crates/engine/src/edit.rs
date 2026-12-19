use std::fmt::{Display, Formatter, Result as Formatted};
use std::io::Write;

use arrayvec::ArrayVec;
use rivule_core::{Fields, Form, Row, Schema, Type};
use rivule_format::{write_java, write_json};
use serde::Deserialize;
use serde::ser::SerializeMap;
use serde::{Serialize, Serializer};

use super::Error;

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
}

pub type Chain = ArrayVec<Edit, CHAIN>;

#[derive(Debug, Default)]
pub struct Edits {
    chains: Box<[Chain]>,
    any: bool,
}

pub struct Edited<'a, R> {
    pub row: R,
    pub edits: &'a Edits,
    pub raw: bool,
}

struct EditMap<'m, M, R> {
    map: &'m mut M,
    row: &'m R,
    edits: &'m Edits,
    at: usize,
    chain: Option<&'m Chain>,
}

struct Text<'a, T>(&'a T, Edit);

struct Sink<'f, 'g>(&'f mut Formatter<'g>);

impl Stringify {
    pub fn new(settings: &StringifySettings) -> Result<Self, Error> {
        let items = settings.fields.split(',').filter(|item| !item.trim().is_empty());
        let paths = items.map(|item| {
            let segments = item.split('.').map(str::trim);
            let segments = segments.map(|part| (!part.is_empty()).then(|| part.into()));
            segments
                .collect::<Option<Box<[_]>>>()
                .ok_or_else(|| Error::Stringify(item.trim().into()))
        });
        Ok(Self { paths: paths.collect::<Result<_, _>>()? })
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
            Self::Json => Form::Text,
            Self::Decimal => Form::Java,
        }
    }

    pub fn schema(self, schema: &Schema<'_>) -> Schema<'static> {
        let text = Schema::from(Type::String);
        if schema.optional { text.optional() } else { text }
    }
}

impl Edits {
    pub fn new(columns: usize) -> Self {
        Self { chains: (0..columns).map(|_| Chain::new()).collect(), any: false }
    }

    pub fn push(&mut self, at: usize, edit: Edit) {
        if let Some(chain) = self.chains.get_mut(at)
            && chain.try_push(edit).is_ok()
        {
            self.any = true;
        }
    }

    pub const fn is_empty(&self) -> bool {
        !self.any
    }

    pub fn schema<'a>(&self, row: Schema<'a>) -> Schema<'a> {
        if self.is_empty() {
            return row;
        }
        let mut row = row;
        for (field, chain) in row.fields.iter_mut().flatten().zip(&self.chains) {
            for edit in chain {
                field.schema = edit.schema(field.schema.as_ref()).into();
            }
        }
        row
    }
}

impl<R: Row> Fields for Edited<'_, R> {
    fn write<M: SerializeMap>(&self, form: Form, map: &mut M) -> Result<(), M::Error> {
        if self.edits.is_empty() {
            return if self.raw {
                self.row.write_stored(form, map)
            } else {
                self.row.write(form, map)
            };
        }
        let mut edited = EditMap { map, row: &self.row, edits: self.edits, at: 0, chain: None };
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
        self.chain = self.edits.chains.get(self.at).filter(|chain| !chain.is_empty());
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

struct Applied<'a, T> {
    value: &'a T,
    chain: &'a [Edit],
}

impl<T: Serialize> Serialize for Applied<'_, T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.chain.split_last() {
            None => self.value.serialize(serializer),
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
            Edit::Decimal => write_java(self.0, &mut sink),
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
