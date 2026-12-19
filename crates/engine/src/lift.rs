use rivule_core::{Row, Schema, Source, Type};
use serde::Deserialize;
use serde::ser::SerializeMap;

use super::Error;
use super::context::{Stamp, reference_schema};
use super::transform::Reference;
use super::view::{Changes, Single};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    #[serde(rename = "type")]
    _type: String,
    #[serde(default)]
    headers: String,
    #[serde(default)]
    fields: String,
    #[serde(default)]
    operation: String,
}

#[derive(Debug)]
pub struct HeaderToValue {
    pairs: Box<[(Box<str>, Box<str>)]>,
    moves: bool,
}

#[derive(Debug)]
pub enum Origin {
    Text(Box<str>),
    Reference(Reference),
    List(bool, Box<str>),
}

#[derive(Debug)]
pub struct Lift {
    pub field: Box<str>,
    pub origin: Origin,
}

#[derive(Debug, Default)]
pub struct Lifts {
    pub fields: Box<[Lift]>,
    pub moved: Box<[Moved]>,
}

#[derive(Debug)]
pub struct Moved {
    pub name: Box<str>,
    pub step: usize,
    pub flat: bool,
}

pub struct Available<'a> {
    pub context: &'a [(&'a str, &'a str)],
    pub references: &'a [Reference],
    pub lists: &'a [(&'a str, bool)],
}

fn list<'a>(text: &'a str, name: &'static str) -> Result<Vec<&'a str>, Error> {
    let mut items = text.split(',').collect::<Vec<_>>();
    while items.last().is_some_and(|item| item.is_empty()) {
        items.pop();
    }
    let items = items.into_iter().map(str::trim).collect::<Vec<_>>();
    if items.is_empty() || items.iter().any(|item| item.is_empty() || item.contains(' ')) {
        return Err(Error::Lift(name));
    }
    Ok(items)
}

impl HeaderToValue {
    pub fn new(settings: &Settings) -> Result<Self, Error> {
        let headers = list(&settings.headers, "headers")?;
        let fields = list(&settings.fields, "fields")?;
        let moves = match settings.operation.trim().to_ascii_lowercase().as_str() {
            "move" => true,
            "copy" => false,
            _ => return Err(Error::Lift("operation")),
        };
        if headers.len() != fields.len() {
            return Err(Error::Lift("fields with as many elements as headers"));
        }
        let pairs =
            headers.into_iter().zip(fields).map(|(header, field)| (header.into(), field.into()));
        Ok(Self { pairs: pairs.collect(), moves })
    }

    pub fn lift(
        &self,
        available: &Available<'_>,
        value: Option<&Schema<'_>>,
        lifts: &mut Vec<Lift>,
        moved: &mut Vec<Moved>,
        (step, flat): (usize, bool),
    ) -> Result<(), Error> {
        for (header, field) in &self.pairs {
            let origin = if let Some((_, text)) =
                available.context.iter().find(|(name, _)| *name == &**header)
            {
                Origin::Text((*text).into())
            } else if let Some(of) = available.references.iter().find(|of| *of.name == **header) {
                Origin::Reference(of.copy())
            } else if let Some(&(_, changed)) =
                available.lists.iter().find(|(name, _)| *name == &**header)
            {
                Origin::List(changed, header.as_ref().into())
            } else {
                continue;
            };
            if self.moves && !moved.iter().any(|done| done.step == step && *done.name == **header) {
                moved.push(Moved { name: header.as_ref().into(), step, flat });
            }
            let Some(value) = value else { continue };
            let taken = value.fields.iter().flatten().any(|existing| existing.name == **field)
                || lifts.iter().any(|lift| lift.field == *field);
            if field.contains('.') || taken {
                return Err(Error::LiftField(field.as_ref().into()));
            }
            lifts.push(Lift { field: field.as_ref().into(), origin });
        }
        Ok(())
    }
}

impl Lift {
    pub fn schema<S: Source>(&self) -> Option<Schema<'static>> {
        match &self.origin {
            Origin::Text(_) => Some(Schema::from(Type::String)),
            Origin::Reference(of) => reference_schema::<S>(of),
            Origin::List(_, name) => {
                let list = Schema::array(Schema::from(Type::String).optional()).optional();
                Some(Schema { name: Some(name.as_ref().to_owned().into()), ..list })
            }
        }
    }
}

impl Lifts {
    pub fn moves(&self, name: &str, source: Option<usize>, valued: Option<bool>) -> bool {
        let Some(valued) = valued else { return false };
        self.moved.iter().any(|moved| {
            *moved.name == *name
                && source.is_none_or(|source| moved.step > source)
                && (valued || !moved.flat)
        })
    }

    pub fn write<M: SerializeMap, R: Row, S: Source>(
        &self,
        rows: Option<(R, R)>,
        stamp: &Stamp<S>,
        map: &mut M,
    ) -> Result<(), M::Error> {
        for lift in &self.fields {
            match &lift.origin {
                Origin::Text(text) => map.serialize_entry(&lift.field, text)?,
                Origin::Reference(of) => map.serialize_entry(&lift.field, &Single { of, stamp })?,
                Origin::List(changed, _) => {
                    map.serialize_entry(&lift.field, &Changes { rows, changed: *changed })?;
                }
            }
        }
        Ok(())
    }
}
