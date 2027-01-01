use std::mem::take;

use rivule_config::{java_split, java_trim};
use rivule_core::Adjustment;
use rivule_core::{Form, Row, Schema, Source, Type};
use serde::ser::SerializeMap;
use serde::{Deserialize, Serialize, Serializer};

use super::Error;
use super::context::{Stamp, reference_schema};
use super::transform::Reference;
use super::view::{Changes, Single};

#[derive(Debug, Deserialize)]
pub struct Settings {
    #[serde(rename = "type")]
    _type: String,
    headers: Option<String>,
    fields: Option<String>,
    operation: Option<String>,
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
    Schema(Box<SourceSchema>),
}

#[derive(Debug, Deserialize)]
pub struct SchemaSettings {
    #[serde(rename = "type")]
    _type: String,
    #[serde(rename = "schema.name.adjustment.mode", default)]
    adjustment: Option<String>,
}

#[derive(Debug)]
pub struct SourceSchema {
    id: Box<str>,
    columns: Box<[Column]>,
}

#[derive(Debug, Serialize)]
struct Column {
    name: Box<str>,
    #[serde(rename = "typeName")]
    type_name: Box<str>,
    length: Option<i32>,
    scale: Option<i32>,
    comment: Option<Box<str>>,
}

const TYPE: &str = "__debezium.source.column.type";
const NAME: &str = "__debezium.source.column.name";

impl SchemaSettings {
    pub fn check(&self) -> Result<(), Error> {
        let Some(mode) = self.adjustment.as_deref() else { return Ok(()) };
        let mode = mode.trim().to_ascii_lowercase();
        serde_json::from_value::<Adjustment>(serde_json::Value::String(mode))
            .map(drop)
            .map_err(|_| Error::Option("schema.name.adjustment.mode"))
    }
}

impl SourceSchema {
    pub fn new(id: &str, row: &Schema<'_>) -> Result<Self, Error> {
        let columns = row.fields.iter().flatten().map(|field| {
            let parameters = &field.schema.as_ref().parameters;
            let text =
                |key: &str| parameters.get(key).map(|value| Box::<str>::from(value.as_ref()));
            let number = |key: &str| parameters.get(key).and_then(|value| value.parse().ok());
            Ok(Column {
                name: text(NAME).ok_or(Error::SourceTypes)?,
                type_name: text(TYPE).ok_or(Error::SourceTypes)?,
                length: number("__debezium.source.column.length"),
                scale: number("__debezium.source.column.scale"),
                comment: text("__debezium.source.column.comment"),
            })
        });
        Ok(Self { id: id.into(), columns: columns.collect::<Result<_, Error>>()? })
    }

    fn schema() -> Schema<'static> {
        let column = Schema::logical(Type::Struct, "io.debezium.connector.source.schema.Column")
            .field("name", Schema::from(Type::String))
            .field("typeName", Schema::from(Type::String))
            .field("length", Schema::from(Type::Int32).optional())
            .field("scale", Schema::from(Type::Int32).optional())
            .field("comment", Schema::from(Type::String).optional());
        let table = Schema::logical(Type::Struct, "io.debezium.connector.source.schema.Table")
            .field("columns", Schema::array(column));
        Schema::logical(Type::Struct, "io.debezium.connector.source.Schema")
            .field("id", Schema::from(Type::String))
            .field("table", table)
    }
}

impl Serialize for SourceSchema {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(2))?;
        map.serialize_entry("id", &self.id)?;
        map.serialize_entry("table", &Table(&self.columns))?;
        map.end()
    }
}

struct Table<'a>(&'a [Column]);

impl Serialize for Table<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(1))?;
        map.serialize_entry("columns", self.0)?;
        map.end()
    }
}

#[derive(Debug)]
pub struct Lift {
    pub field: Box<str>,
    pub parent: Option<Box<str>>,
    pub origin: Origin,
    pub step: usize,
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

fn invalid(name: &str, value: Option<&str>, problem: &str) -> Error {
    let value = value.unwrap_or("null");
    let message = format!(
        "Invalid value {value} for configuration {name}: The '{name}' value is invalid: {problem}"
    );
    Error::Invalid(message.into())
}

fn required<'a>(value: Option<&'a str>, name: &str) -> Result<&'a str, Error> {
    match value {
        Some(text) if !java_trim(text).is_empty() => Ok(text),
        _ => Err(invalid(name, value, "A value is required")),
    }
}

fn list<'a>(value: Option<&'a str>, name: &str) -> Result<Vec<&'a str>, Error> {
    let text = required(value, name)?;
    let items = java_split(text, ',').map(java_trim).collect::<Vec<_>>();
    if items.contains(&"") {
        return Err(invalid(name, value, "Empty string element(s) not permitted"));
    }
    if items.iter().any(|item| item.contains(' ')) {
        return Err(invalid(name, value, "Element(s) containing space not permitted"));
    }
    Ok(items)
}

impl Lift {
    pub const fn describes(&self) -> bool {
        matches!(self.origin, Origin::Schema(_))
    }

    pub fn source_schema(
        (id, step): (&str, usize),
        value: &Schema<'_>,
        row: &Schema<'_>,
    ) -> Result<Self, Error> {
        let taken = value.fields.iter().flatten().any(|existing| existing.name == "sourceSchema");
        if taken {
            return Err(Error::LiftField("sourceSchema".into()));
        }
        let origin = Origin::Schema(Box::new(SourceSchema::new(id, row)?));
        Ok(Self { field: "sourceSchema".into(), parent: None, origin, step })
    }
}

impl HeaderToValue {
    pub fn new(settings: &Settings) -> Result<Self, Error> {
        let headers = list(settings.headers.as_deref(), "headers")?;
        let fields = list(settings.fields.as_deref(), "fields")?;
        let operation = required(settings.operation.as_deref(), "operation")?;
        let moves = match java_trim(operation).to_lowercase().as_str() {
            "move" => true,
            "copy" => false,
            _ => {
                let problem = "Value must be one of move, copy";
                return Err(invalid("operation", Some(operation), problem));
            }
        };
        if headers.len() != fields.len() {
            let message =
                "'fields' config must have the same number of elements as 'headers' config.";
            return Err(Error::Invalid(message.into()));
        }
        let pairs =
            headers.into_iter().zip(fields).map(|(header, field)| (header.into(), field.into()));
        Ok(Self { pairs: pairs.collect(), moves })
    }

    pub fn lift<S: Source>(
        &self,
        available: &Available<'_>,
        value: Option<&Schema<'_>>,
        lifts: &mut Vec<Lift>,
        moved: &mut Vec<Moved>,
        (step, flat): (usize, bool),
    ) -> Result<(), Error> {
        for nested in [false, true] {
            for (header, field) in &self.pairs {
                let mut parts = java_split(field, '.');
                let (first, second) = (parts.next(), parts.next());
                if second.is_some() != nested {
                    continue;
                }
                let repeated = available.context.iter().filter(|(name, _)| *name == &**header);
                let shape = Shape { repeated: repeated.count() > 1, deep: parts.next().is_some() };
                let Some(origin) = available.origin(header) else { continue };
                if self.moves
                    && !moved.iter().any(|done| done.step == step && *done.name == **header)
                {
                    moved.push(Moved { name: header.as_ref().into(), step, flat });
                }
                let Some(value) = value else { continue };
                let (parent, name) = match (first, second) {
                    (Some(name), None) if !name.is_empty() => (None, name),
                    (Some(parent), Some(name)) if !parent.is_empty() && !name.is_empty() => {
                        (Some(parent), name)
                    }
                    _ => return Err(Error::LiftField(field.as_ref().into())),
                };
                let lift =
                    Lift { field: name.into(), parent: parent.map(Into::into), origin, step };
                lift.place::<S>(value, lifts, (field, shape))?;
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
struct Shape {
    repeated: bool,
    deep: bool,
}

impl Available<'_> {
    fn origin(&self, header: &str) -> Option<Origin> {
        if let Some((_, text)) = self.context.iter().rev().find(|(name, _)| *name == header) {
            Some(Origin::Text((*text).into()))
        } else if let Some(of) = self.references.iter().find(|of| *of.name == *header) {
            Some(Origin::Reference(of.copy()))
        } else {
            let listed = self.lists.iter().find(|(name, _)| *name == header);
            listed.map(|&(_, changed)| Origin::List(changed, header.into()))
        }
    }
}

const fn primitive(kind: Type) -> bool {
    !matches!(kind, Type::Array | Type::Map | Type::Struct)
}

impl Lift {
    fn place<S: Source>(
        self,
        value: &Schema<'_>,
        lifts: &mut Vec<Self>,
        (field, shape): (&str, Shape),
    ) -> Result<(), Error> {
        let refused = || Error::LiftField(field.into());
        let had = |name: &str| value.fields.iter().flatten().find(|known| known.name == name);
        let top = |name: &str, lift: &Self| lift.parent.is_none() && *lift.field == *name;
        let grown =
            |parent: &str| lifts.iter().any(|lift| lift.under(parent) && lift.step < self.step);
        match self.parent.as_deref() {
            None => {
                let parent = lifts.iter().any(|lift| lift.parent.as_deref() == Some(&*self.field));
                if had(&self.field).is_some() || parent {
                    return Err(refused());
                }
            }
            Some(parent) => {
                let earlier = lifts.iter().filter(|lift| top(parent, lift));
                let mut earlier = earlier.map(|lift| (lift.step, lift.schema::<S>()));
                let kind = match had(parent) {
                    Some(known) => Some(Some(known.schema.as_ref().r#type)),
                    None => earlier.next_back().map(|(step, schema)| {
                        schema.filter(|_| step != self.step).map(|schema| schema.r#type)
                    }),
                };
                match kind {
                    Some(Some(kind)) if primitive(kind) => {
                        return Err(Error::Primitive(parent.into(), field.into()));
                    }
                    Some(_) => return Err(refused()),
                    None => {}
                }
                if grown(parent) && shape.deep || !grown(parent) && shape.repeated {
                    return Err(refused());
                }
            }
        }
        let merges = self.parent.as_deref().is_none_or(grown);
        let same =
            lifts.iter_mut().find(|lift| lift.parent == self.parent && lift.field == self.field);
        match same {
            None => lifts.push(self),
            Some(known) if merges => {
                let origin = match (&mut known.origin, self.origin) {
                    (Origin::List(_, name), Origin::List(changed, _)) => {
                        Origin::List(changed, take(name))
                    }
                    (known, origin) if known.fits::<S>(&origin) => origin,
                    _ => return Err(refused()),
                };
                known.origin = origin;
            }
            Some(_) => return Err(refused()),
        }
        Ok(())
    }
}

impl Origin {
    fn fits<S: Source>(&self, later: &Self) -> bool {
        let shown = |origin: &Self| {
            origin.schema::<S>().and_then(|schema| serde_json::to_value(schema).ok())
        };
        shown(self).is_some_and(|known| Some(known) == shown(later))
    }

    fn schema<S: Source>(&self) -> Option<Schema<'static>> {
        match self {
            Self::Text(_) => Some(Schema::from(Type::String)),
            Self::Reference(of) => reference_schema::<S>(of),
            Self::Schema(_) => Some(SourceSchema::schema()),
            Self::List(_, name) => {
                let list = Schema::array(Schema::from(Type::String).optional()).optional();
                Some(Schema { name: Some(name.as_ref().to_owned().into()), ..list })
            }
        }
    }
}

impl Lift {
    pub fn schema<S: Source>(&self) -> Option<Schema<'static>> {
        self.origin.schema::<S>()
    }
}

impl Lifts {
    pub fn gone(&self, name: &str, source: Option<usize>, before: usize) -> bool {
        self.moved.iter().any(|moved| {
            *moved.name == *name
                && moved.step < before
                && source.is_none_or(|source| moved.step > source)
        })
    }

    pub fn moves(&self, name: &str, source: Option<usize>, valued: Option<bool>) -> bool {
        let Some(valued) = valued else { return false };
        self.moved.iter().any(|moved| {
            *moved.name == *name
                && source.is_none_or(|source| moved.step > source)
                && (valued || !moved.flat)
        })
    }

    pub fn schema<'a, S: Source>(
        &self,
        schema: Schema<'a>,
        (bare, until): (bool, usize),
    ) -> Schema<'a> {
        let kept = |lift: &&Lift| lift.step < until && (!bare || !lift.describes());
        let lifts = self.fields.iter().filter(kept);
        lifts.enumerate().fold(schema, |schema, (at, lift)| {
            let Some(parent) = lift.parent.as_deref() else {
                return match lift.schema::<S>() {
                    Some(field) => schema.field(lift.field.as_ref().to_owned(), field),
                    None => schema,
                };
            };
            if self.fields.iter().filter(kept).take(at).any(|lift| lift.under(parent)) {
                return schema;
            }
            let mut nested = self.fields.iter().filter(kept).filter(|lift| lift.under(parent));
            let optional = nested.all(|later| later.step == lift.step);
            let group = Schema { optional, ..Type::Struct.into() };
            let nested = self.fields.iter().filter(kept).filter(|lift| lift.under(parent));
            let group = nested.fold(group, |group, lift| match lift.schema::<S>() {
                Some(field) => group.field(lift.field.as_ref().to_owned(), field),
                None => group,
            });
            schema.field(parent.to_owned(), group)
        })
    }

    pub fn write<M: SerializeMap, R: Row, S: Source>(
        &self,
        rows: Option<(R, R)>,
        stamp: &Stamp<S>,
        form: Form,
        map: &mut M,
        bare: bool,
    ) -> Result<(), M::Error> {
        let kept = |lift: &&Lift| !bare || !lift.describes();
        for (at, lift) in self.fields.iter().filter(kept).enumerate() {
            let Some(parent) = lift.parent.as_deref() else {
                lift.write(rows, stamp, form, map)?;
                continue;
            };
            if !self.fields.iter().filter(kept).take(at).any(|lift| lift.under(parent)) {
                map.serialize_entry(parent, &Nested { lifts: self, parent, rows, stamp, form })?;
            }
        }
        Ok(())
    }
}

impl Lift {
    fn under(&self, parent: &str) -> bool {
        self.parent.as_deref() == Some(parent)
    }

    fn write<M: SerializeMap, R: Row, S: Source>(
        &self,
        rows: Option<(R, R)>,
        stamp: &Stamp<S>,
        form: Form,
        map: &mut M,
    ) -> Result<(), M::Error> {
        match &self.origin {
            Origin::Text(text) => map.serialize_entry(&self.field, text),
            Origin::Reference(of) => map.serialize_entry(&self.field, &Single { of, stamp, form }),
            Origin::Schema(schema) => map.serialize_entry(&self.field, schema),
            Origin::List(changed, _) => {
                map.serialize_entry(&self.field, &Changes { rows, changed: *changed })
            }
        }
    }
}

struct Nested<'a, R, S> {
    lifts: &'a Lifts,
    parent: &'a str,
    rows: Option<(R, R)>,
    stamp: &'a Stamp<S>,
    form: Form,
}

impl<R: Row, S: Source> Serialize for Nested<'_, R, S> {
    fn serialize<Z: Serializer>(&self, serializer: Z) -> Result<Z::Ok, Z::Error> {
        let mut map = serializer.serialize_map(None)?;
        let nested = self.lifts.fields.iter().filter(|lift| lift.under(self.parent));
        for lift in nested {
            lift.write(self.rows, self.stamp, self.form, &mut map)?;
        }
        map.end()
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{HeaderToValue, Settings};

    fn refusal(headers: Option<&str>, fields: Option<&str>, operation: Option<&str>) -> String {
        let settings = json!({"type": "HeaderToValue", "headers": headers, "fields": fields, "operation": operation});
        let settings = serde_json::from_value::<Settings>(settings);
        let made = settings.map(|settings| HeaderToValue::new(&settings).map(drop));
        made.map_or_else(
            |error| error.to_string(),
            |made| made.err().map(|error| error.to_string()).unwrap_or_default(),
        )
    }

    #[test]
    fn config_errors_follow_kafka_and_the_hash_map_order() {
        let invalid = |value: &str, name: &str, problem: &str| {
            format!(
                "Invalid value {value} for configuration {name}: The '{name}' value is invalid: {problem}"
            )
        };
        let cases = [
            (None, None, None, invalid("null", "headers", "A value is required")),
            (Some("a"), None, Some("x"), invalid("null", "fields", "A value is required")),
            (
                Some("a,,b"),
                Some("c d"),
                None,
                invalid("a,,b", "headers", "Empty string element(s) not permitted"),
            ),
            (Some(" "), Some("x"), Some("copy"), invalid(" ", "headers", "A value is required")),
            (
                Some("a b,,c"),
                Some("x"),
                Some("copy"),
                invalid("a b,,c", "headers", "Empty string element(s) not permitted"),
            ),
            (Some("a"), Some("x"), Some(""), invalid("", "operation", "A value is required")),
            (
                Some("a"),
                Some("x, y z"),
                Some("move"),
                invalid("x, y z", "fields", "Element(s) containing space not permitted"),
            ),
            (
                Some("a"),
                Some("x"),
                Some(" Moved "),
                invalid(" Moved ", "operation", "Value must be one of move, copy"),
            ),
            (Some("a"), Some("x"), None, invalid("null", "operation", "A value is required")),
            (
                Some("a,b"),
                Some("x"),
                Some("copy"),
                "'fields' config must have the same number of elements as 'headers' config."
                    .to_owned(),
            ),
            (Some(" a ,b,"), Some("x,y"), Some(" MOVE "), String::new()),
            (Some(","), Some(","), Some("copy"), String::new()),
        ];
        for (headers, fields, operation, expected) in cases {
            assert_eq!(refusal(headers, fields, operation), expected);
        }
    }
}
