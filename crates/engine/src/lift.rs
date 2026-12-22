use rivule_config::java_trim;
use rivule_core::Adjustment;
use rivule_core::{Row, Schema, Source, Type};
use serde::ser::SerializeMap;
use serde::{Deserialize, Serialize, Serializer};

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
    Schema(Box<SourceSchema>),
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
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
    let items = items.into_iter().map(java_trim).collect::<Vec<_>>();
    if items.is_empty() || items.iter().any(|item| item.is_empty() || item.contains(' ')) {
        return Err(Error::Lift(name));
    }
    Ok(items)
}

impl Lift {
    pub const fn describes(&self) -> bool {
        matches!(self.origin, Origin::Schema(_))
    }

    pub fn source_schema(id: &str, value: &Schema<'_>, row: &Schema<'_>) -> Result<Self, Error> {
        let taken = value.fields.iter().flatten().any(|existing| existing.name == "sourceSchema");
        if taken {
            return Err(Error::LiftField("sourceSchema".into()));
        }
        let origin = Origin::Schema(Box::new(SourceSchema::new(id, row)?));
        Ok(Self { field: "sourceSchema".into(), origin })
    }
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
            Origin::Schema(_) => Some(SourceSchema::schema()),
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
        bare: bool,
    ) -> Result<(), M::Error> {
        for lift in self.fields.iter().filter(|lift| !bare || !lift.describes()) {
            match &lift.origin {
                Origin::Text(text) => map.serialize_entry(&lift.field, text)?,
                Origin::Reference(of) => map.serialize_entry(&lift.field, &Single { of, stamp })?,
                Origin::Schema(schema) => map.serialize_entry(&lift.field, schema)?,
                Origin::List(changed, _) => {
                    map.serialize_entry(&lift.field, &Changes { rows, changed: *changed })?;
                }
            }
        }
        Ok(())
    }
}
