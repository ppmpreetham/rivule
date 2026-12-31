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
#[serde(deny_unknown_fields)]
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
        Ok(Self { field: "sourceSchema".into(), origin, step })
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

    pub fn lift(
        &self,
        available: &Available<'_>,
        value: Option<&Schema<'_>>,
        lifts: &mut Vec<Lift>,
        moved: &mut Vec<Moved>,
        (step, flat): (usize, bool),
    ) -> Result<(), Error> {
        for (header, field) in &self.pairs {
            let mut named = available.context.iter().filter(|(name, _)| *name == &**header);
            if named.nth(1).is_some() {
                return Err(Error::LiftField(field.as_ref().into()));
            }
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
            lifts.push(Lift { field: field.as_ref().into(), origin, step });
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

    pub fn write<M: SerializeMap, R: Row, S: Source>(
        &self,
        rows: Option<(R, R)>,
        stamp: &Stamp<S>,
        form: Form,
        map: &mut M,
        bare: bool,
    ) -> Result<(), M::Error> {
        for lift in self.fields.iter().filter(|lift| !bare || !lift.describes()) {
            match &lift.origin {
                Origin::Text(text) => map.serialize_entry(&lift.field, text)?,
                Origin::Reference(of) => {
                    map.serialize_entry(&lift.field, &Single { of, stamp, form })?;
                }
                Origin::Schema(schema) => map.serialize_entry(&lift.field, schema)?,
                Origin::List(changed, _) => {
                    map.serialize_entry(&lift.field, &Changes { rows, changed: *changed })?;
                }
            }
        }
        Ok(())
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
