use std::borrow::Cow;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use rivule_core::{Field, Schema, Type};
use serde_json::{Map, Value, json};

use super::DECIMAL;

const DEFAULT_PRECISION: &str = "64";
const ANONYMOUS: &str = "io.confluent.connect.avro.ConnectDefault";

#[derive(Default)]
pub struct Names<'s> {
    seen: Vec<&'s str>,
    anonymous: Vec<Value>,
    space: String,
}

fn relative(full: &str, space: &str) -> Value {
    match full.rsplit_once('.') {
        Some((namespace, name)) if namespace == space => name.into(),
        _ => full.into(),
    }
}

impl<'s> Names<'s> {
    pub fn convert(&mut self, schema: &'s Schema<'_>) -> Value {
        let base = self.base(schema);
        match (schema.optional, default(schema)) {
            (false, _) => base,
            (true, None) => json!(["null", base]),
            (true, Some(_)) => json!([base, "null"]),
        }
    }

    fn base(&mut self, schema: &'s Schema<'_>) -> Value {
        match schema.r#type {
            Type::Boolean => annotated("boolean", schema, []),
            Type::Int16 | Type::Int32 => annotated("int", schema, []),
            Type::Int64 => annotated("long", schema, []),
            Type::Float => annotated("float", schema, []),
            Type::Double => annotated("double", schema, []),
            Type::String => annotated("string", schema, []),
            Type::Bytes => annotated("bytes", schema, []),
            Type::Array => {
                let items =
                    schema.items.as_deref().map_or(Value::Null, |items| self.convert(items));
                annotated("array", schema, [("items", items)])
            }
            Type::Map => {
                let values =
                    schema.values.as_deref().map_or(Value::Null, |values| self.convert(values));
                annotated("map", schema, [("values", values)])
            }
            Type::Struct => self.record(schema),
        }
    }

    fn record(&mut self, schema: &'s Schema<'_>) -> Value {
        let full = match schema.name.as_deref() {
            Some(name) if self.seen.contains(&name) => return relative(name, &self.space),
            Some(name) => {
                self.seen.push(name);
                Cow::Borrowed(name)
            }
            None => {
                let shape = json!(schema);
                let known = self.anonymous.iter().position(|known| *known == shape);
                let name: Cow<'_, str> = match known.unwrap_or(self.anonymous.len()) {
                    0 => ANONYMOUS.into(),
                    at => format!("{ANONYMOUS}{}", at + 1).into(),
                };
                if known.is_some() {
                    return relative(&name, &self.space);
                }
                self.anonymous.push(shape);
                name
            }
        };
        let (namespace, name) = full.rsplit_once('.').unwrap_or(("", &full));
        let outer = std::mem::replace(&mut self.space, namespace.into());
        let fields =
            schema.fields.iter().flatten().map(|field| self.field(field)).collect::<Value>();
        self.space = outer;
        let head = [("name", name.into()), ("namespace", namespace.into()), ("fields", fields)];
        annotated("record", schema, head)
    }

    fn field(&mut self, field: &'s Field<'_>) -> Value {
        let schema = field.schema.as_ref();
        let default = match default(schema) {
            None => schema.optional.then_some(Value::Null),
            Some(_) if schema.r#type == Type::Array => None,
            value => value,
        };
        with(json!({ "name": field.name, "type": self.convert(schema) }), [("default", default)])
    }
}

fn with<const N: usize>(mut base: Value, entries: [(&str, Option<Value>); N]) -> Value {
    if let Value::Object(map) = &mut base {
        map.extend(entries.into_iter().filter_map(|(name, value)| Some((name.into(), value?))));
    }
    base
}

fn annotated<const N: usize>(name: &str, schema: &Schema<'_>, head: [(&str, Value); N]) -> Value {
    let mut map = Map::new();
    map.insert("type".into(), name.into());
    map.extend(head.into_iter().map(|(key, value)| (key.to_owned(), value)));
    let mut put = |key: &str, value: Option<Value>| {
        map.extend(value.map(|value| (key.to_owned(), value)));
    };
    put("connect.type", (schema.r#type == Type::Int16).then(|| "int16".into()));
    put("connect.doc", schema.doc.map(Into::into));
    put("connect.version", schema.version.map(Into::into));
    put("connect.parameters", (!schema.parameters.is_empty()).then(|| json!(schema.parameters)));
    put("connect.default", default(schema));
    put("connect.name", schema.name.as_deref().map(Into::into));
    if schema.name.as_deref() == Some(DECIMAL) {
        let number = |key, missing| {
            schema.parameters.get(key).map_or(missing, AsRef::as_ref).parse::<u32>().ok()
        };
        put("logicalType", Some("decimal".into()));
        let precision = number("connect.decimal.precision", DEFAULT_PRECISION);
        put("precision", precision.map(Into::into));
        put("scale", number("scale", "0").map(Into::into));
    }
    let logical = match schema.name.as_deref() {
        Some("org.apache.kafka.connect.data.Date") => Some("date"),
        Some("org.apache.kafka.connect.data.Time") => Some("time-millis"),
        Some("org.apache.kafka.connect.data.Timestamp") => Some("timestamp-millis"),
        _ => None,
    };
    put("logicalType", logical.map(Into::into));
    let container = matches!(schema.r#type, Type::Array | Type::Map | Type::Struct);
    if map.len() == 1 && !container {
        return name.into();
    }
    map.into()
}

fn default(schema: &Schema<'_>) -> Option<Value> {
    let value = serde_json::from_str(schema.default.as_deref()?.get()).ok()?;
    match (schema.r#type, value) {
        (Type::Bytes, Value::String(text)) => {
            let bytes = STANDARD.decode(text).ok()?;
            Some(bytes.into_iter().map(char::from).collect::<String>().into())
        }
        (_, value) => Some(value),
    }
}
