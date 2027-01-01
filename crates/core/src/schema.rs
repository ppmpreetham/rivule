use std::borrow::Cow;
use std::iter::repeat;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde::ser::{Error as _, SerializeMap};
use serde::{Serialize, Serializer};
use serde_json::Value;
use serde_json::value::RawValue;

use super::{Decimals, JsonNumber, decimal_text, deep};

pub const JSON: &str = "io.debezium.data.Json";
pub const DECIMAL: &str = "org.apache.kafka.connect.data.Decimal";
pub const DOUBLE_VECTOR: &str = "io.debezium.data.DoubleVector";
pub const FLOAT_VECTOR: &str = "io.debezium.data.FloatVector";
pub const SPARSE_VECTOR: &str = "io.debezium.data.SparseDoubleVector";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Type {
    Int8,
    Int16,
    Int32,
    Int64,
    Float,
    Double,
    Boolean,
    String,
    Bytes,
    Array,
    Map,
    Struct,
}

const KINDS: [Type; 10] = [
    Type::Int8,
    Type::Int16,
    Type::Int32,
    Type::Int64,
    Type::Boolean,
    Type::String,
    Type::Bytes,
    Type::Array,
    Type::Map,
    Type::Struct,
];

impl Type {
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Int8 => "INT8",
            Self::Int16 => "INT16",
            Self::Int32 => "INT32",
            Self::Int64 => "INT64",
            Self::Float => "FLOAT32",
            Self::Double => "FLOAT64",
            Self::Boolean => "BOOLEAN",
            Self::String => "STRING",
            Self::Bytes => "BYTES",
            Self::Array => "ARRAY",
            Self::Map => "MAP",
            Self::Struct => "STRUCT",
        }
    }

    #[must_use]
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "float" => Some(Self::Float),
            "double" => Some(Self::Double),
            _ => KINDS.into_iter().find(|kind| kind.name().eq_ignore_ascii_case(name)),
        }
    }
}

#[derive(Debug)]
pub struct Schema<'a> {
    pub r#type: Type,
    pub fields: Option<Vec<Field<'a>>>,
    pub keys: Option<Box<Self>>,
    pub values: Option<Box<Self>>,
    pub items: Option<Box<Self>>,
    pub optional: bool,
    pub name: Option<Cow<'a, str>>,
    pub version: Option<i32>,
    pub doc: Option<Cow<'a, str>>,
    pub parameters: Parameters<'a>,
    pub default: Option<Box<RawValue>>,
}

#[derive(Debug)]
pub struct Field<'a> {
    pub schema: Node<'a>,
    pub name: Cow<'a, str>,
}

#[derive(Debug, Clone, Copy)]
pub struct Shown<'s, 'a> {
    schema: &'s Schema<'a>,
    decimals: Decimals,
}

#[derive(Clone, Copy)]
struct ShownField<'s, 'a>(&'s Field<'a>, Decimals);

impl Serialize for Shown<'_, '_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(None)?;
        self.entries(&mut map)?;
        map.end()
    }
}

impl Serialize for ShownField<'_, '_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(None)?;
        self.0.schema.as_ref().shown(self.1).entries(&mut map)?;
        map.serialize_entry("field", &self.0.name)?;
        map.end()
    }
}

impl Serialize for Schema<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.shown(Decimals::Base64).serialize(serializer)
    }
}

impl Serialize for Field<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        ShownField(self, Decimals::Base64).serialize(serializer)
    }
}

impl Shown<'_, '_> {
    fn entries<M: SerializeMap>(self, map: &mut M) -> Result<(), M::Error> {
        deep(|| self.entries_here(map))
    }

    fn entries_here<M: SerializeMap>(self, map: &mut M) -> Result<(), M::Error> {
        let Self { schema, decimals } = self;
        map.serialize_entry("type", &schema.r#type)?;
        if let Some(fields) = &schema.fields {
            map.serialize_entry("fields", &ShownFields(fields, decimals))?;
        }
        for (key, inner) in
            [("keys", &schema.keys), ("values", &schema.values), ("items", &schema.items)]
        {
            if let Some(inner) = inner {
                map.serialize_entry(key, &inner.shown(decimals))?;
            }
        }
        map.serialize_entry("optional", &schema.optional)?;
        if let Some(name) = &schema.name {
            map.serialize_entry("name", name)?;
        }
        if let Some(version) = schema.version {
            map.serialize_entry("version", &version)?;
        }
        if let Some(doc) = &schema.doc {
            map.serialize_entry("doc", doc)?;
        }
        if !schema.parameters.is_empty() {
            map.serialize_entry("parameters", &schema.parameters)?;
        }
        match (&schema.default, decimals) {
            (Some(default), Decimals::Numeric) if schema.has_decimal() => {
                let value = serde_json::from_str(default.get()).map_err(M::Error::custom)?;
                map.serialize_entry("default", &Numbers { schema: Some(schema), value: &value })
            }
            (Some(default), _) => map.serialize_entry("default", default),
            (None, _) => Ok(()),
        }
    }
}

#[derive(Clone, Copy)]
struct Numbers<'s, 'a> {
    schema: Option<&'s Schema<'a>>,
    value: &'s Value,
}

impl<'s, 'a> Numbers<'s, 'a> {
    const fn inner(schema: Option<&'s Schema<'a>>, value: &'s Value) -> Self {
        Self { schema, value }
    }
}

impl Serialize for Numbers<'_, '_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Some(schema) = self.schema else { return self.value.serialize(serializer) };
        match self.value {
            Value::String(encoded) if schema.name.as_deref() == Some(DECIMAL) => {
                let bytes = STANDARD.decode(encoded).map_err(S::Error::custom)?;
                let scale = schema.parameters.get("scale").and_then(|scale| scale.parse().ok());
                let scale = scale.ok_or_else(|| S::Error::custom("a decimal has no scale"))?;
                JsonNumber(decimal_text(&bytes, scale)).serialize(serializer)
            }
            Value::Array(items) if schema.r#type == Type::Array => serializer
                .collect_seq(items.iter().map(|item| Self::inner(schema.items.as_deref(), item))),
            Value::Array(entries) if schema.r#type == Type::Map => {
                serializer.collect_seq(entries.iter().map(|entry| Pair { schema, entry }))
            }
            Value::Object(entries) if schema.r#type == Type::Map => serializer.collect_map(
                entries
                    .iter()
                    .map(|(key, value)| (key, Self::inner(schema.values.as_deref(), value))),
            ),
            Value::Object(entries) if schema.r#type == Type::Struct => {
                serializer.collect_map(entries.iter().map(|(key, value)| {
                    let mut fields = schema.fields.iter().flatten();
                    let field = fields.find(|field| field.name == **key);
                    (key, Self { schema: field.map(|field| field.schema.as_ref()), value })
                }))
            }
            other => other.serialize(serializer),
        }
    }
}

struct Pair<'s, 'a> {
    schema: &'s Schema<'a>,
    entry: &'s Value,
}

impl Serialize for Pair<'_, '_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Value::Array(pair) = self.entry else { return self.entry.serialize(serializer) };
        let sides = [self.schema.keys.as_deref(), self.schema.values.as_deref()]
            .into_iter()
            .chain(repeat(None));
        serializer
            .collect_seq(pair.iter().zip(sides).map(|(value, side)| Numbers::inner(side, value)))
    }
}

struct ShownFields<'s, 'a>(&'s [Field<'a>], Decimals);

impl Serialize for ShownFields<'_, '_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.0.iter().map(|field| ShownField(field, self.1)))
    }
}

#[derive(Debug, Serialize)]
#[serde(untagged)]
pub enum Node<'a> {
    Owned(Schema<'a>),
    Shared(&'a Schema<'a>),
}

impl<'a> AsRef<Schema<'a>> for Node<'a> {
    fn as_ref(&self) -> &Schema<'a> {
        match self {
            Self::Owned(schema) => schema,
            Self::Shared(schema) => schema,
        }
    }
}

impl<'a> From<Schema<'a>> for Node<'a> {
    fn from(schema: Schema<'a>) -> Self {
        Self::Owned(schema)
    }
}

impl<'a> From<&'a Schema<'a>> for Node<'a> {
    fn from(schema: &'a Schema<'a>) -> Self {
        Self::Shared(schema)
    }
}

impl From<Type> for Schema<'_> {
    fn from(r#type: Type) -> Self {
        Self {
            r#type,
            fields: (r#type == Type::Struct).then(Vec::new),
            keys: None,
            values: None,
            items: None,
            optional: false,
            name: None,
            version: None,
            doc: None,
            parameters: Parameters::default(),
            default: None,
        }
    }
}

impl<'a> Schema<'a> {
    #[must_use]
    pub const fn shown(&self, decimals: Decimals) -> Shown<'_, 'a> {
        Shown { schema: self, decimals }
    }

    fn has_decimal(&self) -> bool {
        let inner = [&self.keys, &self.values, &self.items];
        self.name.as_deref() == Some(DECIMAL)
            || inner.into_iter().flatten().any(|schema| schema.has_decimal())
            || self.fields.iter().flatten().any(|field| field.schema.as_ref().has_decimal())
    }

    #[must_use]
    pub fn logical(r#type: Type, name: impl Into<Cow<'a, str>>) -> Self {
        Self { name: Some(name.into()), version: Some(1), ..r#type.into() }
    }

    #[must_use]
    pub fn array(items: Self) -> Self {
        Self { items: Some(Box::new(items)), ..Type::Array.into() }
    }

    #[must_use]
    pub fn map(keys: Self, values: Self) -> Self {
        Self { keys: Some(Box::new(keys)), values: Some(Box::new(values)), ..Type::Map.into() }
    }

    #[must_use]
    pub fn string_map() -> Self {
        Self::map(Type::String.into(), Type::String.into())
    }

    #[must_use]
    pub fn optional(self) -> Self {
        Self { optional: true, ..self }
    }

    #[must_use]
    pub fn doc(self, doc: impl Into<Cow<'a, str>>) -> Self {
        Self { doc: Some(doc.into()), ..self }
    }

    #[must_use]
    pub fn parameter(mut self, name: &'a str, value: impl Into<Cow<'a, str>>) -> Self {
        let value = value.into();
        match self.parameters.0.iter_mut().find(|(known, _)| *known == name) {
            Some((_, old)) => *old = value,
            None => self.parameters.0.push((name, value)),
        }
        self
    }

    #[must_use]
    pub fn field(mut self, name: impl Into<Cow<'a, str>>, schema: impl Into<Node<'a>>) -> Self {
        self.fields
            .get_or_insert_default()
            .push(Field { name: name.into(), schema: schema.into() });
        self
    }

    #[must_use]
    pub fn take(self, name: &str) -> Option<Self> {
        self.fields.into_iter().flatten().find(|field| field.name == name).and_then(|field| {
            match field.schema {
                Node::Owned(schema) => Some(schema),
                Node::Shared(_) => None,
            }
        })
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Parameters<'a>(pub Vec<(&'a str, Cow<'a, str>)>);

impl Parameters<'_> {
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    #[must_use]
    pub fn get(&self, key: &str) -> Option<&Cow<'_, str>> {
        self.0.iter().find(|(known, _)| *known == key).map(|(_, value)| value)
    }
}

impl Serialize for Parameters<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(self.0.iter().map(|(key, value)| (key, value)))
    }
}

#[cfg(test)]
mod tests {
    use serde_json::value::to_raw_value;

    use super::{DECIMAL, Decimals, Schema, Type};

    #[test]
    fn numeric_json_writes_decimal_defaults_as_numbers_like_kafka() {
        let decimal = |scale: &'static str, encoded: &str| {
            let schema = Schema::logical(Type::Bytes, DECIMAL).parameter("scale", scale).optional();
            Schema { default: to_raw_value(encoded).ok(), ..schema }
        };
        let schema = Schema::logical(Type::Struct, "x")
            .field("b", decimal("7", "AOThwA=="))
            .field("c", decimal("7", "AQ=="))
            .field("t", Schema { default: to_raw_value("AQ==").ok(), ..Type::Bytes.into() });
        let base64 = serde_json::to_string(&schema).unwrap_or_default();
        let numeric = serde_json::to_string(&schema.shown(Decimals::Numeric)).unwrap_or_default();
        assert_eq!(
            base64
                .replace(r#""AOThwA==""#, "1.5000000")
                .replace(r#""AQ==","field":"c""#, r#"1E-7,"field":"c""#),
            numeric
        );
        assert!(numeric.contains(r#""default":1.5000000,"field":"b""#), "{numeric}");
        assert!(numeric.contains(r#""default":"AQ==","field":"t""#), "{numeric}");
        assert_eq!(serde_json::to_string(&schema.shown(Decimals::Base64)).ok(), Some(base64));
        let item = Schema::logical(Type::Bytes, DECIMAL).parameter("scale", "2").optional();
        let list = Schema::array(item).optional();
        let list = Schema { default: serde_json::from_str(r#"["BM4=",null]"#).ok(), ..list };
        let numeric = serde_json::to_string(&list.shown(Decimals::Numeric)).unwrap_or_default();
        assert!(numeric.ends_with(r#""default":[12.30,null]}"#), "{numeric}");
    }
}
