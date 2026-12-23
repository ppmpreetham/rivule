use std::borrow::Cow;

use serde::Serialize;
use serde_json::value::RawValue;

pub const JSON: &str = "io.debezium.data.Json";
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
}

#[derive(Debug, Serialize)]
pub struct Schema<'a> {
    pub r#type: Type,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fields: Option<Vec<Field<'a>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub keys: Option<Box<Self>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub values: Option<Box<Self>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub items: Option<Box<Self>>,
    pub optional: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<Cow<'a, str>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub doc: Option<Cow<'a, str>>,
    #[serde(skip_serializing_if = "Parameters::is_empty")]
    pub parameters: Parameters<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default: Option<Box<RawValue>>,
}

#[derive(Debug, Serialize)]
pub struct Field<'a> {
    #[serde(flatten)]
    pub schema: Node<'a>,
    #[serde(rename = "field")]
    pub name: Cow<'a, str>,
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
